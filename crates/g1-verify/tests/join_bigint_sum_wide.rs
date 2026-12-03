use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    }
}
fn value(row: &Row) -> String {
    match &row.values()[1] {
        Value::Numeric(n) => {
            assert_eq!(n.scale(), 0);
            n.to_string()
        }
        Value::Null => "NULL".into(),
        _ => panic!("SUM"),
    }
}
#[test]
fn weighted_wide_replacement_null_and_atomic_retry() {
    let l = Schema::new(vec![field(1, "k", false), field(2, "g", false)]).unwrap();
    let r = Schema::new(vec![field(3, "k", false), field(4, "v", true)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let row = |v| Row::new(&r, vec![Value::BigInt(1), v]).unwrap();
    let pos = row(Value::BigInt(i64::MAX));
    let neg = row(Value::BigInt(i64::MIN));
    let null = row(Value::Null);
    let lim = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, lim).unwrap();
    let m = i64::MAX;
    let ld = vec![(left.clone(), m - 1), (left.clone(), 1)];
    let rd = vec![(pos.clone(), m - 1), (pos.clone(), 1)];
    let positive = "784637716923335095224261902710254454442933591094742482943";
    let delta = e.apply(Epoch(0), &ld, &rd).unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0].1, 1);
    assert_eq!(value(&delta[0].0), positive);
    let refbag = evaluate(
        &p,
        &Sources::from([(RelationId(1), ld.clone()), (RelationId(2), rd.clone())]),
        ReferenceLimits {
            rows: 1000,
            bytes: 10_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(refbag.len(), 1);
    assert_eq!(value(refbag.keys().next().unwrap()), positive);
    let old = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(neg.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), old);
    let delta = e
        .apply(
            Epoch(1),
            &vec![],
            &vec![(pos.clone(), -m), (neg.clone(), m)],
        )
        .unwrap();
    let found: BTreeMap<_, _> = delta.iter().map(|(r, w)| (value(r), *w)).collect();
    assert_eq!(
        found,
        BTreeMap::from([
            (positive.to_string(), -1),
            (
                "-784637716923335095309332494440489070290330498878974984192".into(),
                1
            )
        ])
    );
    let delta = e
        .apply(Epoch(2), &vec![], &vec![(neg, -m), (null.clone(), m)])
        .unwrap();
    assert!(delta.iter().any(|(r, w)| value(r) == "NULL" && *w == 1));
    assert_eq!(
        e.apply(Epoch(3), &vec![(left, -m)], &vec![(null, -m)])
            .unwrap()
            .len(),
        1
    );
}
