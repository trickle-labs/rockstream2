use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, Limits, OrderedAvgEngine};
use rock_sql::bind;
use std::collections::BTreeMap;
fn add(b: &mut BTreeMap<AvgRow, i64>, c: AvgChanges<'_>) {
    for (r, w) in c.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0)
}
#[test]
fn filtered_ordered_avg_sql_raw_reference_and_retry() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let s = Schema::new(vec![
        f(1, "g", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
        f(3, "y", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let sql = "SELECT COUNT(x), AVG(y) FROM t WHERE g>0";
    let p = bind(sql, "t", RelationId(1), s.clone()).unwrap();
    let lim = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let row = |g, x, y| Row::new(&s, vec![g, x, y]).unwrap();
    let dec = |v| Value::Decimal(Decimal::new(d, v).unwrap());
    let yes = row(Value::BigInt(1), Value::Null, dec(1));
    let other = row(Value::BigInt(1), Value::BigInt(7), dec(2));
    let hidden = row(Value::BigInt(0), Value::BigInt(8), dec(9));
    let null = row(Value::Null, Value::BigInt(9), Value::Null);
    let batch = vec![
        (yes.clone(), 1),
        (other.clone(), 1),
        (hidden.clone(), 1),
        (null.clone(), 1),
    ];
    let mut e = OrderedAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(matches!(
        bag.first_key_value().unwrap().0.values(),
        [Value::BigInt(0), Value::Null]
    ));
    let empty = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(
        evaluate_avg_representations(&p, &empty, refs)
            .unwrap()
            .len(),
        1
    );
    let delta = e.apply(Epoch(0), RelationId(1), &batch).unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.5000000000000000")));
    add(&mut bag, delta);
    let reference =
        evaluate_avg_representations(&p, &Sources::from([(RelationId(1), batch)]), refs).unwrap();
    let (rr, w) = reference.first_key_value().unwrap();
    assert_eq!(*w, 1);
    assert!(
        matches!(rr.values(),[Value::BigInt(1),Value::Numeric(v)] if v.to_string()=="1.5000000000000000")
    );
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(matches!(
        e.apply(Epoch(1), RelationId(1), &vec![(hidden.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let delta = e
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(other.clone(), -1), (hidden.clone(), -1)],
        )
        .unwrap();
    assert!(delta.iter().any(|(r,w)|w==1 && matches!(r.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000")));
    add(&mut bag, delta);
    let refbag = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(yes.clone(), 1), (null.clone(), 1)])]),
        refs,
    )
    .unwrap();
    assert!(
        matches!(refbag.first_key_value().unwrap().0.values(),[Value::BigInt(0),Value::Numeric(v)] if v.to_string()=="1.00000000000000000000")
    );
    add(
        &mut bag,
        e.apply(Epoch(2), RelationId(1), &vec![(yes, -1), (null, -1)])
            .unwrap(),
    );
    assert!(matches!(
        bag.first_key_value().unwrap().0.values(),
        [Value::BigInt(0), Value::Null]
    ));
    assert_eq!(
        evaluate_avg_representations(&p, &empty, refs)
            .unwrap()
            .len(),
        1
    );
    let fallible = bind(
        "SELECT COUNT(x), AVG(y) FROM t WHERE g+1>0",
        "t",
        RelationId(1),
        s.clone(),
    )
    .unwrap();
    let mut fe = OrderedAvgEngine::new(&fallible, lim).unwrap();
    let bad = row(Value::BigInt(i64::MAX), Value::Null, Value::Null);
    let absent = row(Value::BigInt(-2), Value::Null, Value::Null);
    assert!(matches!(
        fe.apply(
            Epoch(0),
            RelationId(1),
            &vec![(bad.clone(), 1), (absent.clone(), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(matches!(
        fe.apply(Epoch(0), RelationId(1), &vec![(bad, 1)]),
        Err(Error::Overflow)
    ));
    assert_eq!(fe.epoch(), Epoch(0));
    assert!(
        fe.apply(Epoch(0), RelationId(1), &vec![(absent, 1)])
            .unwrap()
            .is_empty()
    );
}
