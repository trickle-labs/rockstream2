use rock_algebra::{Node, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

fn f(id: u64, name: &str, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    }
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn mixed_filter_slots_preserve_epoch_and_binding() {
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "flag", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "threshold", LogicalType::BigInt),
        f(3, "y", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let sql = "SELECT COUNT(*) AS n, COUNT(r.y) AS c, SUM(r.y) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag+1>r.threshold";
    let wrong = "SELECT COUNT(*) AS n, COUNT(r.y) AS c, SUM(r.y) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag>r.threshold";
    let p = bind_join(sql, &rel).unwrap();
    let wp = bind_join(wrong, &rel).unwrap();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let left = |id, flag| Row::new(&l, vec![Value::BigInt(id), flag]).unwrap();
    let right = |id, y| Row::new(&r, vec![Value::BigInt(id), Value::BigInt(1), y]).unwrap();
    let yes = left(1, Value::BigInt(1));
    let no = left(1, Value::BigInt(0));
    let null = left(1, Value::Null);
    let bad = left(9, Value::BigInt(i64::MAX));
    let fresh = left(7, Value::BigInt(2));
    let present = right(1, Value::Decimal(Decimal::new(d, 300).unwrap()));
    let missing = right(1, Value::Null);
    let pending = right(9, Value::Null);
    let output = |n, c, s: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(n),
                Value::BigInt(c),
                s.map_or(Value::Null, |v| {
                    Value::Numeric(ScaledNumeric::new(v.into(), 2).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let zero = output(0, 0, None);
    let two = output(2, 1, Some(300));
    let one = output(1, 0, None);
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(bag, BTreeMap::from([(zero.clone(), 1)]));
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(evaluate(&p, &empty, refs).unwrap(), bag);
    let ls = vec![
        (yes.clone(), 1),
        (no.clone(), 1),
        (null.clone(), 1),
        (bad.clone(), 1),
    ];
    let rs = vec![(present.clone(), 1), (missing.clone(), 1)];
    let delta = e.apply(Epoch(0), &ls, &rs).unwrap();
    assert_eq!(delta, &[(zero.clone(), -1), (two.clone(), 1)]);
    let Value::Numeric(v) = &delta[1].0.values()[2] else {
        panic!("SUM")
    };
    assert_eq!(
        (v.scale(), v.display_scale(), v.to_string()),
        (2, 2, "3.00".into())
    );
    add(&mut bag, delta);
    let src = Sources::from([(RelationId(1), ls.clone()), (RelationId(2), rs.clone())]);
    assert_eq!(bag, BTreeMap::from([(two.clone(), 1)]));
    assert_eq!(evaluate(&p, &src, refs).unwrap(), bag);
    let mut wrong_engine = JoinCountEngine::new(&wp, limits).unwrap();
    let wd = wrong_engine.apply(Epoch(0), &ls, &rs).unwrap();
    assert!(wd.is_empty());
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), -1)],
            &vec![(pending.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(pending.clone(), 1), (right(100, Value::Null), -1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(pending.clone(), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(pending.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(
            Epoch(1),
            &vec![(bad.clone(), -1)],
            &vec![(pending.clone(), 1), (present.clone(), -1)],
        )
        .unwrap();
    assert_eq!(delta, &[(two, -1), (one.clone(), 1)]);
    add(&mut bag, delta);
    let src = Sources::from([
        (
            RelationId(1),
            vec![(yes.clone(), 1), (no.clone(), 1), (null.clone(), 1)],
        ),
        (
            RelationId(2),
            vec![(missing.clone(), 1), (pending.clone(), 1)],
        ),
    ]);
    assert_eq!(bag, BTreeMap::from([(one.clone(), 1)]));
    assert_eq!(evaluate(&p, &src, refs).unwrap(), bag);
    let delta = e
        .apply(
            Epoch(2),
            &vec![(yes, -1), (no, -1), (null, -1)],
            &vec![(missing, -1), (pending, -1)],
        )
        .unwrap();
    assert_eq!(delta, &[(one, -1), (zero.clone(), 1)]);
    add(&mut bag, delta);
    assert_eq!(bag, BTreeMap::from([(zero, 1)]));
    assert_eq!(evaluate(&p, &empty, refs).unwrap(), bag);
    let pair=bind_join("SELECT COUNT(*), SUM(r.y) FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag+1>r.threshold",&rel).unwrap();
    assert!(
        matches!(pair.node(),Node::Project{input,..} if matches!(input.node(),Node::OrderedAggregates{..}))
    );
    let mut pair_engine = JoinCountEngine::new(&pair, limits).unwrap();
    let pair_expected = Row::new(
        pair.schema(),
        vec![
            Value::BigInt(2),
            Value::Numeric(ScaledNumeric::new(300.into(), 2).unwrap()),
        ],
    )
    .unwrap();
    assert!(
        pair_engine
            .apply(Epoch(0), &ls, &rs)
            .unwrap()
            .contains(&(pair_expected, 1))
    );
    let legacy = bind_join(
        "SELECT COUNT(*), SUM(r.y) FROM lefts l JOIN rights r ON l.id=r.id",
        &rel,
    )
    .unwrap();
    assert!(
        matches!(legacy.node(),Node::Project{input,..} if matches!(input.node(),Node::CountSumDecimal{..}))
    );
}
