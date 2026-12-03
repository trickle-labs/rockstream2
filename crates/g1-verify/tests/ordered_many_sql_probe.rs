//! SQL aggregate slots beyond three; raw complete cuts and independent reference.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{CountEngine, Error, JoinCountEngine, Limits};
use rock_sql::{BindError, Relation, bind, bind_join};
use std::collections::BTreeMap;
fn f(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn add(bag: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn n(v: i128) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap())
}
#[test]
fn four_direct_slots_filter_alias_order_and_retry() {
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        f(1, "x", LogicalType::BigInt),
        f(2, "y", LogicalType::Decimal(ty)),
        f(3, "z", LogicalType::Decimal(ty)),
        f(4, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let row = |x, y, z, en| Row::new(&s, vec![x, y, z, en]).unwrap();
    let dec = |v| Value::Decimal(Decimal::new(ty, v).unwrap());
    let a = row(Value::Null, dec(250), dec(900), Value::Boolean(true));
    let b = row(
        Value::BigInt(7),
        dec(-50),
        Value::Null,
        Value::Boolean(true),
    );
    let hidden = row(Value::BigInt(8), dec(999), dec(777), Value::Null);
    let p=bind("SELECT SUM(z) AS zed, COUNT(*) AS all_rows, COUNT(x) AS c, SUM(y) AS total FROM t WHERE enabled","t",RelationId(1),s.clone()).unwrap();
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["zed", "all_rows", "c", "total"]
    );
    let out = |z: Option<i128>, all, c, y: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                z.map_or(Value::Null, n),
                Value::BigInt(all),
                Value::BigInt(c),
                y.map_or(Value::Null, n),
            ],
        )
        .unwrap()
    };
    let mut e = CountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    let empty = out(None, 0, 0, None);
    assert_eq!(bag, BTreeMap::from([(empty.clone(), 1)]));
    let empty_sources = Sources::from([(RelationId(1), vec![])]);
    assert_eq!(evaluate(&p, &empty_sources, refs()).unwrap(), bag);
    let batch = vec![(a.clone(), 2), (b.clone(), 1), (hidden.clone(), 1)];
    let delta = e.apply(Epoch(0), RelationId(1), &batch).unwrap();
    let [Value::Numeric(z), _, _, Value::Numeric(y)] = delta
        .iter()
        .find(|(_, weight)| *weight == 1)
        .unwrap()
        .0
        .values()
    else {
        panic!("expected SUM slots")
    };
    assert_eq!((z.scale(), y.scale()), (2, 2));
    add(&mut bag, delta);
    let first = out(Some(1800), 3, 1, Some(450));
    assert_eq!(bag, BTreeMap::from([(first.clone(), 1)]));
    assert_eq!(
        evaluate(&p, &Sources::from([(RelationId(1), batch.clone())]), refs()).unwrap(),
        bag
    );
    let wrong=bind("SELECT SUM(y) AS zed, COUNT(*) AS all_rows, COUNT(x) AS c, SUM(y) AS total FROM t WHERE enabled","t",RelationId(1),s.clone()).unwrap();
    let mut w = CountEngine::new(&wrong, limits()).unwrap();
    let wrong_delta = w.apply(Epoch(0), RelationId(1), &batch).unwrap();
    let wrong_row = Row::new(
        wrong.schema(),
        vec![n(450), Value::BigInt(3), Value::BigInt(1), n(450)],
    )
    .unwrap();
    assert!(wrong_delta.contains(&(wrong_row, 1)));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(hidden.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    assert_eq!(e.epoch(), Epoch(1));
    add(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
            .unwrap(),
    );
    let second = out(Some(900), 2, 1, Some(200));
    assert_eq!(bag, BTreeMap::from([(second, 1)]));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(
                RelationId(1),
                vec![(a.clone(), 1), (b.clone(), 1), (hidden.clone(), 1)]
            )]),
            refs()
        )
        .unwrap(),
        bag
    );
    add(
        &mut bag,
        e.apply(
            Epoch(2),
            RelationId(1),
            &vec![(a, -1), (b, -1), (hidden, -1)],
        )
        .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(empty, 1)]));
    assert_eq!(evaluate(&p, &empty_sources, refs()).unwrap(), bag);
    // This exact expression was rejected before the extension.
    let old = bind(
        "SELECT COUNT(*), COUNT(x), SUM(y), SUM(y) FROM t",
        "t",
        RelationId(1),
        s,
    )
    .unwrap();
    let expected = Row::new(
        old.schema(),
        vec![Value::BigInt(4), Value::BigInt(2), n(1449), n(1449)],
    )
    .unwrap();
    let mut old_engine = CountEngine::new(&old, limits()).unwrap();
    assert!(
        old_engine
            .apply(Epoch(0), RelationId(1), &batch)
            .unwrap()
            .contains(&(expected.clone(), 1))
    );
    assert_eq!(
        evaluate(&old, &Sources::from([(RelationId(1), batch)]), refs()).unwrap(),
        BTreeMap::from([(expected, 1)])
    );
}
#[test]
fn four_join_slots_reference_and_legacy_fences() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "y", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p=bind_join("SELECT COUNT(*) AS a, COUNT(a.x) AS b, SUM(b.y) AS c, SUM(b.y) AS d FROM l a JOIN r b ON a.k=b.k",&rel).unwrap();
    let a = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let b = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(7)]).unwrap();
    let y = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(ty, 250).unwrap()),
        ],
    )
    .unwrap();
    let out = |all, c, sum: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(all),
                Value::BigInt(c),
                sum.map_or(Value::Null, n),
                sum.map_or(Value::Null, n),
            ],
        )
        .unwrap()
    };
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert_eq!(bag, BTreeMap::from([(out(0, 0, None), 1)]));
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(evaluate(&p, &empty, refs()).unwrap(), bag);
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 2), (b.clone(), 1)],
            &vec![(y.clone(), 2)],
        )
        .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(out(6, 2, Some(1500)), 1)]));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 2), (b.clone(), 1)]),
                (RelationId(2), vec![(y.clone(), 2)])
            ]),
            refs()
        )
        .unwrap(),
        bag
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), -3)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), before);
    add(
        &mut bag,
        e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(y.clone(), -1)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(out(2, 1, Some(500)), 1)]));
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(a.clone(), 1), (b.clone(), 1)]),
                (RelationId(2), vec![(y.clone(), 1)])
            ]),
            refs()
        )
        .unwrap(),
        bag
    );
    add(
        &mut bag,
        e.apply(Epoch(2), &vec![(a, -1), (b, -1)], &vec![(y, -1)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(out(0, 0, None), 1)]));
    assert_eq!(evaluate(&p, &empty, refs()).unwrap(), bag);
}
#[test]
fn sql_token_bound_precedes_typed_slot_ceiling() {
    let s = Schema::new(vec![f(1, "x", LogicalType::BigInt)]).unwrap();
    let sql = format!("SELECT {} FROM t", vec!["COUNT(*)"; 4097].join(","));
    assert!(sql.len() < 65_536);
    assert_eq!(
        bind(&sql, "t", RelationId(1), s),
        Err(BindError::ResourceLimit)
    );
}

#[test]
fn four_slot_sql_output_limit_keeps_seed_and_retries() {
    let ty = DecimalType::new(8, 2).unwrap();
    let s = Schema::new(vec![
        f(1, "x", LogicalType::BigInt),
        f(2, "y", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let row = |x| {
        Row::new(
            &s,
            vec![
                Value::BigInt(x),
                Value::Decimal(Decimal::new(ty, 250).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = row(1);
    let b = row(2);
    let p = bind(
        "SELECT COUNT(*), COUNT(x), SUM(y), SUM(y) FROM t GROUP BY x",
        "t",
        RelationId(1),
        s,
    )
    .unwrap();
    let out = Row::new(
        p.schema(),
        vec![Value::BigInt(1), Value::BigInt(1), n(250), n(250)],
    )
    .unwrap();
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = CountEngine::new(&p, lim).unwrap();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .unwrap(),
        &[(out.clone(), 1)]
    );
    // Each group produces the same projection; moving it is a zero visible delta,
    // so use a multiplicity change that produces two distinct projected rows.
    assert_eq!(
        e.apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 2)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.output(), &[(out.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(b, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let mut clean = CountEngine::new(&p, lim).unwrap();
    clean
        .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
        .unwrap();
    let expected = clean
        .apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)])
        .unwrap()
        .to_vec();
    assert_eq!(expected, vec![(out, -1)]);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]).unwrap(),
        expected
    );
}
