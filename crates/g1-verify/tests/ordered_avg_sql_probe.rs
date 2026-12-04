use rock_algebra::{
    EvaluationError, ReferenceLimits, Sources, evaluate, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, CountEngine, Error, Limits, OrderedAvgEngine};
use rock_sql::{Relation, bind, bind_join};
use std::collections::BTreeMap;
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn ordered_avg_sql_weighted_group_projection_and_retry() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, "g", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
        f(3, "y", LogicalType::Decimal(d)),
        f(4, "z", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let sql = "SELECT COUNT(x) AS n, AVG(y) AS a, SUM(z) AS s FROM t GROUP BY g";
    let p = bind(sql, "t", RelationId(1), schema.clone()).unwrap();
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["n", "a", "s"]
    );
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.data_type)
            .collect::<Vec<_>>(),
        [
            LogicalType::BigInt,
            LogicalType::Numeric,
            LogicalType::Numeric
        ]
    );
    let lim = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert!(matches!(
        CountEngine::new(&p, lim),
        Err(Error::UnsupportedPlan)
    ));
    let row = |g, y| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(g),
                Value::Null,
                Value::Decimal(Decimal::new(d, y).unwrap()),
                Value::Null,
            ],
        )
        .unwrap()
    };
    let (a, b, c, e, invalid) = (row(1, 1), row(1, 2), row(2, 1), row(2, 2), row(3, 1));
    let k = 99_999_999i64;
    let mut engine = OrderedAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, engine.output());
    assert!(bag.is_empty());
    let src = |rows| Sources::from([(RelationId(1), rows)]);
    assert_eq!(
        evaluate(&p, &src(vec![]), refs),
        Err(EvaluationError::UnsupportedPlan)
    );
    assert!(
        evaluate_avg_representations(&p, &src(vec![]), refs)
            .unwrap()
            .is_empty()
    );
    let batch = vec![
        (a.clone(), 9999),
        (b.clone(), 1),
        (c.clone(), 9999 * k),
        (e.clone(), k),
    ];
    add(
        &mut bag,
        engine.apply(Epoch(0), RelationId(1), &batch).unwrap(),
    );
    let inspect = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::BigInt(0), Value::Numeric(n), Value::Null] = r.values() else {
                    panic!("row")
                };
                (n.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        inspect(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
    let reference = evaluate_avg_representations(&p, &src(batch.clone()), refs).unwrap();
    let r = reference
        .iter()
        .map(|(r, w)| {
            let [Value::BigInt(0), Value::Numeric(n), Value::Null] = r.values() else {
                panic!("ref")
            };
            (n.to_string(), *w)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(r, inspect(&bag));
    assert!(matches!(
        engine.apply(Epoch(1), RelationId(1), &vec![(invalid, -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(engine.epoch(), Epoch(1));
    let delta = engine
        .apply(
            Epoch(1),
            RelationId(1),
            &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)],
        )
        .unwrap();
    assert_eq!(
        delta
            .iter()
            .map(|(r, w)| {
                let Value::Numeric(n) = &r.values()[1] else {
                    panic!()
                };
                (w, n.scale())
            })
            .collect::<Vec<_>>(),
        vec![(1, 16), (-1, 20)]
    );
    add(&mut bag, delta);
    assert_eq!(
        inspect(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2)])
    );
    let reference = evaluate_avg_representations(
        &p,
        &src(vec![(a, 9999 * k), (b, k), (c, 9999 * k), (e, k)]),
        refs,
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    assert_eq!(*reference.first_key_value().unwrap().1, 2);
    let wrong = bind(
        "SELECT COUNT(x) AS n, AVG(z) AS a, SUM(z) AS s FROM t GROUP BY g",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let mut w = OrderedAvgEngine::new(&wrong, lim).unwrap();
    let out = w.apply(Epoch(0), RelationId(1), &batch).unwrap();
    assert!(
        out.iter()
            .all(|(r, _)| matches!(r.values(), [Value::BigInt(0), Value::Null, Value::Null]))
    );
    // The former syntax-fence query now reaches the representation-aware engine.
    let former = bind(
        "SELECT AVG(y), COUNT(*) FROM t",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let mut former_engine = OrderedAvgEngine::new(&former, lim).unwrap();
    let former_delta = former_engine
        .apply(
            Epoch(0),
            RelationId(1),
            &vec![(batch[0].0.clone(), 1), (batch[1].0.clone(), 1)],
        )
        .unwrap();
    assert!(former_delta.iter().any(|(r,w)| w == 1 && matches!(r.values(), [Value::Numeric(v),Value::BigInt(2)] if v.to_string() == "1.5000000000000000")));
    let global = bind(
        "SELECT COUNT(x), AVG(y), SUM(z) FROM t",
        "t",
        RelationId(1),
        schema.clone(),
    )
    .unwrap();
    let ge = OrderedAvgEngine::new(&global, lim).unwrap();
    assert!(matches!(
        ge.output().iter().next().unwrap().0.values(),
        [Value::BigInt(0), Value::Null, Value::Null]
    ));
    assert_eq!(
        evaluate_avg_representations(&global, &src(vec![]), refs)
            .unwrap()
            .len(),
        1
    );
    let rel = [Relation {
        name: "t",
        id: RelationId(1),
        schema: &schema,
    }];
    assert!(
        bind(
            "SELECT COUNT(x), AVG(x) FROM t",
            "t",
            RelationId(1),
            schema.clone()
        )
        .is_ok()
    );
    for q in [
        "SELECT COUNT(x), AVG(y+1) FROM t",
        "SELECT COUNT(x), AVG(DISTINCT y) FROM t",
        "SELECT COUNT(x), AVG(y) FILTER (WHERE g>0) FROM t",
    ] {
        assert!(bind(q, "t", RelationId(1), schema.clone()).is_err(), "{q}");
    }
    assert!(
        bind_join(
            "SELECT COUNT(a.x), AVG(a.y) FROM t a JOIN t b ON a.g=b.g",
            &rel
        )
        .is_err()
    );
}
