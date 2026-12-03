//! Joined SQL discriminator; aliased joined reference remains explicitly fenced.
use rock_algebra::{EvaluationError, Node, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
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
#[test]
fn original_join_three_aggregate_raw_cuts_and_retry() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "y", LogicalType::Decimal(ty)),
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
    let sql = "SELECT COUNT(*) AS n, COUNT(a.x) AS c, SUM(b.y) AS s FROM l a JOIN r b ON a.k=b.k";
    let p = bind_join(sql, &rel).unwrap();
    assert!(
        matches!(p.node(),Node::Project {input,..} if matches!(input.node(),Node::OrderedAggregates {..}))
    );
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
    let out = |n, c, s: Option<i128>| {
        Row::new(
            p.schema(),
            vec![
                Value::BigInt(n),
                Value::BigInt(c),
                s.map_or(Value::Null, |v| {
                    Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), 2).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(out(0, 0, None), 1)]);
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 2), (b.clone(), 1)],
            &vec![(y.clone(), 2)]
        )
        .unwrap(),
        &[(out(0, 0, None), -1), (out(6, 2, Some(1500)), 1)]
    );
    let wrong = bind_join(
        "SELECT COUNT(*) AS n, COUNT(a.k) AS c, SUM(b.y) AS s FROM l a JOIN r b ON a.k=b.k",
        &rel,
    )
    .unwrap();
    let mut control = JoinCountEngine::new(&wrong, limits()).unwrap();
    let wrong_row = Row::new(
        wrong.schema(),
        vec![
            Value::BigInt(6),
            Value::BigInt(6),
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(1500), 2).unwrap()),
        ],
    )
    .unwrap();
    assert!(
        control
            .apply(
                Epoch(0),
                &vec![(a.clone(), 2), (b.clone(), 1)],
                &vec![(y.clone(), 2)]
            )
            .unwrap()
            .contains(&(wrong_row, 1))
    );
    let prior = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), -3)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.output(), prior);
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![]).unwrap(),
        &[(out(6, 2, Some(1500)), -1), (out(4, 2, Some(1000)), 1)]
    );
    let [_, _, Value::Numeric(v)] = e.output().iter().find(|(_, w)| *w == 1).unwrap().0.values()
    else {
        panic!("sum")
    };
    assert_eq!(v.scale(), 2);
    assert_eq!(
        e.apply(Epoch(2), &vec![(a, -1), (b, -1)], &vec![(y, -2)])
            .unwrap(),
        &[(out(4, 2, Some(1000)), -1), (out(0, 0, None), 1)]
    );
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    assert_eq!(
        evaluate(
            &p,
            &Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]),
            refs
        ),
        Err(EvaluationError::UnsupportedPlan)
    );
}
#[test]
fn paired_w1_binding_stays_on_legacy_path_and_fences_remain() {
    let ty = DecimalType::new(18, 2).unwrap();
    let l = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "order_id", LogicalType::BigInt),
        field(2, "customer_id", LogicalType::BigInt),
        field(3, "amount", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(include_str!("../../../fixtures/w1g/query.sql"), &rel).unwrap();
    assert!(
        matches!(p.node(),Node::Project{input,..} if matches!(input.node(),Node::CountSumDecimal{..}))
    );
    for sql in [
        "SELECT COUNT(*), COUNT(c.customer_id), SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE c.customer_id>0",
        "SELECT COUNT(*), COUNT(c.customer_id), SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id+1=o.customer_id",
        "SELECT COUNT(DISTINCT c.customer_id), COUNT(*), SUM(o.amount) FROM customers c JOIN orders o ON c.customer_id=o.customer_id",
        "SELECT COUNT(*), COUNT(a.order_id), SUM(b.amount) FROM orders a JOIN orders b ON a.customer_id=b.customer_id",
    ] {
        assert!(bind_join(sql, &rel).is_err(), "{sql}");
    }
}

#[test]
fn joined_two_slot_variants_and_group_collisions() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "y", LogicalType::Decimal(ty)),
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
    let numeric = || Value::Numeric(ScaledNumeric::new(NumericInteger::from(500), 2).unwrap());
    for (sql, values) in [
        (
            "SELECT COUNT(a.x), SUM(b.y) FROM l a JOIN r b ON a.k=b.k",
            vec![Value::BigInt(1), numeric()],
        ),
        (
            "SELECT SUM(b.y), SUM(b.y) FROM l a JOIN r b ON a.k=b.k",
            vec![numeric(), numeric()],
        ),
        (
            "SELECT COUNT(a.x), COUNT(a.x) FROM l a JOIN r b ON a.k=b.k",
            vec![Value::BigInt(1), Value::BigInt(1)],
        ),
    ] {
        let p = bind_join(sql, &rel).unwrap();
        assert!(
            matches!(p.node(),Node::Project{input,..} if matches!(input.node(),Node::OrderedAggregates{..})),
            "{sql}"
        );
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let expected = Row::new(p.schema(), values).unwrap();
        let delta = e
            .apply(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 1)],
                &vec![(y.clone(), 1)],
            )
            .unwrap();
        assert!(delta.contains(&(expected, 1)), "{sql}");
    }
    let p = bind_join(
        "SELECT COUNT(*) AS a, COUNT(a.k) AS b FROM l a JOIN r b ON a.k=b.k GROUP BY a.x",
        &rel,
    )
    .unwrap();
    let expected = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1), (b.clone(), 1)],
            &vec![(y.clone(), 1)]
        )
        .unwrap(),
        &[(expected.clone(), 2)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(a, -1)], &vec![]).unwrap(),
        &[(expected.clone(), -1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(b, -1)], &vec![(y, -1)]).unwrap(),
        &[(expected, -1)]
    );
}
