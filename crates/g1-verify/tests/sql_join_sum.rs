use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

#[test]
fn bound_direct_join_decimal_sum_constructs() {
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(
            2,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
        ),
    ])
    .unwrap();
    let relations = [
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
    let p = bind_join(
        "SELECT l.g, SUM(r.amount) FROM l JOIN r ON l.k = r.k GROUP BY l.g",
        &relations,
    )
    .unwrap();
    JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
}

#[test]
fn joined_sum_sql_fences_unproved_shapes() {
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(
            2,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
        ),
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
    let cases = [
        "SELECT SUM(r.amount) FROM l JOIN r ON l.k + 1 = r.k",
        "SELECT SUM(r.amount) FROM l JOIN r ON l.k = r.k WHERE l.g > 0",
        "SELECT SUM(r.amount + 1) FROM l JOIN r ON l.k = r.k",
        "SELECT SUM(u.amount) FROM (SELECT k, amount FROM r UNION ALL SELECT k, amount FROM r) u JOIN l ON u.k = l.k",
        "SELECT SUM(y.amount) FROM r x JOIN r y ON x.k = y.k",
    ];
    for sql in cases {
        assert!(bind_join(sql, &rel).is_err(), "unexpectedly admitted {sql}");
    }
    assert!(bind_join("SELECT AVG(r.amount) FROM l JOIN r ON l.k = r.k", &rel).is_ok());
    assert!(bind_join("SELECT SUM(k) FROM l JOIN r ON l.k = r.k", &rel).is_err());
    let plan = bind_join("SELECT SUM(r.k) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 1_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    use rock_core::{Epoch, Row, Value, decimal::Decimal};
    let left = Row::new(&l, vec![Value::BigInt(3), Value::BigInt(1)]).unwrap();
    let decimal = DecimalType::new(18, 2).unwrap();
    let right = Row::new(
        &r,
        vec![
            Value::BigInt(3),
            Value::Decimal(Decimal::new(decimal, 100).unwrap()),
        ],
    )
    .unwrap();
    let delta = engine
        .apply(Epoch(0), &vec![(left, 2)], &vec![(right, 1)])
        .unwrap();
    assert_eq!(delta.len(), 2);
    assert!(
        delta
            .iter()
            .any(|(row, weight)| row.values() == [Value::Null] && *weight == -1)
    );
    assert!(delta.iter().any(|(row, weight)| matches!(&row.values()[0], Value::Numeric(n) if n.to_string() == "6" && n.scale() == 0) && *weight == 1));
}

#[test]
fn bound_positional_sources_preserve_wide_join_sum() {
    use rock_core::{Epoch, Row, Value, decimal::Decimal};
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: false,
    };
    let ty = DecimalType::new(38, 0).unwrap();
    let l = Schema::new(vec![f(1, "k", LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "id", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(ty)),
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
    let p = bind_join("SELECT SUM(r.amount) FROM l JOIN r ON l.k = r.k", &rel).unwrap();
    let mut e = JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 16,
            bytes: 10_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let d = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let right: Vec<_> = (0..10)
        .map(|id| {
            (
                Row::new(
                    &r,
                    vec![
                        Value::BigInt(1),
                        Value::BigInt(id),
                        Value::Decimal(Decimal::new(ty, d).unwrap()),
                    ],
                )
                .unwrap(),
                i64::MAX,
            )
        })
        .collect();
    let delta = e.apply(Epoch(0), &vec![(left, i64::MAX)], &right).unwrap();
    let [(_, -1), (row, 1)] = delta else {
        panic!("NULL must be replaced by SUM")
    };
    let [Value::Numeric(sum)] = row.values() else {
        panic!("NUMERIC sum")
    };
    assert_eq!(sum.scale(), 0);
    assert_eq!(
        sum.to_string(),
        "85070591730234615847396907784232501248149294082697653841526030922157674987510"
    );
}
