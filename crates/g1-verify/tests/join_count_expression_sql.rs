//! Original SQL binding through join, ordered filter and grouped COUNT(expr).
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: &str = "SELECT c.region, COUNT(o.score + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled GROUP BY c.region";
fn schemas() -> (Schema, Schema) {
    let field = |id, name: &str, data_type, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    };
    (
        Schema::new(vec![
            field(1, "customer_id", LogicalType::BigInt, false),
            field(2, "region", LogicalType::BinaryUtf8V1, false),
        ])
        .unwrap(),
        Schema::new(vec![
            field(1, "customer_id", LogicalType::BigInt, false),
            field(2, "enabled", LogicalType::Boolean, false),
            field(3, "score", LogicalType::BigInt, true),
        ])
        .unwrap(),
    )
}
fn customer(schema: &Schema, region: &str) -> Row {
    Row::new(schema, vec![Value::BigInt(7), Value::Text(region.into())]).unwrap()
}
fn order(schema: &Schema, enabled: bool, score: Option<i64>) -> Row {
    Row::new(
        schema,
        vec![
            Value::BigInt(7),
            Value::Boolean(enabled),
            score.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn apply_delta(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        *bag.entry(row.clone()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
#[test]
fn original_sql_filtered_count_expression_runs_complete_epochs_and_retries() {
    let (c, o) = schemas();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &c,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &o,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    let output = |region: &str, n| {
        Row::new(
            plan.schema(),
            vec![Value::Text(region.into()), Value::BigInt(n)],
        )
        .unwrap()
    };
    let north = customer(&c, "North");
    let south = customer(&c, "South");
    let east = customer(&c, "East");
    let null = order(&o, true, None);
    let four = order(&o, true, Some(4));
    let disabled = order(&o, false, Some(i64::MAX));
    let overflow = order(&o, true, Some(i64::MAX));
    let six = order(&o, true, Some(6));
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    assert!(engine.output().is_empty());
    let mut bag = BTreeMap::new();
    apply_delta(
        &mut bag,
        engine
            .apply(
                Epoch(0),
                &vec![(north.clone(), 1)],
                &vec![(null.clone(), 2), (disabled.clone(), 1)],
            )
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(output("North", 0), 1)]));
    apply_delta(
        &mut bag,
        engine
            .apply(
                Epoch(1),
                &vec![(north, -1), (south.clone(), 1)],
                &vec![(null, -2), (four.clone(), 2)],
            )
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(output("South", 2), 1)]));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(south.clone(), 1)]),
                (
                    RelationId(2),
                    vec![(four.clone(), 2), (disabled.clone(), 1)]
                )
            ]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        bag
    );
    let before = engine.output().to_vec();
    assert_eq!(
        engine.apply(
            Epoch(2),
            &vec![(south.clone(), -1), (east.clone(), 1)],
            &vec![(disabled.clone(), -1), (overflow, 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(2));
    assert_eq!(engine.output(), before);
    apply_delta(
        &mut bag,
        engine
            .apply(
                Epoch(2),
                &vec![(south, -1), (east.clone(), 1)],
                &vec![(disabled, -1), (six.clone(), 1)],
            )
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(output("East", 3), 1)]));
    assert_eq!(
        evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(east.clone(), 1)]),
                (RelationId(2), vec![(four.clone(), 2), (six.clone(), 1)])
            ]),
            ReferenceLimits {
                work: 10_000_000,
                rows: 1_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        bag
    );
    apply_delta(
        &mut bag,
        engine
            .apply(Epoch(3), &vec![(east, -1)], &vec![(four, -2), (six, -1)])
            .unwrap(),
    );
    assert!(bag.is_empty());
}

#[test]
fn ungrouped_zero_and_invalid_excluded_retraction_retry() {
    let (c, o) = schemas();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &c,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &o,
        },
    ];
    let sql = "SELECT COUNT(o.score + 1) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.enabled";
    let plan = bind_join(sql, &relations).unwrap();
    let zero = Row::new(plan.schema(), vec![Value::BigInt(0)]).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    assert_eq!(engine.output(), &[(zero, 1)]);
    let l = customer(&c, "North");
    let excluded = order(&o, false, Some(i64::MAX));
    assert!(
        engine
            .apply(Epoch(0), &vec![(l, 1)], &vec![(excluded.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        engine.apply(Epoch(1), &vec![], &vec![(excluded.clone(), -2)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert!(
        engine
            .apply(Epoch(1), &vec![], &vec![(excluded, -1)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn late_output_limit_rejection_retries_like_clean_replay() {
    let (c, o) = schemas();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &c,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &o,
        },
    ];
    let plan = bind_join(SQL, &relations).unwrap();
    let mut bounds = limits();
    bounds.output_rows = 1;
    let north = customer(&c, "North");
    let south = customer(&c, "South");
    let yes = order(&o, true, Some(1));
    let no = order(&o, false, Some(2));
    let first_left = vec![(north.clone(), 1)];
    let first_right = vec![(yes, 1), (no.clone(), 1)];
    let mut engine = JoinCountEngine::new(&plan, bounds).unwrap();
    let first = engine
        .apply(Epoch(0), &first_left, &first_right)
        .unwrap()
        .to_vec();
    assert_eq!(
        engine.apply(Epoch(1), &vec![(north, -1), (south, 1)], &vec![]),
        Err(Error::OutputLimit)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), first);
    let retry = engine
        .apply(Epoch(1), &vec![], &vec![(no.clone(), -1)])
        .unwrap()
        .to_vec();
    let mut clean = JoinCountEngine::new(&plan, bounds).unwrap();
    assert_eq!(
        clean.apply(Epoch(0), &first_left, &first_right).unwrap(),
        first
    );
    assert_eq!(
        clean.apply(Epoch(1), &vec![], &vec![(no, -1)]).unwrap(),
        retry
    );
    assert_eq!(clean.epoch(), engine.epoch());
}

#[test]
fn nullable_filter_masks_wide_rows_and_preserves_zero_count_group() {
    let (c, base_o) = schemas();
    let mut fields = base_o.fields().to_vec();
    fields[1].nullable = true;
    let o = Schema::new(fields).unwrap();
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(1),
            schema: &c,
        },
        Relation {
            name: "orders",
            id: RelationId(2),
            schema: &o,
        },
    ];
    let p = bind_join(SQL, &relations).unwrap();
    let north = customer(&c, "North");
    let excluded = Row::new(
        &o,
        vec![Value::BigInt(7), Value::Null, Value::BigInt(i64::MAX)],
    )
    .unwrap();
    let included_null = order(&o, true, None);
    let zero = Row::new(
        p.schema(),
        vec![Value::Text("North".into()), Value::BigInt(0)],
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(
        e.apply(
            Epoch(0),
            &vec![(north, i64::MAX)],
            &vec![(excluded.clone(), 3)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(included_null, 2)])
            .unwrap(),
        &[(zero.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(excluded.clone(), -4)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), &[(zero, 1)]);
    assert!(
        e.apply(Epoch(2), &vec![], &vec![(excluded, -3)])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn sql_filtered_self_join_expression_distinct_keys_retries() {
    let input = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "left_key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "right_key".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "enabled".into(),
            data_type: LogicalType::Boolean,
            nullable: false,
        },
        Field {
            id: FieldId(4),
            name: "score".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap();
    let relations = [Relation {
        name: "items",
        id: RelationId(9),
        schema: &input,
    }];
    let plan = bind_join("SELECT a.left_key, COUNT(b.score + 1) AS n FROM items a JOIN items b ON a.left_key = b.right_key WHERE b.enabled GROUP BY a.left_key", &relations).unwrap();
    let row = |a, b, enabled, score| {
        Row::new(
            &input,
            vec![
                Value::BigInt(a),
                Value::BigInt(b),
                Value::Boolean(enabled),
                Value::BigInt(score),
            ],
        )
        .unwrap()
    };
    let (a, disabled, bad, six) = (
        row(1, 2, true, 4),
        row(2, 1, false, i64::MAX),
        row(2, 1, true, i64::MAX),
        row(2, 1, true, 6),
    );
    let group = |key| Row::new(plan.schema(), vec![Value::BigInt(key), Value::BigInt(1)]).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits()).unwrap();
    let mut bag = BTreeMap::new();
    apply_delta(&mut bag, engine.output());
    assert!(bag.is_empty());
    apply_delta(
        &mut bag,
        engine
            .apply_self(Epoch(0), &vec![(a.clone(), 1), (disabled.clone(), 1)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(group(2), 1)]));
    let old_output = engine.output().to_vec();
    assert_eq!(
        engine.apply_self(Epoch(1), &vec![(disabled.clone(), -1), (bad, 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), old_output);
    apply_delta(
        &mut bag,
        engine
            .apply_self(Epoch(1), &vec![(disabled, -1), (six.clone(), 1)])
            .unwrap(),
    );
    assert_eq!(bag, BTreeMap::from([(group(1), 1), (group(2), 1)]));
    apply_delta(
        &mut bag,
        engine
            .apply_self(Epoch(2), &vec![(a, -1), (six, -1)])
            .unwrap(),
    );
    assert!(bag.is_empty());
}
