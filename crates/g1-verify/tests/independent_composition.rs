//! Original W1-G SQL binding and deliberately unsupported adjacent shapes.
use rock_algebra::Node;
use rock_core::{Field, FieldId, LogicalType, RelationId, Schema, decimal::DecimalType};
use rock_sql::{BindError, Relation, bind_join};
fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    }
}
fn schemas(overlap: bool) -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(50, "customer_id", LogicalType::BigInt),
            field(12, "region", LogicalType::BinaryUtf8V1),
        ])
        .unwrap(),
        Schema::new(vec![
            field(
                if overlap { 50 } else { 80 },
                "order_id",
                LogicalType::BigInt,
            ),
            field(90, "customer_id", LogicalType::BigInt),
            field(
                100,
                "amount",
                LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
            ),
        ])
        .unwrap(),
    )
}
#[test]
fn independent_paired_sql_simultaneous_null_move_and_late_retry() {
    use rock_core::{
        Epoch, NumericInteger, Row, Value, decimal::Decimal, scaled_numeric::ScaledNumeric,
    };
    use rock_engine::{Error, JoinCountEngine, Limits};
    use std::collections::BTreeMap;
    let (c, o) = schemas(false);
    let relations = [
        Relation {
            name: "customers",
            id: RelationId(7),
            schema: &c,
        },
        Relation {
            name: "orders",
            id: RelationId(8),
            schema: &o,
        },
    ];
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 1_000_000,
        work: 100_000_000,
    };
    let plan = bind_join("SELECT SUM(o.amount) AS gross, c.region AS r, COUNT(*) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.region", &relations).unwrap();
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    let customer = |s: &str| Row::new(&c, vec![Value::BigInt(1), Value::Text(s.into())]).unwrap();
    let order = |id, cents: Option<i128>| {
        Row::new(
            &o,
            vec![
                Value::BigInt(id),
                Value::BigInt(1),
                cents
                    .map(|v| {
                        Value::Decimal(Decimal::new(DecimalType::new(18, 2).unwrap(), v).unwrap())
                    })
                    .unwrap_or(Value::Null),
            ],
        )
        .unwrap()
    };
    let expected = |region: &str, cents| {
        Row::new(
            plan.schema(),
            vec![
                Value::Numeric(ScaledNumeric::new(NumericInteger::from(cents), 2).unwrap()),
                Value::Text(region.into()),
                Value::BigInt(2),
            ],
        )
        .unwrap()
    };
    let (a, b, null, two, five) = (
        customer("A"),
        customer("B"),
        order(1, None),
        order(2, Some(250)),
        order(3, Some(500)),
    );
    let reference = |left: Vec<(Row, i64)>, right: Vec<(Row, i64)>| {
        rock_algebra::evaluate(
            &plan,
            &rock_algebra::Sources::from([(RelationId(7), left), (RelationId(8), right)]),
            rock_algebra::ReferenceLimits {
                work: 10_000_000,
                rows: 100,
                bytes: 1_000_000,
            },
        )
        .unwrap()
    };
    assert_eq!(reference(vec![], vec![]), BTreeMap::new());
    assert_eq!(
        reference(
            vec![(a.clone(), 1)],
            vec![(null.clone(), 1), (two.clone(), 1)]
        ),
        BTreeMap::from([(expected("A", 250), 1)])
    );
    assert_eq!(
        reference(
            vec![(b.clone(), 1)],
            vec![(two.clone(), 1), (five.clone(), 1)]
        ),
        BTreeMap::from([(expected("B", 750), 1)])
    );
    assert_eq!(reference(vec![], vec![]), BTreeMap::new());
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut collect = |delta: &[(Row, i64)]| {
        for (row, weight) in delta {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, v| *v != 0);
        bag.clone()
    };
    assert_eq!(collect(engine.output()), BTreeMap::new());
    assert_eq!(
        collect(
            engine
                .apply(
                    Epoch(0),
                    &vec![(a.clone(), 1)],
                    &vec![(null.clone(), 1), (two.clone(), 1)]
                )
                .unwrap()
        ),
        BTreeMap::from([(expected("A", 250), 1)])
    );
    assert_eq!(
        collect(
            engine
                .apply(
                    Epoch(1),
                    &vec![(a, -1), (b.clone(), 1)],
                    &vec![(null, -1), (five.clone(), 1)]
                )
                .unwrap()
        ),
        BTreeMap::from([(expected("B", 750), 1)])
    );
    assert_eq!(
        collect(
            engine
                .apply(Epoch(2), &vec![(b, -1)], &vec![(two, -1), (five, -1)])
                .unwrap()
        ),
        BTreeMap::new()
    );

    let p = bind_join("SELECT SUM(o.amount) AS gross, COUNT(*) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id", &relations).unwrap();
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    let zero = Row::new(p.schema(), vec![Value::Null, Value::BigInt(0)]).unwrap();
    let max = Row::new(
        p.schema(),
        vec![
            Value::Numeric(ScaledNumeric::new(NumericInteger::from(0), 2).unwrap()),
            Value::BigInt(i64::MAX),
        ],
    )
    .unwrap();
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let (a, b, r) = (customer("A"), customer("B"), order(8, Some(0)));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(r, i64::MAX)])
            .unwrap(),
        &[(zero, -1), (max.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(b.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output(),
        &[
            (
                Row::new(p.schema(), vec![Value::Null, Value::BigInt(0)]).unwrap(),
                -1
            ),
            (max, 1)
        ]
    );
    assert!(
        e.apply(Epoch(1), &vec![(a, -1), (b, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(e.epoch(), Epoch(2));
}
