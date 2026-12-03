use rock_algebra::{AggregateSlot, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, CountEngine, Error, Limits, OrderedAvgEngine};
use std::collections::BTreeMap;
fn add(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
    for (row, w) in changes.iter() {
        *bag.entry(row.to_owned()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
#[test]
fn ordered_slots_independent_support_scale_and_retry() {
    let d = DecimalType::new(8, 0).unwrap();
    let field = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    };
    let schema = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
        field(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |x: Option<i64>, a: Option<i128>, b: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(7),
                x.map_or(Value::Null, Value::BigInt),
                a.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
                b.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
            ],
        )
        .unwrap()
    };
    let (a, b, c, z) = (
        row(None, Some(1), None),
        row(None, Some(2), None),
        row(Some(5), None, Some(9)),
        row(Some(6), None, None),
    );
    let limits = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let five = (0..5)
        .map(|i| {
            if i == 4 {
                AggregateSlot::AvgDecimal {
                    field: FieldId(3),
                    id: FieldId(5 + i),
                    name: format!("a{i}"),
                }
            } else {
                AggregateSlot::Count {
                    field: FieldId(2),
                    id: FieldId(5 + i),
                    name: format!("n{i}"),
                }
            }
        })
        .collect();
    assert!(
        Plan::ordered_aggregates(Plan::source(RelationId(1), schema.clone()), vec![], five)
            .is_err()
    );
    for grouped in [false, true] {
        for variant in 0..5 {
            let avg = |field, id| AggregateSlot::AvgDecimal {
                field: FieldId(field),
                id: FieldId(id),
                name: format!("v{id}"),
            };
            let count = |id| AggregateSlot::Count {
                field: FieldId(2),
                id: FieldId(id),
                name: format!("n{id}"),
            };
            let slots = match variant {
                0 => vec![avg(3, 5), count(6), avg(4, 7)],
                1 => vec![avg(4, 5), count(6), avg(3, 7)],
                2 => vec![avg(3, 5), avg(3, 6), count(7)],
                3 => vec![count(5), avg(4, 6), count(7), avg(3, 8)],
                _ => vec![count(5), count(6), count(7), avg(3, 8)],
            };
            let plan = Plan::ordered_aggregates(
                Plan::source(RelationId(1), schema.clone()),
                if grouped { vec![FieldId(1)] } else { vec![] },
                slots,
            )
            .unwrap();
            assert!(matches!(
                CountEngine::new(&plan, limits),
                Err(Error::UnsupportedPlan)
            ));
            let mut e = OrderedAvgEngine::new(&plan, limits).unwrap();
            let mut bag = BTreeMap::new();
            add(&mut bag, e.output());
            if grouped {
                assert!(bag.is_empty())
            } else {
                assert_eq!(bag.len(), 1);
                let values = bag.first_key_value().unwrap().0.values();
                assert!(values.iter().any(|v| matches!(v, Value::Null)));
            }
            let check =
                |bag: &BTreeMap<AvgRow, i64>, snapshot: Vec<(Row, i64)>, expected_a: &str| {
                    assert_eq!(bag.len(), 1);
                    let (row, w) = bag.first_key_value().unwrap();
                    assert_eq!(*w, 1);
                    let fields = &row.values()[usize::from(grouped)..];
                    let expected = match variant {
                        0 => vec![
                            expected_a.to_string(),
                            "1".into(),
                            "9.0000000000000000".into(),
                        ],
                        1 => vec!["9.0000000000000000".into(), "1".into(), expected_a.into()],
                        2 => vec![expected_a.into(), expected_a.into(), "1".into()],
                        3 => vec![
                            "1".into(),
                            "9.0000000000000000".into(),
                            "1".into(),
                            expected_a.into(),
                        ],
                        _ => vec!["1".into(), "1".into(), "1".into(), expected_a.into()],
                    };
                    let strings = fields
                        .iter()
                        .map(|v| match v {
                            Value::BigInt(n) => n.to_string(),
                            Value::Numeric(n) => n.to_string(),
                            _ => panic!("unexpected null"),
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(strings, expected);
                    let reference = evaluate_avg_representations(
                        &plan,
                        &Sources::from([(RelationId(1), snapshot)]),
                        ReferenceLimits {
                            rows: 128,
                            bytes: 100_000_000,
                            work: 1_000_000_000,
                        },
                    )
                    .unwrap();
                    assert_eq!(reference.len(), 1);
                    let (rr, rw) = reference.first_key_value().unwrap();
                    assert_eq!(*rw, 1);
                    assert_eq!(format!("{:?}", rr.values()), format!("{:?}", row.values()));
                };
            let initial = vec![(a.clone(), 9999), (b.clone(), 1), (c.clone(), 1)];
            add(
                &mut bag,
                e.apply(Epoch(0), RelationId(1), &initial).unwrap(),
            );
            check(&bag, initial, "1.00010000000000000000");
            let before = bag.clone();
            assert!(matches!(
                e.apply(Epoch(1), RelationId(1), &vec![(z.clone(), -1)]),
                Err(Error::InvalidMultiplicity)
            ));
            assert_eq!(bag, before);
            assert_eq!(e.epoch(), Epoch(1));
            let k = 99_999_999i64;
            let delta = e
                .apply(
                    Epoch(1),
                    RelationId(1),
                    &vec![(a.clone(), 9999 * (k - 1)), (b.clone(), k - 1)],
                )
                .unwrap();
            let scales = delta
                .iter()
                .map(|(r, w)| {
                    let fields = &r.values()[usize::from(grouped)..];
                    let index = match variant {
                        1 => 2,
                        3 | 4 => 3,
                        _ => 0,
                    };
                    let Value::Numeric(v) = &fields[index] else {
                        panic!()
                    };
                    (w, v.scale())
                })
                .collect::<Vec<_>>();
            assert_eq!(scales, vec![(-1, 20), (1, 16)]);
            add(&mut bag, delta);
            check(
                &bag,
                vec![(a.clone(), 9999 * k), (b.clone(), k), (c.clone(), 1)],
                "1.0001000000000000",
            );
        }
    }
}
