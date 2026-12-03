//! W1-G complete cuts through the paired join aggregate.
use rock_algebra::{AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: false,
    }
}
#[test]
fn aliased_slots_and_projection_match_w1_raw_cuts() {
    let ty = DecimalType::new(18, 2).unwrap();
    let customer = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let order = Schema::new(vec![
        field(3, "order_id", LogicalType::BigInt),
        field(4, "customer_id", LogicalType::BigInt),
        field(5, "amount", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let alias = |id, schema: Schema, ids: &[u64]| {
        let expressions = schema
            .fields()
            .iter()
            .zip(ids)
            .map(|(f, id)| Projection {
                id: FieldId(*id),
                name: format!("alias{id}"),
                expr: Expr::Column(f.id),
            })
            .collect();
        Plan::project(Plan::source(RelationId(id), schema), expressions).unwrap()
    };
    let join = Plan::inner_join(
        alias(1, customer.clone(), &[11, 12]),
        alias(2, order.clone(), &[13, 14, 15]),
        vec![(FieldId(11), FieldId(14))],
    )
    .unwrap();
    let aggregate = Plan::ordered_aggregates(
        join,
        vec![FieldId(12)],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(16),
                name: "count".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(15),
                id: FieldId(17),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let plan = Plan::project(
        aggregate,
        vec![
            Projection {
                id: FieldId(18),
                name: "region".into(),
                expr: Expr::Column(FieldId(12)),
            },
            Projection {
                id: FieldId(19),
                name: "count".into(),
                expr: Expr::Column(FieldId(16)),
            },
            Projection {
                id: FieldId(20),
                name: "sum".into(),
                expr: Expr::Column(FieldId(17)),
            },
        ],
    )
    .unwrap();
    let wrong_join = Plan::inner_join(
        alias(1, customer.clone(), &[11, 12]),
        alias(2, order.clone(), &[13, 14, 15]),
        vec![(FieldId(11), FieldId(13))],
    )
    .unwrap();
    let wrong = Plan::ordered_aggregates(
        wrong_join,
        vec![FieldId(12)],
        vec![
            AggregateSlot::CountStar {
                id: FieldId(16),
                name: "count".into(),
            },
            AggregateSlot::SumDecimal {
                field: FieldId(15),
                id: FieldId(17),
                name: "sum".into(),
            },
        ],
    )
    .unwrap();
    let mut saw_wrong_key = false;
    let mut left_snapshot = BTreeMap::<Row, i64>::new();
    let mut right_snapshot = BTreeMap::<Row, i64>::new();
    let limits = Limits {
        input_rows: 128,
        state_rows: 1024,
        output_rows: 128,
        bytes: 100_000_000,
        work: 500_000_000,
    };
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    assert!(engine.output().is_empty());
    let mut output = BTreeMap::<Row, i64>::new();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    let reference_limits = ReferenceLimits {
        rows: 100_000,
        bytes: 100_000_000,
        work: 500_000_000,
    };
    assert_eq!(evaluate(&plan, &empty, reference_limits).unwrap(), output);
    let mut expected: [BTreeMap<String, (i64, i128)>; 5] = std::array::from_fn(|_| BTreeMap::new());
    for line in include_str!("../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let p: Vec<_> = line.split(',').collect();
        let cut: usize = p[0].parse().unwrap();
        expected[cut].insert(p[1].into(), (p[2].parse().unwrap(), p[3].parse().unwrap()));
    }
    let donor: Vec<_> = include_str!("../../../fixtures/w1g/donor-count-sum-cuts.txt")
        .lines()
        .collect();
    assert_eq!(donor[0], "cut 0: {}");
    for epoch in 0..4 {
        let mut lc = vec![];
        let mut rc = vec![];
        for line in include_str!("../../../fixtures/w1g/transactions.csv")
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let p: Vec<_> = line.split(',').collect();
            if p[0].parse::<usize>().unwrap() != epoch {
                continue;
            }
            let w: i64 = p[2].parse().unwrap();
            let id: i64 = p[3].parse().unwrap();
            match p[1] {
                "customer" => lc.push((
                    Row::new(&customer, vec![Value::BigInt(id), Value::Text(p[4].into())]).unwrap(),
                    w,
                )),
                "order" => rc.push((
                    Row::new(
                        &order,
                        vec![
                            Value::BigInt(id),
                            Value::BigInt(p[4].parse().unwrap()),
                            Value::Decimal(Decimal::new(ty, p[5].parse().unwrap()).unwrap()),
                        ],
                    )
                    .unwrap(),
                    w,
                )),
                _ => panic!(),
            }
        }
        for (r, w) in engine.apply(Epoch(epoch as u64), &lc, &rc).unwrap() {
            *output.entry(r.clone()).or_default() += w;
        }
        output.retain(|_, w| *w != 0);
        for (batch, snapshot) in [(&lc, &mut left_snapshot), (&rc, &mut right_snapshot)] {
            for (row, weight) in batch {
                *snapshot.entry(row.clone()).or_default() += weight;
            }
            snapshot.retain(|_, weight| *weight != 0);
        }
        let sources = Sources::from([
            (
                RelationId(1),
                left_snapshot
                    .iter()
                    .map(|(row, weight)| (row.clone(), *weight))
                    .collect(),
            ),
            (
                RelationId(2),
                right_snapshot
                    .iter()
                    .map(|(row, weight)| (row.clone(), *weight))
                    .collect(),
            ),
        ]);
        let refs = ReferenceLimits {
            rows: 100_000,
            bytes: 100_000_000,
            work: 500_000_000,
        };
        assert_eq!(
            evaluate(&plan, &sources, refs).unwrap(),
            output,
            "reference epoch {epoch}"
        );
        saw_wrong_key |= evaluate(&wrong, &sources, refs).unwrap() != output;
        let mut actual = BTreeMap::new();
        let mut donor_bag = BTreeMap::new();
        for (r, w) in &output {
            assert_eq!(*w, 1);
            let [
                Value::Text(region),
                Value::BigInt(count),
                Value::Numeric(sum),
            ] = r.values()
            else {
                panic!()
            };
            assert_eq!(sum.scale(), 2);
            let cents = sum.try_coefficient().unwrap().to_i128().unwrap();
            actual.insert(region.clone(), (*count, cents));
            let region_code = match region.as_str() {
                "North" => 1,
                "South" => 2,
                _ => panic!(),
            };
            donor_bag.insert((region_code, *count, i64::try_from(cents).unwrap()), *w);
        }
        assert_eq!(actual, expected[epoch + 1]);
        assert_eq!(
            format!("cut {}: {donor_bag:?}", epoch + 1),
            donor[epoch + 1]
        );
    }
    assert!(saw_wrong_key, "wrong join key must change a cut");
}

#[test]
fn aliases_keep_physical_identity_and_bounded_backing_fences() {
    use rock_algebra::PlanError;
    let schema = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "v", LogicalType::BigInt),
    ])
    .unwrap();
    let alias = |relation: u64, ids: &[u64], indices: &[usize], name_capacity: usize| {
        let mut name = String::with_capacity(name_capacity);
        name.push('x');
        let expressions = ids
            .iter()
            .zip(indices)
            .map(|(id, index)| Projection {
                id: FieldId(*id),
                name: name.clone(),
                expr: Expr::Column(schema.fields()[*index].id),
            })
            .collect();
        Plan::project(
            Plan::source(RelationId(relation), schema.clone()),
            expressions,
        )
        .unwrap()
    };
    let count = || {
        vec![AggregateSlot::CountStar {
            id: FieldId(99),
            name: "c".into(),
        }]
    };
    let reorder = Plan::inner_join(
        alias(1, &[11, 12], &[1, 0], 1),
        alias(2, &[13, 14], &[0, 1], 1),
        vec![(FieldId(12), FieldId(13))],
    )
    .unwrap();
    assert_eq!(
        Plan::ordered_aggregates(reorder, vec![], count()),
        Err(PlanError::WrongExpressionType)
    );
    let dropping = Plan::inner_join(
        alias(1, &[11], &[0], 1),
        alias(2, &[13, 14], &[0, 1], 1),
        vec![(FieldId(11), FieldId(13))],
    )
    .unwrap();
    assert_eq!(
        Plan::ordered_aggregates(dropping, vec![], count()),
        Err(PlanError::WrongExpressionType)
    );
    let self_join = Plan::inner_join(
        alias(1, &[11, 12], &[0, 1], 1),
        alias(1, &[13, 14], &[0, 1], 1),
        vec![(FieldId(11), FieldId(13))],
    )
    .unwrap();
    assert_eq!(
        Plan::ordered_aggregates(self_join, vec![], count()),
        Err(PlanError::WrongExpressionType)
    );
    let large = |capacity| {
        let mut name = String::with_capacity(capacity);
        name.push('x');
        let left = Plan::project(
            Plan::source(RelationId(1), schema.clone()),
            vec![
                Projection {
                    id: FieldId(11),
                    name,
                    expr: Expr::Column(FieldId(1)),
                },
                Projection {
                    id: FieldId(12),
                    name: "y".into(),
                    expr: Expr::Column(FieldId(2)),
                },
            ],
        )
        .unwrap();
        Plan::inner_join(
            left,
            alias(2, &[13, 14], &[0, 1], 1),
            vec![(FieldId(11), FieldId(13))],
        )
        .unwrap()
    };
    assert!(Plan::ordered_aggregates(large(1024 * 1024), vec![], count()).is_ok());
    assert!(matches!(
        Plan::ordered_aggregates(large(16 * 1024 * 1024 + 1), vec![], count()),
        Err(PlanError::ResourceLimit)
    ));
}
