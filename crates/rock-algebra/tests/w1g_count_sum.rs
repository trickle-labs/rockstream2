//! Frozen W1-G snapshots through the paired independent batch reference.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use std::collections::BTreeMap;

pub fn reference_cuts() -> Vec<String> {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    };
    let decimal = DecimalType::new(18, 2).unwrap();
    let customers = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let orders = Schema::new(vec![
        field(3, "order_id", LogicalType::BigInt),
        field(4, "customer_id", LogicalType::BigInt),
        field(5, "amount", LogicalType::Decimal(decimal)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), customers.clone()),
        Plan::source(RelationId(2), orders.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let plan = Plan::count_sum_decimal(
        join,
        vec![FieldId(2)],
        FieldId(5),
        FieldId(6),
        "order_count".into(),
        FieldId(7),
        "revenue".into(),
    )
    .unwrap();
    let mut expected: [BTreeMap<String, (i64, i128)>; 5] = std::array::from_fn(|_| BTreeMap::new());
    for line in include_str!("../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let parts = line.split(',').collect::<Vec<_>>();
        assert_eq!(parts.len(), 4);
        let cut = parts[0].parse::<usize>().unwrap();
        assert!((1..4).contains(&cut));
        assert!(
            expected[cut]
                .insert(
                    parts[1].into(),
                    (parts[2].parse().unwrap(), parts[3].parse().unwrap())
                )
                .is_none()
        );
    }
    let donor = include_str!("../../../fixtures/w1g/donor-count-sum-cuts.txt")
        .lines()
        .collect::<Vec<_>>();
    assert_eq!(donor.len(), 5);
    let mut customer_rows = BTreeMap::<i64, String>::new();
    let mut order_rows = BTreeMap::<i64, (i64, i128)>::new();
    let mut transcript = Vec::new();
    let mut check = |cut: usize,
                     customer_rows: &BTreeMap<i64, String>,
                     order_rows: &BTreeMap<i64, (i64, i128)>| {
        let source = Sources::from([
            (
                RelationId(1),
                customer_rows
                    .iter()
                    .map(|(id, region)| {
                        (
                            Row::new(
                                &customers,
                                vec![Value::BigInt(*id), Value::Text(region.clone())],
                            )
                            .unwrap(),
                            1,
                        )
                    })
                    .collect(),
            ),
            (
                RelationId(2),
                order_rows
                    .iter()
                    .map(|(id, (customer, cents))| {
                        (
                            Row::new(
                                &orders,
                                vec![
                                    Value::BigInt(*id),
                                    Value::BigInt(*customer),
                                    Value::Decimal(Decimal::new(decimal, *cents).unwrap()),
                                ],
                            )
                            .unwrap(),
                            1,
                        )
                    })
                    .collect(),
            ),
        ]);
        let result = evaluate(
            &plan,
            &source,
            ReferenceLimits {
                work: 100_000_000,
                rows: 100_000,
                bytes: 100_000_000,
            },
        )
        .unwrap();
        let mut actual = BTreeMap::new();
        let mut donor_bag = BTreeMap::new();
        for (row, weight) in result {
            assert_eq!(weight, 1);
            let [
                Value::Text(region),
                Value::BigInt(count),
                Value::Numeric(sum),
            ] = row.values()
            else {
                panic!("unexpected W1-G result")
            };
            assert_eq!(sum.scale(), 2);
            let cents = sum.try_coefficient().unwrap().to_i128().unwrap();
            assert!(actual.insert(region.clone(), (*count, cents)).is_none());
            let region_code = match region.as_str() {
                "North" => 1,
                "South" => 2,
                _ => panic!("unknown region"),
            };
            assert!(
                donor_bag
                    .insert((region_code, *count, i64::try_from(cents).unwrap()), weight)
                    .is_none()
            );
        }
        transcript.push(format!(
            "{cut}|{}",
            actual
                .iter()
                .map(|(region, (count, cents))| format!("{region}:{count}:{cents}"))
                .collect::<Vec<_>>()
                .join(",")
        ));
        assert_eq!(actual, expected[cut], "handwritten cut {cut}");
        assert_eq!(
            format!("cut {cut}: {donor_bag:?}"),
            donor[cut],
            "pinned donor cut {cut}"
        );
    };
    check(0, &customer_rows, &order_rows);
    for epoch in 0..4 {
        for line in include_str!("../../../fixtures/w1g/transactions.csv")
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let parts = line.split(',').collect::<Vec<_>>();
            assert_eq!(parts.len(), 6);
            let event_epoch = parts[0].parse::<usize>().unwrap();
            assert!(event_epoch < 4);
            if event_epoch != epoch {
                continue;
            }
            let weight = parts[2].parse::<i64>().unwrap();
            assert!(weight == 1 || weight == -1);
            let id = parts[3].parse::<i64>().unwrap();
            match parts[1] {
                "customer" => {
                    let region = parts[4].to_owned();
                    assert!(region == "North" || region == "South");
                    if weight == 1 {
                        assert!(customer_rows.insert(id, region).is_none());
                    } else {
                        assert_eq!(customer_rows.remove(&id), Some(region));
                    }
                }
                "order" => {
                    let value = (parts[4].parse().unwrap(), parts[5].parse().unwrap());
                    if weight == 1 {
                        assert!(order_rows.insert(id, value).is_none());
                    } else {
                        assert_eq!(order_rows.remove(&id), Some(value));
                    }
                }
                _ => panic!("unknown source"),
            }
        }
        check(epoch + 1, &customer_rows, &order_rows);
    }
    transcript
}

#[test]
fn paired_reference_matches_handwritten_and_pinned_donor_cuts() {
    assert_eq!(reference_cuts().len(), 5);
}
