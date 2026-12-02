//! Direct joined DECIMAL SUM reference cuts for an independent SQL comparison.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn cuts() -> Vec<String> {
    let field = |id, name: &str, data_type, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    };
    let ty = DecimalType::new(18, 2).unwrap();
    let left = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "g", LogicalType::BigInt, false),
    ])
    .unwrap();
    let right = Schema::new(vec![
        field(3, "k", LogicalType::BigInt, false),
        field(4, "amount", LogicalType::Decimal(ty), true),
        field(5, "other", LogicalType::Decimal(ty), false),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), left.clone()),
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let plan = Plan::sum_decimal(
        join,
        vec![FieldId(2)],
        FieldId(4),
        FieldId(6),
        "total".into(),
    )
    .unwrap();
    let l = |key, group| Row::new(&left, vec![Value::BigInt(key), Value::BigInt(group)]).unwrap();
    let r = |key, amount: Option<i128>, other| {
        Row::new(
            &right,
            vec![
                Value::BigInt(key),
                amount.map_or(Value::Null, |v| {
                    Value::Decimal(Decimal::new(ty, v).unwrap())
                }),
                Value::Decimal(Decimal::new(ty, other).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b, c, d) = (l(1, 10), l(2, 20), r(1, Some(250), 900), r(1, None, 800));
    let e = r(2, Some(500), 700);
    let all_null = r(3, None, 600);
    let histories = [
        (vec![], vec![]),
        (
            vec![(a, 2), (b.clone(), 1), (l(3, 40), 1)],
            vec![
                (c, 1),
                (d.clone(), 1),
                (e.clone(), 1),
                (all_null.clone(), 1),
            ],
        ),
        (
            vec![(l(1, 30), 2), (b, 1), (l(3, 40), 1)],
            vec![(r(1, Some(-125), 900), 1), (d, 1), (e, 1), (all_null, 1)],
        ),
        (vec![], vec![]),
    ];
    histories
        .into_iter()
        .enumerate()
        .map(|(cut, (l, r))| {
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
                ReferenceLimits {
                    work: 100_000_000,
                    rows: 10_000,
                    bytes: 10_000_000,
                },
            )
            .unwrap();
            let rendered = bag
                .iter()
                .map(|(row, weight)| {
                    assert_eq!(*weight, 1);
                    let [Value::BigInt(group), value] = row.values() else {
                        panic!("group and SUM")
                    };
                    let total = match value {
                        Value::Null => "NULL".to_owned(),
                        Value::Numeric(value) => {
                            assert_eq!(value.scale(), 2);
                            value
                                .try_coefficient()
                                .unwrap()
                                .to_i128()
                                .unwrap()
                                .to_string()
                        }
                        _ => panic!("numeric SUM"),
                    };
                    format!("{group}:{total}")
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("{cut}|{rendered}")
        })
        .collect()
}
fn main() {
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|",
                "1|10:500,20:500,40:NULL",
                "2|20:500,30:-250,40:NULL",
                "3|"
            ]
        );
    }
}
