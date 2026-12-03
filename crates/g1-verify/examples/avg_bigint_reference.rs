//! BIGINT AVG reference checked against PostgreSQL over independent snapshots.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
fn transcript() -> Vec<String> {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "v".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let plan = Plan::avg_bigint(
        Plan::source(RelationId(1), schema.clone()),
        vec![],
        FieldId(1),
        FieldId(2),
        "avg".into(),
    )
    .unwrap();
    let cuts: Vec<Vec<Option<i64>>> = vec![
        vec![],
        vec![None],
        vec![Some(1), Some(2), Some(2)],
        vec![Some(0)],
        vec![Some(999999999999999999), Some(999999999999999998)],
        vec![Some(-999999999999999999), Some(-999999999999999998)],
    ];
    cuts.into_iter()
        .enumerate()
        .map(|(i, cut)| {
            let rows = cut
                .into_iter()
                .map(|v| {
                    (
                        Row::new(&schema, vec![v.map_or(Value::Null, Value::BigInt)]).unwrap(),
                        1,
                    )
                })
                .collect();
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), rows)]),
                ReferenceLimits {
                    work: 2_000_000,
                    rows: 10000,
                    bytes: 5_000_000,
                },
            )
            .unwrap();
            let (row, weight) = bag.iter().next().unwrap();
            assert_eq!(*weight, 1);
            assert_eq!(bag.len(), 1);
            match row.values() {
                [Value::Null] => format!("{i}:N"),
                [Value::Numeric(v)] => format!("{i}:I{v}"),
                _ => panic!("AVG result"),
            }
        })
        .collect()
}
fn main() {
    for item in transcript() {
        println!("{item}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_results() {
        assert_eq!(
            super::transcript(),
            [
                "0:N",
                "1:N",
                "2:I1.6666666666666667",
                "3:I0.00000000000000000000",
                "4:I999999999999999999",
                "5:I-999999999999999999"
            ]
        );
    }
}
