//! Same-source UNION ALL reference cuts for an independent SQL comparison.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::collections::BTreeMap;

fn cuts() -> Vec<String> {
    let field = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    };
    let schema = Schema::new(vec![field(1, "a"), field(2, "b")]).unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let branch = |column, output| {
        Plan::project(
            source.clone(),
            vec![Projection {
                id: FieldId(output),
                name: "v".into(),
                expr: Expr::Column(FieldId(column)),
            }],
        )
        .unwrap()
    };
    let plan = Plan::union_all(branch(1, 3), branch(2, 4)).unwrap();
    let row = |a: Option<i64>, b: Option<i64>| {
        Row::new(
            &schema,
            vec![
                a.map_or(Value::Null, Value::BigInt),
                b.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let histories = [
        vec![],
        vec![(row(Some(1), None), 2), (row(Some(2), Some(5)), 1)],
        vec![(row(Some(1), None), 1), (row(Some(3), Some(7)), 1)],
        vec![],
    ];
    histories
        .into_iter()
        .enumerate()
        .map(|(cut, rows)| {
            let bag = evaluate(
                &plan,
                &Sources::from([(RelationId(1), rows)]),
                ReferenceLimits {
                    work: 10_000_000,
                    rows: 1000,
                    bytes: 10_000_000,
                },
            )
            .unwrap();
            let mut ordered = BTreeMap::new();
            for (row, weight) in bag {
                let [value] = row.values() else {
                    panic!("one union column")
                };
                let key = match value {
                    Value::Null => None,
                    Value::BigInt(n) => Some(*n),
                    _ => panic!("bigint union"),
                };
                assert!(ordered.insert(key, weight).is_none());
            }
            let values = ordered
                .into_iter()
                .map(|(key, weight)| {
                    format!(
                        "{}:{weight}",
                        key.map_or_else(|| "NULL".into(), |n| n.to_string())
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("{cut}|{values}")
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
            ["0|", "1|NULL:2,1:2,2:1,5:1", "2|NULL:1,1:1,3:1,7:1", "3|"]
        );
    }
}
