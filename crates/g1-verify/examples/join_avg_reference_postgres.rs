//! Typed joined DECIMAL AVG complete cuts for independently supplied original SQL.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn cuts() -> Vec<String> {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    };
    let ty = DecimalType::new(22, 20).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, "k", LogicalType::BigInt),
        field(4, "id", LogicalType::BigInt),
        field(5, "v", LogicalType::Decimal(ty)),
        field(6, "other", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let grouped = Plan::avg_decimal(
        join.clone(),
        vec![FieldId(2)],
        FieldId(5),
        FieldId(7),
        "avg".into(),
    )
    .unwrap();
    let global =
        Plan::avg_decimal(join.clone(), vec![], FieldId(5), FieldId(7), "avg".into()).unwrap();
    let wrong =
        Plan::avg_decimal(join, vec![FieldId(2)], FieldId(6), FieldId(7), "avg".into()).unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let right = |k, id, v: Option<i128>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::BigInt(id),
                v.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(ty, n).unwrap())
                }),
                Value::Decimal(Decimal::new(ty, 400_000_000_000_000_000_000).unwrap()),
            ],
        )
        .unwrap()
    };
    let pos = 100_000_000_000_000_000_001i128;
    let lefts = vec![(left(1), 1), (left(2), 1), (left(3), 1)];
    let first = vec![
        (right(1, 1, Some(pos)), 1),
        (right(1, 2, Some(0)), 1),
        (right(1, 3, None), 1),
        (right(2, 4, Some(-pos)), 1),
        (right(2, 5, Some(0)), 1),
        (right(3, 6, None), 1),
    ];
    let second = vec![
        (right(1, 3, None), 1),
        (right(2, 4, Some(pos)), 1),
        (right(2, 5, Some(0)), 1),
        (right(3, 6, None), 1),
    ];
    let snapshots = [
        (vec![], vec![]),
        (lefts.clone(), first),
        (lefts, second),
        (vec![], vec![]),
    ];
    let limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let render = |plan: &Plan, sources: &Sources| {
        let bag = evaluate(plan, sources, limits).unwrap();
        bag.iter()
            .map(|(row, weight)| {
                assert_eq!(*weight, 1);
                let value = |v: &Value| match v {
                    Value::Null => "NULL".to_owned(),
                    Value::Numeric(n) => format!("{}@{}", n, n.scale()),
                    _ => panic!("unexpected AVG"),
                };
                match row.values() {
                    [Value::BigInt(g), v] => format!("{g}:{}", value(v)),
                    [v] => value(v),
                    _ => panic!("unexpected row"),
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    let mut out = Vec::new();
    for (cut, (left, right)) in snapshots.into_iter().enumerate() {
        let sources = Sources::from([(RelationId(1), left), (RelationId(2), right)]);
        out.push(format!("{cut}|grouped|{}", render(&grouped, &sources)));
        out.push(format!("{cut}|global|{}", render(&global, &sources)));
        if cut == 1 {
            out.push(format!("{cut}|wrong|{}", render(&wrong, &sources)));
        }
    }
    out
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
                "0|grouped|",
                "0|global|NULL",
                "1|grouped|1:0.50000000000000000001@20,2:-0.50000000000000000001@20,3:NULL",
                "1|global|0.00000000000000000000@20",
                "1|wrong|1:4.00000000000000000000@20,2:4.00000000000000000000@20,3:4.00000000000000000000@20",
                "2|grouped|1:NULL,2:0.50000000000000000001@20,3:NULL",
                "2|global|0.50000000000000000001@20",
                "3|grouped|",
                "3|global|NULL",
            ]
        );
    }
}
