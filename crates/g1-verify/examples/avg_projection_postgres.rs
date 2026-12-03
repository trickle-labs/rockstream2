//! Typed grouped BIGINT AVG with a key-dropping projection, compared to PostgreSQL.
use rock_algebra::{
    Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, AvgRow, Limits};
use std::collections::BTreeMap;

fn main() {
    let field = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    };
    let schema = Schema::new(vec![field(1, "g"), field(2, "v"), field(3, "other")]).unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let avg = Plan::avg_bigint(
        source,
        vec![FieldId(1)],
        FieldId(2),
        FieldId(4),
        "avg".into(),
    )
    .unwrap();
    let plan = Plan::project(
        avg,
        vec![Projection {
            id: FieldId(5),
            name: "avg".into(),
            expr: Expr::Column(FieldId(4)),
        }],
    )
    .unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 100,
            output_rows: 32,
            bytes: 10_000_000,
            work: 500_000_000,
        },
    )
    .unwrap();
    let row = |g: Option<i64>, v: Option<i64>, other| {
        Row::new(
            &schema,
            vec![
                g.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
                Value::BigInt(other),
            ],
        )
        .unwrap()
    };
    let a = row(Some(1), Some(1), 9);
    let b = row(Some(1), Some(2), 9);
    let c = row(Some(2), Some(1), 8);
    let d = row(Some(2), Some(2), 8);
    let e = row(Some(2), Some(4), 8);
    let n = row(None, None, 7);
    let changes = [
        vec![
            (a.clone(), 2),
            (b.clone(), 2),
            (c.clone(), 1),
            (d.clone(), 1),
            (n.clone(), 1),
        ],
        vec![(b.clone(), -1), (d.clone(), -1), (e.clone(), 1)],
        vec![(a, -2), (b, -1), (c, -1), (e, -1), (n, -1)],
    ];
    let expected = [
        "",
        "I1.5000000000000000,I1.5000000000000000,N",
        "I1.3333333333333333,I2.5000000000000000,N",
        "",
    ];
    let mut input = BTreeMap::<Row, i64>::new();
    let mut output = BTreeMap::<AvgRow, i64>::new();
    assert!(engine.output().is_empty());
    println!("0:");
    for (epoch, batch) in changes.into_iter().enumerate() {
        for (row, weight) in engine
            .apply(Epoch(epoch as u64), RelationId(1), &batch)
            .unwrap()
            .iter()
        {
            *output.entry(row.to_owned()).or_default() += weight;
        }
        output.retain(|_, n| *n != 0);
        for (row, weight) in batch {
            *input.entry(row).or_default() += weight;
        }
        input.retain(|_, n| *n != 0);
        let encode = |values: &[Value]| match values {
            [Value::Null] => "N".to_owned(),
            [Value::Numeric(n)] => format!("I{n}"),
            _ => panic!("unexpected AVG projection"),
        };
        let mut actual = Vec::new();
        for (row, weight) in &output {
            assert!(*weight > 0);
            actual.extend(std::iter::repeat_n(encode(row.values()), *weight as usize));
        }
        actual.sort();
        let source = Sources::from([(
            RelationId(1),
            input.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]);
        let reference = evaluate_avg_representations(
            &plan,
            &source,
            ReferenceLimits {
                rows: 1000,
                bytes: 10_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let mut reference_bag = Vec::new();
        for (row, weight) in reference {
            assert!(weight > 0);
            reference_bag.extend(std::iter::repeat_n(encode(row.values()), weight as usize));
        }
        reference_bag.sort();
        assert_eq!(actual, reference_bag);
        assert_eq!(actual.join(","), expected[epoch + 1]);
        println!("{}:{}", epoch + 1, actual.join(","));
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn grouped_projected_avg_cuts() {
        super::main();
    }
}
