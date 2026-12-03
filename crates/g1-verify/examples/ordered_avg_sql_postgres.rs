//! Direct SQL ordered AVG snapshots and independent literal expectations.
use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Limits, OrderedAvgEngine};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT COUNT(x) AS n, AVG(y) AS a, SUM(z) AS s FROM t",
    "SELECT COUNT(x) AS n, AVG(z) AS a, SUM(z) AS s FROM t",
];
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, "x", LogicalType::BigInt),
        f(2, "y", LogicalType::Decimal(d)),
        f(3, "z", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let row = |x, y, z| Row::new(&schema, vec![x, y, z]).unwrap();
    let dec = |v| Value::Decimal(Decimal::new(d, v).unwrap());
    let a = row(Value::Null, dec(1), dec(3));
    let b = row(Value::BigInt(7), dec(2), Value::Null);
    let c = row(Value::BigInt(8), Value::Null, dec(5));
    let plans: Vec<_> = SQL
        .iter()
        .map(|q| bind(q, "t", RelationId(1), schema.clone()).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| OrderedAvgEngine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<AvgRow, i64>::new(); 2];
    fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
        for (r, w) in d.iter() {
            *b.entry(r.to_owned()).or_default() += w
        }
        b.retain(|_, w| *w != 0);
    }
    fn render(b: &BTreeMap<AvgRow, i64>) -> String {
        b.iter()
            .map(|(r, w)| match r.values() {
                [Value::BigInt(n), a, s] => {
                    let val = |v: &Value| match v {
                        Value::Null => "NULL".into(),
                        Value::Numeric(n) => n.to_string(),
                        _ => panic!("numeric"),
                    };
                    format!("{n},{},{}:{w}", val(a), val(s))
                }
                _ => panic!("row"),
            })
            .collect::<Vec<_>>()
            .join(";")
    }
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let mut source = BTreeMap::<Row, i64>::new();
    let mut result = Vec::new();
    for i in 0..4 {
        if i > 0 {
            let delta = match i {
                1 => vec![(a.clone(), 1), (b.clone(), 1), (c.clone(), 1)],
                2 => vec![(b.clone(), -1)],
                _ => vec![(a.clone(), -1), (c.clone(), -1)],
            };
            for (r, w) in &delta {
                *source.entry(r.clone()).or_default() += w;
            }
            source.retain(|_, w| *w != 0);
            for (j, e) in engines.iter_mut().enumerate() {
                add(
                    &mut bags[j],
                    e.apply(Epoch((i - 1) as u64), RelationId(1), &delta)
                        .unwrap(),
                );
            }
        }
        let snap = Sources::from([(
            RelationId(1),
            source.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]);
        for (j, p) in plans.iter().enumerate() {
            let reference = evaluate_avg_representations(p, &snap, refs).unwrap();
            let text = reference
                .iter()
                .map(|(r, w)| match r.values() {
                    [Value::BigInt(n), a, s] => {
                        let v = |x: &Value| match x {
                            Value::Null => "NULL".into(),
                            Value::Numeric(n) => n.to_string(),
                            _ => panic!(),
                        };
                        format!("{n},{},{}:{w}", v(a), v(s))
                    }
                    _ => panic!(),
                })
                .collect::<Vec<_>>()
                .join(";");
            assert_eq!(text, render(&bags[j]));
        }
        result.push(format!(
            "{i}|{}",
            bags.iter().map(render).collect::<Vec<_>>().join("|")
        ));
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}")
        }
    } else {
        for x in cuts() {
            println!("{x}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw() {
        assert_eq!(
            super::cuts(),
            [
                "0|0,NULL,NULL:1|0,NULL,NULL:1",
                "1|2,1.5000000000000000,8:1|2,4.0000000000000000,8:1",
                "2|1,1.00000000000000000000,8:1|1,4.0000000000000000,8:1",
                "3|0,NULL,NULL:1|0,NULL,NULL:1"
            ]
        );
    }
}
