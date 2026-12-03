//! Original direct filtered COUNT(expression) SQL with independent literal cuts.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{CountEngine, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT COUNT(x+1) AS a, COUNT(x) AS b, SUM(y) AS s FROM t WHERE enabled",
    "SELECT COUNT(y) AS a, COUNT(x) AS b, SUM(y) AS s FROM t WHERE enabled",
];
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, "x", LogicalType::BigInt),
        f(2, "y", LogicalType::Decimal(d)),
        f(3, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let row = |x, y, enabled| {
        Row::new(
            &schema,
            vec![x, Value::Decimal(Decimal::new(d, y).unwrap()), enabled],
        )
        .unwrap()
    };
    let a = row(Value::Null, 250, Value::Boolean(true));
    let b = row(Value::BigInt(7), -50, Value::Boolean(true));
    let hidden = row(Value::BigInt(9), 900, Value::Boolean(false));
    let unknown = row(Value::BigInt(8), 800, Value::Null);
    let plans: Vec<_> = SQL
        .iter()
        .map(|q| bind(q, "t", RelationId(1), schema.clone()).unwrap())
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| CountEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 2];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (r, w) in d {
            *b.entry(r.clone()).or_default() += w
        }
        b.retain(|_, w| *w != 0)
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| {
                let [Value::BigInt(a), Value::BigInt(b), sum] = r.values() else {
                    panic!()
                };
                let text = match sum {
                    Value::Null => "NULL".into(),
                    Value::Numeric(n) => {
                        assert_eq!(n.display_scale(), 2);
                        n.to_string()
                    }
                    _ => panic!(),
                };
                format!("{a},{b},{text}:{w}")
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
            let changes = match i {
                1 => vec![
                    (a.clone(), 2),
                    (b.clone(), 1),
                    (hidden.clone(), 1),
                    (unknown.clone(), 1),
                ],
                2 => vec![(a.clone(), -1), (hidden.clone(), -1)],
                _ => vec![(a.clone(), -1), (b.clone(), -1), (unknown.clone(), -1)],
            };
            for (r, w) in &changes {
                *source.entry(r.clone()).or_default() += w
            }
            source.retain(|_, w| *w != 0);
            for (j, e) in engines.iter_mut().enumerate() {
                add(
                    &mut bags[j],
                    e.apply(Epoch((i - 1) as u64), RelationId(1), &changes)
                        .unwrap(),
                );
            }
        }
        let snap = Sources::from([(
            RelationId(1),
            source.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]);
        for (j, p) in plans.iter().enumerate() {
            assert_eq!(evaluate(p, &snap, refs).unwrap(), bags[j]);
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
                "0|0,0,NULL:1|0,0,NULL:1",
                "1|1,1,4.50:1|3,1,4.50:1",
                "2|1,1,2.00:1|2,1,2.00:1",
                "3|0,0,NULL:1|0,0,NULL:1"
            ]
        );
    }
}
