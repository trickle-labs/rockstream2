//! Literal SQL direct multi-aggregate snapshots, independent raw expectations.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{CountEngine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT SUM(y) AS s, COUNT(*) AS n, COUNT(x) AS c, SUM(y) AS t FROM t WHERE enabled",
    "SELECT SUM(y) AS s, COUNT(*) AS n, COUNT(x) AS c, SUM(z) AS t FROM t WHERE enabled",
];
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    };
    let schema = Schema::new(vec![
        field(1, "x", LogicalType::BigInt),
        field(2, "y", LogicalType::Decimal(d)),
        field(3, "z", LogicalType::Decimal(d)),
        field(4, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let row = |x: Option<i64>, y: Option<i128>, z: Option<i128>, en: Option<bool>| {
        Row::new(
            &schema,
            vec![
                x.map_or(Value::Null, Value::BigInt),
                y.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                z.map_or(Value::Null, |n| Value::Decimal(Decimal::new(d, n).unwrap())),
                en.map_or(Value::Null, Value::Boolean),
            ],
        )
        .unwrap()
    };
    let (a, b, excluded) = (
        row(None, Some(250), Some(900), Some(true)),
        row(Some(7), Some(-50), None, Some(true)),
        row(Some(9), Some(999), Some(100), None),
    );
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
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| CountEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); SQL.len()];
    fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
        for (r, w) in delta {
            *bag.entry(r.clone()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
    }
    fn render(bag: &BTreeMap<Row, i64>) -> String {
        bag.iter()
            .map(|(r, w)| match r.values() {
                [s, Value::BigInt(n), Value::BigInt(c), t] => {
                    let sum = match s {
                        Value::Null => "NULL".to_string(),
                        Value::Numeric(v) => {
                            assert_eq!(v.scale(), 2);
                            v.to_string()
                        }
                        _ => panic!("sum"),
                    };
                    let last = match t {
                        Value::Null => "NULL".to_string(),
                        Value::Numeric(v) => {
                            assert_eq!(v.scale(), 2);
                            v.to_string()
                        }
                        _ => panic!("sum"),
                    };
                    format!("{sum},{n},{c},{last}:{w}")
                }
                _ => panic!("row"),
            })
            .collect::<Vec<_>>()
            .join(";")
    }
    for (e, bag) in engines.iter().zip(&mut bags) {
        add(bag, e.output());
    }
    let empty = Sources::from([(RelationId(1), vec![])]);
    for (i, p) in plans.iter().enumerate() {
        assert_eq!(bags[i], evaluate(p, &empty, refs).unwrap());
    }
    let mut result = vec![format!(
        "0|{}",
        bags.iter().map(render).collect::<Vec<_>>().join("|")
    )];
    let epochs = [
        vec![(a.clone(), 2), (b.clone(), 1), (excluded.clone(), 1)],
        vec![(a.clone(), -1)],
        vec![(b.clone(), -1)],
        vec![(a, -1), (excluded.clone(), -1)],
    ];
    let mut source = BTreeMap::new();
    for (i, delta) in epochs.iter().enumerate() {
        if i == 1 {
            for e in &mut engines {
                let prior = e.output().to_vec();
                assert_eq!(
                    e.apply(Epoch(1), RelationId(1), &vec![(excluded.clone(), -2)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.output(), prior);
                assert_eq!(e.epoch(), Epoch(1));
            }
        }
        add(&mut source, delta);
        for (index, e) in engines.iter_mut().enumerate() {
            add(
                &mut bags[index],
                e.apply(Epoch(i as u64), RelationId(1), delta).unwrap(),
            );
            let snapshots = Sources::from([(
                RelationId(1),
                source.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            )]);
            assert_eq!(
                bags[index],
                evaluate(&plans[index], &snapshots, refs).unwrap()
            );
        }
        result.push(format!(
            "{}|{}",
            i + 1,
            bags.iter().map(render).collect::<Vec<_>>().join("|")
        ));
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for s in SQL {
            println!("{s}");
        }
    } else {
        for s in cuts() {
            println!("{s}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|NULL,0,0,NULL:1|NULL,0,0,NULL:1",
                "1|4.50,3,1,4.50:1|4.50,3,1,18.00:1",
                "2|2.00,2,1,2.00:1|2.00,2,1,9.00:1",
                "3|2.50,1,0,2.50:1|2.50,1,0,9.00:1",
                "4|NULL,0,0,NULL:1|NULL,0,0,NULL:1"
            ]
        );
    }
}
