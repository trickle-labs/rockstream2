//! Original joined SUM(expression) SQL, observed deltas, and independent cuts.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const SQL: [&str; 3] = [
    "SELECT l.k, SUM(r.v+1) AS total FROM l JOIN r ON l.k=r.k GROUP BY l.k",
    "SELECT l.k, SUM(r.other+1) AS total FROM l JOIN r ON l.k=r.k GROUP BY l.k",
    "SELECT l.k, SUM(r.v+1) AS total FROM l JOIN r ON l.k=r.alt GROUP BY l.k",
];
fn cuts() -> Vec<String> {
    let f = |id, name: &str, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    };
    let l = Schema::new(vec![f(1, "k", false)]).unwrap();
    let r = Schema::new(vec![
        f(1, "k", false),
        f(2, "alt", false),
        f(3, "v", true),
        f(4, "other", false),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plans: Vec<_> = SQL
        .iter()
        .map(|sql| bind_join(sql, &relations).unwrap())
        .collect();
    let limits = Limits {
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
        .map(|p| JoinCountEngine::new(p, limits).unwrap())
        .collect();
    let left = |k| Row::new(&l, vec![Value::BigInt(k)]).unwrap();
    let right = |k, alt, v: Option<i64>, other| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::BigInt(alt),
                v.map_or(Value::Null, Value::BigInt),
                Value::BigInt(other),
            ],
        )
        .unwrap()
    };
    let (a, b) = (left(1), left(2));
    let (x, n, y, z) = (
        right(1, 8, Some(2), 9),
        right(1, 8, None, 8),
        right(9, 1, Some(4), 7),
        right(2, 9, Some(3), 4),
    );
    let epochs = [
        (
            vec![(a.clone(), 2)],
            vec![(x.clone(), 2), (n.clone(), 1), (y.clone(), 1)],
        ),
        (
            vec![(a.clone(), -1), (b.clone(), 1)],
            vec![(x.clone(), -1), (z.clone(), 1)],
        ),
        (
            vec![(a, -1), (b, -1)],
            vec![(x, -1), (n, -1), (y, -1), (z, -1)],
        ),
    ];
    fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
        for (row, weight) in delta {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
    }
    fn render(bag: &BTreeMap<Row, i64>) -> String {
        bag.iter()
            .map(|(r, w)| {
                assert_eq!(*w, 1);
                match r.values() {
                    [Value::BigInt(k), Value::Numeric(n)] => {
                        assert_eq!(n.scale(), 0);
                        format!("{k}:{n}")
                    }
                    [Value::BigInt(k), Value::Null] => format!("{k}:NULL"),
                    _ => panic!("unexpected output"),
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    let mut bags = vec![BTreeMap::new(); SQL.len()];
    let mut left = BTreeMap::new();
    let mut right = BTreeMap::new();
    for (engine, bag) in engines.iter().zip(&mut bags) {
        add(bag, engine.output());
    }
    let mut out = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (dl, dr) = &epochs[cut - 1];
            add(&mut left, dl);
            add(&mut right, dr);
            for (e, bag) in engines.iter_mut().zip(&mut bags) {
                add(bag, e.apply(Epoch((cut - 1) as u64), dl, dr).unwrap());
            }
        }
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        for (plan, bag) in plans.iter().zip(&bags) {
            assert_eq!(*bag, evaluate(plan, &sources, refs).unwrap());
        }
        out.push(format!(
            "{cut}|{}",
            bags.iter().map(render).collect::<Vec<_>>().join("|")
        ));
    }
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for sql in SQL {
            println!("{sql}");
        }
    } else {
        for cut in cuts() {
            println!("{cut}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn independent_literal_cuts() {
        assert_eq!(
            super::cuts(),
            ["0|||", "1|1:12|1:58|1:10", "2|1:3,2:4|1:19,2:5|1:5", "3|||"]
        );
    }
}
