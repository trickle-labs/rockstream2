//! Original SQL over a post-join filtered DECIMAL SUM.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 4] = [
    "SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k WHERE l.flag + 1 > r.threshold GROUP BY l.g",
    "SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k WHERE l.flag + 1 > r.threshold",
    "SELECT l.g, SUM(r.other) AS total FROM left_items l JOIN right_items r ON l.k = r.k WHERE l.flag + 1 > r.threshold GROUP BY l.g",
    "SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g",
];
fn cuts() -> Vec<String> {
    let f = |id, name: &str, ty, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    };
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt, false),
        f(2, "g", LogicalType::BigInt, false),
        f(3, "flag", LogicalType::BigInt, true),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt, false),
        f(2, "amount", LogicalType::Decimal(d), true),
        f(3, "threshold", LogicalType::BigInt, false),
        f(4, "other", LogicalType::Decimal(d), false),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "left_items",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "right_items",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plans: Vec<_> = SQL
        .iter()
        .map(|s| bind_join(s, &rel).expect("SQL binder must admit post-join filtered DECIMAL SUM"))
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| {
            let engine = JoinCountEngine::new(p, limits).unwrap();
            assert_eq!(engine.sources(), (RelationId(1), RelationId(2)));
            engine
        })
        .collect();
    let left = |k, g, flag: Option<i64>| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(g),
                flag.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let right = |k, amount: Option<i128>, t, other| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                amount.map_or(Value::Null, |v| Value::Decimal(Decimal::new(d, v).unwrap())),
                Value::BigInt(t),
                Value::Decimal(Decimal::new(d, other).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b, c, z) = (
        left(1, 10, Some(2)),
        left(2, 20, None),
        left(3, 30, Some(0)),
        left(5, 50, Some(2)),
    );
    let (p, n, t, u, zn) = (
        right(1, Some(250), 1, 900),
        right(1, None, 0, 800),
        right(2, Some(300), 0, 700),
        right(3, Some(400), 1, 600),
        right(5, None, 0, 500),
    );
    let edge = i64::MAX - 1;
    let original = left(1, 10, Some(edge));
    let moved = left(2, 20, Some(edge));
    let credit = right(1, Some(100), edge, 0);
    let debit = right(1, Some(-100), edge, 0);
    let excluded = right(2, Some(200), i64::MAX, 300);
    let included = right(2, Some(200), edge, 300);
    let epochs = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (c.clone(), 1)],
            vec![
                (p.clone(), 1),
                (n.clone(), 1),
                (t.clone(), 1),
                (u.clone(), 1),
            ],
        ),
        (vec![(z.clone(), 1)], vec![(zn.clone(), 1)]),
        (vec![], vec![(p.clone(), -1)]),
        (
            vec![(a, -2), (b, -1), (c, -1), (z, -1)],
            vec![(n, -1), (t, -1), (u, -1), (zn, -1)],
        ),
        // Moving one duplicate leaves the filtered zero unchanged. The next cut
        // exposes both the surviving copy and the match at MAX > MAX - 1.
        (
            vec![(original.clone(), 2)],
            vec![
                (credit.clone(), 1),
                (debit.clone(), 1),
                (excluded.clone(), 1),
            ],
        ),
        (vec![(original.clone(), -1), (moved.clone(), 1)], vec![]),
        (
            vec![],
            vec![(debit, -1), (excluded, -1), (included.clone(), 1)],
        ),
        (vec![(moved, -1), (original.clone(), 1)], vec![]),
        (vec![(original, -2)], vec![(credit, -1), (included, -1)]),
    ];
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 4];
    fn add(b: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
        for (r, w) in delta {
            *b.entry(r.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn value(v: &Value) -> String {
        match v {
            Value::Null => "NULL".into(),
            Value::Numeric(n) => {
                assert_eq!(n.scale(), 2);
                n.to_string()
            }
            _ => panic!("unexpected SUM"),
        }
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| {
                assert_eq!(*w, 1);
                match r.values() {
                    [Value::BigInt(g), v] => format!("{g}:{}", value(v)),
                    [v] => value(v),
                    _ => panic!("row"),
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let mut out = vec![format!(
        "0|{}|{}|{}|{}",
        render(&bags[0]),
        render(&bags[1]),
        render(&bags[2]),
        render(&bags[3])
    )];
    let mut ls = BTreeMap::<Row, i64>::new();
    let mut rs = BTreeMap::<Row, i64>::new();
    let ref_limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    for (plan, bag) in plans.iter().zip(&bags) {
        assert_eq!(*bag, evaluate(plan, &empty, ref_limits).unwrap());
    }
    for (i, (dl, dr)) in epochs.iter().enumerate() {
        add(&mut ls, dl);
        add(&mut rs, dr);
        for (idx, e) in engines.iter_mut().enumerate() {
            add(&mut bags[idx], e.apply(Epoch(i as u64), dl, dr).unwrap());
            let sources = Sources::from([
                (
                    RelationId(1),
                    ls.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                ),
                (
                    RelationId(2),
                    rs.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                ),
            ]);
            assert_eq!(
                bags[idx],
                evaluate(&plans[idx], &sources, ref_limits).unwrap()
            );
        }
        out.push(format!(
            "{}|{}|{}|{}|{}",
            i + 1,
            render(&bags[0]),
            render(&bags[1]),
            render(&bags[2]),
            render(&bags[3])
        ));
    }
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for s in SQL {
            println!("{s}");
        }
    } else {
        for line in cuts() {
            println!("{line}");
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
                "0||NULL||",
                "1|10:5.00|5.00|10:34.00|10:5.00,20:3.00,30:4.00",
                "2|10:5.00,50:NULL|5.00|10:34.00,50:5.00|10:5.00,20:3.00,30:4.00,50:NULL",
                "3|10:NULL,50:NULL|NULL|10:16.00,50:5.00|10:NULL,20:3.00,30:4.00,50:NULL",
                "4||NULL||",
                "5|10:0.00|0.00|10:0.00|10:0.00",
                "6|10:0.00|0.00|10:0.00|10:0.00,20:2.00",
                "7|10:1.00,20:2.00|3.00|10:0.00,20:3.00|10:1.00,20:2.00",
                "8|10:2.00|2.00|10:0.00|10:2.00",
                "9||NULL||",
            ]
        );
    }
}
