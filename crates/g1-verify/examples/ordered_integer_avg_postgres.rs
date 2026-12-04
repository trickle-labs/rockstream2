//! Actual integer AVG deltas against independent batch snapshots and raw SQL cuts.
use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgChanges, AvgRow, JoinAvgEngine, Limits, OrderedAvgEngine};
use rock_sql::{Relation, bind, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 4] = [
    "SELECT l.region, COUNT(r.v) AS n, AVG(r.v) AS value FROM l JOIN r ON l.k=r.k WHERE l.enabled GROUP BY l.region",
    "SELECT COUNT(r.v) AS n, AVG(r.v) AS value FROM l JOIN r ON l.k=r.k WHERE l.enabled",
    "SELECT l.region, COUNT(r.other) AS n, AVG(r.other) AS value FROM l JOIN r ON l.k=r.k WHERE l.enabled GROUP BY l.region",
    "SELECT l.region, COUNT(r.v) AS n, AVG(r.v) AS value FROM l JOIN r ON l.k=r.alt WHERE l.enabled GROUP BY l.region",
];
fn render(row: &[Value], w: i64) -> String {
    assert_eq!(w, 1);
    let (region, n, value) = match row {
        [region, Value::BigInt(n), v] => (Some(region), n, v),
        [Value::BigInt(n), v] => (None, n, v),
        _ => panic!(),
    };
    let value = match value {
        Value::Null => "NULL:NA".into(),
        Value::Numeric(v) => format!("{v}:{}", v.scale()),
        _ => panic!(),
    };
    match region {
        Some(Value::BigInt(r)) => format!("{r}:{n}:{value}"),
        Some(Value::Null) => format!("NULL:{n}:{value}"),
        None => format!("{n}:{value}"),
        _ => panic!(),
    }
}
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn cuts() -> Vec<String> {
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "region", LogicalType::BigInt),
        f(3, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "alt", LogicalType::BigInt),
        f(3, "v", LogicalType::Integer),
        f(4, "other", LogicalType::Integer),
    ])
    .unwrap();
    let rel = [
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
    let plans: Vec<_> = SQL.iter().map(|q| bind_join(q, &rel).unwrap()).collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let left = |k, region, enabled| {
        Row::new(
            &l,
            vec![
                Value::BigInt(k),
                Value::BigInt(region),
                Value::Boolean(enabled),
            ],
        )
        .unwrap()
    };
    let right = |k, alt, v: Option<i32>, other| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::BigInt(alt),
                v.map_or(Value::Null, Value::Integer),
                Value::Integer(other),
            ],
        )
        .unwrap()
    };
    let (a, b, c) = (left(1, 10, true), left(2, 20, true), left(3, 30, false));
    let (x, y) = (left(2, 30, true), left(3, 30, true));
    let (r1, r0, rn, r2, r3, r4) = (
        right(1, 9, Some(1), 8),
        right(1, 9, Some(0), 5),
        right(1, 9, None, 7),
        right(2, 1, Some(-1), 4),
        right(3, 3, Some(4), 9),
        right(2, 1, Some(-2), 4),
    );
    let epochs = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (c.clone(), 1)],
            vec![
                (r1.clone(), 1),
                (r0.clone(), 1),
                (rn.clone(), 1),
                (r2.clone(), 1),
                (r3.clone(), 1),
            ],
        ),
        (vec![], vec![]),
        (
            vec![
                (a.clone(), -1),
                (b, -1),
                (c, -1),
                (x.clone(), 1),
                (y.clone(), 1),
            ],
            vec![(r2, -1), (r4.clone(), 1), (r0.clone(), 1)],
        ),
        (
            vec![(a, -1), (x, -1), (y, -1)],
            vec![(r1, -1), (r0, -2), (rn, -1), (r3, -1), (r4, -1)],
        ),
    ];
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<AvgRow, i64>::new(); 4];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let (mut lb, mut rb) = (BTreeMap::<Row, i64>::new(), BTreeMap::<Row, i64>::new());
    let mut result = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (dl, dr) = &epochs[cut - 1];
            for (r, w) in dl {
                *lb.entry(r.clone()).or_default() += w
            }
            for (r, w) in dr {
                *rb.entry(r.clone()).or_default() += w
            }
            lb.retain(|_, w| *w != 0);
            rb.retain(|_, w| *w != 0);
            for (i, e) in engines.iter_mut().enumerate() {
                add(
                    &mut bags[i],
                    e.apply(Epoch((cut - 1) as u64), dl, dr).unwrap(),
                );
            }
        }
        let src = Sources::from([
            (
                RelationId(1),
                lb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                rb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let mut parts = Vec::new();
        for (i, p) in plans.iter().enumerate() {
            let actual = bags[i]
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>();
            let reference = evaluate_avg_representations(p, &src, refs)
                .unwrap()
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>();
            assert_eq!(actual, reference, "query {i} cut {cut}");
            parts.push(actual.join(","));
        }
        result.push(format!("{cut}|{}", parts.join("|")));
    }
    result
}
const DIRECT_SQL: [&str; 2] = [
    "SELECT AVG(v) AS value, SUM(v) AS total FROM d",
    "SELECT AVG(other) AS value, SUM(v) AS total FROM d",
];

fn direct_cuts() -> Vec<String> {
    let field = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::Integer,
        nullable: true,
    };
    let schema = Schema::new(vec![field(1, "v"), field(2, "other")]).unwrap();
    let plans: Vec<_> = DIRECT_SQL
        .iter()
        .map(|q| bind(q, "d", RelationId(1), schema.clone()).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let row = |v: Option<i32>, other| {
        Row::new(
            &schema,
            vec![v.map_or(Value::Null, Value::Integer), Value::Integer(other)],
        )
        .unwrap()
    };
    let (a, z, n, m) = (
        row(Some(1), 9),
        row(Some(0), 5),
        row(None, 7),
        row(Some(-1), 3),
    );
    let epochs = [
        vec![(a.clone(), 2), (z.clone(), 1), (n.clone(), 1)],
        vec![],
        vec![(a.clone(), -1), (m.clone(), 1)],
        vec![(a, -1), (z, -1), (m, -1)],
        vec![(n, -1)],
    ];
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| OrderedAvgEngine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<AvgRow, i64>::new(); plans.len()];
    for (engine, bag) in engines.iter().zip(&mut bags) {
        add(bag, engine.output());
    }
    let mut source = BTreeMap::<Row, i64>::new();
    let render_direct = |values: &[Value], weight: i64| {
        assert_eq!(weight, 1);
        let [value, total] = values else {
            panic!("unexpected output")
        };
        let value = match value {
            Value::Null => "NULL:NA".to_owned(),
            Value::Numeric(n) => format!("{n}:{}", n.scale()),
            _ => panic!("unexpected AVG"),
        };
        let total = match total {
            Value::Null => "NULL".to_owned(),
            Value::BigInt(n) => n.to_string(),
            _ => panic!("unexpected SUM"),
        };
        format!("{value}:{total}")
    };
    let mut result = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let changes = &epochs[cut - 1];
            for (row, weight) in changes {
                *source.entry(row.clone()).or_default() += weight;
            }
            source.retain(|_, weight| *weight != 0);
            for (engine, bag) in engines.iter_mut().zip(&mut bags) {
                add(
                    bag,
                    engine
                        .apply(Epoch((cut - 1) as u64), RelationId(1), changes)
                        .unwrap(),
                );
            }
        }
        let sources = Sources::from([(
            RelationId(1),
            source.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]);
        let mut parts = Vec::new();
        for (plan, bag) in plans.iter().zip(&bags) {
            let actual = bag
                .iter()
                .map(|(r, w)| render_direct(r.values(), *w))
                .collect::<Vec<_>>();
            let reference = evaluate_avg_representations(plan, &sources, refs)
                .unwrap()
                .iter()
                .map(|(r, w)| render_direct(r.values(), *w))
                .collect::<Vec<_>>();
            assert_eq!(actual, reference, "direct cut {cut}");
            parts.push(actual.join(","));
        }
        result.push(format!("{cut}|{}", parts.join("|")));
    }
    result
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--direct-sql") {
        for q in DIRECT_SQL {
            println!("{q}");
        }
    } else if std::env::args().nth(1).as_deref() == Some("--direct") {
        for line in direct_cuts() {
            println!("{line}");
        }
    } else if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}")
        }
    } else {
        for line in cuts() {
            println!("{line}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn direct_raw_cuts() {
        assert_eq!(
            super::direct_cuts(),
            [
                "0|NULL:NA:NULL|NULL:NA:NULL",
                "1|0.66666666666666666667:20:2|7.5000000000000000:16:2",
                "2|0.66666666666666666667:20:2|7.5000000000000000:16:2",
                "3|0.00000000000000000000:20:0|6.0000000000000000:16:0",
                "4|NULL:NA:NULL|7.0000000000000000:16:NULL",
                "5|NULL:NA:NULL|NULL:NA:NULL",
            ]
        );
    }
    #[test]
    fn independent_raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0||0:NULL:NA||",
                "1|10:4:0.50000000000000000000:20,20:1:-1.00000000000000000000:20|5:0.20000000000000000000:20|10:6:6.6666666666666667:16,20:1:4.0000000000000000:16|10:2:-1.00000000000000000000:20",
                "2|10:4:0.50000000000000000000:20,20:1:-1.00000000000000000000:20|5:0.20000000000000000000:20|10:6:6.6666666666666667:16,20:1:4.0000000000000000:16|10:2:-1.00000000000000000000:20",
                "3|10:3:0.33333333333333333333:20,30:2:1.00000000000000000000:20|5:0.60000000000000000000:20|10:4:6.2500000000000000:16,30:2:6.5000000000000000:16|10:1:-2.0000000000000000:16,30:1:4.0000000000000000:16",
                "4||0:NULL:NA||"
            ]
        );
    }
}
