//! Expected-red original SQL filter over UNION feeding COUNT.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, Limits, UnionCountEngine};
use rock_sql::{Relation, bind_relations};
use std::collections::BTreeMap;
const SQL: [&str; 6] = [
    "SELECT COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled",
    "SELECT COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM r) u WHERE u.enabled",
    "SELECT COUNT(*) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled",
    "SELECT COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.alt",
    "SELECT u.x, COUNT(u.x+1) AS n FROM (SELECT x,enabled,alt FROM r UNION ALL SELECT x,enabled,alt FROM s) u WHERE u.enabled GROUP BY u.x",
    "SELECT COUNT(x+1) AS n FROM r WHERE enabled",
];
fn cuts() -> Vec<String> {
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    };
    let s = Schema::new(vec![
        f(1, "x", LogicalType::BigInt),
        f(2, "enabled", LogicalType::Boolean),
        f(3, "alt", LogicalType::Boolean),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plans: Vec<_> = SQL[..5]
        .iter()
        .map(|q| bind_relations(q, &rel).expect("binder must admit ordered UNION stages"))
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| UnionCountEngine::new(p, lim).unwrap())
        .collect();
    let row = |x: Option<i64>, en: Option<bool>, alt: Option<bool>| {
        Row::new(
            &s,
            vec![
                x.map_or(Value::Null, Value::BigInt),
                en.map_or(Value::Null, Value::Boolean),
                alt.map_or(Value::Null, Value::Boolean),
            ],
        )
        .unwrap()
    };
    let (a, h, n, z, b, phantom) = (
        row(Some(1), Some(true), Some(false)),
        row(Some(9), Some(false), Some(true)),
        row(None, Some(true), Some(false)),
        row(Some(7), None, Some(false)),
        row(Some(2), Some(true), Some(false)),
        row(Some(4), Some(true), Some(false)),
    );
    let epochs = [
        (
            vec![
                (a.clone(), 2),
                (h.clone(), 1),
                (n.clone(), 1),
                (z.clone(), 1),
            ],
            vec![(a.clone(), 1), (b.clone(), 1)],
        ),
        (vec![(a.clone(), -1)], vec![(a.clone(), 1)]),
        (vec![(h, -1), (n, -1), (z, -1)], vec![(b, -1)]),
        (vec![(a.clone(), -1)], vec![(a.clone(), -2)]),
    ];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (r, w) in d {
            *b.entry(r.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| match r.values() {
                [Value::Null] => format!("NULL:{w}"),
                [Value::BigInt(n)] => format!("{n}:{w}"),
                [key, Value::BigInt(n)] => format!(
                    "{}={n}:{w}",
                    match key {
                        Value::Null => "NULL".to_string(),
                        Value::BigInt(x) => x.to_string(),
                        _ => panic!("key"),
                    }
                ),
                _ => panic!("output"),
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 5];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    assert!(bags[..4].iter().all(|b| render(b) == "0:1"));
    assert!(bags[4].is_empty());
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    for (i, p) in plans.iter().enumerate() {
        assert_eq!(bags[i], evaluate(p, &empty, refs).unwrap());
    }
    let mut rb = BTreeMap::new();
    let mut sb = BTreeMap::new();
    let mut out = vec!["0|0:1|0:1|0:1|0:1|".into()];
    for (i, (dr, ds)) in epochs.iter().enumerate() {
        if i == 1 {
            for (idx, e) in engines.iter_mut().enumerate() {
                if idx == 1 {
                    continue;
                }
                let before = e.output().to_vec();
                assert_eq!(
                    e.apply_sources(
                        Epoch(1),
                        &[
                            (RelationId(1), &vec![(phantom.clone(), 1)]),
                            (RelationId(2), &vec![(a.clone(), -2)])
                        ]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(1));
                assert_eq!(e.output(), before);
            }
        }
        add(&mut rb, dr);
        add(&mut sb, ds);
        for (idx, e) in engines.iter_mut().enumerate() {
            let delta = if idx == 1 {
                e.apply_sources(Epoch(i as u64), &[(RelationId(1), dr)])
                    .unwrap()
            } else {
                e.apply_sources(Epoch(i as u64), &[(RelationId(1), dr), (RelationId(2), ds)])
                    .unwrap()
            };
            add(&mut bags[idx], delta);
            let src = Sources::from([
                (
                    RelationId(1),
                    rb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                ),
                (
                    RelationId(2),
                    sb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                ),
            ]);
            assert_eq!(bags[idx], evaluate(&plans[idx], &src, refs).unwrap());
        }
        out.push(format!(
            "{}|{}|{}|{}|{}|{}",
            i + 1,
            render(&bags[0]),
            render(&bags[1]),
            render(&bags[2]),
            render(&bags[3]),
            render(&bags[4])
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
                "0|0:1|0:1|0:1|0:1|",
                "1|4:1|4:1|5:1|1:1|NULL=0:1,1=3:1,2=1:1",
                "2|4:1|2:1|5:1|1:1|NULL=0:1,1=3:1,2=1:1",
                "3|3:1|2:1|3:1|0:1|1=3:1",
                "4|0:1|0:1|0:1|0:1|",
            ]
        );
    }
}
