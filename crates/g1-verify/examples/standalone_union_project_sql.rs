//! Independent original SQL Project(UNION ALL); current binder is fenced.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
use rock_sql::{Relation, bind_relations};
use std::collections::BTreeMap;
const SQL: [&str; 5] = [
    "SELECT u.v,u.k,u.v FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u",
    "SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u",
    "SELECT u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM r) u",
    "SELECT u.k,u.v,u.k FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u",
    "SELECT v,k,v FROM r",
];
fn cuts() -> Vec<String> {
    let f = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    };
    let s = Schema::new(vec![f(1, "k"), f(2, "v")]).unwrap();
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
    let plans: Vec<_> = SQL[..4]
        .iter()
        .map(|q| bind_relations(q, &rel).expect("binder must admit final UNION projection"))
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let mut engines: Vec<_> = plans.iter().map(|p| Engine::new(p, lim).unwrap()).collect();
    let row = |k: Option<i64>, v: Option<i64>| {
        Row::new(
            &s,
            vec![
                k.map_or(Value::Null, Value::BigInt),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let (a, b, c, d, e) = (
        row(Some(7), Some(5)),
        row(None, Some(6)),
        row(Some(8), None),
        row(Some(9), Some(2)),
        row(Some(7), Some(3)),
    );
    let epochs = [
        (
            vec![(a.clone(), 2), (b.clone(), 1)],
            vec![(a.clone(), 1), (c.clone(), 1)],
        ),
        (
            vec![(a.clone(), -1), (d.clone(), 1)],
            vec![(a.clone(), -1), (e.clone(), 1)],
        ),
        (vec![(a, -1), (b, -1), (d, -1)], vec![(c, -1), (e, -1)]),
    ];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (r, w) in d {
            *b.entry(r.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| {
                let v = r
                    .values()
                    .iter()
                    .map(|v| match v {
                        Value::Null => "NULL".into(),
                        Value::BigInt(n) => n.to_string(),
                        _ => panic!("BIGINT"),
                    })
                    .collect::<Vec<_>>()
                    .join(":");
                format!("{v}:{w}")
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 4];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    assert!(bags.iter().all(BTreeMap::is_empty));
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    for (i, p) in plans.iter().enumerate() {
        assert_eq!(bags[i], evaluate(p, &empty, refs).unwrap());
    }
    let mut rb = BTreeMap::new();
    let mut sb = BTreeMap::new();
    let mut out = vec!["0||||".into()];
    for (i, (dr, ds)) in epochs.iter().enumerate() {
        if i == 1 {
            for (idx, e) in engines.iter_mut().enumerate() {
                if idx == 2 {
                    continue;
                }
                let before = e.output().to_vec();
                let br = vec![(epochs[1].0[1].0.clone(), 1)];
                let bs = vec![(epochs[0].1[0].0.clone(), -2)];
                assert_eq!(
                    e.apply_sources(Epoch(1), &[(RelationId(1), &br), (RelationId(2), &bs)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(1));
                assert_eq!(e.output(), before);
            }
        }
        add(&mut rb, dr);
        add(&mut sb, ds);
        for (idx, e) in engines.iter_mut().enumerate() {
            let delta = if idx == 2 {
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
                "0||||",
                "1|NULL:8:NULL:1,5:7:5:3,6:NULL:6:1|NULL:1,7:3,8:1|NULL:2,7:4|NULL:6:NULL:1,7:5:7:3,8:NULL:8:1",
                "2|NULL:8:NULL:1,2:9:2:1,3:7:3:1,5:7:5:1,6:NULL:6:1|NULL:1,7:2,8:1,9:1|NULL:2,7:2,9:2|NULL:6:NULL:1,7:3:7:1,7:5:7:1,8:NULL:8:1,9:2:9:1",
                "3||||"
            ]
        );
    }
}
