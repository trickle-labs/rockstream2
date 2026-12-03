//! Original SQL for projected UNION-role joins; currently binder-fenced.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, Limits, UnionJoinEngine};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 5] = [
    "SELECT u.k FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM s) u JOIN r t ON u.k=t.k",
    "SELECT u.k FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM r) u JOIN r t ON u.k=t.k",
    "SELECT t.id,u.k,t.id FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM s) u JOIN r t ON u.k=t.k",
    "SELECT u.k FROM (SELECT k,id FROM r UNION ALL SELECT k,id FROM s) u JOIN r t ON u.id=t.id",
    "SELECT a.k FROM r a JOIN r t ON a.k=t.k",
];
fn cuts() -> Vec<String> {
    let f = |id, name: &str, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    };
    let s = Schema::new(vec![f(1, "k", true), f(2, "id", false)]).unwrap();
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
        .map(|q| bind_join(q, &rel).expect("binder must admit bounded UNION projection"))
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| UnionJoinEngine::new(p, lim).unwrap())
        .collect();
    let row = |k: Option<i64>, id| {
        Row::new(
            &s,
            vec![k.map_or(Value::Null, Value::BigInt), Value::BigInt(id)],
        )
        .unwrap()
    };
    let (a, b, c, d, e, rnull, snull) = (
        row(Some(7), 1),
        row(Some(7), 2),
        row(Some(7), 3),
        row(Some(7), 4),
        row(Some(8), 5),
        row(None, 9),
        row(None, 8),
    );
    let epochs = [
        (
            vec![(a.clone(), 1), (b.clone(), 1), (rnull.clone(), 1)],
            vec![(c.clone(), 1), (snull.clone(), 1)],
        ),
        (
            vec![(a, -1), (d.clone(), 1)],
            vec![(c.clone(), -1), (e.clone(), 1)],
        ),
        (
            vec![(b, -1), (d, -1), (rnull, -1)],
            vec![(e, -1), (snull, -1)],
        ),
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
                let values = r
                    .values()
                    .iter()
                    .map(|v| match v {
                        Value::BigInt(n) => n.to_string(),
                        Value::Null => "NULL".into(),
                        _ => panic!("BIGINT"),
                    })
                    .collect::<Vec<_>>()
                    .join(":");
                format!("{values}:{w}")
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 4];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    assert!(bags.iter().all(BTreeMap::is_empty));
    let mut out = vec!["0||||".into()];
    let mut rb = BTreeMap::new();
    let mut sb = BTreeMap::new();
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    for (i, p) in plans.iter().enumerate() {
        assert_eq!(bags[i], evaluate(p, &empty, refs).unwrap());
    }
    for (i, (dr, ds)) in epochs.iter().enumerate() {
        if i == 1 {
            for (idx, e) in engines.iter_mut().enumerate() {
                if idx == 1 {
                    continue;
                }
                let before = e.output().to_vec();
                let br = vec![(epochs[1].0[1].0.clone(), 1)];
                let bs = vec![(c.clone(), -2)];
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
            let d = if idx == 1 {
                e.apply_sources(Epoch(i as u64), &[(RelationId(1), dr)])
                    .unwrap()
            } else {
                e.apply_sources(Epoch(i as u64), &[(RelationId(1), dr), (RelationId(2), ds)])
                    .unwrap()
            };
            add(&mut bags[idx], d);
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
                "1|7:6|7:8|1:7:1:3,2:7:2:3|NULL:1,7:2",
                "2|7:4|7:8|2:7:2:2,4:7:4:2|NULL:1,7:2",
                "3||||"
            ]
        );
    }
}
