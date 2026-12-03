//! Original SQL narrow UNION-join COUNT cuts, accumulated from engine deltas.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const QUERIES: [&str; 6] = [
    "SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k",
    "SELECT u.k, COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k GROUP BY u.k",
    "SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujr) u JOIN ujr t ON u.k = t.k",
    "SELECT u.k, COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujr) u JOIN ujr t ON u.k = t.k GROUP BY u.k",
    "SELECT COUNT(*) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.k",
    "SELECT COUNT(u.v) FROM (SELECT k, v FROM ujr UNION ALL SELECT k, v FROM ujs) u JOIN ujr t ON u.k = t.id",
];
fn cuts(ty: LogicalType, lo: i32, hi: i32) -> Vec<String> {
    let s = Schema::new(
        [(1, "k", false), (2, "id", false), (3, "v", true)]
            .into_iter()
            .map(|(id, name, nullable)| Field {
                id: FieldId(id),
                name: name.into(),
                data_type: ty,
                nullable,
            })
            .collect(),
    )
    .unwrap();
    let rel = [
        Relation {
            name: "ujr",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "ujs",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plans: Vec<_> = QUERIES
        .iter()
        .map(|q| bind_join(q, &rel).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, limits).unwrap())
        .collect();
    let value = |v: i32| match ty {
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(v).unwrap()),
        LogicalType::Integer => Value::Integer(v),
        _ => unreachable!(),
    };
    let row = |id, v: Option<i32>| {
        Row::new(&s, vec![value(lo), value(id), v.map_or(Value::Null, value)]).unwrap()
    };
    let a = row(1, Some(hi));
    let b = row(2, None);
    let rejected = row(3, Some(hi));
    let updates = [
        (vec![(a.clone(), 1)], vec![(b.clone(), 1)]),
        (vec![(a.clone(), 1)], vec![]),
        (vec![(a.clone(), -1)], vec![(b, -1)]),
        (vec![(a, -1)], vec![]),
    ];
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 6];
    for (e, bag) in engines.iter().zip(&mut bags) {
        for (r, w) in e.output() {
            *bag.entry(r.clone()).or_default() += w;
        }
    }
    let mut output = Vec::new();
    let mut record = |cut: usize, bags: &[BTreeMap<Row, i64>]| {
        for (i, bag) in bags.iter().enumerate() {
            if bag.is_empty() {
                output.push(format!("{cut}|{i}|empty"));
            } else {
                assert_eq!(bag.len(), 1);
                let (r, w) = bag.iter().next().unwrap();
                assert_eq!(*w, 1);
                let count = match r.values().last().unwrap() {
                    Value::BigInt(v) => *v,
                    _ => panic!("COUNT"),
                };
                if i == 1 || i == 3 {
                    assert_eq!(r.values()[0], value(lo));
                }
                output.push(format!("{cut}|{i}|{count}"));
            }
        }
    };
    record(0, &bags);
    for (i, (r, s)) in updates.iter().enumerate() {
        if i == 1 {
            let before = engines[0].output().to_vec();
            let invalid = vec![(row(1, Some(hi)), -2)];
            let valid = vec![(rejected.clone(), 1)];
            assert_eq!(
                engines[0].apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &invalid), (RelationId(2), &valid)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            let probe = vec![(rejected.clone(), -1)];
            let empty = vec![];
            assert_eq!(
                engines[0].apply_sources(
                    Epoch(1),
                    &[(RelationId(1), &empty), (RelationId(2), &probe)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engines[0].epoch(), Epoch(1));
            assert_eq!(engines[0].output(), before);
        }
        for (which, (engine, bag)) in engines.iter_mut().zip(&mut bags).enumerate() {
            let delta = if which != 2 && which != 3 {
                engine.apply_sources(Epoch(i as u64), &[(RelationId(1), r), (RelationId(2), s)])
            } else {
                engine.apply_sources(Epoch(i as u64), &[(RelationId(1), r)])
            }
            .unwrap();
            for (row, w) in delta {
                *bag.entry(row.clone()).or_default() += w;
            }
            bag.retain(|_, w| *w != 0);
        }
        record(i + 1, &bags);
    }
    output
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in QUERIES {
            println!("{q}");
        }
        return;
    }
    for (ty, name, lo, hi) in [
        (
            LogicalType::SmallInt,
            "smallint",
            i16::MIN.into(),
            i16::MAX.into(),
        ),
        (LogicalType::Integer, "integer", i32::MIN, i32::MAX),
    ] {
        for cut in cuts(ty, lo, hi) {
            println!("{name}|{cut}");
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn raw_expected() {
        for (ty, lo, hi) in [
            (LogicalType::SmallInt, i16::MIN.into(), i16::MAX.into()),
            (LogicalType::Integer, i32::MIN, i32::MAX),
        ] {
            assert_eq!(
                cuts(ty, lo, hi),
                [
                    "0|0|0",
                    "0|1|empty",
                    "0|2|0",
                    "0|3|empty",
                    "0|4|0",
                    "0|5|0",
                    "1|0|1",
                    "1|1|1",
                    "1|2|2",
                    "1|3|2",
                    "1|4|2",
                    "1|5|0",
                    "2|0|4",
                    "2|1|4",
                    "2|2|8",
                    "2|3|8",
                    "2|4|6",
                    "2|5|0",
                    "3|0|1",
                    "3|1|1",
                    "3|2|2",
                    "3|3|2",
                    "3|4|1",
                    "3|5|0",
                    "4|0|0",
                    "4|1|empty",
                    "4|2|0",
                    "4|3|empty",
                    "4|4|0",
                    "4|5|0"
                ]
            );
        }
    }
}
