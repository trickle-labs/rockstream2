//! Original SQL narrow join cuts, accumulated from incremental deltas.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, JoinEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const PROJECTION: &str =
    "SELECT l.g, r.n FROM lefts l JOIN rights r ON l.k = r.k WHERE l.g = l.alt";
const GROUPED: &str = "SELECT l.g, COUNT(r.n) AS n FROM lefts l JOIN rights r ON l.k = r.k WHERE l.g = l.alt GROUP BY l.g";
const COMPUTED: &str = "SELECT l.g, COUNT(r.n) AS n FROM lefts l JOIN rights r ON (l.k = l.alt) = (r.k = r.alt) GROUP BY l.g";
const WRONG_KEY: &str = "SELECT l.g, COUNT(r.n) AS n FROM lefts l JOIN rights r ON l.k = r.alt WHERE l.g = l.alt GROUP BY l.g";
const WRONG_COUNT: &str = "SELECT l.g, COUNT(*) AS n FROM lefts l JOIN rights r ON l.k = r.k WHERE l.g = l.alt GROUP BY l.g";
fn add(b: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (row, weight) in changes {
        *b.entry(row.clone()).or_default() += weight;
    }
    b.retain(|_, weight| *weight != 0);
}
fn val(value: &Value) -> String {
    match value {
        Value::Null => "NULL".into(),
        Value::SmallInt(v) => v.to_string(),
        Value::Integer(v) => v.to_string(),
        Value::BigInt(v) => v.to_string(),
        _ => panic!("unexpected value"),
    }
}
fn cuts(ty: LogicalType, name: &str, lo: i32, hi: i32) -> Vec<String> {
    let schema = |names: [&str; 3]| {
        Schema::new(
            names
                .into_iter()
                .enumerate()
                .map(|(i, name)| Field {
                    id: FieldId(i as u64 + 1),
                    name: name.into(),
                    data_type: ty,
                    nullable: true,
                })
                .collect(),
        )
        .unwrap()
    };
    let left = schema(["k", "alt", "g"]);
    let right = schema(["k", "alt", "n"]);
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &right,
        },
    ];
    let plans: Vec<_> = [PROJECTION, GROUPED, COMPUTED, WRONG_KEY, WRONG_COUNT]
        .into_iter()
        .map(|sql| bind_join(sql, &relations).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 64,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut projection = JoinEngine::new(&plans[0], limits).unwrap();
    let mut engines: Vec<_> = plans[1..]
        .iter()
        .map(|p| JoinCountEngine::new(p, limits).unwrap())
        .collect();
    let mk = |schema: &Schema, a: Option<i32>, b: Option<i32>, c: Option<i32>| {
        Row::new(
            schema,
            [a, b, c]
                .into_iter()
                .map(|x| match (ty, x) {
                    (_, None) => Value::Null,
                    (LogicalType::SmallInt, Some(v)) => Value::SmallInt(i16::try_from(v).unwrap()),
                    (LogicalType::Integer, Some(v)) => Value::Integer(v),
                    _ => unreachable!(),
                })
                .collect(),
        )
        .unwrap()
    };
    let a = mk(&left, Some(lo), Some(lo), Some(lo));
    let b = mk(&left, Some(hi), Some(hi), Some(hi));
    let c = mk(&left, Some(1), Some(0), Some(0));
    let d = mk(&left, None, Some(0), Some(0));
    let e = mk(&left, Some(0), None, Some(0));
    let f = mk(&left, Some(1), Some(1), Some(1));
    let x = mk(&right, Some(lo), Some(lo), Some(lo));
    let y = mk(&right, Some(hi), Some(hi), None);
    let z = mk(&right, Some(1), Some(1), Some(1));
    let w = mk(&right, Some(1), Some(0), Some(1));
    let n = mk(&right, None, Some(0), Some(0));
    let q = mk(&right, Some(0), None, Some(hi));
    let h = mk(&right, Some(hi), Some(hi), Some(hi));
    let updates = [
        (
            vec![
                (a.clone(), 2),
                (b.clone(), 1),
                (c.clone(), 1),
                (d.clone(), 1),
                (e.clone(), 1),
            ],
            vec![
                (x.clone(), 2),
                (y.clone(), 1),
                (z.clone(), 1),
                (w.clone(), 1),
                (n.clone(), 1),
                (q.clone(), 1),
            ],
        ),
        (
            vec![(a.clone(), -1)],
            vec![(x.clone(), -1), (y, -1), (h.clone(), 1)],
        ),
        (vec![(c, -1), (f.clone(), 1)], vec![(w, -1)]),
        (
            vec![(a.clone(), -1), (b, -1), (f, -1), (d, -1), (e, -1)],
            vec![(x.clone(), -1), (h, -1), (z, -1), (n, -1), (q, -1)],
        ),
    ];
    let rejected_l = mk(&left, Some(123), Some(123), Some(123));
    let rejected_r = mk(&right, Some(124), Some(124), Some(124));
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 5];
    for (e, b) in engines.iter().zip(&mut bags[1..]) {
        add(b, e.output());
    }
    let mut out = Vec::new();
    let mut record = |cut: usize, bags: &[BTreeMap<Row, i64>]| {
        for (i, bag) in bags.iter().enumerate() {
            for (row, weight) in bag {
                let v = row.values().iter().map(val).collect::<Vec<_>>().join("|");
                let suffix = if i == 0 {
                    format!("{v}|{weight}")
                } else {
                    assert_eq!(*weight, 1);
                    v
                };
                out.push(format!(
                    "{name}|{cut}|{}|{suffix}",
                    [
                        "projection",
                        "grouped",
                        "computed",
                        "wrong_key",
                        "wrong_count"
                    ][i]
                ));
            }
        }
    };
    record(0, &bags);
    for (i, (ld, rd)) in updates.iter().enumerate() {
        if i == 1 {
            let before = engines[0].output().to_vec();
            assert_eq!(
                engines[0].apply(
                    Epoch(1),
                    &vec![(rejected_l.clone(), 1)],
                    &vec![(x.clone(), -3)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(
                engines[0].apply(Epoch(1), &vec![(rejected_l.clone(), -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(
                engines[0].apply(
                    Epoch(1),
                    &vec![(rejected_l.clone(), -1)],
                    &vec![(rejected_r.clone(), 1)]
                ),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(
                engines[0].apply(Epoch(1), &vec![], &vec![(rejected_r.clone(), -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engines[0].epoch(), Epoch(1));
            assert_eq!(engines[0].output(), before);
        }
        add(
            &mut bags[0],
            projection.apply(Epoch(i as u64), ld, rd).unwrap(),
        );
        for (engine, bag) in engines.iter_mut().zip(&mut bags[1..]) {
            add(bag, engine.apply(Epoch(i as u64), ld, rd).unwrap());
        }
        if i == 1 {
            let mut replay = JoinCountEngine::new(&plans[1], limits).unwrap();
            replay
                .apply(Epoch(0), &updates[0].0, &updates[0].1)
                .unwrap();
            replay.apply(Epoch(1), ld, rd).unwrap();
            assert_eq!(engines[0].epoch(), replay.epoch());
            assert_eq!(engines[0].output(), replay.output());
        }
        record(i + 1, &bags);
    }
    out.sort();
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for sql in [PROJECTION, GROUPED, COMPUTED, WRONG_KEY, WRONG_COUNT] {
            println!("{sql}");
        }
        return;
    }
    for line in cuts(
        LogicalType::SmallInt,
        "smallint",
        i16::MIN.into(),
        i16::MAX.into(),
    )
    .into_iter()
    .chain(cuts(LogicalType::Integer, "integer", i32::MIN, i32::MAX))
    {
        println!("{line}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn endpoint_bags() {
        for (ty, name, lo, hi) in [
            (
                LogicalType::SmallInt,
                "smallint",
                i16::MIN.into(),
                i16::MAX.into(),
            ),
            (LogicalType::Integer, "integer", i32::MIN, i32::MAX),
        ] {
            let out = cuts(ty, name, lo, hi);
            for expected in [
                format!("{name}|1|grouped|{lo}|4"),
                format!("{name}|1|grouped|0|2"),
                format!("{name}|1|grouped|{hi}|0"),
                format!("{name}|2|grouped|{lo}|1"),
                format!("{name}|3|grouped|1|1"),
            ] {
                assert!(out.contains(&expected), "{expected}");
            }
            assert!(
                !out.iter().any(|s| s.starts_with(&format!("{name}|0|"))
                    || s.starts_with(&format!("{name}|4|")))
            );
        }
    }
}
