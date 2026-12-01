//! Seeded two-source join snapshots compared independently with PostgreSQL.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

type Key = (Option<i64>, i64);
type Bag = BTreeMap<Key, i64>;
const QUERY: &str = "SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id";
const FIXTURE: &str = include_str!("../../../fixtures/g1-join-pg/snapshots.csv");
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn snapshots() -> Vec<(Bag, Bag)> {
    let mut cuts = vec![(Bag::new(), Bag::new()); 9];
    for line in FIXTURE
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
    {
        let fields: Vec<_> = line.split(',').collect();
        assert_eq!(fields.len(), 5);
        let cut: usize = fields[0].parse().unwrap();
        let key = if fields[2] == "N" {
            None
        } else {
            Some(fields[2].parse().unwrap())
        };
        let value = fields[3].parse().unwrap();
        let weight: i64 = fields[4].parse().unwrap();
        assert!(weight > 0);
        let bag = match fields[1] {
            "L" => &mut cuts[cut].0,
            "R" => &mut cuts[cut].1,
            _ => panic!("side"),
        };
        assert!(bag.insert((key, value), weight).is_none());
    }
    cuts
}
fn row(schema: &Schema, (key, value): Key) -> Row {
    Row::new(
        schema,
        vec![key.map_or(Value::Null, Value::BigInt), Value::BigInt(value)],
    )
    .unwrap()
}
fn delta(schema: &Schema, old: &Bag, new: &Bag) -> Vec<(Row, i64)> {
    let mut changes = new.clone();
    for (key, n) in old {
        *changes.entry(*key).or_default() -= n;
    }
    changes
        .into_iter()
        .filter(|(_, n)| *n != 0)
        .map(|(k, n)| (row(schema, k), n))
        .collect()
}
fn raw(left: &Bag, right: &Bag) -> BTreeMap<(i64, i64), i64> {
    let mut result = BTreeMap::new();
    for (&(lk, lv), &lw) in left {
        for (&(rk, rv), &rw) in right {
            if lk.is_some() && lk == rk {
                *result.entry((lv, rv)).or_default() += lw * rw;
            }
        }
    }
    result
}
fn transcript() -> Vec<String> {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plan = bind_join(QUERY, &relations).unwrap();
    let mut engine = JoinEngine::new(
        &plan,
        Limits {
            input_rows: 64,
            state_rows: 128,
            output_rows: 128,
            bytes: 8_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut left = Bag::new();
    let mut right = Bag::new();
    let mut observed: BTreeMap<(i64, i64), i64> = BTreeMap::new();
    let mut lines = Vec::new();
    for (cut, (next_left, next_right)) in snapshots().into_iter().enumerate() {
        if cut > 0 {
            let dl = delta(&s, &left, &next_left);
            let dr = delta(&s, &right, &next_right);
            let epoch = Epoch((cut - 1) as u64);
            if cut == 2 {
                assert_eq!(
                    engine.apply(epoch, &vec![(row(&s, (Some(99), 99)), -1)], &dr),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engine.epoch(), epoch);
            }
            for (r, weight) in engine.apply(epoch, &dl, &dr).unwrap() {
                let [Value::BigInt(a), Value::BigInt(b)] = r.values() else {
                    panic!("joined row")
                };
                *observed.entry((*a, *b)).or_default() += weight;
            }
            observed.retain(|_, n| *n != 0);
            assert!(observed.values().all(|n| *n > 0));
        }
        assert_eq!(observed, raw(&next_left, &next_right));
        let records = observed
            .iter()
            .map(|((a, b), n)| format!("{a}:{b}:{n}"))
            .collect::<Vec<_>>()
            .join(",");
        lines.push(format!("{cut}|{records}"));
        left = next_left;
        right = next_right;
    }
    lines
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{QUERY}");
    } else {
        for line in transcript() {
            println!("{line}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_first_cut_and_seeded_cuts() {
        let cuts = super::transcript();
        assert_eq!(cuts.len(), 9);
        assert_eq!(cuts[0], "0|");
        assert_eq!(cuts[1], "1|10:100:6");
        let snapshots = super::snapshots();
        assert!(
            snapshots
                .iter()
                .any(|(l, r)| l.keys().chain(r.keys()).any(|(k, _)| k.is_none()))
        );
        assert!(
            snapshots
                .iter()
                .any(|(l, r)| l.values().chain(r.values()).any(|n| *n > 1))
        );
        assert!(
            snapshots
                .windows(2)
                .any(|w| w[0].0 != w[1].0 && w[0].1 != w[1].1)
        );
        assert!(snapshots.windows(2).any(|w| {
            w[0].0.iter().any(|(k, n)| w[1].0.get(k).unwrap_or(&0) < n)
                || w[0].1.iter().any(|(k, n)| w[1].1.get(k).unwrap_or(&0) < n)
        }));
    }
}
