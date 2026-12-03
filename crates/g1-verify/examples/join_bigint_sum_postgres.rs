//! Literal SQL-bound joined BIGINT SUM complete cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 3] = [
    "SELECT l.k, SUM(r.v) AS total FROM l JOIN r ON l.k = r.k GROUP BY l.k",
    "SELECT SUM(r.v) AS total FROM l JOIN r ON l.k = r.k",
    "SELECT SUM(l.id) FROM l JOIN r ON l.k = r.k",
];
fn cuts() -> Vec<String> {
    let field = |id, name: &str, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    };
    let l = Schema::new(vec![field(1, "k", false), field(2, "id", false)]).unwrap();
    let r = Schema::new(vec![
        field(1, "k", false),
        field(2, "id", false),
        field(3, "v", true),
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
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, lim).unwrap())
        .collect();
    let left = |id| Row::new(&l, vec![Value::BigInt(1), Value::BigInt(id)]).unwrap();
    let right = |id, v: Option<i64>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(1),
                Value::BigInt(id),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let a = left(1);
    let b = left(2);
    let c = left(3);
    let min = right(1, Some(i64::MIN));
    let max = right(2, Some(i64::MAX));
    let null = right(3, None);
    let zero = right(4, Some(0));
    let updates = [
        (
            vec![(a.clone(), 1), (b.clone(), 1)],
            vec![(min.clone(), 1), (max.clone(), 1), (null.clone(), 1)],
        ),
        (
            vec![(a.clone(), -1), (c.clone(), 1)],
            vec![(min, -1), (zero.clone(), 1)],
        ),
        (vec![], vec![(max, -1)]),
        (vec![], vec![(zero, -1)]),
        (vec![(b, -1), (c, -1)], vec![(null, -1)]),
    ];
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 3];
    for (e, bag) in engines.iter().zip(&mut bags) {
        add(bag, e.output());
    }
    let mut out = Vec::new();
    record(&mut out, 0, &bags);
    for (i, (dl, dr)) in updates.iter().enumerate() {
        if i == 1 {
            let previous = engines[0].output().to_vec();
            let rejected = left(999);
            let good = vec![(rejected.clone(), 1)];
            let invalid = vec![(right(2, Some(i64::MAX)), -2)];
            assert_eq!(
                engines[0].apply(Epoch(1), &good, &invalid),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engines[0].epoch(), Epoch(1));
            assert_eq!(engines[0].output(), previous);
            assert_eq!(
                engines[0].apply(Epoch(1), &vec![(rejected, -1)], &vec![]),
                Err(Error::InvalidMultiplicity)
            );
        }
        for (e, bag) in engines.iter_mut().zip(&mut bags) {
            add(bag, e.apply(Epoch(i as u64), dl, dr).unwrap());
        }
        record(&mut out, i + 1, &bags);
    }
    out
}
fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, w) in delta {
        *bag.entry(row.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Numeric(n) => {
            assert_eq!(n.scale(), 0);
            n.to_string()
        }
        _ => panic!("SUM output"),
    }
}
fn record(out: &mut Vec<String>, cut: usize, bags: &[BTreeMap<Row, i64>]) {
    let grouped = bags[0]
        .iter()
        .map(|(row, w)| {
            assert_eq!(*w, 1);
            let [Value::BigInt(k), v] = row.values() else {
                panic!("group")
            };
            format!(
                "{k}:{}:{}",
                value(v),
                if *v == Value::Null { "NA" } else { "0" }
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let scalar = |bag: &BTreeMap<Row, i64>| {
        assert_eq!(bag.len(), 1);
        let (row, w) = bag.iter().next().unwrap();
        assert_eq!(*w, 1);
        value(&row.values()[0])
    };
    out.push(format!(
        "{cut}|{grouped}|{}|{}",
        scalar(&bags[1]),
        scalar(&bags[2])
    ));
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}");
        }
        return;
    }
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw() {
        let cuts = super::cuts();
        assert_eq!(
            cuts.iter()
                .map(|s| s.split('|').nth(1).unwrap())
                .collect::<Vec<_>>(),
            [
                "",
                "1:-2:0",
                "1:18446744073709551614:0",
                "1:0:0",
                "1:NULL:NA",
                ""
            ]
        );
        assert_eq!(
            cuts.iter()
                .map(|s| s.split('|').nth(2).unwrap())
                .collect::<Vec<_>>(),
            ["NULL", "-2", "18446744073709551614", "0", "NULL", "NULL"]
        );
        assert_ne!(cuts[1].split('|').nth(2), cuts[1].split('|').nth(3));
    }
}
