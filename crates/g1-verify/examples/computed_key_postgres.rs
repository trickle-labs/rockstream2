//! Original SQL total computed join key COUNT through the incremental engine.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: &str = "SELECT COUNT(*) FROM lefts l JOIN rights r ON (l.v > 0) = r.enabled";
fn field(id: u64, name: &str, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    }
}
fn cuts() -> Vec<String> {
    let l = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "v", LogicalType::BigInt, true),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "enabled", LogicalType::Boolean, true),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(SQL, &rel).unwrap();
    let lr = |id, v: Option<i64>| {
        Row::new(
            &l,
            vec![Value::BigInt(id), v.map_or(Value::Null, Value::BigInt)],
        )
        .unwrap()
    };
    let rr = |id, v: Option<bool>| {
        Row::new(
            &r,
            vec![Value::BigInt(id), v.map_or(Value::Null, Value::Boolean)],
        )
        .unwrap()
    };
    let a = lr(1, Some(1));
    let b = lr(2, Some(-1));
    let n = lr(3, None);
    let x = rr(1, Some(true));
    let y = rr(2, Some(false));
    let cuts = [
        (
            vec![(a.clone(), 2), (b, 1), (n, 1)],
            vec![(x.clone(), 3), (y, 1)],
        ),
        (vec![(a, -1)], vec![(x, -1)]),
    ];
    let mut e = JoinCountEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let mut bag = BTreeMap::<Row, i64>::new();
    let mut out = Vec::new();
    let mut record = |cut, changes: &[(Row, i64)]| {
        for (r, w) in changes {
            *bag.entry(r.clone()).or_default() += w;
        }
        bag.retain(|_, n| *n != 0);
        let rows = bag
            .iter()
            .map(|(r, n)| {
                let [Value::BigInt(v)] = r.values() else {
                    panic!("COUNT output")
                };
                format!("{v}:{n}")
            })
            .collect::<Vec<_>>()
            .join(",");
        out.push(format!("{cut}|{rows}"));
    };
    record(0, e.output());
    for (i, (l, r)) in cuts.into_iter().enumerate() {
        record(i + 1, e.apply(Epoch(i as u64), &l, &r).unwrap());
    }
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
        return;
    }
    for line in cuts() {
        println!("{line}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_expected_cuts() {
        assert_eq!(super::cuts(), ["0|0:1", "1|7:1", "2|3:1"]);
    }
}
