//! Distinct physical-source SQL UNION and COUNT complete cuts.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits, UnionCountEngine};
use rock_sql::{Relation, bind_relations};
use std::collections::BTreeMap;
fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        let n = bag.entry(row.clone()).or_default();
        *n = n.checked_add(*weight).unwrap();
    }
    bag.retain(|_, n| *n != 0);
}
fn render(bag: &BTreeMap<Row, i64>) -> String {
    bag.iter()
        .map(|(row, n)| {
            let v = match &row.values()[0] {
                Value::Null => "NULL".to_owned(),
                Value::BigInt(n) => n.to_string(),
                _ => panic!("BIGINT"),
            };
            format!("{v}:{n}")
        })
        .collect::<Vec<_>>()
        .join(",")
}
fn count(bag: &BTreeMap<Row, i64>) -> i64 {
    assert_eq!(bag.len(), 1);
    let (row, n) = bag.iter().next().unwrap();
    assert_eq!(*n, 1);
    let [Value::BigInt(value)] = row.values() else {
        panic!("COUNT")
    };
    *value
}
fn cuts() -> Vec<String> {
    let f = |id, name: &str, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    };
    // Overlapping physical FieldIds are intentionally resolved by source schema.
    let left = Schema::new(vec![f(1, "a", false), f(2, "other", false)]).unwrap();
    let right = Schema::new(vec![f(1, "b", true), f(2, "other", false)]).unwrap();
    let relations = [
        Relation {
            name: "left_items",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "right_items",
            id: RelationId(2),
            schema: &right,
        },
    ];
    let sql = "SELECT x.a AS v FROM left_items x UNION ALL SELECT y.b FROM right_items y";
    let wrong = "SELECT x.a AS v FROM left_items x UNION ALL SELECT y.other FROM right_items y";
    let count_sql = "SELECT COUNT(u.v) FROM (SELECT x.a AS v FROM left_items x UNION ALL SELECT y.b FROM right_items y) u";
    let count_wrong = "SELECT COUNT(*) FROM (SELECT x.a AS v FROM left_items x UNION ALL SELECT y.b FROM right_items y) u";
    let plan = bind_relations(sql, &relations).unwrap();
    let bad_plan = bind_relations(wrong, &relations).unwrap();
    assert!(plan.schema().fields()[0].nullable);
    let cp = bind_relations(count_sql, &relations).unwrap();
    let bad_cp = bind_relations(count_wrong, &relations).unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 32,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut e = Engine::new(&plan, limits).unwrap();
    let mut bad = Engine::new(&bad_plan, limits).unwrap();
    let mut c = UnionCountEngine::new(&cp, limits).unwrap();
    let mut bad_c = UnionCountEngine::new(&bad_cp, limits).unwrap();
    let (mut bag, mut bad_bag, mut counts, mut bad_counts) = (
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
    );
    add(&mut bag, e.output());
    add(&mut bad_bag, bad.output());
    add(&mut counts, c.output());
    add(&mut bad_counts, bad_c.output());
    let mut outputs = vec![format!("0|{}", render(&bag))];
    let mut cs = vec![format!("c0|{}", count(&counts))];
    let l = |a, other| Row::new(&left, vec![Value::BigInt(a), Value::BigInt(other)]).unwrap();
    let r = |b: Option<i64>, other| {
        Row::new(
            &right,
            vec![b.map_or(Value::Null, Value::BigInt), Value::BigInt(other)],
        )
        .unwrap()
    };
    let history = [
        (
            vec![(l(1, 9), 2), (l(2, 8), 1)],
            vec![(r(None, 7), 1), (r(Some(2), 6), 1)],
        ),
        (
            vec![(l(1, 9), -1), (l(3, 9), 1)],
            vec![(r(None, 7), -1), (r(Some(3), 7), 1)],
        ),
        (
            vec![(l(1, 9), -1), (l(2, 8), -1), (l(3, 9), -1)],
            vec![(r(Some(2), 6), -1), (r(Some(3), 7), -1)],
        ),
    ];
    for (i, (lchanges, rchanges)) in history.iter().enumerate() {
        let epoch = Epoch(i as u64);
        if i == 1 {
            let invalid = vec![(r(None, 7), -2)];
            let empty = vec![];
            let old_e = e.output().to_vec();
            let old_c = c.output().to_vec();
            assert_eq!(
                e.apply_sources(epoch, &[(RelationId(1), &empty), (RelationId(2), &invalid)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(
                c.apply_sources(epoch, &[(RelationId(1), &empty), (RelationId(2), &invalid)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(e.epoch(), epoch);
            assert_eq!(c.epoch(), epoch);
            assert_eq!(e.output(), old_e);
            assert_eq!(c.output(), old_c);
        }
        let batches = [(RelationId(1), lchanges), (RelationId(2), rchanges)];
        add(&mut bag, e.apply_sources(epoch, &batches).unwrap());
        add(&mut bad_bag, bad.apply_sources(epoch, &batches).unwrap());
        add(&mut counts, c.apply_sources(epoch, &batches).unwrap());
        add(
            &mut bad_counts,
            bad_c.apply_sources(epoch, &batches).unwrap(),
        );
        outputs.push(format!("{}|{}", i + 1, render(&bag)));
        cs.push(format!("c{}|{}", i + 1, count(&counts)));
        if i == 0 {
            outputs.push(format!("wrong|{}", render(&bad_bag)));
            cs.push(format!("cwrong|{}", count(&bad_counts)));
        }
    }
    outputs.extend(cs);
    outputs
}
fn main() {
    for c in cuts() {
        println!("{c}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_complete_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|",
                "1|NULL:1,1:2,2:2",
                "wrong|1:2,2:1,6:1,7:1",
                "2|1:1,2:2,3:2",
                "3|",
                "c0|0",
                "c1|4",
                "cwrong|5",
                "c2|5",
                "c3|0"
            ]
        );
    }
}
