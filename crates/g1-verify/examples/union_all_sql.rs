//! SQL-bound UNION and COUNT complete cuts, from actual incremental output.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Limits, UnionCountEngine};
use rock_sql::bind;
use std::collections::BTreeMap;

fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        let n = bag.entry(row.clone()).or_default();
        *n = n.checked_add(*weight).unwrap();
    }
    bag.retain(|_, weight| *weight != 0);
}
fn render(bag: &BTreeMap<Row, i64>) -> String {
    bag.iter()
        .map(|(row, weight)| {
            let value = match &row.values()[0] {
                Value::Null => "NULL".to_owned(),
                Value::BigInt(n) => n.to_string(),
                _ => panic!("expected bigint"),
            };
            (value, *weight)
        })
        .map(|(value, weight)| format!("{value}:{weight}"))
        .collect::<Vec<_>>()
        .join(",")
}
fn count(bag: &BTreeMap<Row, i64>) -> i64 {
    assert_eq!(bag.len(), 1);
    let (row, weight) = bag.iter().next().unwrap();
    assert_eq!(*weight, 1);
    let [Value::BigInt(n)] = row.values() else {
        panic!("expected count")
    };
    *n
}
fn cuts() -> Vec<String> {
    let field = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    };
    let schema = Schema::new(vec![field(1, "a"), field(2, "b")]).unwrap();
    let sql = "SELECT a AS v FROM union_items UNION ALL SELECT b AS v FROM union_items";
    let wrong = "SELECT a AS v FROM union_items UNION ALL SELECT a AS v FROM union_items";
    let count_sql = "SELECT COUNT(u.v) FROM (SELECT a AS v FROM union_items UNION ALL SELECT b AS v FROM union_items) AS u";
    let count_wrong = "SELECT COUNT(*) FROM (SELECT a AS v FROM union_items UNION ALL SELECT b AS v FROM union_items) AS u";
    let plan = bind(sql, "union_items", RelationId(1), schema.clone()).unwrap();
    let wrong_plan = bind(wrong, "union_items", RelationId(1), schema.clone()).unwrap();
    let count_plan = bind(count_sql, "union_items", RelationId(1), schema.clone()).unwrap();
    let count_wrong_plan = bind(count_wrong, "union_items", RelationId(1), schema.clone()).unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 32,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut engine = Engine::new(&plan, limits).unwrap();
    let mut bad = Engine::new(&wrong_plan, limits).unwrap();
    let mut agg = UnionCountEngine::new(&count_plan, limits).unwrap();
    let mut bad_agg = UnionCountEngine::new(&count_wrong_plan, limits).unwrap();
    let (mut bag, mut bad_bag, mut counts, mut bad_counts) = (
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
        BTreeMap::new(),
    );
    add(&mut bag, engine.output());
    add(&mut bad_bag, bad.output());
    add(&mut counts, agg.output());
    add(&mut bad_counts, bad_agg.output());
    let mut result = vec![format!("0|{}", render(&bag))];
    let mut count_result = vec![format!("c0|{}", count(&counts))];
    let row = |a: Option<i64>, b: Option<i64>| {
        Row::new(
            &schema,
            vec![
                a.map_or(Value::Null, Value::BigInt),
                b.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let history = [
        vec![(row(Some(1), None), 2), (row(Some(2), Some(5)), 1)],
        vec![
            (row(Some(1), None), -1),
            (row(Some(2), Some(5)), -1),
            (row(Some(3), Some(7)), 1),
        ],
        vec![(row(Some(1), None), -1), (row(Some(3), Some(7)), -1)],
    ];
    for (i, changes) in history.iter().enumerate() {
        let epoch = Epoch(i as u64);
        add(
            &mut bag,
            engine.apply(epoch, RelationId(1), changes).unwrap(),
        );
        add(
            &mut bad_bag,
            bad.apply(epoch, RelationId(1), changes).unwrap(),
        );
        add(
            &mut counts,
            agg.apply_sources(epoch, &[(RelationId(1), changes)])
                .unwrap(),
        );
        add(
            &mut bad_counts,
            bad_agg
                .apply_sources(epoch, &[(RelationId(1), changes)])
                .unwrap(),
        );
        result.push(format!("{}|{}", i + 1, render(&bag)));
        count_result.push(format!("c{}|{}", i + 1, count(&counts)));
        if i == 0 {
            result.push(format!("wrong|{}", render(&bad_bag)));
            count_result.push(format!("cwrong|{}", count(&bad_counts)));
        }
    }
    result.extend(count_result);
    result
}
fn main() {
    for cut in cuts() {
        println!("{cut}");
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn actual_cuts_match_raw_bags() {
        assert_eq!(
            super::cuts(),
            [
                "0|",
                "1|NULL:2,1:2,2:1,5:1",
                "wrong|1:4,2:2",
                "2|NULL:1,1:1,3:1,7:1",
                "3|",
                "c0|0",
                "c1|4",
                "cwrong|6",
                "c2|3",
                "c3|0"
            ]
        );
    }
}
