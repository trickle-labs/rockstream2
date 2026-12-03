//! Independent raw cuts for SQL UNION-role JOIN followed by ordered stages.
use rock_algebra::{Node, Plan};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const QUERIES: [&str; 3] = [
    "SELECT COUNT(d.v) FROM (SELECT u.v AS v, t.id AS rid FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k WHERE t.id>0) d WHERE d.rid>0",
    "SELECT COUNT(d.v) FROM (SELECT t.v AS v, t.id AS rid FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r t ON u.k=t.k WHERE t.id>0) d WHERE d.rid>0",
    "SELECT COUNT(t.x) FROM (SELECT u.v + 1 AS x FROM (SELECT k,v FROM r UNION ALL SELECT k,v FROM s) u JOIN r z ON u.k=z.k WHERE z.v > 0) t WHERE t.x > 1",
];

fn sources(plan: &Plan, out: &mut Vec<RelationId>) {
    match plan.node() {
        Node::Source(id) => out.push(*id),
        Node::Project { input, .. } | Node::Filter { input, .. } | Node::Count { input, .. } => {
            sources(input, out)
        }
        Node::InnerJoin { left, right, .. } | Node::UnionAll { left, right } => {
            sources(left, out);
            sources(right, out);
        }
        node => panic!("unexpected plan node: {node:?}"),
    }
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in QUERIES {
            println!("{q}");
        }
        return;
    }
    let schema = Schema::new(
        ["k", "id", "v"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Field {
                id: FieldId(i as u64 + 1),
                name: name.into(),
                data_type: LogicalType::BigInt,
                nullable: name == "v",
            })
            .collect(),
    )
    .unwrap();
    let relations = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &schema,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &schema,
        },
    ];
    let limits = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let row = |id, v: Option<i64>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(1),
                Value::BigInt(id),
                v.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let (a, b, c) = (row(1, Some(10)), row(2, None), row(3, Some(20)));
    let batches = [
        (vec![(a.clone(), 1), (b.clone(), 1)], vec![(c.clone(), 1)]),
        (vec![(a.clone(), 1)], vec![(c, -1)]),
        (vec![(a, -2), (b, -1)], vec![]),
    ];
    let expected = [[0, 4, 6, 0], [0, 3, 6, 0], [0, 2, 4, 0]];
    for (i, sql) in QUERIES.iter().enumerate() {
        let plan = bind_join(sql, &relations).unwrap();
        let mut ids = Vec::new();
        sources(&plan, &mut ids);
        assert_eq!(ids, [RelationId(1), RelationId(2), RelationId(1)]);
        let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
        let mut bag = BTreeMap::<Row, i64>::new();
        for cut in 0..4 {
            let delta = if cut == 0 {
                engine.output()
            } else {
                let (r, s) = &batches[cut - 1];
                engine
                    .apply_sources(
                        Epoch((cut - 1) as u64),
                        &[(RelationId(1), r), (RelationId(2), s)],
                    )
                    .unwrap()
            };
            for (row, weight) in delta {
                *bag.entry(row.clone()).or_default() += weight;
            }
            bag.retain(|_, weight| *weight != 0);
            let want = Row::new(plan.schema(), vec![Value::BigInt(expected[i][cut])]).unwrap();
            assert_eq!(bag, BTreeMap::from([(want, 1)]), "query {i} cut {cut}");
            println!("{cut}|{i}|{}", expected[i][cut]);
        }
    }
}
