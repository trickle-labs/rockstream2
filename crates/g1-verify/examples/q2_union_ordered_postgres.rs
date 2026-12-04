//! SQL Q2: UNION-role ordered aggregates, actual deltas and independent cuts.
use rock_algebra::{Node, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 6] = [
    "SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k GROUP BY u.k",
    "SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.other GROUP BY u.k",
    "SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>1) u JOIN r t ON u.k=t.k GROUP BY u.k",
    "SELECT u.k, COUNT(u.amount) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k GROUP BY u.k",
    "SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k WHERE u.x>0 GROUP BY u.k",
    "SELECT u.k, COUNT(u.x+1) AS n, SUM(u.amount) AS total FROM (SELECT k,x,amount FROM s WHERE enabled UNION ALL SELECT k,x,amount FROM s WHERE x>0) u JOIN r t ON u.k=t.k WHERE u.x>1 GROUP BY u.k",
];
fn sources(p: &Plan, out: &mut Vec<RelationId>) {
    match p.node() {
        Node::Source(id) => out.push(*id),
        Node::Project { input, .. }
        | Node::Filter { input, .. }
        | Node::OrderedAggregates { input, .. } => sources(input, out),
        Node::InnerJoin { left, right, .. } | Node::UnionAll { left, right } => {
            sources(left, out);
            sources(right, out)
        }
        node => panic!("unexpected {node:?}"),
    }
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn render(b: &BTreeMap<Row, i64>) -> String {
    b.iter()
        .map(|(r, w)| {
            assert_eq!(*w, 1);
            let [Value::BigInt(k), Value::BigInt(n), Value::Numeric(v)] = r.values() else {
                panic!()
            };
            assert_eq!(v.scale(), 2);
            format!("{k}:{n}:{v}")
        })
        .collect::<Vec<_>>()
        .join(",")
}
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let s = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(d)),
        f(4, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "other", LogicalType::BigInt),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "s",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plans: Vec<_> = SQL.iter().map(|q| bind_join(q, &rel).unwrap()).collect();
    for p in &plans {
        let mut ids = Vec::new();
        sources(p, &mut ids);
        assert_eq!(ids, [RelationId(1), RelationId(1), RelationId(2)]);
    }
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::new(); SQL.len()];
    for (i, e) in engines.iter().enumerate() {
        add(&mut bags[i], e.output());
    }
    let left = |k, x, cents| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                x,
                Value::Decimal(Decimal::new(d, cents).unwrap()),
                Value::Boolean(true),
            ],
        )
        .unwrap()
    };
    let right = Row::new(&r, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let a = left(1, Value::BigInt(1), 200);
    let b = left(2, Value::BigInt(4), 500);
    let n = left(1, Value::Null, 300);
    let z = left(1, Value::BigInt(0), 400);
    let bad = left(1, Value::BigInt(i64::MAX), 400);
    let epochs = [
        (
            vec![(a.clone(), 1), (b.clone(), 1)],
            vec![(right.clone(), 1)],
        ),
        (vec![(a, -1), (n.clone(), 1)], vec![(right.clone(), 1)]),
        (
            vec![(n.clone(), -1), (z.clone(), 1)],
            vec![(right.clone(), 1)],
        ),
        (vec![(b, -1), (z, -1)], vec![(right, -3)]),
    ];
    let (mut sb, mut rb) = (BTreeMap::new(), BTreeMap::new());
    let mut lines = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (ls, rs) = &epochs[cut - 1];
            if cut == 3 {
                let before = engines[0].output().to_vec();
                let invalid = vec![(left(1, Value::BigInt(7), 100), -1)];
                let empty = vec![];
                let filtered_before = engines[4].output().to_vec();
                let filtered_overflow = vec![(bad.clone(), 1)];
                assert_eq!(
                    engines[4]
                        .apply_sources(
                            Epoch(2),
                            &[(RelationId(1), &filtered_overflow), (RelationId(2), &empty),]
                        )
                        .err(),
                    Some(Error::Overflow)
                );
                assert_eq!(engines[4].epoch(), Epoch(2));
                assert_eq!(engines[4].output(), filtered_before);
                assert_eq!(
                    engines[0].apply_sources(
                        Epoch(2),
                        &[(RelationId(1), &invalid), (RelationId(2), &empty)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                let overflow = vec![(n.clone(), -1), (bad.clone(), 1)];
                assert_eq!(
                    engines[0].apply_sources(
                        Epoch(2),
                        &[(RelationId(1), &overflow), (RelationId(2), rs)]
                    ),
                    Err(Error::Overflow)
                );
                assert_eq!(engines[0].epoch(), Epoch(2));
                assert_eq!(engines[0].output(), before);
                let absent = vec![(bad.clone(), -1)];
                let excessive = vec![(rs[0].0.clone(), -3)];
                assert_eq!(
                    engines[0].apply_sources(
                        Epoch(2),
                        &[(RelationId(1), &absent), (RelationId(2), &empty)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    engines[0].apply_sources(
                        Epoch(2),
                        &[(RelationId(1), &empty), (RelationId(2), &excessive)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
            }
            add(&mut sb, ls);
            add(&mut rb, rs);
            for (i, e) in engines.iter_mut().enumerate() {
                add(
                    &mut bags[i],
                    e.apply_sources(
                        Epoch((cut - 1) as u64),
                        &[(RelationId(1), ls), (RelationId(2), rs)],
                    )
                    .unwrap(),
                );
            }
        }
        let src = Sources::from([
            (
                RelationId(1),
                sb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                rb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        for (i, p) in plans.iter().enumerate() {
            assert_eq!(
                bags[i],
                evaluate(p, &src, refs).unwrap(),
                "query {i} cut {cut}"
            );
        }
        lines.push(format!(
            "{cut}|{}",
            bags.iter().map(render).collect::<Vec<_>>().join("|")
        ));
    }
    lines
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}")
        }
    } else {
        for line in cuts() {
            println!("{line}")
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
                "0||||||",
                "1|1:2:4.00||1:1:2.00|1:2:4.00|1:2:4.00|",
                "2|1:0:6.00||1:0:6.00|1:2:6.00||",
                "3|1:3:12.00||1:3:12.00|1:3:12.00||",
                "4||||||"
            ]
        );
    }
}
