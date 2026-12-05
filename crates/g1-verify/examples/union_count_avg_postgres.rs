//! SQL UNION-role COUNT/AVG, observed deltas, independent raw cuts and batch bags.
use rock_algebra::{Node, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const BASE: &str = "SELECT k, region, amount, other FROM s WHERE enabled UNION ALL SELECT k, region, amount, other FROM s WHERE k>1";
fn queries(singleton: bool, integer: bool) -> Vec<String> {
    let queries = vec![
 format!("SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM ({BASE}) u JOIN t ON u.k=t.k GROUP BY u.region"),
 format!("SELECT u.region, COUNT(u.other) AS n, AVG(u.other) AS value FROM ({BASE}) u JOIN t ON u.k=t.k GROUP BY u.region"),
 "SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM (SELECT k, region, amount, other FROM s WHERE enabled UNION ALL SELECT k, region, amount, other FROM s WHERE k>2) u JOIN t ON u.k=t.k GROUP BY u.region".into(),
 format!("SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM ({BASE}) u JOIN t ON u.k=t.alt GROUP BY u.region"),
];
    if singleton {
        return queries
            .into_iter()
            .map(|q: String| {
                q.replace("COUNT(u.amount) AS n, ", "")
                    .replace("COUNT(u.other) AS n, ", "")
            })
            .collect();
    }
    let mut queries = queries;
    if !integer {
        let combined = format!(
            "SELECT AVG(u.amount) AS value, COUNT(u.region + 1) AS n, SUM(u.amount) AS total FROM ({BASE}) u JOIN t ON u.k=t.k WHERE u.k > 1 GROUP BY u.region"
        );
        queries.extend([
            combined.clone(),
            combined.replace("WHERE u.k > 1", "WHERE u.k > 2"),
            combined.replace("COUNT(u.region + 1) AS n", "COUNT(*) AS n"),
        ]);
    }
    queries
}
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
fn render(values: &[Value], w: i64) -> String {
    assert_eq!(w, 1);
    let (region, n, avg) = match values {
        [region, Value::BigInt(n), avg] => (region, Some(n), avg),
        [region, avg] => (region, None, avg),
        _ => panic!(),
    };
    let region = match region {
        Value::Null => "NULL".into(),
        Value::BigInt(n) => n.to_string(),
        _ => panic!(),
    };
    let avg = match avg {
        Value::Null => "NULL:NA".into(),
        Value::Numeric(v) => format!("{v}:{}", v.scale()),
        _ => panic!(),
    };
    match n {
        Some(n) => format!("{region}:{n}:{avg}"),
        None => format!("{region}:{avg}"),
    }
}
fn render_combined(values: &[Value], w: i64) -> String {
    assert_eq!(w, 1);
    let [avg, Value::BigInt(count), Value::Numeric(total)] = values else {
        panic!("unexpected combined aggregate output")
    };
    let (avg, avg_scale) = match avg {
        Value::Null => ("NULL".to_owned(), "NA".to_owned()),
        Value::Numeric(value) => (value.to_string(), value.scale().to_string()),
        _ => panic!("unexpected AVG output"),
    };
    format!("{avg}:{avg_scale}:{count}:{total}:{}", total.scale())
}
fn cuts(singleton: bool, integer: bool) -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let amount_type = if integer {
        LogicalType::Integer
    } else {
        LogicalType::Decimal(d)
    };
    let s = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "region", LogicalType::BigInt),
        f(3, "enabled", LogicalType::Boolean),
        f(4, "amount", amount_type),
        f(5, "other", amount_type),
    ])
    .unwrap();
    let t = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "alt", LogicalType::BigInt),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "s",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "t",
            id: RelationId(2),
            schema: &t,
        },
    ];
    let qs = queries(singleton, integer);
    let plans: Vec<_> = qs.iter().map(|q| bind_join(q, &rel).unwrap()).collect();
    for p in &plans {
        let mut ids = Vec::new();
        sources(p, &mut ids);
        assert_eq!(ids, [RelationId(1), RelationId(1), RelationId(2)]);
    }
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 1_000_000_000,
    };
    if singleton {
        let scalar_sql = format!("SELECT AVG(u.amount) FROM ({BASE}) u JOIN t ON u.k=t.k");
        let scalar_plan = bind_join(&scalar_sql, &rel).unwrap();
        let scalar = JoinAvgEngine::new(&scalar_plan, limits).unwrap();
        let initial = scalar.output().iter().collect::<Vec<_>>();
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].1, 1);
        assert!(matches!(initial[0].0.values(), [Value::Null]));
    }
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, limits).unwrap())
        .collect();
    let mut bags: Vec<BTreeMap<AvgRow, i64>> = vec![BTreeMap::new(); plans.len()];
    for (i, e) in engines.iter().enumerate() {
        for (row, w) in e.output().iter() {
            *bags[i].entry(row.to_owned()).or_default() += w;
        }
    }
    let left = |k, region: Option<i64>, enabled, amount: Option<i128>, other: i128| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                region.map_or(Value::Null, Value::BigInt),
                Value::Boolean(enabled),
                amount.map_or(Value::Null, |v| {
                    if integer {
                        Value::Integer(i32::try_from(v / 100).unwrap())
                    } else {
                        Value::Decimal(Decimal::new(d, v).unwrap())
                    }
                }),
                if integer {
                    Value::Integer(i32::try_from(other / 100).unwrap())
                } else {
                    Value::Decimal(Decimal::new(d, other).unwrap())
                },
            ],
        )
        .unwrap()
    };
    let right = |k, alt| Row::new(&t, vec![Value::BigInt(k), Value::BigInt(alt)]).unwrap();
    let (a, n, c) = (
        left(1, Some(10), true, Some(100), 900),
        left(2, Some(20), true, None, 800),
        left(2, Some(20), false, Some(300), 700),
    );
    let (x, y, z) = (
        left(1, Some(10), true, Some(200), 900),
        left(2, Some(20), false, Some(500), 700),
        left(3, None, true, Some(-100), 200),
    );
    let (t1, t2, t3) = (right(1, 9), right(2, 1), right(3, 3));
    let epochs = [
        (
            vec![(a.clone(), 2), (n.clone(), 1), (c.clone(), 1)],
            vec![(t1.clone(), 1), (t2.clone(), 1)],
        ),
        (vec![], vec![]),
        (
            vec![
                (a, -2),
                (c, -1),
                (x.clone(), 1),
                (y.clone(), 1),
                (z.clone(), 1),
            ],
            vec![(t2, -1), (t1.clone(), 1), (t3.clone(), 1)],
        ),
        (
            vec![(n, -1), (x, -1), (y, -1), (z, -1)],
            vec![(t1, -2), (t3, -1)],
        ),
    ];
    let (mut sb, mut tb) = (BTreeMap::new(), BTreeMap::new());
    let mut lines = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (ls, rs) = &epochs[cut - 1];
            if cut == 3 {
                let empty = vec![];
                let before = engines[0]
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>();
                let absent_l = vec![(ls[2].0.clone(), -1)];
                let absent_r = vec![(rs[2].0.clone(), -1)];
                assert_eq!(
                    engines[0]
                        .apply_sources(
                            Epoch(2),
                            &[(RelationId(1), &absent_l), (RelationId(2), &empty)]
                        )
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    engines[0]
                        .apply_sources(
                            Epoch(2),
                            &[(RelationId(1), &empty), (RelationId(2), &absent_r)]
                        )
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                assert_eq!(engines[0].epoch(), Epoch(2));
                assert_eq!(
                    engines[0]
                        .output()
                        .iter()
                        .map(|(r, w)| (r.to_owned(), w))
                        .collect::<Vec<_>>(),
                    before
                );
                if engines.len() > 4 {
                    let before = engines[4]
                        .output()
                        .iter()
                        .map(|(r, w)| (r.to_owned(), w))
                        .collect::<Vec<_>>();
                    let absent = vec![(left(99, Some(99), true, Some(100), 900), -1)];
                    assert_eq!(
                        engines[4]
                            .apply_sources(
                                Epoch(2),
                                &[(RelationId(1), &absent), (RelationId(2), &empty)]
                            )
                            .err(),
                        Some(Error::InvalidMultiplicity)
                    );
                    let overflowing = vec![(left(2, Some(i64::MAX), true, Some(100), 900), 1)];
                    assert_eq!(
                        engines[4]
                            .apply_sources(
                                Epoch(2),
                                &[(RelationId(1), &overflowing), (RelationId(2), &empty)]
                            )
                            .err(),
                        Some(Error::Overflow)
                    );
                    assert_eq!(engines[4].epoch(), Epoch(2));
                    assert_eq!(
                        engines[4]
                            .output()
                            .iter()
                            .map(|(r, w)| (r.to_owned(), w))
                            .collect::<Vec<_>>(),
                        before
                    );
                }
            }
            add(&mut sb, ls);
            add(&mut tb, rs);
            for (i, e) in engines.iter_mut().enumerate() {
                for (row, w) in e
                    .apply_sources(
                        Epoch((cut - 1) as u64),
                        &[(RelationId(1), ls), (RelationId(2), rs)],
                    )
                    .unwrap()
                    .iter()
                {
                    *bags[i].entry(row.to_owned()).or_default() += w;
                }
                bags[i].retain(|_, w| *w != 0);
            }
        }
        let src = Sources::from([
            (
                RelationId(1),
                sb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                tb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let mut parts = Vec::new();
        for (i, p) in plans.iter().enumerate() {
            let a = bags[i]
                .iter()
                .map(|(r, w)| {
                    if i >= 4 {
                        render_combined(r.values(), *w)
                    } else {
                        render(r.values(), *w)
                    }
                })
                .collect::<Vec<_>>();
            let b = evaluate_avg_representations(p, &src, refs)
                .unwrap()
                .iter()
                .map(|(r, w)| {
                    if i >= 4 {
                        render_combined(r.values(), *w)
                    } else {
                        render(r.values(), *w)
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(a, b, "query={i} cut={cut}");
            parts.push(a.join(","));
        }
        lines.push(format!("{cut}|{}", parts.join("|")));
    }
    lines
}
fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let singleton = args.iter().any(|arg| arg == "--singleton");
    let integer = args.iter().any(|arg| arg == "--integer");
    if args.iter().any(|arg| arg == "--sql") {
        for q in queries(singleton, integer) {
            println!("{q}")
        }
    } else {
        for line in cuts(singleton, integer) {
            println!("{line}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(false, false),
            [
                "0|||||||",
                "1|10:2:1.00000000000000000000:20,20:1:3.0000000000000000:16|10:2:9.0000000000000000:16,20:3:7.6666666666666667:16|10:2:1.00000000000000000000:20,20:0:NULL:NA|10:2:1.00000000000000000000:20|3.0000000000000000:16:3:3.00:2||3.0000000000000000:16:3:3.00:2",
                "2|10:2:1.00000000000000000000:20,20:1:3.0000000000000000:16|10:2:9.0000000000000000:16,20:3:7.6666666666666667:16|10:2:1.00000000000000000000:20,20:0:NULL:NA|10:2:1.00000000000000000000:20|3.0000000000000000:16:3:3.00:2||3.0000000000000000:16:3:3.00:2",
                "3|NULL:2:-1.00000000000000000000:20,10:2:2.0000000000000000:16|NULL:2:2.0000000000000000:16,10:2:9.0000000000000000:16|NULL:2:-1.00000000000000000000:20,10:2:2.0000000000000000:16|NULL:2:-1.00000000000000000000:20|-1.00000000000000000000:20:0:-2.00:2|-1.00000000000000000000:20:0:-2.00:2|-1.00000000000000000000:20:2:-2.00:2",
                "4|||||||"
            ]
        );
    }
    #[test]
    fn raw_singleton_cuts() {
        assert_eq!(
            super::cuts(true, false),
            [
                "0||||",
                "1|10:1.00000000000000000000:20,20:3.0000000000000000:16|10:9.0000000000000000:16,20:7.6666666666666667:16|10:1.00000000000000000000:20,20:NULL:NA|10:1.00000000000000000000:20",
                "2|10:1.00000000000000000000:20,20:3.0000000000000000:16|10:9.0000000000000000:16,20:7.6666666666666667:16|10:1.00000000000000000000:20,20:NULL:NA|10:1.00000000000000000000:20",
                "3|NULL:-1.00000000000000000000:20,10:2.0000000000000000:16|NULL:2.0000000000000000:16,10:9.0000000000000000:16|NULL:-1.00000000000000000000:20,10:2.0000000000000000:16|NULL:-1.00000000000000000000:20",
                "4||||",
            ]
        );
    }
    #[test]
    fn integer_representation_cuts_match_raw_decimal_fixture() {
        let decimal = super::cuts(false, false)
            .into_iter()
            .map(|line| line.split('|').take(5).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>();
        assert_eq!(super::cuts(false, true), decimal);
    }
    #[test]
    fn singleton_integer_matches_independent_common_cuts() {
        assert_eq!(super::cuts(true, true), super::cuts(true, false));
    }
}
