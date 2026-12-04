//! Typed staged plans, actual deltas, independent batch and original-SQL cuts.
use rock_algebra::{
    AggregateSlot, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 3] = [
    "SELECT p.region,COUNT(p.n) AS n,AVG(p.v) AS value FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled) p WHERE p.v+1>0 GROUP BY p.region",
    "SELECT p.region,COUNT(p.n) AS n,AVG(p.v) AS value FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.alt=r.k WHERE r.enabled) p WHERE p.v+1>0 GROUP BY p.region",
    "SELECT p.region,COUNT(p.n) AS n,AVG(p.n) AS value FROM (SELECT l.region,r.v,r.n FROM l JOIN r ON l.k=r.k WHERE r.enabled) p WHERE p.v+1>0 GROUP BY p.region",
];
fn field(id: u64, name: &str, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, "id", LogicalType::BigInt, false),
            field(2, "k", LogicalType::BigInt, true),
            field(3, "alt", LogicalType::BigInt, true),
            field(4, "region", LogicalType::BigInt, true),
        ])
        .unwrap(),
        Schema::new(vec![
            field(5, "id", LogicalType::BigInt, false),
            field(6, "k", LogicalType::BigInt, true),
            field(7, "enabled", LogicalType::Boolean, true),
            field(8, "v", LogicalType::BigInt, true),
            field(9, "n", LogicalType::BigInt, true),
        ])
        .unwrap(),
    )
}
fn plan(l: &Schema, r: &Schema, wrong_key: bool, wrong_arg: bool) -> Plan {
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(if wrong_key { 3 } else { 2 }), FieldId(6))],
    )
    .unwrap();
    let first = Plan::filter(j, Expr::Column(FieldId(7))).unwrap();
    let project = Plan::project(
        first,
        vec![
            Projection {
                id: FieldId(10),
                name: "region".into(),
                expr: Expr::Column(FieldId(4)),
            },
            Projection {
                id: FieldId(11),
                name: "v".into(),
                expr: Expr::Column(FieldId(8)),
            },
            Projection {
                id: FieldId(12),
                name: "n".into(),
                expr: Expr::Column(FieldId(9)),
            },
        ],
    )
    .unwrap();
    let one = || Expr::Literal {
        value: Value::BigInt(1),
        data_type: LogicalType::BigInt,
    };
    let zero = || Expr::Literal {
        value: Value::BigInt(0),
        data_type: LogicalType::BigInt,
    };
    let second = Plan::filter(
        project,
        Expr::Greater(
            Box::new(Expr::Add(
                Box::new(Expr::Column(FieldId(11))),
                Box::new(one()),
            )),
            Box::new(zero()),
        ),
    )
    .unwrap();
    Plan::ordered_aggregates(
        second,
        vec![FieldId(10)],
        vec![
            AggregateSlot::Count {
                field: FieldId(12),
                id: FieldId(13),
                name: "n".into(),
            },
            AggregateSlot::AvgInteger {
                field: FieldId(if wrong_arg { 12 } else { 11 }),
                id: FieldId(14),
                name: "value".into(),
            },
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 2_000_000_000,
    }
}
fn add(b: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
    for (r, w) in changes.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn update(b: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn render(v: &[Value], weight: i64) -> String {
    assert_eq!(weight, 1);
    let [Value::BigInt(region), Value::BigInt(n), avg] = v else {
        panic!("unexpected output")
    };
    let avg = match avg {
        Value::Null => "NULL:NA".into(),
        Value::Numeric(v) => format!("{v}:{}", v.scale()),
        _ => panic!(),
    };
    format!("{region}:{n}:{avg}")
}
fn cuts(bound: bool) -> Vec<String> {
    let (l, r) = schemas();
    let plans = if bound {
        let relations = [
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
        SQL.map(|sql| bind_join(sql, &relations).unwrap())
    } else {
        [
            plan(&l, &r, false, false),
            plan(&l, &r, true, false),
            plan(&l, &r, false, true),
        ]
    };
    let left = |region| {
        Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(99),
                Value::BigInt(region),
            ],
        )
        .unwrap()
    };
    let right = |id, enabled, v: Option<i64>, n: Option<i64>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(id),
                Value::BigInt(1),
                Value::Boolean(enabled),
                v.map_or(Value::Null, Value::BigInt),
                n.map_or(Value::Null, Value::BigInt),
            ],
        )
        .unwrap()
    };
    let (l10, l20, l30) = (left(10), left(20), left(30));
    let (a1, a3, b, n, bad, exposed, good) = (
        right(11, true, Some(1), Some(9)),
        right(11, true, Some(3), Some(9)),
        right(12, true, Some(1), None),
        right(13, true, None, Some(5)),
        right(14, false, Some(i64::MAX), Some(7)),
        right(14, true, Some(i64::MAX), Some(7)),
        right(14, true, Some(6), Some(7)),
    );
    let epochs = [
        (
            vec![(l10.clone(), 1)],
            vec![
                (a1.clone(), 1),
                (b.clone(), 1),
                (n.clone(), 1),
                (bad.clone(), 1),
            ],
        ),
        (
            vec![(l10, -1), (l20.clone(), 1)],
            vec![(a1, -1), (a3.clone(), 1)],
        ),
        (vec![], vec![]),
        (
            vec![(l20.clone(), -1), (l30.clone(), 1)],
            vec![(bad.clone(), -1), (good.clone(), 1)],
        ),
        (
            vec![(l30.clone(), -1)],
            vec![
                (a3.clone(), -1),
                (b.clone(), -1),
                (n.clone(), -1),
                (good.clone(), -1),
            ],
        ),
    ];
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, limits()).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<AvgRow, i64>::new(); 3];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let (mut lb, mut rb) = (BTreeMap::<Row, i64>::new(), BTreeMap::<Row, i64>::new());
    let mut lines = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (dl, dr) = &epochs[cut - 1];
            if cut == 3 {
                let before = engines[0]
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>();
                let rejected_l = vec![(l20.clone(), -1), (l30.clone(), 1)];
                let rejected_r = vec![(bad.clone(), -1), (exposed.clone(), 1)];
                assert_eq!(
                    engines[0].apply(Epoch(2), &rejected_l, &rejected_r).err(),
                    Some(Error::Overflow)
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
                assert_eq!(
                    engines[0]
                        .apply(Epoch(2), &vec![(l30.clone(), -1)], &vec![])
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    engines[0]
                        .apply(Epoch(2), &vec![], &vec![(exposed.clone(), -1)])
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                lines.push("error|Overflow".into());
            }
            if cut != 3 {
                let epoch = if cut > 3 { cut - 2 } else { cut - 1 };
                for (i, e) in engines.iter_mut().enumerate() {
                    add(&mut bags[i], e.apply(Epoch(epoch as u64), dl, dr).unwrap());
                }
                update(&mut lb, dl);
                update(&mut rb, dr);
            }
        }
        let sources = Sources::from([
            (
                RelationId(1),
                lb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                rb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let mut parts = Vec::new();
        for (i, p) in plans.iter().enumerate() {
            let actual = bags[i]
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>();
            let expected = evaluate_avg_representations(p, &sources, refs())
                .unwrap()
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "cut={cut} plan={i}");
            parts.push(actual.join(","));
        }
        lines.push(format!("{cut}|{}", parts.join("|")));
    }
    lines
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for sql in SQL {
            println!("{sql}")
        }
    } else {
        let bound = std::env::args().any(|arg| arg == "--bound");
        for line in cuts(bound) {
            println!("{line}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn independent_raw_cuts() {
        assert_eq!(
            super::cuts(false),
            [
                "0|||",
                "1|10:1:1.00000000000000000000:20||10:1:9.0000000000000000:16",
                "2|20:1:2.0000000000000000:16||20:1:9.0000000000000000:16",
                "error|Overflow",
                "3|20:1:2.0000000000000000:16||20:1:9.0000000000000000:16",
                "4|30:2:3.3333333333333333:16||30:2:8.0000000000000000:16",
                "5|||"
            ]
        );
    }
    #[test]
    fn sql_bound_cuts_match_typed_and_raw() {
        assert_eq!(super::cuts(true), super::cuts(false));
    }
}
