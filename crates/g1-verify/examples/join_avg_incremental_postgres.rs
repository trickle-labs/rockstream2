//! Literal SQL-bound joined DECIMAL AVG complete-cut transcript.
use rock_algebra::Plan;
use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 3] = [
    "SELECT l.g, AVG(r.v) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k GROUP BY l.g",
    "SELECT AVG(r.v) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k",
    "SELECT l.g, AVG(r.other) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k GROUP BY l.g",
];
const EXTREME_SQL: [&str; 4] = [
    "SELECT l.g, AVG(r.v) AS a FROM avg_left_negative l JOIN avg_right_negative r ON l.k = r.k GROUP BY l.g",
    "SELECT l.g, AVG(r.other) AS a FROM avg_left_negative l JOIN avg_right_negative r ON l.k = r.k GROUP BY l.g",
    "SELECT l.g, AVG(r.v) AS a FROM avg_left_positive l JOIN avg_right_positive r ON l.k = r.k GROUP BY l.g",
    "SELECT l.g, AVG(r.other) AS a FROM avg_left_positive l JOIN avg_right_positive r ON l.k = r.k GROUP BY l.g",
];
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.try_to_owned().unwrap()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Numeric(n) => format!("{}@{}", n, n.scale()),
        _ => panic!("expected numeric"),
    }
}
fn render(b: &BTreeMap<AvgRow, i64>) -> String {
    b.iter()
        .map(|(r, w)| {
            assert_eq!(*w, 1);
            match r.values() {
                [Value::BigInt(g), v] => format!("{g}:{}", value(v)),
                [v] => value(v),
                _ => panic!("AVG row"),
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}
fn ref_render(plan: &Plan, left: Vec<(Row, i64)>, right: Vec<(Row, i64)>) -> String {
    evaluate_avg_representations(
        plan,
        &Sources::from([(RelationId(1), left), (RelationId(2), right)]),
        ReferenceLimits {
            rows: 10_000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap()
    .iter()
    .map(|(row, weight)| {
        assert_eq!(*weight, 1);
        match row.values() {
            [Value::BigInt(group), Value::Numeric(value)] => {
                format!("{group}:{}@{}", value, value.scale())
            }
            _ => panic!("unexpected AVG reference row"),
        }
    })
    .collect::<Vec<_>>()
    .join(",")
}
fn extreme_case(
    label: &str,
    scale: i16,
    left_name: &'static str,
    right_name: &'static str,
    sql: &str,
    values: &[(i128, i128)],
    expected: &str,
) -> [String; 3] {
    let ty = DecimalType::new(1, scale).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "id", LogicalType::BigInt),
        field(3, "v", LogicalType::Decimal(ty)),
        field(4, "other", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: left_name,
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: right_name,
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plan = bind_join(sql, &relations).expect("extreme SQL joined AVG binder");
    let limits = Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engine = JoinAvgEngine::new(&plan, limits).unwrap();
    let left = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(7)]).unwrap();
    let right: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(id, (v, other))| {
            Row::new(
                &r,
                vec![
                    Value::BigInt(1),
                    Value::BigInt(id as i64),
                    Value::Decimal(Decimal::new(ty, *v).unwrap()),
                    Value::Decimal(Decimal::new(ty, *other).unwrap()),
                ],
            )
            .unwrap()
        })
        .collect();
    let mut bag = BTreeMap::new();
    add(&mut bag, engine.output());
    assert!(bag.is_empty());
    assert_eq!(render(&bag), ref_render(&plan, vec![], vec![]));
    let empty = format!("{label}|empty|{}", render(&bag));

    let left_delta = vec![(left.clone(), 1)];
    let right_delta: Vec<_> = right.iter().cloned().map(|row| (row, 1)).collect();
    add(
        &mut bag,
        engine.apply(Epoch(0), &left_delta, &right_delta).unwrap(),
    );
    assert_eq!(render(&bag), expected);
    assert_eq!(
        render(&bag),
        ref_render(&plan, left_delta.clone(), right_delta.clone())
    );
    let populated = format!("{label}|populated|{}", render(&bag));

    let left_retraction = vec![(left, -1)];
    let right_retraction: Vec<_> = right.into_iter().map(|row| (row, -1)).collect();
    add(
        &mut bag,
        engine
            .apply(Epoch(1), &left_retraction, &right_retraction)
            .unwrap(),
    );
    assert!(bag.is_empty());
    assert_eq!(render(&bag), ref_render(&plan, vec![], vec![]));
    let drained = format!("{label}|drained|{}", render(&bag));
    [empty, populated, drained]
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--extreme-sql") {
        for sql in EXTREME_SQL {
            println!("{sql}");
        }
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("--extreme") {
        let cases = [
            extreme_case(
                "negative",
                -1000,
                "avg_left_negative",
                "avg_right_negative",
                EXTREME_SQL[0],
                &[(1, -1), (0, 0), (0, 0)],
                &format!("7:{}@0", "3".repeat(1000)),
            ),
            extreme_case(
                "negative-wrong",
                -1000,
                "avg_left_negative",
                "avg_right_negative",
                EXTREME_SQL[1],
                &[(1, -1), (0, 0), (0, 0)],
                &format!("7:-{}@0", "3".repeat(1000)),
            ),
            extreme_case(
                "positive",
                1000,
                "avg_left_positive",
                "avg_right_positive",
                EXTREME_SQL[2],
                &[(1, -1), (0, 0)],
                &format!("7:0.{}1@1000", "0".repeat(999)),
            ),
            extreme_case(
                "positive-wrong",
                1000,
                "avg_left_positive",
                "avg_right_positive",
                EXTREME_SQL[3],
                &[(1, -1), (0, 0)],
                &format!("7:-0.{}1@1000", "0".repeat(999)),
            ),
        ];
        for stage in 0..3 {
            for case in &cases {
                println!("{}", case[stage]);
            }
        }
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for sql in SQL {
            println!("{sql}");
        }
        return;
    }
    let ty = DecimalType::new(22, 20).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "g", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "id", LogicalType::BigInt),
        field(3, "v", LogicalType::Decimal(ty)),
        field(4, "other", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "avg_left",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "avg_right",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plans: Vec<_> = SQL
        .iter()
        .map(|sql| bind_join(sql, &rel).expect("SQL joined AVG binder"))
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, lim).unwrap())
        .collect();
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let right = |k, id, v: Option<i128>| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::BigInt(id),
                v.map_or(Value::Null, |n| {
                    Value::Decimal(Decimal::new(ty, n).unwrap())
                }),
                Value::Decimal(Decimal::new(ty, 400_000_000_000_000_000_000).unwrap()),
            ],
        )
        .unwrap()
    };
    let pos = 100_000_000_000_000_000_001i128;
    let a = left(1);
    let b = left(2);
    let c = left(3);
    let p1 = right(1, 1, Some(pos));
    let z1 = right(1, 2, Some(0));
    let n1 = right(1, 3, None);
    let n2 = right(2, 4, Some(-pos));
    let z2 = right(2, 5, Some(0));
    let n3 = right(3, 6, None);
    let p2 = right(2, 4, Some(pos));
    let batches = [
        (
            vec![(a.clone(), 1), (b.clone(), 1), (c.clone(), 1)],
            vec![
                (p1.clone(), 1),
                (z1.clone(), 1),
                (n1.clone(), 1),
                (n2.clone(), 1),
                (z2.clone(), 1),
                (n3.clone(), 1),
            ],
        ),
        (vec![], vec![(p1, -1), (z1, -1), (n2, -1), (p2.clone(), 1)]),
        (
            vec![(a, -1), (b, -1), (c, -1)],
            vec![(n1, -1), (p2, -1), (z2, -1), (n3, -1)],
        ),
    ];
    let mut bags: Vec<BTreeMap<AvgRow, i64>> = (0..3).map(|_| BTreeMap::new()).collect();
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    for cut in 0..4 {
        if cut > 0 {
            let (dl, dr) = &batches[cut - 1];
            if cut == 2 {
                let before: Vec<_> = engines[0]
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect();
                let fresh_l = left(9);
                let missing_r = right(9, 99, Some(1));
                assert_eq!(
                    engines[0].apply(
                        Epoch(1),
                        &vec![(fresh_l.clone(), 1)],
                        &vec![(missing_r, -1)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(engines[0].epoch(), Epoch(1));
                assert_eq!(
                    engines[0]
                        .output()
                        .iter()
                        .map(|(r, w)| (r.to_owned(), w))
                        .collect::<Vec<_>>(),
                    before
                );
                assert_eq!(
                    engines[0].apply(Epoch(1), &vec![(fresh_l, -1)], &vec![]),
                    Err(Error::InvalidMultiplicity)
                );
                let missing_l = left(10);
                let fresh_r = right(10, 100, Some(1));
                assert_eq!(
                    engines[0].apply(
                        Epoch(1),
                        &vec![(missing_l, -1)],
                        &vec![(fresh_r.clone(), 1)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    engines[0].apply(Epoch(1), &vec![], &vec![(fresh_r, -1)]),
                    Err(Error::InvalidMultiplicity)
                );
            }
            for (e, b) in engines.iter_mut().zip(&mut bags) {
                add(b, e.apply(Epoch((cut - 1) as u64), dl, dr).unwrap());
            }
        }
        println!("{cut}|grouped|{}", render(&bags[0]));
        println!("{cut}|global|{}", render(&bags[1]));
        if cut == 1 {
            println!("{cut}|wrong|{}", render(&bags[2]));
        }
    }
}
