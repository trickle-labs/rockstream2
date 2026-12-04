//! Original SQL incremental joined DECIMAL AVG against raw complete cuts.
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
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
fn schemas(ty: DecimalType) -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, "k", LogicalType::BigInt),
            field(2, "g", LogicalType::BigInt),
        ])
        .unwrap(),
        Schema::new(vec![
            field(1, "k", LogicalType::BigInt),
            field(2, "id", LogicalType::BigInt),
            field(3, "v", LogicalType::Decimal(ty)),
            field(4, "other", LogicalType::Decimal(ty)),
        ])
        .unwrap(),
    )
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn rel<'a>(l: &'a Schema, r: &'a Schema) -> [Relation<'a>; 2] {
    [
        Relation {
            name: "avg_left",
            id: RelationId(1),
            schema: l,
        },
        Relation {
            name: "avg_right",
            id: RelationId(2),
            schema: r,
        },
    ]
}
fn left(s: &Schema, k: i64) -> Row {
    Row::new(s, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap()
}
fn right(s: &Schema, t: DecimalType, k: i64, id: i64, v: Option<i128>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(k),
            Value::BigInt(id),
            v.map_or(Value::Null, |x| Value::Decimal(Decimal::new(t, x).unwrap())),
            Value::Decimal(Decimal::new(t, 400_000_000_000_000_000_000).unwrap()),
        ],
    )
    .unwrap()
}
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.try_to_owned().unwrap()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn raw_value(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Numeric(n) => format!("{}@{}", n, n.scale()),
        _ => panic!("expected NUMERIC"),
    }
}
fn render(b: &BTreeMap<AvgRow, i64>) -> String {
    b.iter()
        .map(|(r, w)| {
            assert_eq!(*w, 1);
            match r.values() {
                [Value::BigInt(g), v] => format!("{g}:{}", raw_value(v)),
                [v] => raw_value(v),
                _ => panic!("unexpected result"),
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}
fn ref_render(p: &rock_algebra::Plan, l: Vec<(Row, i64)>, r: Vec<(Row, i64)>) -> String {
    evaluate_avg_representations(
        p,
        &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
        ReferenceLimits {
            rows: 10000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap()
    .iter()
    .map(|(r, w)| {
        assert_eq!(*w, 1);
        match r.values() {
            [Value::BigInt(g), v] => format!("{g}:{}", raw_value(v)),
            [v] => raw_value(v),
            _ => panic!("reference row"),
        }
    })
    .collect::<Vec<_>>()
    .join(",")
}
#[test]
fn original_sql_complete_cuts_match_reference_and_independent_pg_fixture() {
    let ty = DecimalType::new(22, 20).unwrap();
    let (l, r) = schemas(ty);
    let plans: Vec<_> = SQL
        .iter()
        .map(|sql| bind_join(sql, &rel(&l, &r)).expect("SQL joined AVG binder"))
        .collect();
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, limits()).unwrap())
        .collect();
    let mut bags: Vec<_> = (0..3).map(|_| BTreeMap::new()).collect();
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    assert_eq!(render(&bags[0]), "");
    assert_eq!(render(&bags[1]), "NULL");
    assert_eq!(render(&bags[2]), "");
    let pos = 100_000_000_000_000_000_001i128;
    let ls = vec![(left(&l, 1), 1), (left(&l, 2), 1), (left(&l, 3), 1)];
    let p1 = right(&r, ty, 1, 1, Some(pos));
    let z1 = right(&r, ty, 1, 2, Some(0));
    let n1 = right(&r, ty, 1, 3, None);
    let n2 = right(&r, ty, 2, 4, Some(-pos));
    let z2 = right(&r, ty, 2, 5, Some(0));
    let n3 = right(&r, ty, 3, 6, None);
    let p2 = right(&r, ty, 2, 4, Some(pos));
    let initial = vec![
        (p1.clone(), 1),
        (z1.clone(), 1),
        (n1.clone(), 1),
        (n2.clone(), 1),
        (z2.clone(), 1),
        (n3.clone(), 1),
    ];
    let replacement = vec![
        (p1.clone(), -1),
        (z1.clone(), -1),
        (n2.clone(), -1),
        (p2.clone(), 1),
    ];
    let snapshots = [
        (vec![], vec![]),
        (ls.clone(), initial.clone()),
        (
            ls.clone(),
            vec![
                (n1.clone(), 1),
                (p2.clone(), 1),
                (z2.clone(), 1),
                (n3.clone(), 1),
            ],
        ),
        (vec![], vec![]),
    ];
    let drains = (
        ls.iter().map(|(x, w)| (x.clone(), -*w)).collect::<Vec<_>>(),
        vec![(n1, -1), (p2, -1), (z2, -1), (n3, -1)],
    );
    let batches = [
        (ls.clone(), initial.clone()),
        (vec![], replacement),
        (drains.0, drains.1),
    ];
    let expected = [
        [
            "",
            "1:0.50000000000000000001@20,2:-0.50000000000000000001@20,3:NULL",
            "1:NULL,2:0.50000000000000000001@20,3:NULL",
            "",
        ],
        [
            "NULL",
            "0.00000000000000000000@20",
            "0.50000000000000000001@20",
            "NULL",
        ],
        [
            "",
            "1:4.00000000000000000000@20,2:4.00000000000000000000@20,3:4.00000000000000000000@20",
            "1:4.00000000000000000000@20,2:4.00000000000000000000@20,3:4.00000000000000000000@20",
            "",
        ],
    ];
    for i in 0..3 {
        assert_eq!(
            ref_render(&plans[i], snapshots[0].0.clone(), snapshots[0].1.clone()),
            expected[i][0]
        );
    }
    for (epoch, (dl, dr)) in batches.iter().enumerate() {
        if epoch == 1 {
            let missing_r = right(&r, ty, 9, 99, Some(1));
            let fresh_l = left(&l, 9);
            let before: Vec<_> = engines[0]
                .output()
                .iter()
                .map(|(r, w)| (r.to_owned(), w))
                .collect();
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
            let missing_l = left(&l, 10);
            let fresh_r = right(&r, ty, 10, 100, Some(1));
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
        for i in 0..3 {
            add(
                &mut bags[i],
                engines[i].apply(Epoch(epoch as u64), dl, dr).unwrap(),
            );
            assert_eq!(
                render(&bags[i]),
                expected[i][epoch + 1],
                "SQL {} cut {}",
                i,
                epoch + 1
            );
            assert_eq!(
                ref_render(
                    &plans[i],
                    snapshots[epoch + 1].0.clone(),
                    snapshots[epoch + 1].1.clone()
                ),
                expected[i][epoch + 1]
            );
        }
    }
    assert_ne!(expected[0][1], expected[2][1]);
}

#[test]
fn sql_key_drop_preserves_scale_only_replacement() {
    let ty = DecimalType::new(38, 0).unwrap();
    let (l, r) = schemas(ty);
    let sql = "SELECT AVG(r.v) AS a FROM avg_left l JOIN avg_right r ON l.k = r.k GROUP BY l.g";
    let p = bind_join(sql, &rel(&l, &r)).expect("SQL grouped AVG binder");
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    let l1 = left(&l, 1);
    let l2 = left(&l, 2);
    let rights = vec![
        (right(&r, ty, 1, 1, Some(1)), 9647),
        (right(&r, ty, 1, 2, Some(2)), 2853),
        (right(&r, ty, 2, 3, Some(1)), 9647),
        (right(&r, ty, 2, 4, Some(2)), 2853),
    ];
    add(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(l1.clone(), 1), (l2.clone(), 59_971_451)],
            &rights,
        )
        .unwrap(),
    );
    let rows = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| (raw_value(&r.values()[0]), *w))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows(&bag),
        vec![
            ("1.2282400000000000@16".into(), 1),
            ("1.22824000000000000000@20".into(), 1)
        ]
    );
    let changes = e
        .apply(Epoch(1), &vec![(l1.clone(), 59_971_450)], &vec![])
        .unwrap();
    let delta: BTreeMap<_, _> = changes
        .iter()
        .map(|(r, w)| (raw_value(&r.values()[0]), w))
        .collect();
    assert_eq!(
        delta,
        BTreeMap::from([
            ("1.22824000000000000000@20".into(), -1),
            ("1.2282400000000000@16".into(), 1)
        ])
    );
    add(&mut bag, changes);
    assert_eq!(rows(&bag), vec![("1.2282400000000000@16".into(), 2)]);
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([
            (
                RelationId(1),
                vec![(l1.clone(), 59_971_451), (l2, 59_971_451)],
            ),
            (RelationId(2), rights),
        ]),
        ReferenceLimits {
            rows: 10000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    let (r, w) = reference.iter().next().unwrap();
    assert_eq!(
        (raw_value(&r.values()[0]), *w),
        ("1.2282400000000000@16".into(), 2)
    );
    let d = e
        .apply(Epoch(2), &vec![(l1, -59_971_450)], &vec![])
        .unwrap();
    add(&mut bag, d);
    assert_eq!(
        rows(&bag),
        vec![
            ("1.2282400000000000@16".into(), 1),
            ("1.22824000000000000000@20".into(), 1)
        ]
    );
}
