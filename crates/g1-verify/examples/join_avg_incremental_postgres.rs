//! Literal SQL-bound joined DECIMAL AVG complete-cut transcript.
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
fn main() {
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
