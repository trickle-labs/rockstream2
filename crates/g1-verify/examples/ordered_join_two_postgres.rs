//! Original joined SQL, actual emitted cuts and independent literal expectations.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT COUNT(a.x) AS c, SUM(b.y) AS s FROM l a JOIN r b ON a.k=b.k",
    "SELECT COUNT(a.k) AS c, SUM(b.y) AS s FROM l a JOIN r b ON a.k=b.k",
];
fn cuts() -> Vec<String> {
    let field = |id, name: &str, data_type| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: true,
    };
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "y", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let rel = [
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
    let plans: Vec<_> = SQL
        .iter()
        .map(|sql| bind_join(sql, &rel).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 2];
    fn add(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
        for (row, w) in changes {
            *bag.entry(row.clone()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
    }
    fn render(bag: &BTreeMap<Row, i64>) -> String {
        bag.iter()
            .map(|(row, w)| {
                let [Value::BigInt(c), sum] = row.values() else {
                    panic!("output")
                };
                let s = match sum {
                    Value::Null => "NULL".to_string(),
                    Value::Numeric(v) => {
                        assert_eq!(v.scale(), 2);
                        v.to_string()
                    }
                    _ => panic!("sum"),
                };
                format!("{c},{s}:{w}")
            })
            .collect::<Vec<_>>()
            .join(";")
    }
    for (engine, bag) in engines.iter().zip(&mut bags) {
        add(bag, engine.output());
    }
    let mut output = vec![format!("0|{}|{}", render(&bags[0]), render(&bags[1]))];
    let a = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let b = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(7)]).unwrap();
    let y = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(ty, 250).unwrap()),
        ],
    )
    .unwrap();
    let epochs = [
        (vec![(a.clone(), 2), (b.clone(), 1)], vec![(y.clone(), 2)]),
        (vec![(a.clone(), -1)], vec![(y.clone(), -1)]),
        (vec![(a, -1), (b, -1)], vec![(y, -1)]),
    ];
    for (i, (left, right)) in epochs.iter().enumerate() {
        for (e, bag) in engines.iter_mut().zip(&mut bags) {
            if i == 1 {
                let before = e.output().to_vec();
                let bad = vec![(left[0].0.clone(), -3)];
                assert_eq!(
                    e.apply(Epoch(1), &bad, right),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(1));
                assert_eq!(e.output(), before);
            }
            add(bag, e.apply(Epoch(i as u64), left, right).unwrap());
        }
        output.push(format!(
            "{}|{}|{}",
            i + 1,
            render(&bags[0]),
            render(&bags[1])
        ));
    }
    output
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for s in SQL {
            println!("{s}");
        }
    } else {
        for s in cuts() {
            println!("{s}");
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
                "0|0,NULL:1|0,NULL:1",
                "1|2,15.00:1|6,15.00:1",
                "2|1,5.00:1|2,5.00:1",
                "3|0,NULL:1|0,NULL:1"
            ]
        );
    }
}
