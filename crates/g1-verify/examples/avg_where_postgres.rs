//! Original SQL filtered AVG snapshots through binder, engine and reference.
use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgEngine, AvgRow, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT AVG(v + 1) FROM items WHERE flag GROUP BY g",
    "SELECT AVG(v) FROM items WHERE flag GROUP BY g",
];
fn schema(decimal: bool) -> Schema {
    let ty = if decimal {
        LogicalType::Decimal(DecimalType::new(8, 2).unwrap())
    } else {
        LogicalType::BigInt
    };
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "other".into(),
            data_type: ty,
            nullable: true,
        },
        Field {
            id: FieldId(4),
            name: "flag".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap()
}
fn cuts(decimal: bool) -> Vec<String> {
    let s = schema(decimal);
    let ty = DecimalType::new(8, 2).unwrap();
    let row = |g, v: Option<i64>, other: Option<i64>, flag: Option<bool>| {
        let value = |n: Option<i64>| {
            n.map_or(Value::Null, |v| {
                if decimal {
                    Value::Decimal(Decimal::new(ty, i128::from(v) * 100).unwrap())
                } else {
                    Value::BigInt(v)
                }
            })
        };
        Row::new(
            &s,
            vec![
                Value::BigInt(g),
                value(v),
                value(other),
                flag.map_or(Value::Null, Value::Boolean),
            ],
        )
        .unwrap()
    };
    let a = row(1, Some(1), Some(8), Some(true));
    let b = row(2, Some(1), Some(9), Some(true));
    let null = row(3, None, Some(7), Some(true));
    let hidden = row(4, Some(99), Some(6), Some(false));
    let unknown = row(5, Some(99), Some(5), None);
    let rows = vec![
        (a.clone(), 1),
        (b.clone(), 1),
        (null.clone(), 1),
        (hidden.clone(), 1),
        (unknown.clone(), 1),
    ];
    let snapshots = [
        vec![],
        rows.clone(),
        vec![(b, 1), (null, 1), (hidden, 1), (unknown, 1)],
    ];
    let changes = [vec![], rows, vec![(a, -1)]];
    let p = bind(SQL[usize::from(decimal)], "items", RelationId(1), s).unwrap();
    let mut e = AvgEngine::new(
        &p,
        Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes: 10_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    let mut lines = Vec::new();
    for (cut, (snapshot, delta)) in snapshots.into_iter().zip(changes).enumerate() {
        let emitted = if cut == 0 {
            e.output()
        } else {
            e.apply(Epoch((cut - 1) as u64), RelationId(1), &delta)
                .unwrap()
        };
        for (r, w) in emitted.iter() {
            *bag.entry(r.to_owned()).or_default() += w;
        }
        bag.retain(|_, w| *w != 0);
        let refbag = evaluate_avg_representations(
            &p,
            &Sources::from([(RelationId(1), snapshot)]),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        let encode = |values: &[Value]| {
            let [v] = values else { panic!("AVG output") };
            match v {
                Value::Null => "N".to_string(),
                Value::Numeric(n) => format!("I{n}"),
                _ => panic!("AVG result"),
            }
        };
        let mut actual = bag
            .iter()
            .map(|(r, w)| format!("{}:{w}", encode(r.values())))
            .collect::<Vec<_>>();
        actual.sort();
        let mut expected = refbag
            .iter()
            .map(|(r, w)| format!("{}:{w}", encode(r.values())))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(actual, expected);
        lines.push(format!(
            "{}:{cut}|{}",
            usize::from(decimal),
            actual.join(",")
        ));
    }
    lines
}
fn main() {
    if let Some(arg) = std::env::args().nth(1) {
        let index = match arg.as_str() {
            "--sql-0" => 0,
            "--sql-1" => 1,
            _ => panic!("unexpected argument"),
        };
        println!("{}", SQL[index]);
        return;
    }
    for decimal in [false, true] {
        for line in cuts(decimal) {
            println!("{line}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(false),
            [
                "0:0|",
                "0:1|I2.0000000000000000:2,N:1",
                "0:2|I2.0000000000000000:1,N:1"
            ]
        );
        assert_eq!(
            super::cuts(true),
            [
                "1:0|",
                "1:1|I1.00000000000000000000:2,N:1",
                "1:2|I1.00000000000000000000:1,N:1"
            ]
        );
    }
}
