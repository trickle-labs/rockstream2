//! Original SQL bound to incremental joined DECIMAL SUM; emit complete cuts.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

const GROUPED: &str = "SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g";
const GLOBAL: &str =
    "SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k";
const PROJECTED: &str =
    "SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g";
const WRONG: &str = "SELECT l.g, SUM(r.other) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g";
const EXTREME_GROUPED: &str = "SELECT l.g, SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k GROUP BY l.g";
const EXTREME_GLOBAL: &str =
    "SELECT SUM(r.amount) AS total FROM left_items l JOIN right_items r ON l.k = r.k";

fn cuts() -> Vec<String> {
    let field = |id, name: &str, ty, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    };
    let ty = DecimalType::new(18, 2).unwrap();
    // Deliberately overlapping physical IDs; binding assigns distinct join output IDs.
    let left = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "g", LogicalType::BigInt, false),
    ])
    .unwrap();
    let right = Schema::new(vec![
        field(1, "k", LogicalType::BigInt, false),
        field(2, "amount", LogicalType::Decimal(ty), true),
        field(3, "other", LogicalType::Decimal(ty), false),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "left_items",
            id: RelationId(1),
            schema: &left,
        },
        Relation {
            name: "right_items",
            id: RelationId(2),
            schema: &right,
        },
    ];
    let plans: Vec<_> = [GROUPED, GLOBAL, PROJECTED, WRONG]
        .into_iter()
        .map(|sql| bind_join(sql, &relations).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 4];
    let l = |k, g| Row::new(&left, vec![Value::BigInt(k), Value::BigInt(g)]).unwrap();
    let r = |k, amount: Option<i128>, other| {
        Row::new(
            &right,
            vec![
                Value::BigInt(k),
                amount.map_or(Value::Null, |v| {
                    Value::Decimal(Decimal::new(ty, v).unwrap())
                }),
                Value::Decimal(Decimal::new(ty, other).unwrap()),
            ],
        )
        .unwrap()
    };
    let a = l(1, 10);
    let b = l(2, 20);
    let c = l(3, 40);
    let new_a = l(1, 30);
    let pos = r(1, Some(250), 900);
    let neg = r(1, Some(-125), 900);
    let null = r(1, None, 800);
    let two = r(2, Some(500), 700);
    let null2 = r(3, None, 600);
    let zero_l = l(5, 50);
    let zero = r(5, Some(0), 100);
    let zero_null = r(5, None, 200);
    let updates = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (c.clone(), 1)],
            vec![
                (pos.clone(), 1),
                (null.clone(), 1),
                (two.clone(), 1),
                (null2.clone(), 1),
            ],
        ),
        (
            vec![(a.clone(), -2), (new_a.clone(), 2)],
            vec![(pos.clone(), -1), (neg.clone(), 1)],
        ),
        (
            vec![(new_a, -2), (b, -1), (c, -1)],
            vec![(neg, -1), (null, -1), (two, -1), (null2, -1)],
        ),
        (
            vec![(zero_l.clone(), 1)],
            vec![(zero.clone(), 1), (zero_null.clone(), 1)],
        ),
        (vec![], vec![(zero, -1)]),
        (vec![(zero_l, -1)], vec![(zero_null, -1)]),
    ];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (row, w) in d {
            *b.entry(row.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn value(v: &Value) -> String {
        match v {
            Value::Null => "NULL".into(),
            Value::Numeric(n) => {
                assert_eq!(n.scale(), 2);
                n.to_string()
            }
            _ => panic!("expected SUM"),
        }
    }
    fn render(b: &BTreeMap<Row, i64>, mode: usize) -> String {
        let mut out = Vec::new();
        for (row, w) in b {
            match row.values() {
                [Value::BigInt(g), v] if mode == 0 || mode == 3 => {
                    assert_eq!(*w, 1);
                    out.push(format!("{g}:{}", value(v)));
                }
                [v] if mode == 1 => {
                    assert_eq!(*w, 1);
                    out.push(value(v));
                }
                [v] if mode == 2 => out.push(format!("{}:{w}", value(v))),
                _ => panic!("unexpected output"),
            }
        }
        if mode == 2 {
            out.sort();
        }
        out.join(",")
    }
    let mut out = Vec::new();
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    for (i, label) in ["grouped", "ungrouped", "projected"]
        .into_iter()
        .enumerate()
    {
        out.push(format!("0|{label}|{}", render(&bags[i], i)));
    }
    for (epoch, (ld, rd)) in updates.iter().enumerate() {
        if epoch == 1 {
            for e in &mut engines {
                let previous = e.output().to_vec();
                assert_eq!(
                    e.apply(Epoch(1), &vec![(a.clone(), 1)], &vec![(pos.clone(), -2)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(1));
                assert_eq!(e.output(), previous);
            }
        }
        for (e, b) in engines.iter_mut().zip(&mut bags) {
            add(b, e.apply(Epoch(epoch as u64), ld, rd).unwrap());
        }
        if epoch == 1 {
            let mut replay = JoinCountEngine::new(&plans[0], limits).unwrap();
            replay
                .apply(Epoch(0), &updates[0].0, &updates[0].1)
                .unwrap();
            replay
                .apply(Epoch(1), &updates[1].0, &updates[1].1)
                .unwrap();
            assert_eq!(engines[0].epoch(), replay.epoch());
            assert_eq!(engines[0].output(), replay.output());
        }
        match epoch {
            0..=2 => {
                let cut = epoch + 1;
                for (i, label) in ["grouped", "ungrouped", "projected"]
                    .into_iter()
                    .enumerate()
                {
                    out.push(format!("{cut}|{label}|{}", render(&bags[i], i)));
                }
                if epoch == 0 {
                    out.push(format!("wrong|grouped|{}", render(&bags[3], 3)));
                }
            }
            3..=5 => {
                let label = ["zero", "null", "absent"][epoch - 3];
                out.push(format!("{label}|grouped|{}", render(&bags[0], 0)));
            }
            _ => unreachable!(),
        }
    }
    out
}
fn extreme_scale_cuts(scale: i16) -> Vec<String> {
    let field = |id, name: &str, ty, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    };
    let ty = DecimalType::new(38, scale).unwrap();
    let left = Schema::new(vec![
        field(41, "k", LogicalType::BigInt, false),
        field(42, "g", LogicalType::BigInt, false),
    ])
    .unwrap();
    let right = Schema::new(vec![
        field(43, "k", LogicalType::BigInt, false),
        field(44, "amount", LogicalType::Decimal(ty), true),
        field(45, "other", LogicalType::Decimal(ty), false),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "left_items",
            id: RelationId(41),
            schema: &left,
        },
        Relation {
            name: "right_items",
            id: RelationId(42),
            schema: &right,
        },
    ];
    let plans = [EXTREME_GROUPED, EXTREME_GLOBAL].map(|sql| bind_join(sql, &relations).unwrap());
    let limits = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|plan| JoinCountEngine::new(plan, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 2];
    let left_row = Row::new(&left, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let right_row = |amount| {
        Row::new(
            &right,
            vec![
                Value::BigInt(1),
                Value::Decimal(Decimal::new(ty, amount).unwrap()),
                Value::Decimal(Decimal::new(ty, 7).unwrap()),
            ],
        )
        .unwrap()
    };
    let original = right_row(2);
    let replacement = right_row(-3);
    let updates = [
        (vec![], vec![]),
        (vec![(left_row.clone(), 1)], vec![(original.clone(), 1)]),
        (
            vec![],
            vec![(original.clone(), -1), (replacement.clone(), 1)],
        ),
        (vec![(left_row, -1)], vec![(replacement, -1)]),
    ];
    fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
        for (row, weight) in delta {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, weight| *weight != 0);
    }
    fn render(bag: &BTreeMap<Row, i64>, grouped: bool, scale: i16) -> String {
        let Some((row, weight)) = bag.iter().next() else {
            return String::new();
        };
        assert_eq!(*weight, 1);
        let value = if grouped {
            &row.values()[1]
        } else {
            &row.values()[0]
        };
        match value {
            Value::Null => "NULL".into(),
            Value::Numeric(n) => {
                assert_eq!(n.scale(), scale);
                let group = if grouped {
                    let [Value::BigInt(g), _] = row.values() else {
                        panic!("expected grouped SUM")
                    };
                    format!("{g}:")
                } else {
                    String::new()
                };
                format!(
                    "{}{}:{}:{}",
                    group,
                    n.try_coefficient().unwrap(),
                    n.scale(),
                    n
                )
            }
            _ => panic!("expected joined SUM"),
        }
    }
    let mut out = Vec::new();
    for (engine, bag) in engines.iter().zip(&mut bags) {
        add(bag, engine.output());
    }
    for (cut, (ld, rd)) in updates.iter().enumerate() {
        if cut > 0 {
            for (engine, bag) in engines.iter_mut().zip(&mut bags) {
                add(bag, engine.apply(Epoch((cut - 1) as u64), ld, rd).unwrap());
            }
        }
        out.push(format!(
            "extreme|{scale}|{cut}|grouped={}|global={}",
            render(&bags[0], true, scale),
            render(&bags[1], false, scale)
        ));
    }
    out
}
fn main() {
    for line in cuts() {
        println!("{line}");
    }
    for scale in [-1000, 1000] {
        for line in extreme_scale_cuts(scale) {
            println!("{line}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_complete_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|grouped|",
                "0|ungrouped|NULL",
                "0|projected|",
                "1|grouped|10:5.00,20:5.00,40:NULL",
                "1|ungrouped|10.00",
                "1|projected|5.00:2,NULL:1",
                "wrong|grouped|10:34.00,20:7.00,40:6.00",
                "2|grouped|20:5.00,30:-2.50,40:NULL",
                "2|ungrouped|2.50",
                "2|projected|-2.50:1,5.00:1,NULL:1",
                "3|grouped|",
                "3|ungrouped|NULL",
                "3|projected|",
                "zero|grouped|50:0.00",
                "null|grouped|50:NULL",
                "absent|grouped|"
            ]
        );
    }

    #[test]
    fn extreme_scale_complete_cuts() {
        for scale in [-1000, 1000] {
            let lines = super::extreme_scale_cuts(scale);
            assert_eq!(lines.len(), 4);
            assert!(lines[0].ends_with("|grouped=|global=NULL"));
            assert!(lines[1].contains("grouped=9:2:"));
            assert!(lines[2].contains("grouped=9:-3:"));
            assert!(lines[3].ends_with("|grouped=|global=NULL"));
        }
    }
}
