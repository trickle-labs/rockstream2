//! Original SQL DECIMAL cast equality; raw cuts and batch comparisons.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: [&str; 3] = [
    "SELECT id FROM items WHERE y = CAST(x AS DECIMAL(3,1))",
    "SELECT id FROM items WHERE CAST(x AS DECIMAL(3,1)) = CAST(x AS DECIMAL(3,1))",
    "SELECT id FROM items WHERE CAST(y AS DECIMAL(3,0)) = CAST(x AS DECIMAL(3,0))",
];
fn cuts() -> Vec<String> {
    let x = DecimalType::new(4, 2).unwrap();
    let y = DecimalType::new(3, 1).unwrap();
    let field = |id, name: &str, ty, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable,
    };
    let schema = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "x", LogicalType::Decimal(x), true),
        field(3, "y", LogicalType::Decimal(y), true),
    ])
    .unwrap();
    let row = |id, a: Option<i128>, b: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                a.map_or(Value::Null, |n| Value::Decimal(Decimal::new(x, n).unwrap())),
                b.map_or(Value::Null, |n| Value::Decimal(Decimal::new(y, n).unwrap())),
            ],
        )
        .unwrap()
    };
    let (a, b, c, n, self_only, z, bad) = (
        row(1, Some(125), Some(13)),
        row(2, Some(-125), Some(-13)),
        row(3, Some(124), Some(13)),
        row(4, None, Some(13)),
        row(5, Some(250), None),
        row(6, Some(0), Some(0)),
        row(7, Some(9995), None),
    );
    let plans: Vec<_> = SQL
        .iter()
        .map(|q| bind(q, "items", RelationId(1), schema.clone()).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 16,
        state_rows: 32,
        output_rows: 16,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| Engine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 3];
    for (engine, bag) in engines.iter().zip(&mut bags) {
        for (r, w) in engine.output() {
            *bag.entry(r.clone()).or_default() += w;
        }
        assert!(bag.is_empty());
    }
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut source = BTreeMap::<Row, i64>::new();
    for (i, p) in plans.iter().enumerate() {
        assert_eq!(
            bags[i],
            evaluate(p, &Sources::from([(RelationId(1), vec![])]), refs).unwrap()
        );
    }
    let epochs = [
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (c.clone(), 1),
            (n.clone(), 1),
            (self_only.clone(), 1),
        ],
        vec![(a.clone(), -1), (z.clone(), 1)],
        vec![
            (a, -1),
            (b, -1),
            (c, -1),
            (n, -1),
            (self_only, -1),
            (z.clone(), -1),
        ],
    ];
    let mut result = vec!["0|||".to_string()];
    for (idx, delta) in epochs.iter().enumerate() {
        if idx == 1 {
            let previous = engines[0].output().to_vec();
            assert_eq!(
                engines[0].apply(
                    Epoch(1),
                    RelationId(1),
                    &vec![(bad.clone(), 1), (z.clone(), 1)]
                ),
                Err(Error::Overflow)
            );
            assert_eq!(engines[0].epoch(), Epoch(1));
            assert_eq!(engines[0].output(), previous);
            assert_eq!(
                engines[0].apply(Epoch(1), RelationId(1), &vec![(z.clone(), -1)]),
                Err(Error::InvalidMultiplicity)
            );
        }
        for (r, w) in delta {
            *source.entry(r.clone()).or_default() += w;
        }
        source.retain(|_, w| *w != 0);
        for (i, engine) in engines.iter_mut().enumerate() {
            for (r, w) in engine
                .apply(Epoch(idx as u64), RelationId(1), delta)
                .unwrap()
            {
                *bags[i].entry(r.clone()).or_default() += w;
            }
            bags[i].retain(|_, w| *w != 0);
            let src = Sources::from([(
                RelationId(1),
                source.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            )]);
            assert_eq!(bags[i], evaluate(&plans[i], &src, refs).unwrap());
        }
        let render = |bag: &BTreeMap<Row, i64>| {
            bag.iter()
                .map(|(r, w)| {
                    if let [Value::BigInt(id)] = r.values() {
                        format!("{id}:{w}")
                    } else {
                        panic!("unexpected output")
                    }
                })
                .collect::<Vec<_>>()
                .join(",")
        };
        result.push(format!(
            "{}|{}|{}|{}",
            idx + 1,
            render(&bags[0]),
            render(&bags[1]),
            render(&bags[2])
        ));
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}");
        }
    } else {
        for cut in cuts() {
            println!("{cut}");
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
                "0|||",
                "1|1:2,2:1|1:2,2:1,3:1,5:1|1:2,2:1,3:1",
                "2|1:1,2:1,6:1|1:1,2:1,3:1,5:1,6:1|1:1,2:1,3:1,6:1",
                "3|||"
            ]
        );
    }
}
