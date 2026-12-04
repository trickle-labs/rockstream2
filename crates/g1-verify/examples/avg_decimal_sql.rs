//! Direct DECIMAL AVG bound from original SQL and compared with PostgreSQL.
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgEngine, AvgRow, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: &str = "SELECT AVG(v) AS mean FROM items";
const EXTREME_SQL: [&str; 2] = [
    "SELECT AVG(v) AS mean FROM avg_negative_scale",
    "SELECT AVG(v) AS mean FROM avg_positive_scale",
];
fn schema() -> Schema {
    let ty = LogicalType::Decimal(DecimalType::new(22, 20).unwrap());
    Schema::new(
        ["v", "other"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Field {
                id: FieldId(i as u64 + 1),
                name: name.into(),
                data_type: ty,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(v: Option<i128>, other: Option<i128>) -> Row {
    let ty = DecimalType::new(22, 20).unwrap();
    let value = |x: Option<i128>| {
        x.map_or(Value::Null, |n| {
            Value::Decimal(Decimal::new(ty, n).unwrap())
        })
    };
    Row::new(&schema(), vec![value(v), value(other)]).unwrap()
}
fn cuts() -> Vec<String> {
    let p = bind(SQL, "items", RelationId(1), schema()).unwrap();
    assert_eq!(p.schema().fields()[0].name, "mean");
    let mut engine = AvgEngine::new(
        &p,
        Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 16,
            bytes: 100_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let pos = row(
        Some(100_000_000_000_000_000_001),
        Some(400_000_000_000_000_000_000),
    );
    let neg = row(
        Some(-100_000_000_000_000_000_001),
        Some(400_000_000_000_000_000_000),
    );
    let zero = row(Some(0), Some(400_000_000_000_000_000_000));
    let null = row(None, Some(400_000_000_000_000_000_000));
    let changes = [
        vec![(pos.clone(), 1), (zero.clone(), 1), (null.clone(), 2)],
        vec![(pos.clone(), -1), (neg.clone(), 1)],
        vec![(neg, -1), (zero, -1)],
        vec![(null, -2)],
    ];
    let mut bag = BTreeMap::<AvgRow, i64>::new();
    let record = |bag: &mut BTreeMap<AvgRow, i64>, changes: Vec<(AvgRow, i64)>, cut: usize| {
        for (row, w) in changes {
            let n = bag.get(&row).copied().unwrap_or(0).checked_add(w).unwrap();
            assert!(n >= 0);
            if n == 0 {
                bag.remove(&row);
            } else {
                bag.insert(row, n);
            }
        }
        assert_eq!(bag.len(), 1);
        let (r, w) = bag.first_key_value().unwrap();
        assert_eq!(*w, 1);
        let value = match r.values() {
            [Value::Null] => "N".into(),
            [Value::Numeric(n)] => format!("I{n}"),
            _ => panic!("AVG output"),
        };
        format!("{cut}|{value}")
    };
    let mut result = vec![record(
        &mut bag,
        engine
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect(),
        0,
    )];
    for (i, delta) in changes.into_iter().enumerate() {
        if i == 1 {
            let previous = engine
                .output()
                .iter()
                .map(|(r, w)| (r.to_owned(), w))
                .collect::<Vec<_>>();
            assert_eq!(
                engine
                    .apply(Epoch(1), RelationId(1), &vec![(pos.clone(), -2)])
                    .err(),
                Some(Error::InvalidMultiplicity)
            );
            assert_eq!(engine.epoch(), Epoch(1));
            assert_eq!(
                engine
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>(),
                previous
            );
        }
        let emitted = engine
            .apply(Epoch(i as u64), RelationId(1), &delta)
            .unwrap()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect();
        result.push(record(&mut bag, emitted, i + 1));
    }
    result
}

fn extreme_case(
    label: &str,
    table: &str,
    relation: RelationId,
    sql: &str,
    ty: DecimalType,
    values: &[(Option<i128>, Option<i128>, i64)],
) -> Vec<String> {
    use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};

    let schema = Schema::new(
        ["v", "other"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| Field {
                id: FieldId(i as u64 + 1),
                name: name.into(),
                data_type: LogicalType::Decimal(ty),
                nullable: true,
            })
            .collect(),
    )
    .unwrap();
    let plan = bind(sql, table, relation, schema.clone()).unwrap();
    let mut engine = AvgEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 16,
            bytes: 100_000_000,
            work: 100_000_000,
        },
    )
    .unwrap();
    let row = |v: Option<i128>, other: Option<i128>| {
        let value = |coefficient: Option<i128>| {
            coefficient.map_or(Value::Null, |coefficient| {
                Value::Decimal(Decimal::new(ty, coefficient).unwrap())
            })
        };
        Row::new(&schema, vec![value(v), value(other)]).unwrap()
    };
    let mut actual = BTreeMap::<AvgRow, i64>::new();
    for (output, weight) in engine.output().iter() {
        actual.insert(output.to_owned(), weight);
    }
    let render = |row: &[Value]| match row {
        [Value::Null] => "N".into(),
        [Value::Numeric(value)] => format!("I{value}@{}", value.scale()),
        _ => panic!("AVG output"),
    };
    let reference_value = |sources: Sources| {
        let bag = evaluate_avg_representations(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 32,
                bytes: 100_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        assert_eq!(bag.len(), 1);
        let (output, weight) = bag.first_key_value().unwrap();
        assert_eq!(*weight, 1);
        render(output.values())
    };
    assert_eq!(actual.len(), 1);
    assert_eq!(actual.first_key_value().unwrap().1, &1);
    let mut cuts = vec![format!(
        "{label}|empty|{}",
        render(actual.first_key_value().unwrap().0.values())
    )];
    assert_eq!(
        cuts[0],
        format!(
            "{label}|empty|{}",
            reference_value(Sources::from([(relation, vec![])]))
        )
    );

    let changes = values
        .iter()
        .map(|(v, other, weight)| (row(*v, *other), *weight))
        .collect::<Vec<_>>();
    let mut snapshot = Vec::new();
    for (input, weight) in &changes {
        snapshot.push((input.clone(), *weight));
    }
    for (output, weight) in engine.apply(Epoch(0), relation, &changes).unwrap().iter() {
        let output = output.to_owned();
        let next = actual
            .get(&output)
            .copied()
            .unwrap_or(0)
            .checked_add(weight)
            .unwrap();
        if next == 0 {
            actual.remove(&output);
        } else {
            actual.insert(output, next);
        }
    }
    assert_eq!(actual.len(), 1);
    let (output, weight) = actual.first_key_value().unwrap();
    assert_eq!(*weight, 1);
    let actual = render(output.values());
    let reference = reference_value(Sources::from([(relation, snapshot)]));
    assert_eq!(actual, reference);
    cuts.push(format!("{label}|populated|{actual}"));
    cuts
}

fn extreme_cuts() -> Vec<String> {
    let negative = extreme_case(
        "negative",
        "avg_negative_scale",
        RelationId(2),
        EXTREME_SQL[0],
        DecimalType::new(1, -1000).unwrap(),
        &[(Some(1), Some(-1), 1), (Some(0), Some(0), 2)],
    );
    let positive = extreme_case(
        "positive",
        "avg_positive_scale",
        RelationId(3),
        EXTREME_SQL[1],
        DecimalType::new(1, 1000).unwrap(),
        &[(Some(1), Some(-1), 1), (Some(0), Some(0), 1)],
    );
    negative.into_iter().chain(positive).collect()
}

fn main() {
    match std::env::args().nth(1).as_deref() {
        Some("--sql") => println!("{SQL}"),
        Some("--extreme-sql") => EXTREME_SQL.iter().for_each(|sql| println!("{sql}")),
        Some("--extreme") => extreme_cuts().iter().for_each(|cut| println!("{cut}")),
        _ => cuts().iter().for_each(|cut| println!("{cut}")),
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|N",
                "1|I0.50000000000000000001",
                "2|I-0.50000000000000000001",
                "3|N",
                "4|N"
            ]
        );
    }

    #[test]
    fn extreme_scale_cuts_match_raw_and_independent_reference() {
        assert_eq!(
            super::extreme_cuts(),
            [
                "negative|empty|N".to_owned(),
                format!("negative|populated|I{}@0", "3".repeat(1000)),
                "positive|empty|N".to_owned(),
                format!("positive|populated|I0.{}1@1000", "0".repeat(999)),
            ]
        );
    }
}
