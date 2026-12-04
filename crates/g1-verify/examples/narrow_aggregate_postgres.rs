//! Literal narrow SUM/AVG SQL; complete bags accumulated from engine deltas.
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgChanges, AvgEngine, AvgRow, Error, Limits, SumEngine};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: [&str; 4] = [
    "SELECT g, SUM(v) AS total FROM items GROUP BY g",
    "SELECT g, AVG(v) AS mean FROM items GROUP BY g",
    "SELECT SUM(v) FROM items",
    "SELECT AVG(v) FROM items",
];
const BOUNDARY_SQL: &str = "SELECT SUM(v) FROM narrow_values";
fn cuts(ty: LogicalType) -> Vec<String> {
    let field = |id, name: &str, data_type, nullable| Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    };
    let s = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "g", LogicalType::BigInt, false),
        field(3, "v", ty, true),
        field(4, "gate", LogicalType::BigInt, false),
    ])
    .unwrap();
    let plans: Vec<_> = SQL
        .iter()
        .map(|q| bind(q, "items", RelationId(1), s.clone()).unwrap())
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut sums = [
        SumEngine::new(&plans[0], lim).unwrap(),
        SumEngine::new(&plans[2], lim).unwrap(),
    ];
    let mut avgs = [
        AvgEngine::new(&plans[1], lim).unwrap(),
        AvgEngine::new(&plans[3], lim).unwrap(),
    ];
    let row = |id, g, v: Option<i64>, gate| {
        let v = v.map_or(Value::Null, |n| match ty {
            LogicalType::SmallInt => Value::SmallInt(i16::try_from(n).unwrap()),
            LogicalType::Integer => Value::Integer(i32::try_from(n).unwrap()),
            _ => unreachable!(),
        });
        Row::new(
            &s,
            vec![Value::BigInt(id), Value::BigInt(g), v, Value::BigInt(gate)],
        )
        .unwrap()
    };
    let a = row(1, 1, Some(1), 1);
    let b = row(2, 1, Some(2), 1);
    let c = row(3, 1, Some(2), 0);
    let d = row(4, 1, None, 1);
    let e = row(5, 2, Some(2), 1);
    let f = row(6, 2, Some(2), 1);
    let g = row(7, 2, Some(2), 1);
    let h = row(8, 1, Some(2), 1);
    let z = row(9, 1, Some(0), 1);
    let updates = [
        vec![
            (a.clone(), 1),
            (b.clone(), 1),
            (c.clone(), 1),
            (d.clone(), 1),
            (e.clone(), 1),
            (f.clone(), 1),
            (g.clone(), 1),
        ],
        vec![(a, -1), (h.clone(), 1)],
        vec![(b, -1), (c, -1), (h, -1), (z.clone(), 1)],
        vec![(z, -1)],
        vec![(d, -1), (e, -1), (f, -1), (g, -1)],
    ];
    let mut sbags = [BTreeMap::<Row, i64>::new(), BTreeMap::new()];
    let mut abags = [BTreeMap::<AvgRow, i64>::new(), BTreeMap::new()];
    for (e, b) in sums.iter().zip(&mut sbags) {
        add_sum(b, e.output());
    }
    for (e, b) in avgs.iter().zip(&mut abags) {
        add_avg(b, e.output());
    }
    let mut out = Vec::new();
    record(&mut out, 0, &sbags, &abags);
    for (i, delta) in updates.iter().enumerate() {
        if i == 1 {
            let rejected = row(99, 1, Some(1), 1);
            let invalid = vec![(rejected, -1)];
            let before = sums[0].output().to_vec();
            assert_eq!(
                sums[0].apply(Epoch(1), RelationId(1), &invalid),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(sums[0].epoch(), Epoch(1));
            assert_eq!(sums[0].output(), before);
            assert!(matches!(
                avgs[0].apply(Epoch(1), RelationId(1), &invalid),
                Err(Error::InvalidMultiplicity)
            ));
            assert_eq!(avgs[0].epoch(), Epoch(1));
        }
        for (e, b) in sums.iter_mut().zip(&mut sbags) {
            add_sum(b, e.apply(Epoch(i as u64), RelationId(1), delta).unwrap());
        }
        for (e, b) in avgs.iter_mut().zip(&mut abags) {
            add_avg(b, e.apply(Epoch(i as u64), RelationId(1), delta).unwrap());
        }
        record(&mut out, i + 1, &sbags, &abags);
    }
    out
}
fn add_sum(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0)
}
fn add_avg(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0)
}
fn val(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::BigInt(n) => n.to_string(),
        Value::Numeric(n) => n.to_string(),
        _ => panic!("aggregate"),
    }
}
fn record(
    out: &mut Vec<String>,
    cut: usize,
    s: &[BTreeMap<Row, i64>],
    a: &[BTreeMap<AvgRow, i64>],
) {
    let sum = s[0]
        .iter()
        .map(|(r, w)| {
            assert_eq!(*w, 1);
            let [Value::BigInt(g), v] = r.values() else {
                panic!("group")
            };
            format!("{g}:{}", val(v))
        })
        .collect::<Vec<_>>()
        .join(",");
    let avg = a[0]
        .iter()
        .map(|(r, w)| {
            assert_eq!(*w, 1);
            let [Value::BigInt(g), v] = r.values() else {
                panic!("group")
            };
            let scale = match v {
                Value::Null => "NA".into(),
                Value::Numeric(n) => n.scale().to_string(),
                _ => panic!("avg"),
            };
            format!("{g}:{}:{scale}", val(v))
        })
        .collect::<Vec<_>>()
        .join(",");
    let (sr, sw) = s[1].iter().next().unwrap();
    assert_eq!(*sw, 1);
    let (ar, aw) = a[1].iter().next().unwrap();
    assert_eq!(*aw, 1);
    out.push(format!(
        "{cut}|{sum}|{avg}|{}:{}",
        val(&sr.values()[0]),
        val(&ar.values()[0])
    ));
}
fn sum_value(bag: &BTreeMap<Row, i64>) -> i64 {
    let mut rows = bag.iter();
    let (row, weight) = rows.next().expect("one ungrouped SUM row expected");
    assert_eq!(*weight, 1);
    assert!(rows.next().is_none());
    let [Value::BigInt(value)] = row.values() else {
        panic!("BIGINT SUM expected")
    };
    *value
}
fn narrow_value(row: &Row) -> i64 {
    match row.values() {
        [Value::BigInt(_), Value::SmallInt(value)] => i64::from(*value),
        [Value::BigInt(_), Value::Integer(value)] => i64::from(*value),
        _ => panic!("tagged narrow SUM input expected"),
    }
}
fn canonical_sum_terms(changes: &[(Row, i64)]) -> Vec<(i64, i64)> {
    let mut ordered = changes.iter().collect::<Vec<_>>();
    // CountEngine sorts and consolidates source rows before aggregate reduction.
    ordered.sort_by(|(left, _), (right, _)| left.cmp(right));
    ordered
        .into_iter()
        .map(|(row, weight)| (narrow_value(row), *weight))
        .collect()
}
fn ordered_sum_controls(ty: LogicalType, name: &str) -> [String; 2] {
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        },
    ])
    .unwrap();
    let plan = bind("SELECT SUM(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
    let limits = Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let row = |tag: i64, value: i64| {
        let value = match ty {
            LogicalType::SmallInt => Value::SmallInt(i16::try_from(value).unwrap()),
            LogicalType::Integer => Value::Integer(i32::try_from(value).unwrap()),
            _ => unreachable!(),
        };
        Row::new(&s, vec![Value::BigInt(tag), value]).unwrap()
    };
    let m = i64::MAX;
    let positive = row(1, 1);
    let positive_one = row(2, 1);
    let negative = row(3, -1);
    let mut forward = SumEngine::new(&plan, limits).unwrap();
    let mut forward_bag = BTreeMap::new();
    add_sum(&mut forward_bag, forward.output());
    let changes = vec![
        (negative.clone(), m),
        (positive_one, 1),
        (positive.clone(), m),
    ];
    assert_eq!(canonical_sum_terms(&changes), [(1, m), (1, 1), (-1, m)]);
    let delta = forward
        .apply(Epoch(0), RelationId(1), &changes)
        .unwrap()
        .to_vec();
    add_sum(&mut forward_bag, &delta);
    let forward_result = sum_value(&forward_bag);
    assert_eq!(forward_result, 1);

    let mut reverse = SumEngine::new(&plan, limits).unwrap();
    let mut reverse_bag = BTreeMap::new();
    add_sum(&mut reverse_bag, reverse.output());
    let reverse_negative = row(1, -1);
    let reverse_positive = row(2, 1);
    let reverse_positive_one = row(3, 1);
    let reverse_changes = vec![
        (reverse_positive_one, 1),
        (reverse_positive, m),
        (reverse_negative, m),
    ];
    assert_eq!(
        canonical_sum_terms(&reverse_changes),
        [(-1, m), (1, m), (1, 1)]
    );
    let delta = reverse
        .apply(Epoch(0), RelationId(1), &reverse_changes)
        .unwrap()
        .to_vec();
    add_sum(&mut reverse_bag, &delta);
    let reverse_result = sum_value(&reverse_bag);
    assert_eq!(reverse_result, 1);

    let before = forward.output().to_vec();
    let overflow = row(4, 1);
    assert_eq!(
        forward.apply(Epoch(1), RelationId(1), &vec![(overflow.clone(), m)]),
        Err(Error::Overflow)
    );
    assert_eq!(forward.epoch(), Epoch(1));
    assert_eq!(forward.output(), before);
    assert_eq!(sum_value(&forward_bag), 1);
    let corrected = row(4, -1);
    let delta = forward
        .apply(Epoch(1), RelationId(1), &vec![(corrected, m)])
        .unwrap()
        .to_vec();
    add_sum(&mut forward_bag, &delta);
    assert_eq!(sum_value(&forward_bag), 1 - m);

    [
        format!("{name}|sum-order|{forward_result}|{reverse_result}"),
        format!(
            "{name}|sum-overflow-retry|Overflow|1|{}",
            sum_value(&forward_bag)
        ),
    ]
}
fn narrow_type_boundary(ty: LogicalType, name: &str) -> String {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: ty,
            nullable: false,
        },
    ])
    .unwrap();
    let plan = bind(BOUNDARY_SQL, "narrow_values", RelationId(2), schema.clone()).unwrap();
    let value = match ty {
        LogicalType::SmallInt => 32_767,
        LogicalType::Integer => i32::MAX as i64,
        _ => unreachable!(),
    };
    let row = |id| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(id),
                match ty {
                    LogicalType::SmallInt => Value::SmallInt(value as i16),
                    LogicalType::Integer => Value::Integer(value as i32),
                    _ => unreachable!(),
                },
            ],
        )
        .unwrap()
    };
    let rows = vec![(row(1), 1), (row(2), 1)];
    let mut engine = SumEngine::new(
        &plan,
        Limits {
            input_rows: 16,
            state_rows: 128,
            output_rows: 16,
            bytes: 10_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let mut bag = BTreeMap::new();
    add_sum(&mut bag, engine.output());
    add_sum(
        &mut bag,
        engine.apply(Epoch(0), RelationId(2), &rows).unwrap(),
    );
    let result = sum_value(&bag);
    let expected = value * 2;
    assert_eq!(result, expected);
    format!("{name}|boundary|{result}|bigint")
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}");
        }
        println!("{BOUNDARY_SQL}");
        return;
    }
    for (ty, name) in [
        (LogicalType::SmallInt, "smallint"),
        (LogicalType::Integer, "integer"),
    ] {
        for cut in cuts(ty) {
            println!("{name}|{cut}");
        }
    }
    for (ty, name) in [
        (LogicalType::SmallInt, "smallint"),
        (LogicalType::Integer, "integer"),
    ] {
        println!("{}", narrow_type_boundary(ty, name));
        for control in ordered_sum_controls(ty, name) {
            println!("{control}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn same_widths() {
        assert_eq!(
            super::cuts(rock_core::LogicalType::SmallInt),
            super::cuts(rock_core::LogicalType::Integer)
        );
    }
}
