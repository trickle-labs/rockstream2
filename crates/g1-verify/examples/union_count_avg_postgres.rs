//! SQL UNION-role COUNT/AVG, observed deltas, independent raw cuts and batch bags.
use rock_algebra::{Node, Plan, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const BASE: &str = "SELECT k, region, amount, other FROM s WHERE enabled UNION ALL SELECT k, region, amount, other FROM s WHERE k>1";
fn queries(singleton: bool, integer: bool) -> Vec<String> {
    let queries = vec![
 format!("SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM ({BASE}) u JOIN t ON u.k=t.k GROUP BY u.region"),
 format!("SELECT u.region, COUNT(u.other) AS n, AVG(u.other) AS value FROM ({BASE}) u JOIN t ON u.k=t.k GROUP BY u.region"),
 "SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM (SELECT k, region, amount, other FROM s WHERE enabled UNION ALL SELECT k, region, amount, other FROM s WHERE k>2) u JOIN t ON u.k=t.k GROUP BY u.region".into(),
 format!("SELECT u.region, COUNT(u.amount) AS n, AVG(u.amount) AS value FROM ({BASE}) u JOIN t ON u.k=t.alt GROUP BY u.region"),
];
    if singleton {
        return queries
            .into_iter()
            .map(|q: String| {
                q.replace("COUNT(u.amount) AS n, ", "")
                    .replace("COUNT(u.other) AS n, ", "")
            })
            .collect();
    }
    let mut queries = queries;
    if !integer {
        let combined = format!(
            "SELECT AVG(u.amount) AS value, COUNT(u.region + 1) AS n, SUM(u.amount) AS total FROM ({BASE}) u JOIN t ON u.k=t.k WHERE u.k > 1 GROUP BY u.region"
        );
        queries.extend([
            combined.clone(),
            combined.replace("WHERE u.k > 1", "WHERE u.k > 2"),
            combined.replace("COUNT(u.region + 1) AS n", "COUNT(*) AS n"),
        ]);
    }
    queries
}
fn sources(p: &Plan, out: &mut Vec<RelationId>) {
    match p.node() {
        Node::Source(id) => out.push(*id),
        Node::Project { input, .. }
        | Node::Filter { input, .. }
        | Node::OrderedAggregates { input, .. } => sources(input, out),
        Node::InnerJoin { left, right, .. } | Node::UnionAll { left, right } => {
            sources(left, out);
            sources(right, out)
        }
        node => panic!("unexpected {node:?}"),
    }
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn render(values: &[Value], w: i64) -> String {
    assert_eq!(w, 1);
    let (region, n, avg) = match values {
        [region, Value::BigInt(n), avg] => (region, Some(n), avg),
        [region, avg] => (region, None, avg),
        _ => panic!(),
    };
    let region = match region {
        Value::Null => "NULL".into(),
        Value::BigInt(n) => n.to_string(),
        _ => panic!(),
    };
    let avg = match avg {
        Value::Null => "NULL:NA".into(),
        Value::Numeric(v) => format!("{v}:{}", v.scale()),
        _ => panic!(),
    };
    match n {
        Some(n) => format!("{region}:{n}:{avg}"),
        None => format!("{region}:{avg}"),
    }
}
fn render_combined(values: &[Value], w: i64) -> String {
    assert_eq!(w, 1);
    let [avg, Value::BigInt(count), Value::Numeric(total)] = values else {
        panic!("unexpected combined aggregate output")
    };
    let (avg, avg_scale) = match avg {
        Value::Null => ("NULL".to_owned(), "NA".to_owned()),
        Value::Numeric(value) => (value.to_string(), value.scale().to_string()),
        _ => panic!("unexpected AVG output"),
    };
    format!("{avg}:{avg_scale}:{count}:{total}:{}", total.scale())
}
fn cuts(singleton: bool, integer: bool) -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let amount_type = if integer {
        LogicalType::Integer
    } else {
        LogicalType::Decimal(d)
    };
    let s = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "region", LogicalType::BigInt),
        f(3, "enabled", LogicalType::Boolean),
        f(4, "amount", amount_type),
        f(5, "other", amount_type),
    ])
    .unwrap();
    let t = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "alt", LogicalType::BigInt),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "s",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "t",
            id: RelationId(2),
            schema: &t,
        },
    ];
    let qs = queries(singleton, integer);
    let plans: Vec<_> = qs.iter().map(|q| bind_join(q, &rel).unwrap()).collect();
    for p in &plans {
        let mut ids = Vec::new();
        sources(p, &mut ids);
        assert_eq!(ids, [RelationId(1), RelationId(1), RelationId(2)]);
    }
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 1_000_000_000,
    };
    if singleton {
        let scalar_sql = format!("SELECT AVG(u.amount) FROM ({BASE}) u JOIN t ON u.k=t.k");
        let scalar_plan = bind_join(&scalar_sql, &rel).unwrap();
        let scalar = JoinAvgEngine::new(&scalar_plan, limits).unwrap();
        let initial = scalar.output().iter().collect::<Vec<_>>();
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].1, 1);
        assert!(matches!(initial[0].0.values(), [Value::Null]));
    }
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, limits).unwrap())
        .collect();
    let mut bags: Vec<BTreeMap<AvgRow, i64>> = vec![BTreeMap::new(); plans.len()];
    for (i, e) in engines.iter().enumerate() {
        for (row, w) in e.output().iter() {
            *bags[i].entry(row.to_owned()).or_default() += w;
        }
    }
    let left = |k, region: Option<i64>, enabled, amount: Option<i128>, other: i128| {
        Row::new(
            &s,
            vec![
                Value::BigInt(k),
                region.map_or(Value::Null, Value::BigInt),
                Value::Boolean(enabled),
                amount.map_or(Value::Null, |v| {
                    if integer {
                        Value::Integer(i32::try_from(v / 100).unwrap())
                    } else {
                        Value::Decimal(Decimal::new(d, v).unwrap())
                    }
                }),
                if integer {
                    Value::Integer(i32::try_from(other / 100).unwrap())
                } else {
                    Value::Decimal(Decimal::new(d, other).unwrap())
                },
            ],
        )
        .unwrap()
    };
    let right = |k, alt| Row::new(&t, vec![Value::BigInt(k), Value::BigInt(alt)]).unwrap();
    let (a, n, c) = (
        left(1, Some(10), true, Some(100), 900),
        left(2, Some(20), true, None, 800),
        left(2, Some(20), false, Some(300), 700),
    );
    let (x, y, z) = (
        left(1, Some(10), true, Some(200), 900),
        left(2, Some(20), false, Some(500), 700),
        left(3, None, true, Some(-100), 200),
    );
    let (t1, t2, t3) = (right(1, 9), right(2, 1), right(3, 3));
    let epochs = [
        (
            vec![(a.clone(), 2), (n.clone(), 1), (c.clone(), 1)],
            vec![(t1.clone(), 1), (t2.clone(), 1)],
        ),
        (vec![], vec![]),
        (
            vec![
                (a, -2),
                (c, -1),
                (x.clone(), 1),
                (y.clone(), 1),
                (z.clone(), 1),
            ],
            vec![(t2, -1), (t1.clone(), 1), (t3.clone(), 1)],
        ),
        (
            vec![(n, -1), (x, -1), (y, -1), (z, -1)],
            vec![(t1, -2), (t3, -1)],
        ),
    ];
    let (mut sb, mut tb) = (BTreeMap::new(), BTreeMap::new());
    let mut lines = Vec::new();
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (ls, rs) = &epochs[cut - 1];
            if cut == 3 {
                let empty = vec![];
                let before = engines[0]
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>();
                let absent_l = vec![(ls[2].0.clone(), -1)];
                let absent_r = vec![(rs[2].0.clone(), -1)];
                assert_eq!(
                    engines[0]
                        .apply_sources(
                            Epoch(2),
                            &[(RelationId(1), &absent_l), (RelationId(2), &empty)]
                        )
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    engines[0]
                        .apply_sources(
                            Epoch(2),
                            &[(RelationId(1), &empty), (RelationId(2), &absent_r)]
                        )
                        .err(),
                    Some(Error::InvalidMultiplicity)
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
                if engines.len() > 4 {
                    let before = engines[4]
                        .output()
                        .iter()
                        .map(|(r, w)| (r.to_owned(), w))
                        .collect::<Vec<_>>();
                    let absent = vec![(left(99, Some(99), true, Some(100), 900), -1)];
                    assert_eq!(
                        engines[4]
                            .apply_sources(
                                Epoch(2),
                                &[(RelationId(1), &absent), (RelationId(2), &empty)]
                            )
                            .err(),
                        Some(Error::InvalidMultiplicity)
                    );
                    let overflowing = vec![(left(2, Some(i64::MAX), true, Some(100), 900), 1)];
                    assert_eq!(
                        engines[4]
                            .apply_sources(
                                Epoch(2),
                                &[(RelationId(1), &overflowing), (RelationId(2), &empty)]
                            )
                            .err(),
                        Some(Error::Overflow)
                    );
                    assert_eq!(engines[4].epoch(), Epoch(2));
                    assert_eq!(
                        engines[4]
                            .output()
                            .iter()
                            .map(|(r, w)| (r.to_owned(), w))
                            .collect::<Vec<_>>(),
                        before
                    );
                }
            }
            add(&mut sb, ls);
            add(&mut tb, rs);
            for (i, e) in engines.iter_mut().enumerate() {
                for (row, w) in e
                    .apply_sources(
                        Epoch((cut - 1) as u64),
                        &[(RelationId(1), ls), (RelationId(2), rs)],
                    )
                    .unwrap()
                    .iter()
                {
                    *bags[i].entry(row.to_owned()).or_default() += w;
                }
                bags[i].retain(|_, w| *w != 0);
            }
        }
        let src = Sources::from([
            (
                RelationId(1),
                sb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                tb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let mut parts = Vec::new();
        for (i, p) in plans.iter().enumerate() {
            let a = bags[i]
                .iter()
                .map(|(r, w)| {
                    if i >= 4 {
                        render_combined(r.values(), *w)
                    } else {
                        render(r.values(), *w)
                    }
                })
                .collect::<Vec<_>>();
            let b = evaluate_avg_representations(p, &src, refs)
                .unwrap()
                .iter()
                .map(|(r, w)| {
                    if i >= 4 {
                        render_combined(r.values(), *w)
                    } else {
                        render(r.values(), *w)
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(a, b, "query={i} cut={cut}");
            parts.push(a.join(","));
        }
        lines.push(format!("{cut}|{}", parts.join("|")));
    }
    lines
}
fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let singleton = args.iter().any(|arg| arg == "--singleton");
    let integer = args.iter().any(|arg| arg == "--integer");
    if args.iter().any(|arg| arg == "--sql") {
        for q in queries(singleton, integer) {
            println!("{q}")
        }
    } else {
        for line in cuts(singleton, integer) {
            println!("{line}")
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, RngAlgorithm, RngSeed, TestRunner};
    use rock_algebra::RepresentationRow;
    use std::cell::Cell;

    type SRow = (u8, Option<u8>, bool, Option<i16>, i16);
    type TRow = (u8, u8);
    type SBag = BTreeMap<SRow, i64>;
    type TBag = BTreeMap<TRow, i64>;
    type Snapshot = Vec<(SRow, u8)>;
    type RightSnapshot = Vec<(TRow, u8)>;
    type History = Vec<(Snapshot, RightSnapshot, bool)>;
    type NumericKey = Option<(String, i16)>;
    type CountSumBag = BTreeMap<(i64, NumericKey), i64>;
    type FullBag = BTreeMap<(NumericKey, i64, NumericKey), i64>;

    fn generated_schema() -> (Schema, Schema, DecimalType) {
        let d = DecimalType::new(8, 2).unwrap();
        let field = |id, name: &str, data_type| Field {
            id: FieldId(id),
            name: name.into(),
            data_type,
            nullable: true,
        };
        let s = Schema::new(vec![
            field(1, "k", LogicalType::BigInt),
            field(2, "region", LogicalType::BigInt),
            field(3, "enabled", LogicalType::Boolean),
            field(4, "amount", LogicalType::Decimal(d)),
            field(5, "other", LogicalType::Decimal(d)),
        ])
        .unwrap();
        let t = Schema::new(vec![
            field(1, "k", LogicalType::BigInt),
            field(2, "alt", LogicalType::BigInt),
        ])
        .unwrap();
        (s, t, d)
    }

    fn s_row(schema: &Schema, d: DecimalType, key: SRow) -> Row {
        let (k, region, enabled, amount, other) = key;
        Row::new(
            schema,
            vec![
                Value::BigInt(i64::from(k)),
                region.map_or(Value::Null, |v| Value::BigInt(i64::from(v))),
                Value::Boolean(enabled),
                amount.map_or(Value::Null, |v| {
                    Value::Decimal(Decimal::new(d, i128::from(v)).unwrap())
                }),
                Value::Decimal(Decimal::new(d, i128::from(other)).unwrap()),
            ],
        )
        .unwrap()
    }

    fn t_row(schema: &Schema, key: TRow) -> Row {
        Row::new(
            schema,
            vec![
                Value::BigInt(i64::from(key.0)),
                Value::BigInt(i64::from(key.1)),
            ],
        )
        .unwrap()
    }

    fn snapshot<K: Ord + Copy>(rows: &[(K, u8)]) -> BTreeMap<K, i64> {
        let mut bag = BTreeMap::new();
        for &(key, weight) in rows {
            *bag.entry(key).or_default() += i64::from(weight);
        }
        bag
    }

    fn changes<K: Ord + Copy>(old: &BTreeMap<K, i64>, new: &BTreeMap<K, i64>) -> Vec<(K, i64)> {
        let mut delta = new.clone();
        for (&key, &weight) in old {
            *delta.entry(key).or_default() -= weight;
        }
        delta
            .into_iter()
            .filter(|(_, weight)| *weight != 0)
            .collect()
    }

    fn sql_strategy() -> impl Strategy<Value = History> {
        let source = (
            0u8..4,
            proptest::option::of(0u8..3),
            any::<bool>(),
            proptest::option::of(-20i16..=20),
            -20i16..=20,
        );
        let right = (0u8..4, 0u8..4);
        let s_snapshot = proptest::collection::vec((source, 1u8..4), 0..8);
        let t_snapshot = proptest::collection::vec((right, 1u8..4), 0..8);
        proptest::collection::vec((s_snapshot, t_snapshot, any::<bool>()), 0..8)
    }

    fn reference(
        plan: &Plan,
        s_schema: &Schema,
        t_schema: &Schema,
        d: DecimalType,
        s: &SBag,
        t: &TBag,
    ) -> BTreeMap<RepresentationRow, i64> {
        let sources = Sources::from([
            (
                RelationId(1),
                s.iter()
                    .map(|(&key, &weight)| (s_row(s_schema, d, key), weight))
                    .collect(),
            ),
            (
                RelationId(2),
                t.iter()
                    .map(|(&key, &weight)| (t_row(t_schema, key), weight))
                    .collect(),
            ),
        ]);
        evaluate_avg_representations(
            plan,
            &sources,
            ReferenceLimits {
                rows: 10_000,
                bytes: 4_000_000,
                work: 1_000_000_000,
            },
        )
        .unwrap()
    }

    fn raw_count_sum(s: &SBag, t: &TBag, d: DecimalType) -> CountSumBag {
        #[derive(Default)]
        struct Group {
            count: i64,
            sum: i128,
            amount_support: i64,
        }

        let mut groups = BTreeMap::<Option<u8>, Group>::new();
        for (&(key, region, enabled, amount, _), &left_weight) in s {
            if key <= 1 {
                continue;
            }
            let union_weight = left_weight * if enabled { 2 } else { 1 };
            for (&(right_key, _), &right_weight) in t {
                if key != right_key {
                    continue;
                }
                let joined_weight = union_weight * right_weight;
                let group = groups.entry(region).or_default();
                if region.is_some() {
                    group.count += joined_weight;
                }
                if let Some(amount) = amount {
                    group.amount_support += joined_weight;
                    group.sum += i128::from(amount) * i128::from(joined_weight);
                }
            }
        }

        let mut result = CountSumBag::new();
        for group in groups.into_values() {
            let sum = (group.amount_support > 0).then(|| {
                let value = Decimal::new(d, group.sum).unwrap();
                (decimal_text(value.coefficient(), d.scale()), d.scale())
            });
            *result.entry((group.count, sum)).or_default() += 1;
        }
        result
    }

    fn observed_count_sum(bag: &BTreeMap<AvgRow, i64>) -> CountSumBag {
        let mut result = CountSumBag::new();
        for (row, weight) in bag {
            let [_, Value::BigInt(count), sum] = row.values() else {
                panic!("expected AVG, COUNT and SUM output")
            };
            let sum = match sum {
                Value::Null => None,
                Value::Numeric(value) => Some((value.to_string(), value.scale())),
                _ => panic!("expected nullable DECIMAL SUM output"),
            };
            *result.entry((*count, sum)).or_default() += weight;
        }
        result.retain(|_, weight| *weight != 0);
        result
    }

    fn decimal_text(coefficient: i128, scale: i16) -> String {
        let mut digits = coefficient.unsigned_abs().to_string();
        let scale = usize::try_from(scale).unwrap();
        while digits.len() <= scale {
            digits.insert(0, '0');
        }
        digits.insert(digits.len() - scale, '.');
        if coefficient < 0 {
            format!("-{digits}")
        } else {
            digits
        }
    }

    fn numeric_key(value: &Value) -> NumericKey {
        match value {
            Value::Null => None,
            Value::Numeric(value) => Some((value.to_string(), value.scale())),
            _ => panic!("expected nullable NUMERIC output"),
        }
    }

    fn observed_full(bag: &BTreeMap<AvgRow, i64>) -> FullBag {
        let mut result = FullBag::new();
        for (row, weight) in bag {
            let [avg, Value::BigInt(count), sum] = row.values() else {
                panic!("expected AVG, COUNT and SUM output")
            };
            *result
                .entry((numeric_key(avg), *count, numeric_key(sum)))
                .or_default() += weight;
        }
        result.retain(|_, weight| *weight != 0);
        result
    }

    fn reference_full(bag: &BTreeMap<RepresentationRow, i64>) -> FullBag {
        let mut result = FullBag::new();
        for (row, weight) in bag {
            let [avg, Value::BigInt(count), sum] = row.values() else {
                panic!("expected AVG, COUNT and SUM output")
            };
            *result
                .entry((numeric_key(avg), *count, numeric_key(sum)))
                .or_default() += weight;
        }
        result.retain(|_, weight| *weight != 0);
        result
    }

    fn owned_output(engine: &JoinAvgEngine) -> Vec<(AvgRow, i64)> {
        engine
            .output()
            .iter()
            .map(|(row, weight)| (row.to_owned(), weight))
            .collect()
    }

    fn accumulate(into: &mut BTreeMap<AvgRow, i64>, changes: impl Iterator<Item = (AvgRow, i64)>) {
        for (row, weight) in changes {
            *into.entry(row).or_default() += weight;
        }
        into.retain(|_, weight| *weight != 0);
    }

    fn run_history(history: &History) -> Result<(), TestCaseError> {
        let (s_schema, t_schema, d) = generated_schema();
        let relation = [
            Relation {
                name: "s",
                id: RelationId(1),
                schema: &s_schema,
            },
            Relation {
                name: "t",
                id: RelationId(2),
                schema: &t_schema,
            },
        ];
        let sql = super::queries(false, false)[4].clone();
        let plan = bind_join(&sql, &relation).unwrap();
        let mut ids = Vec::new();
        super::sources(&plan, &mut ids);
        prop_assert_eq!(ids, [RelationId(1), RelationId(1), RelationId(2)]);
        let mut engine = JoinAvgEngine::new(
            &plan,
            Limits {
                input_rows: 32,
                state_rows: 128,
                output_rows: 32,
                bytes: 4_000_000,
                work: 1_000_000_000,
            },
        )
        .unwrap();

        let mut s = SBag::new();
        let mut t = TBag::new();
        let mut observed = BTreeMap::new();
        accumulate(
            &mut observed,
            engine
                .output()
                .iter()
                .map(|(row, weight)| (row.to_owned(), weight)),
        );
        prop_assert!(observed.is_empty());
        prop_assert_eq!(
            observed_full(&observed),
            reference_full(&reference(&plan, &s_schema, &t_schema, d, &s, &t))
        );
        prop_assert_eq!(observed_count_sum(&observed), raw_count_sum(&s, &t, d));

        for (cut, (s_rows, t_rows, invalid)) in history.iter().enumerate() {
            let next_s = snapshot(s_rows);
            let next_t = snapshot(t_rows);
            let ds = changes(&s, &next_s);
            let dt = changes(&t, &next_t);
            let s_delta = ds
                .iter()
                .map(|(key, weight)| (s_row(&s_schema, d, *key), *weight))
                .collect::<Vec<_>>();
            let t_delta = dt
                .iter()
                .map(|(key, weight)| (t_row(&t_schema, *key), *weight))
                .collect::<Vec<_>>();
            let epoch = Epoch(cut as u64);

            if *invalid {
                let mut rejected_s = s_delta.clone();
                rejected_s.push((s_row(&s_schema, d, (99, None, false, None, 0)), -1));
                let before = observed.clone();
                let before_output = owned_output(&engine);
                prop_assert_eq!(
                    engine
                        .apply_sources(
                            epoch,
                            &[(RelationId(1), &rejected_s), (RelationId(2), &t_delta),],
                        )
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                prop_assert_eq!(engine.epoch(), epoch);
                prop_assert_eq!(owned_output(&engine), before_output);
                prop_assert_eq!(&observed, &before);
                prop_assert_eq!(
                    observed_full(&observed),
                    reference_full(&reference(&plan, &s_schema, &t_schema, d, &s, &t))
                );
                prop_assert_eq!(observed_count_sum(&observed), raw_count_sum(&s, &t, d));
            }

            let emitted = engine
                .apply_sources(
                    epoch,
                    &[(RelationId(1), &s_delta), (RelationId(2), &t_delta)],
                )
                .unwrap();
            accumulate(
                &mut observed,
                emitted.iter().map(|(row, weight)| (row.to_owned(), weight)),
            );
            s = next_s;
            t = next_t;
            prop_assert_eq!(
                observed_full(&observed),
                reference_full(&reference(&plan, &s_schema, &t_schema, d, &s, &t))
            );
            prop_assert_eq!(observed_count_sum(&observed), raw_count_sum(&s, &t, d));
            prop_assert_eq!(engine.epoch(), Epoch(cut as u64 + 1));
        }
        Ok(())
    }

    #[test]
    fn generated_union_role_ordered_aggregate_sql_histories_match_every_cut() {
        let coverage = Cell::new((false, false, false, false, false, false, false, false));
        TestRunner::new(Config {
            cases: 96,
            rng_seed: RngSeed::Fixed(0x1450_0044),
            rng_algorithm: RngAlgorithm::ChaCha,
            failure_persistence: None,
            max_shrink_iters: 512,
            ..Config::default()
        })
        .run(&sql_strategy(), |history| {
            let (
                mut duplicate,
                mut null_region_match,
                mut null_amount_match,
                mut passed_filter,
                mut filtered_match,
                mut repeated_role_match,
                mut matching_cross_term,
                mut rejected,
            ) = coverage.get();
            let mut old_s = SBag::new();
            let mut old_t = TBag::new();
            for (s_rows, t_rows, invalid) in &history {
                let next_s = snapshot(s_rows);
                let next_t = snapshot(t_rows);
                let ds = changes(&old_s, &next_s);
                let dt = changes(&old_t, &next_t);
                duplicate |= next_s.values().any(|&weight| weight > 1)
                    || next_t.values().any(|&weight| weight > 1);
                matching_cross_term |= ds.iter().any(|((key, _, _, _, _), left_weight)| {
                    *key > 1
                        && *left_weight > 0
                        && dt.iter().any(|((right_key, _), right_weight)| {
                            *right_key == *key && *right_weight > 0
                        })
                });
                rejected |= *invalid;
                for &(key, region, enabled, amount, _) in next_s.keys() {
                    for &(right_key, _) in next_t.keys() {
                        if key != right_key {
                            continue;
                        }
                        if key > 1 {
                            passed_filter = true;
                            null_region_match |= region.is_none();
                            null_amount_match |= amount.is_none();
                            repeated_role_match |= enabled;
                        } else if enabled {
                            filtered_match = true;
                        }
                    }
                }
                old_s = next_s;
                old_t = next_t;
            }
            coverage.set((
                duplicate,
                null_region_match,
                null_amount_match,
                passed_filter,
                filtered_match,
                repeated_role_match,
                matching_cross_term,
                rejected,
            ));
            run_history(&history)
        })
        .unwrap();
        assert_eq!(
            coverage.get(),
            (true, true, true, true, true, true, true, true)
        );
    }

    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(false, false),
            [
                "0|||||||",
                "1|10:2:1.00000000000000000000:20,20:1:3.0000000000000000:16|10:2:9.0000000000000000:16,20:3:7.6666666666666667:16|10:2:1.00000000000000000000:20,20:0:NULL:NA|10:2:1.00000000000000000000:20|3.0000000000000000:16:3:3.00:2||3.0000000000000000:16:3:3.00:2",
                "2|10:2:1.00000000000000000000:20,20:1:3.0000000000000000:16|10:2:9.0000000000000000:16,20:3:7.6666666666666667:16|10:2:1.00000000000000000000:20,20:0:NULL:NA|10:2:1.00000000000000000000:20|3.0000000000000000:16:3:3.00:2||3.0000000000000000:16:3:3.00:2",
                "3|NULL:2:-1.00000000000000000000:20,10:2:2.0000000000000000:16|NULL:2:2.0000000000000000:16,10:2:9.0000000000000000:16|NULL:2:-1.00000000000000000000:20,10:2:2.0000000000000000:16|NULL:2:-1.00000000000000000000:20|-1.00000000000000000000:20:0:-2.00:2|-1.00000000000000000000:20:0:-2.00:2|-1.00000000000000000000:20:2:-2.00:2",
                "4|||||||"
            ]
        );
    }
    #[test]
    fn raw_singleton_cuts() {
        assert_eq!(
            super::cuts(true, false),
            [
                "0||||",
                "1|10:1.00000000000000000000:20,20:3.0000000000000000:16|10:9.0000000000000000:16,20:7.6666666666666667:16|10:1.00000000000000000000:20,20:NULL:NA|10:1.00000000000000000000:20",
                "2|10:1.00000000000000000000:20,20:3.0000000000000000:16|10:9.0000000000000000:16,20:7.6666666666666667:16|10:1.00000000000000000000:20,20:NULL:NA|10:1.00000000000000000000:20",
                "3|NULL:-1.00000000000000000000:20,10:2.0000000000000000:16|NULL:2.0000000000000000:16,10:9.0000000000000000:16|NULL:-1.00000000000000000000:20,10:2.0000000000000000:16|NULL:-1.00000000000000000000:20",
                "4||||",
            ]
        );
    }
    #[test]
    fn integer_representation_cuts_match_raw_decimal_fixture() {
        let decimal = super::cuts(false, false)
            .into_iter()
            .map(|line| line.split('|').take(5).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>();
        assert_eq!(super::cuts(false, true), decimal);
    }
    #[test]
    fn singleton_integer_matches_independent_common_cuts() {
        assert_eq!(super::cuts(true, true), super::cuts(true, false));
    }
}
