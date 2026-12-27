//! Fixed-delta W1 work evidence. Counters measure logical index operations and owned copies.
//! Allocator requests and peak live growth are captured separately across the complete apply.
use crate::w1_observe::{Control, Counts, reset, set_control, snapshot};

use rock_core::decimal::{Decimal, DecimalType};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::collections::BTreeMap;

fn field(id: u64, name: &str, data_type: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable: false,
    }
}

pub(super) fn schemas() -> (Schema, Schema) {
    let customer = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let orders = Schema::new(vec![
        field(3, "order_id", LogicalType::BigInt),
        field(4, "customer_id", LogicalType::BigInt),
        field(
            5,
            "amount",
            LogicalType::Decimal(DecimalType::new(18, 2).unwrap()),
        ),
    ])
    .unwrap();
    (customer, orders)
}

fn customer(schema: &Schema, id: i64, region: &str) -> Row {
    Row::new(schema, vec![Value::BigInt(id), Value::Text(region.into())]).unwrap()
}

fn order(schema: &Schema, id: i64, customer_id: i64, cents: i128) -> Row {
    let amount = Decimal::new(DecimalType::new(18, 2).unwrap(), cents).unwrap();
    Row::new(
        schema,
        vec![
            Value::BigInt(id),
            Value::BigInt(customer_id),
            Value::Decimal(amount),
        ],
    )
    .unwrap()
}

type Delta = Vec<(Row, i64)>;
type Bag = BTreeMap<Row, i64>;

fn transactions(customers: &Schema, orders: &Schema) -> [(Delta, Delta); 4] {
    let mut epochs: [(Delta, Delta); 4] = Default::default();
    for line in include_str!("../../../fixtures/w1g/transactions.csv")
        .lines()
        .filter(|l| !l.starts_with('#'))
    {
        let fields: Vec<_> = line.split(',').collect();
        let [epoch, table, weight, id, payload, cents] = fields.as_slice() else {
            panic!("fixture row {line}")
        };
        let epoch = &mut epochs[epoch.parse::<usize>().unwrap()];
        let weight = weight.parse().unwrap();
        let id = id.parse().unwrap();
        match *table {
            "customer" => epoch.0.push((customer(customers, id, payload), weight)),
            "order" => epoch.1.push((
                order(orders, id, payload.parse().unwrap(), cents.parse().unwrap()),
                weight,
            )),
            _ => panic!("fixture table {table}"),
        }
    }
    epochs
}

fn accumulate(bag: &mut Bag, delta: &[(Row, i64)]) {
    for (row, weight) in delta {
        let count = bag.entry(row.clone()).or_default();
        *count += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}

fn assert_w1_scale<'a>(rows: impl IntoIterator<Item = &'a Row>) {
    for row in rows {
        let [_, _, Value::Numeric(sum)] = row.values() else {
            panic!("unexpected W1-G row")
        };
        assert_eq!(sum.scale(), 2, "W1-G NUMERIC display scale");
    }
}

fn expected_row(schema: &Schema, region: &str, count: i64, cents: i128) -> Row {
    let sum = rock_core::scaled_numeric::ScaledNumeric::new(cents.into(), 2).unwrap();
    Row::new(
        schema,
        vec![
            Value::Text(region.into()),
            Value::BigInt(count),
            Value::Numeric(sum),
        ],
    )
    .unwrap()
}

fn expected(schema: &Schema, background: &Bag) -> [Bag; 5] {
    let mut cuts = std::array::from_fn(|_| background.clone());
    for line in include_str!("../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|l| !l.starts_with('#'))
    {
        let fields: Vec<_> = line.split(',').collect();
        let [cut, region, count, cents] = fields.as_slice() else {
            panic!("fixture row {line}")
        };
        let row = expected_row(
            schema,
            region,
            count.parse().unwrap(),
            cents.parse().unwrap(),
        );
        assert!(cuts[cut.parse::<usize>().unwrap()].insert(row, 1).is_none());
    }
    cuts
}

use crate::{JoinCountEngine, Limits};
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use std::time::Instant;

#[derive(Debug, Default, Clone, Copy)]
struct Measurement {
    ops: Counts,
    allocated: u64,
    peak_growth: u64,
    emissions: usize,
}

fn replay(
    plan: &Plan,
    customers: &Schema,
    orders: &Schema,
    background: i64,
    control: Control,
) -> [Measurement; 5] {
    let mut engine = JoinCountEngine::new(
        plan,
        Limits {
            input_rows: 32,
            state_rows: 512,
            output_rows: 32,
            bytes: 16_000_000,
            work: 150_000_000,
        },
    )
    .unwrap();
    let mut actual = Bag::new();
    let mut baseline = Bag::new();
    assert!(engine.output().is_empty());
    assert_w1_scale(engine.output().iter().map(|(row, _)| row));
    for n in 0..background {
        let key = 1_000 + n;
        let region = format!("B{n:04}");
        let left = vec![(customer(customers, key, &region), 1)];
        let right = vec![(order(orders, key, key, 100), 1)];
        let row = expected_row(plan.schema(), &region, 1, 100);
        baseline.insert(row, 1);
        let changes = engine.apply(engine.epoch(), &left, &right).unwrap();
        assert_w1_scale(changes.iter().map(|(row, _)| row));
        accumulate(&mut actual, changes);
        assert_w1_scale(actual.keys());
        assert_eq!(actual, baseline);
    }
    let expected = expected(plan.schema(), &baseline);
    assert_eq!(actual, expected[0]);
    let mut measurements = [Measurement::default(); 5];
    // Empty final epoch accounts for retiring the previous delta. The implementation is synchronous.
    for (i, (left, right)) in transactions(customers, orders)
        .into_iter()
        .chain([Default::default()])
        .enumerate()
    {
        reset();
        set_control(control);
        let start = Instant::now();
        let alloc = allocation_counter::measure(|| {
            engine.apply(engine.epoch(), &left, &right).unwrap();
        });
        let elapsed = start.elapsed();
        set_control(Control::Indexed);
        let m = Measurement {
            ops: snapshot(),
            allocated: alloc.bytes_total,
            peak_growth: alloc.bytes_max,
            emissions: engine.output().len(),
        };
        eprintln!(
            "background={background} control={control:?} update={i} {m:?} elapsed={elapsed:?}"
        );
        measurements[i] = m;
        assert_w1_scale(engine.output().iter().map(|(row, _)| row));
        accumulate(&mut actual, engine.output());
        assert_w1_scale(actual.keys());
        assert_eq!(actual, expected[(i + 1).min(4)]);
    }
    measurements
}

fn within_bounds(m: Measurement, small: Measurement) -> bool {
    // Same updated W1 keys and outputs at every scale. Allow two 4 KiB index-node
    // splits beyond the smallest run. The largest control copies at least 200 rows.
    m.ops.probes <= 48
        && m.ops.visits <= 40
        && m.ops.matches <= 32
        && m.ops.copied_bytes + m.ops.possible_move_bytes <= 32 * 1024
        && m.emissions <= 6
        && m.allocated <= 64 * 1024
        && m.peak_growth <= 64 * 1024
        && m.allocated <= small.allocated + 8 * 1024
}

pub(super) fn check_ladder(plan: &Plan, customers: &Schema, orders: &Schema) {
    let small = replay(plan, customers, orders, 1, Control::Indexed);
    for n in [1, 10, 100] {
        let indexed = if n == 1 {
            small
        } else {
            replay(plan, customers, orders, n, Control::Indexed)
        };
        for (m, reference) in indexed.into_iter().zip(small) {
            assert!(
                within_bounds(m, reference),
                "indexed {n}× exceeded frozen limits: {m:?}"
            );
        }
    }
    let scan = replay(plan, customers, orders, 100, Control::Scan);
    let copy = replay(plan, customers, orders, 100, Control::Copy);
    assert!(
        scan.into_iter()
            .zip(small)
            .all(|(m, r)| m.ops.visits > 40 && !within_bounds(m, r))
    );
    assert!(
        copy.into_iter()
            .zip(small)
            .all(|(m, r)| m.allocated > r.allocated + 8 * 1024 && !within_bounds(m, r))
    );
    let aggregate_scan = replay(plan, customers, orders, 100, Control::AggregateScan);
    assert!(
        aggregate_scan
            .into_iter()
            .zip(small)
            .all(|(m, r)| m.ops.visits > 40 && !within_bounds(m, r))
    );
    let aggregate_copy = replay(plan, customers, orders, 100, Control::AggregateCopy);
    assert!(
        aggregate_copy
            .into_iter()
            .zip(small)
            .all(|(m, r)| m.allocated > r.allocated + 8 * 1024 && !within_bounds(m, r))
    );
}

fn plan(customers: &Schema, orders: &Schema) -> Plan {
    use rock_core::RelationId;
    let join = Plan::inner_join(
        Plan::source(RelationId(1), customers.clone()),
        Plan::source(RelationId(2), orders.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let aggregate = Plan::count_sum_decimal(
        join,
        vec![FieldId(2)],
        FieldId(5),
        FieldId(6),
        "order_count".into(),
        FieldId(7),
        "revenue".into(),
    )
    .unwrap();
    // The SQL adapter emits a final column projection, including the visible aliases.
    let columns = [(2, 8, "region"), (6, 9, "order_count"), (7, 10, "revenue")];
    Plan::project(
        aggregate,
        columns
            .into_iter()
            .map(|(source, output, name)| Projection {
                id: FieldId(output),
                name: name.into(),
                expr: Expr::Column(FieldId(source)),
            })
            .collect(),
    )
    .unwrap()
}

#[test]
fn w1_move_copies_group_keys_once() {
    let (customers, orders) = schemas();
    let plan = plan(&customers, &orders);
    let measure = |n: i64, from: &str, to: &str| {
        let limits = Limits {
            input_rows: 32,
            state_rows: 512,
            output_rows: 32,
            bytes: 16_000_000,
            work: 150_000_000,
        };
        let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
        let prior = customer(&customers, 1, from);
        let seed = (1..=n).map(|id| (order(&orders, id, 1, 125), 1)).collect();
        let old = expected_row(plan.schema(), from, n, i128::from(n) * 125);
        let new = expected_row(plan.schema(), to, n, i128::from(n) * 125);
        assert_eq!(
            engine
                .apply(Epoch(0), &vec![(prior.clone(), 1)], &seed)
                .unwrap(),
            &[(old.clone(), 1)]
        );
        let moved = vec![(prior, -1), (customer(&customers, 1, to), 1)];
        let empty = vec![];
        reset();
        let allocation = allocation_counter::measure(|| {
            engine.apply(Epoch(1), &moved, &empty).unwrap();
        });
        let ops = snapshot();
        let work = engine.last_work();
        eprintln!("orders={n} {from}->{to} {ops:?} work={work} allocation={allocation:?}");
        assert_w1_scale(engine.output().iter().map(|(row, _)| row));
        let mut delta = Bag::new();
        accumulate(&mut delta, engine.output());
        assert_eq!(delta, Bag::from([(old, -1), (new, 1)]));
        assert!(engine.apply(Epoch(2), &empty, &empty).unwrap().is_empty());
        (ops.copied_bytes, work)
    };
    let cases = [
        ("North", "South"),
        ("A", "Longer region"),
        ("Longer region", "A"),
        ("Longer region", "Z"),
    ]
    .map(|(from, to)| {
        let one = measure(1, from, to);
        let many = measure(16, from, to);
        // Each extra order joins twice. The two group keys are already owned.
        let joined_pair = 10 * size_of::<Value>() + from.len() + to.len();
        assert!(
            many.0 <= one.0 + 15 * joined_pair,
            "{} > {} + 15 * {joined_pair}",
            many.0,
            one.0
        );
        many
    });
    let (_, short_first_work) = cases[2];
    let (_, long_first_work) = cases[3];
    assert_eq!(
        short_first_work - long_first_work,
        16 * 12 * (32 * usize::BITS as usize)
    );

    let from = "North";
    let to = "South";
    let limits = Limits {
        input_rows: 32,
        state_rows: 512,
        output_rows: 32,
        bytes: 16_000_000,
        work: 150_000_000,
    };
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    let prior = customer(&customers, 1, from);
    let seed = (1..=16).map(|id| (order(&orders, id, 1, 125), 1)).collect();
    engine
        .apply(Epoch(0), &vec![(prior.clone(), 1)], &seed)
        .unwrap();
    let before = engine.output().to_vec();
    let moved = vec![(prior, -1), (customer(&customers, 1, to), 1)];
    let expected = cases[0].1;
    assert!(matches!(
        engine.apply_bounded_work(Epoch(1), &moved, &vec![], expected - 1),
        Err(crate::Error::WorkLimit)
    ));
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(engine.output(), before);
    let old = expected_row(plan.schema(), from, 16, 2_000);
    let new = expected_row(plan.schema(), to, 16, 2_000);
    assert_eq!(
        engine.apply(Epoch(1), &moved, &vec![]).unwrap(),
        &[(old, -1), (new, 1)]
    );
}

fn same_source_count_join_plan(schema: &Schema) -> Plan {
    let source = Plan::source(RelationId(1), schema.clone());
    let count = Plan::count(
        source.clone(),
        vec![FieldId(1)],
        None,
        FieldId(10),
        "group_count".into(),
    )
    .unwrap();
    let alias = Plan::project(
        source,
        vec![
            Projection {
                id: FieldId(20),
                name: "alias_group".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(21),
                name: "alias_key".into(),
                expr: Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(22),
                name: "alias_value".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let join = Plan::inner_join(count, alias, vec![(FieldId(1), FieldId(21))]).unwrap();
    Plan::count(
        join,
        vec![FieldId(1)],
        None,
        FieldId(30),
        "match_count".into(),
    )
    .unwrap()
}

fn same_source_row(schema: &Schema, group: i64, key: i64, value: i64) -> Row {
    Row::new(
        schema,
        vec![
            Value::BigInt(group),
            Value::BigInt(key),
            Value::BigInt(value),
        ],
    )
    .unwrap()
}

fn same_source_expected(plan: &Plan, source: &Bag) -> Bag {
    evaluate(
        plan,
        &Sources::from([(
            RelationId(1),
            source
                .iter()
                .map(|(row, weight)| (row.clone(), *weight))
                .collect(),
        )]),
        ReferenceLimits {
            work: 1_000_000_000,
            rows: 10_000,
            bytes: 100_000_000,
        },
    )
    .unwrap()
}

fn same_source_replay(unrelated: usize, control: Control) -> Measurement {
    let source_schema = Schema::new(vec![
        field(1, "group", LogicalType::BigInt),
        field(2, "lookup", LogicalType::BigInt),
        field(3, "value", LogicalType::BigInt),
    ])
    .unwrap();
    let plan = same_source_count_join_plan(&source_schema);
    let mut engine = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 32,
            state_rows: 512,
            output_rows: 32,
            bytes: 16_000_000,
            work: 150_000_000,
        },
    )
    .unwrap();
    let mut actual = Bag::new();
    let mut source = Bag::new();
    assert!(engine.output().is_empty());
    for (i, row) in std::iter::once(same_source_row(&source_schema, 0, 0, 0))
        .chain((0..unrelated).map(|i| {
            let key = i64::try_from(i).unwrap() + 1_000;
            same_source_row(&source_schema, key, key, key)
        }))
        .enumerate()
    {
        let batch = vec![(row, 1)];
        let delta = engine
            .apply_sources(engine.epoch(), &[(RelationId(1), &batch)])
            .unwrap()
            .to_vec();
        accumulate(&mut actual, &delta);
        accumulate(&mut source, &batch);
        assert_eq!(engine.epoch(), Epoch(u64::try_from(i + 1).unwrap()));
    }
    assert_eq!(actual, same_source_expected(&plan, &source));

    let change = vec![(same_source_row(&source_schema, 0, 0, 1), 1)];
    reset();
    set_control(control);
    let start = Instant::now();
    let allocation = allocation_counter::measure(|| {
        engine
            .apply_sources(engine.epoch(), &[(RelationId(1), &change)])
            .unwrap();
    });
    let elapsed = start.elapsed();
    set_control(Control::Indexed);
    let measurement = Measurement {
        ops: snapshot(),
        allocated: allocation.bytes_total,
        peak_growth: allocation.bytes_max,
        emissions: engine.output().len(),
    };
    eprintln!(
        "same-source-count unrelated={unrelated} control={control:?} {measurement:?} elapsed={elapsed:?}"
    );

    let delta = engine.output().to_vec();
    let mut delta_bag = Bag::new();
    accumulate(&mut delta_bag, &delta);
    assert_eq!(
        delta_bag,
        Bag::from([
            (
                Row::new(plan.schema(), vec![Value::BigInt(0), Value::BigInt(1)],).unwrap(),
                -1,
            ),
            (
                Row::new(plan.schema(), vec![Value::BigInt(0), Value::BigInt(2)],).unwrap(),
                1,
            ),
        ])
    );
    accumulate(&mut actual, &delta);
    accumulate(&mut source, &change);
    assert_eq!(actual, same_source_expected(&plan, &source));
    measurement
}

#[test]
fn same_source_count_join_fixed_delta_is_key_local() {
    let small = same_source_replay(1, Control::Indexed);
    for unrelated in [10, 100] {
        let measured = same_source_replay(unrelated, Control::Indexed);
        assert!(
            within_bounds(measured, small),
            "same-source indexed {unrelated}× exceeded frozen limits: {measured:?}"
        );
    }
    let scan = same_source_replay(100, Control::Scan);
    assert!(
        scan.ops.visits > 40 && !within_bounds(scan, small),
        "same-source result-equivalent scan was not detected: {scan:?}"
    );
    let copy = same_source_replay(100, Control::Copy);
    assert!(
        copy.allocated > small.allocated + 8 * 1024 && !within_bounds(copy, small),
        "same-source result-equivalent copy was not detected: {copy:?}"
    );
    let aggregate_scan = same_source_replay(100, Control::AggregateScan);
    assert!(
        aggregate_scan.ops.visits > 40 && !within_bounds(aggregate_scan, small),
        "same-source aggregate scan was not detected: {aggregate_scan:?}"
    );
    let aggregate_copy = same_source_replay(100, Control::AggregateCopy);
    assert!(
        aggregate_copy.allocated > small.allocated + 8 * 1024
            && !within_bounds(aggregate_copy, small),
        "same-source aggregate copy was not detected: {aggregate_copy:?}"
    );
}

#[test]
fn w1_small_fixed_delta() {
    let (customers, orders) = schemas();
    let p = plan(&customers, &orders);
    for m in replay(&p, &customers, &orders, 1, Control::Indexed) {
        assert!(within_bounds(m, m), "{m:?}");
    }
}

#[test]
#[ignore = "full W1 1×/10×/100× ladder and result-equivalent scan/copy controls"]
fn w1_fixed_delta_ladder() {
    let (customers, orders) = schemas();
    check_ladder(&plan(&customers, &orders), &customers, &orders);
}

#[test]
#[should_panic(expected = "W1-G NUMERIC display scale")]
fn scale_check_rejects_value_equal_wrong_scale() {
    let (customers, orders) = schemas();
    let plan = plan(&customers, &orders);
    let correct = expected_row(plan.schema(), "North", 1, 100);
    let wrong = Row::new(
        plan.schema(),
        vec![
            Value::Text("North".into()),
            Value::BigInt(1),
            Value::Numeric(rock_core::scaled_numeric::ScaledNumeric::new(1000.into(), 3).unwrap()),
        ],
    )
    .unwrap();
    assert_eq!(wrong, correct);
    assert_w1_scale([&wrong]);
}
