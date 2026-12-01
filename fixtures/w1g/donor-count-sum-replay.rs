//! W1-G pinned donor join and aggregate. Amounts use exact integer cents.
use std::{collections::BTreeMap, sync::Arc};
use arrow::{array::{Array, Int64Array}, datatypes::{DataType, Field, Schema}, record_batch::RecordBatch};
use rockstream_ops::{aggregate::AggregateOp, join::JoinOp, ArrowZSet};
use rockstream_types::ids::OperatorId;

type Bag = BTreeMap<(i64, i64, i64), i64>;
fn batch(rows: &[(i64, i64, i64)]) -> ArrowZSet {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false), Field::new("v", DataType::Int64, false)]));
    let keys = Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>()));
    let values = Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>()));
    ArrowZSet::new(RecordBatch::try_new(schema, vec![keys, values]).unwrap(), rows.iter().map(|r| r.2).collect())
}
fn project_join(delta: &ArrowZSet) -> ArrowZSet {
    let region = delta.data.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let cents = delta.data.column(3).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(region.null_count(), 0);
    assert_eq!(cents.null_count(), 0);
    assert_eq!(delta.weights.len(), delta.data.num_rows());
    let rows = delta.weights.iter().enumerate().map(|(i, w)| (region.value(i), cents.value(i), *w)).collect::<Vec<_>>();
    batch(&rows)
}
fn apply(bag: &mut Bag, delta: &ArrowZSet) {
    let region = delta.data.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let sum = delta.data.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let count = delta.data.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(delta.weights.len(), delta.data.num_rows());
    assert_eq!(region.null_count() + sum.null_count() + count.null_count(), 0);
    for (i, weight) in delta.weights.iter().enumerate() {
        *bag.entry((region.value(i), count.value(i), sum.value(i))).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}
#[test]
fn donor_join_and_aggregate_match_frozen_expected_cuts() {
    let mut expected: [Bag; 5] = std::array::from_fn(|_| Bag::new());
    for line in include_str!("w1g-expected.csv").lines().filter(|line| !line.is_empty() && !line.starts_with('#')) {
        let f = line.split(',').collect::<Vec<_>>();
        assert_eq!(f.len(), 4);
        let cut: usize = f[0].parse().unwrap();
        assert!((1..4).contains(&cut));
        let region = match f[1] { "North" => 1, "South" => 2, _ => panic!("unknown region") };
        assert!(expected[cut].insert((region, f[2].parse().unwrap(), f[3].parse().unwrap()), 1).is_none());
    }
    let join = JoinOp::new(OperatorId(20), vec![0], vec![0]);
    let aggregate = AggregateOp::new(OperatorId(21));
    let mut observed = Bag::new();
    let mut customers = BTreeMap::<i64, i64>::new();
    let mut orders = BTreeMap::<i64, (i64, i64)>::new();
    assert_eq!(observed, expected[0]);
    println!("cut 0: {observed:?}");
    for epoch in 0..4 {
        let mut left = Vec::new();
        let mut right = Vec::new();
        for line in include_str!("w1g-transactions.csv").lines().filter(|line| !line.is_empty() && !line.starts_with('#')) {
            let f = line.split(',').collect::<Vec<_>>();
            assert_eq!(f.len(), 6);
            let input_epoch = f[0].parse::<usize>().unwrap();
            assert!(input_epoch < 4);
            if input_epoch != epoch { continue; }
            let weight = f[2].parse::<i64>().unwrap();
            assert!(weight == 1 || weight == -1);
            let id = f[3].parse::<i64>().unwrap();
            match f[1] {
                "customer" => {
                    let region = match f[4] { "North" => 1, "South" => 2, _ => panic!("unknown region") };
                    if weight == 1 { assert!(customers.insert(id, region).is_none()); } else { assert_eq!(customers.remove(&id), Some(region)); }
                    left.push((id, region, weight));
                }
                "order" => {
                    let customer = f[4].parse().unwrap();
                    let cents = f[5].parse().unwrap();
                    if weight == 1 { assert!(orders.insert(id, (customer, cents)).is_none()); } else { assert_eq!(orders.remove(&id), Some((customer, cents))); }
                    right.push((customer, cents, weight));
                }
                _ => panic!("unknown relation"),
            }
        }
        let joined = join.process_epoch(batch(&left), batch(&right)).unwrap();
        let delta = aggregate.process_delta(project_join(&joined)).unwrap();
        apply(&mut observed, &delta);
        assert_eq!(observed, expected[epoch + 1], "cut {}", epoch + 1);
        println!("cut {}: {observed:?}", epoch + 1);
    }
    assert_eq!(customers.len(), 2);
    assert!(orders.is_empty());
}
