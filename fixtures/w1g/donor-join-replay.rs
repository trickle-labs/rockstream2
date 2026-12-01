//! Local W1-G join-only replay; region mapping is North=1, South=2.
use std::collections::BTreeMap;
use std::sync::Arc;
use arrow::array::{Array,Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use rockstream_ops::{join::JoinOp, ArrowZSet};
use rockstream_types::ids::OperatorId;

type Bag = BTreeMap<(i64,i64,i64,i64), i64>;
fn batch(rows: &[(i64,i64,i64)]) -> ArrowZSet {
    let schema = Arc::new(Schema::new(vec![Field::new("k",DataType::Int64,false),Field::new("v",DataType::Int64,false)]));
    let k = Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>()));
    let v = Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>()));
    let weights = rows.iter().map(|r| r.2).collect();
    ArrowZSet::new(RecordBatch::try_new(schema,vec![k,v]).unwrap(), weights)
}
fn accumulate(bag: &mut Bag, delta: &ArrowZSet) {
    assert_eq!(delta.weights.len(), delta.data.num_rows());
    let cols = (0..4).map(|i| delta.data.column(i).as_any().downcast_ref::<Int64Array>().unwrap()).collect::<Vec<_>>();
    assert!(cols.iter().all(|col| col.null_count() == 0));
    for (i,weight) in delta.weights.iter().enumerate() {
        let row = (cols[0].value(i),cols[1].value(i),cols[2].value(i),cols[3].value(i));
        *bag.entry(row).or_default() += weight;
    }
    bag.retain(|_,v| *v != 0);
}
#[test]
fn donor_join_matches_independently_specified_w1g_cuts() {
    let fixture = include_str!("w1g-transactions.csv");
    let expected = [
        Bag::new(),
        Bag::from([((1,1,1,1000),1),((1,1,1,2000),1),((2,2,2,700),1)]),
        Bag::from([((1,2,1,1000),1),((1,2,1,2500),1),((2,2,2,400),1)]),
        Bag::from([((1,2,1,2500),1),((2,1,2,600),1)]),
        Bag::new(),
    ];
    let op=JoinOp::new(OperatorId(20),vec![0],vec![0]);
    let mut observed = Bag::new();
    let mut customers = BTreeMap::<i64,i64>::new();
    let mut orders = BTreeMap::<i64,(i64,i64)>::new();
    assert_eq!(observed, expected[0]);
    println!("cut 0: {observed:?}");
    for epoch in 0..4 {
        let mut left=Vec::new();
        let mut right=Vec::new();
        for line in fixture.lines().filter(|line| !line.is_empty() && !line.starts_with('#')) {
            let f=line.split(',').collect::<Vec<_>>();
            assert_eq!(f.len(),6);
            if f[0].parse::<usize>().unwrap()!=epoch { continue; }
            let weight=f[2].parse::<i64>().unwrap();
            assert!(weight == 1 || weight == -1);
            let id=f[3].parse::<i64>().unwrap();
            match f[1] {
                "customer" => {
                    let region=match f[4] { "North"=>1,"South"=>2,_=>panic!("unknown region") };
                    if weight == 1 { assert!(customers.insert(id,region).is_none()); } else { assert_eq!(customers.remove(&id),Some(region)); }
                    left.push((id,region,weight));
                }
                "order" => {
                    let customer=f[4].parse().unwrap(); let cents=f[5].parse().unwrap();
                    if weight == 1 { assert!(orders.insert(id,(customer,cents)).is_none()); } else { assert_eq!(orders.remove(&id),Some((customer,cents))); }
                    right.push((customer,cents,weight));
                }
                _=>panic!("unknown table"),
            }
        }
        let delta=op.process_epoch(batch(&left),batch(&right)).unwrap();
        accumulate(&mut observed,&delta);
        assert_eq!(observed,expected[epoch+1],"cut {}",epoch+1);
        println!("cut {}: {observed:?}",epoch+1);
    }
    assert_eq!(customers.len(),2);
    assert!(orders.is_empty());
}
