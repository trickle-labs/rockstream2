//! W1-G complete cuts through the paired join aggregate.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: false,
    }
}
#[test]
fn complete_cuts_match_handwritten_fixture_and_reference() {
    let ty = DecimalType::new(18, 2).unwrap();
    let customer = Schema::new(vec![
        field(1, "customer_id", LogicalType::BigInt),
        field(2, "region", LogicalType::BinaryUtf8V1),
    ])
    .unwrap();
    let order = Schema::new(vec![
        field(3, "order_id", LogicalType::BigInt),
        field(4, "customer_id", LogicalType::BigInt),
        field(5, "amount", LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), customer.clone()),
        Plan::source(RelationId(2), order.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let plan = Plan::count_sum_decimal(
        join,
        vec![FieldId(2)],
        FieldId(5),
        FieldId(6),
        "count".into(),
        FieldId(7),
        "sum".into(),
    )
    .unwrap();
    let limits = Limits {
        input_rows: 128,
        state_rows: 1024,
        output_rows: 128,
        bytes: 100_000_000,
        work: 500_000_000,
    };
    let mut engine = JoinCountEngine::new(&plan, limits).unwrap();
    assert!(engine.output().is_empty());
    assert_eq!(engine.current_results().unwrap().len(), 0);
    let mut left = BTreeMap::<Row, i64>::new();
    let mut right = BTreeMap::<Row, i64>::new();
    let mut output = BTreeMap::<Row, i64>::new();
    let mut expected: [BTreeMap<String, (i64, i128)>; 5] = std::array::from_fn(|_| BTreeMap::new());
    for line in include_str!("../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let p: Vec<_> = line.split(',').collect();
        let cut: usize = p[0].parse().unwrap();
        expected[cut].insert(p[1].into(), (p[2].parse().unwrap(), p[3].parse().unwrap()));
    }
    let donor: Vec<_> = include_str!("../../../fixtures/w1g/donor-count-sum-cuts.txt")
        .lines()
        .collect();
    assert_eq!(donor[0], "cut 0: {}");
    for epoch in 0..4 {
        let mut lc = vec![];
        let mut rc = vec![];
        for line in include_str!("../../../fixtures/w1g/transactions.csv")
            .lines()
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
        {
            let p: Vec<_> = line.split(',').collect();
            if p[0].parse::<usize>().unwrap() != epoch {
                continue;
            }
            let w: i64 = p[2].parse().unwrap();
            let id: i64 = p[3].parse().unwrap();
            match p[1] {
                "customer" => lc.push((
                    Row::new(&customer, vec![Value::BigInt(id), Value::Text(p[4].into())]).unwrap(),
                    w,
                )),
                "order" => rc.push((
                    Row::new(
                        &order,
                        vec![
                            Value::BigInt(id),
                            Value::BigInt(p[4].parse().unwrap()),
                            Value::Decimal(Decimal::new(ty, p[5].parse().unwrap()).unwrap()),
                        ],
                    )
                    .unwrap(),
                    w,
                )),
                _ => panic!(),
            }
        }
        for (r, w) in engine.apply(Epoch(epoch as u64), &lc, &rc).unwrap() {
            *output.entry(r.clone()).or_default() += w;
        }
        output.retain(|_, w| *w != 0);
        assert_eq!(
            engine
                .current_results()
                .unwrap()
                .into_iter()
                .collect::<BTreeMap<_, _>>(),
            output,
            "maintained state at cut {}",
            epoch + 1
        );
        for (batch, state) in [(&lc, &mut left), (&rc, &mut right)] {
            for (r, w) in batch {
                *state.entry(r.clone()).or_default() += w;
            }
            state.retain(|_, w| *w != 0);
        }
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let batch = evaluate(
            &plan,
            &sources,
            ReferenceLimits {
                rows: 100_000,
                bytes: 100_000_000,
                work: 500_000_000,
            },
        )
        .unwrap();
        assert_eq!(output, batch, "cut {}", epoch + 1);
        let mut actual = BTreeMap::new();
        let mut donor_bag = BTreeMap::new();
        for (r, w) in &output {
            assert_eq!(*w, 1);
            let [
                Value::Text(region),
                Value::BigInt(count),
                Value::Numeric(sum),
            ] = r.values()
            else {
                panic!()
            };
            assert_eq!(sum.scale(), 2);
            let cents = sum.try_coefficient().unwrap().to_i128().unwrap();
            actual.insert(region.clone(), (*count, cents));
            let region_code = match region.as_str() {
                "North" => 1,
                "South" => 2,
                _ => panic!(),
            };
            donor_bag.insert((region_code, *count, i64::try_from(cents).unwrap()), *w);
        }
        assert_eq!(actual, expected[epoch + 1]);
        assert_eq!(
            format!("cut {}: {donor_bag:?}", epoch + 1),
            donor[epoch + 1]
        );
    }
}
