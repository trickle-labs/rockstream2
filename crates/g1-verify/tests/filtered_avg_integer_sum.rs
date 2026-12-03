use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;

fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}

fn apply(bag: &mut BTreeMap<AvgRow, i64>, changes: AvgChanges<'_>) {
    for (row, weight) in changes.iter() {
        *bag.entry(row.to_owned()).or_default() += weight;
    }
    bag.retain(|_, weight| *weight != 0);
}

fn render(values: &[Value]) -> (i64, String, i64) {
    let [
        Value::BigInt(count),
        Value::Numeric(avg),
        Value::BigInt(sum),
    ] = values
    else {
        panic!("unexpected result: {values:?}");
    };
    (*count, avg.to_string(), *sum)
}

#[test]
fn filtered_join_mixes_avg_and_integer_sum_with_retry() {
    let d = DecimalType::new(8, 0).unwrap();
    let l = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "flag", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "x", LogicalType::BigInt),
        field(3, "d", LogicalType::Decimal(d)),
        field(4, "i", LogicalType::Integer),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join(
        "SELECT COUNT(r.x+1), AVG(r.d), SUM(r.i) FROM l JOIN r ON l.k=r.k WHERE l.flag",
        &relations,
    )
    .unwrap();
    let left = |k, flag| Row::new(&l, vec![Value::BigInt(k), flag]).unwrap();
    let right = |k, x, decimal, integer| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::BigInt(x),
                Value::Decimal(Decimal::new(d, decimal).unwrap()),
                Value::Integer(integer),
            ],
        )
        .unwrap()
    };
    let ls = vec![
        (left(1, Value::Boolean(true)), 1),
        (left(2, Value::Boolean(false)), 1),
        (left(3, Value::Null), 1),
    ];
    let a = right(1, 1, 1, -3);
    let b = right(1, 2, 2, 7);
    let masked = vec![
        (right(2, i64::MAX, 9, 999), 1),
        (right(3, i64::MAX, 9, 999), 1),
    ];
    let rs = vec![
        (a.clone(), 1),
        (b.clone(), 1),
        masked[0].clone(),
        masked[1].clone(),
    ];
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engine = JoinAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    apply(&mut bag, engine.output());
    assert_eq!(bag.len(), 1);
    assert!(matches!(
        bag.keys().next().unwrap().values(),
        [Value::BigInt(0), Value::Null, Value::Null]
    ));
    apply(&mut bag, engine.apply(Epoch(0), &ls, &rs).unwrap());
    let check = |bag: &BTreeMap<AvgRow, i64>, right, expected| {
        let actual = bag
            .iter()
            .map(|(row, w)| (render(row.values()), *w))
            .collect::<BTreeMap<_, _>>();
        let reference = evaluate_avg_representations(
            &p,
            &Sources::from([(RelationId(1), ls.clone()), (RelationId(2), right)]),
            refs,
        )
        .unwrap();
        let reference = reference
            .iter()
            .map(|(row, w)| (render(row.values()), *w))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, BTreeMap::from([(expected, 1)]));
        assert_eq!(reference, actual);
    };
    check(&bag, rs.clone(), (2, "1.5000000000000000".into(), 4));
    let before = engine
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    let bad = right(1, i64::MAX, 1, 5);
    assert!(matches!(
        engine.apply(Epoch(1), &vec![], &vec![(bad, 1)]),
        Err(Error::Overflow)
    ));
    assert_eq!(engine.epoch(), Epoch(1));
    assert_eq!(
        engine
            .output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let c = right(1, 3, 3, 5);
    apply(
        &mut bag,
        engine
            .apply(Epoch(1), &vec![], &vec![(c.clone(), 1)])
            .unwrap(),
    );
    let mut after = rs;
    after.push((c, 1));
    check(&bag, after, (3, "2.0000000000000000".into(), 9));
}
