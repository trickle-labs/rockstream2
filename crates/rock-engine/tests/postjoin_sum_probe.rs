use rock_algebra::{EvaluationError, Expr, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, JoinCountEngine, Limits};
fn f(id: u64, t: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: t,
        nullable: false,
    }
}
fn setup(predicate: Expr) -> (Plan, Schema, Schema, DecimalType) {
    let d = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let filtered = Plan::filter(j, predicate).unwrap();
    let p = Plan::sum_decimal(filtered, vec![], FieldId(4), FieldId(5), "sum".into()).unwrap();
    (p, l, r, d)
}
fn lim() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn lit(v: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(v),
        data_type: LogicalType::BigInt,
    }
}
#[test]
fn unmatched_fallible_predicate_is_masked_then_matched_error_retries() {
    let pred = Expr::Greater(
        Box::new(Expr::Add(
            Box::new(Expr::Column(FieldId(2))),
            Box::new(lit(1)),
        )),
        Box::new(lit(0)),
    );
    let (p, l, r, d) = setup(pred);
    let left = |flag| Row::new(&l, vec![Value::BigInt(7), Value::BigInt(flag)]).unwrap();
    let right = |key| {
        Row::new(
            &r,
            vec![
                Value::BigInt(key),
                Value::Decimal(Decimal::new(d, 300).unwrap()),
            ],
        )
        .unwrap()
    };
    let bad = left(i64::MAX);
    let good = left(1);
    let other = right(8);
    let matching = right(7);
    let mut e = JoinCountEngine::new(&p, lim()).unwrap();
    assert!(
        e.apply(Epoch(0), &vec![(bad.clone(), 1)], &vec![(other.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(matching.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(matching.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), &vec![(bad, -1), (good, 1)], &vec![(matching, 1)])
        .unwrap();
    let expected = Row::new(
        p.schema(),
        vec![Value::Numeric(ScaledNumeric::new(300.into(), 2).unwrap())],
    )
    .unwrap();
    let null = Row::new(p.schema(), vec![Value::Null]).unwrap();
    assert_eq!(
        delta
            .iter()
            .cloned()
            .collect::<std::collections::BTreeMap<_, _>>(),
        std::collections::BTreeMap::from([(null, -1), (expected, 1)])
    );
}
#[test]
fn wide_pair_false_is_masked_true_is_summed() {
    for pass in [false, true] {
        let (p, l, r, d) = setup(Expr::Literal {
            value: Value::Boolean(pass),
            data_type: LogicalType::Boolean,
        });
        let a = Row::new(&l, vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
        let b = Row::new(
            &r,
            vec![
                Value::BigInt(7),
                Value::Decimal(Decimal::new(d, 200).unwrap()),
            ],
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, lim()).unwrap();
        let delta = e
            .apply(Epoch(0), &vec![(a, i64::MAX)], &vec![(b, i64::MAX)])
            .unwrap();
        if pass {
            assert_eq!(delta.len(), 2);
            assert!(delta.iter().any(|(r,w)|*w==1 && matches!(r.values(),[Value::Numeric(v)] if v.to_string()=="170141183460469231694793815568465002498.00")));
        } else {
            assert!(delta.is_empty());
        }
    }
}

#[test]
fn probe_reference_fails_closed_for_new_shape() {
    let (p, _, _, _) = setup(Expr::Literal {
        value: Value::Boolean(false),
        data_type: LogicalType::Boolean,
    });
    assert_eq!(
        evaluate(
            &p,
            &Sources::new(),
            ReferenceLimits {
                rows: 1000,
                bytes: 100_000_000,
                work: 1_000_000_000
            }
        ),
        Err(EvaluationError::UnsupportedPlan)
    );
}
