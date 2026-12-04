//! Direct DECIMAL SUM through atomic incremental epochs.
use rock_algebra::{Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use rock_engine::{Error, Limits, SumEngine};
use std::collections::BTreeMap;
fn schema(t: DecimalType) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::Decimal(t),
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(t: DecimalType, g: Option<i64>, v: Option<i128>) -> Row {
    Row::new(
        &schema(t),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, |x| Value::Decimal(Decimal::new(t, x).unwrap())),
        ],
    )
    .unwrap()
}
fn plan(t: DecimalType, grouped: bool) -> Plan {
    Plan::sum_decimal(
        Plan::source(RelationId(1), schema(t)),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "sum".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 64,
        bytes: 5_000_000,
        work: 100_000_000,
    }
}
fn n(v: i128, s: i16) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(v), s).unwrap())
}
fn out(p: &Plan, values: Vec<Value>) -> Row {
    Row::new(p.schema(), values).unwrap()
}
fn accum(b: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn check(p: &Plan, bag: &BTreeMap<Row, i64>, src: Vec<(Row, i64)>, want: BTreeMap<Row, i64>) {
    assert_eq!(bag, &want);
    assert_eq!(
        evaluate(
            p,
            &Sources::from([(RelationId(1), src)]),
            ReferenceLimits {
                work: 2_000_000,
                rows: 10_000,
                bytes: 10_000_000
            }
        )
        .unwrap(),
        want
    );
}

#[test]
fn grouped_null_retraction_and_atomic_invalid_retry() {
    let t = DecimalType::new(8, 2).unwrap();
    let p = plan(t, true);
    let a = row(t, Some(1), Some(123));
    let null = row(t, Some(1), None);
    let ng = row(t, None, None);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    assert!(e.output().is_empty());
    accum(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 2), (null.clone(), 1), (ng.clone(), 1)],
        )
        .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(a.clone(), 2), (null.clone(), 1), (ng.clone(), 1)],
        BTreeMap::from([
            (out(&p, vec![Value::BigInt(1), n(246, 2)]), 1),
            (out(&p, vec![Value::Null, Value::Null]), 1),
        ]),
    );
    let scaled = e
        .output()
        .iter()
        .find_map(|(row, _)| match row.values() {
            [Value::BigInt(1), Value::Numeric(value)] => Some(value),
            _ => None,
        })
        .expect("numeric group");
    assert_eq!(scaled.scale(), 2);
    assert_eq!(scaled.to_string(), "2.46");
    let previous = e.output().to_vec();
    let wrong = row(DecimalType::new(8, 3).unwrap(), Some(1), Some(123));
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(wrong, 1)]),
        Err(Error::InvalidRow(rock_core::RowError::WrongType(FieldId(
            2
        ))))
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), previous);
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -3)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), previous);
    accum(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -2)]).unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(null, 1), (ng, 1)],
        BTreeMap::from([
            (out(&p, vec![Value::BigInt(1), Value::Null]), 1),
            (out(&p, vec![Value::Null, Value::Null]), 1),
        ]),
    );
}
#[test]
fn extreme_scale_and_full_width_weighted_sum() {
    for scale in [-1000, 1000] {
        let t = DecimalType::new(1, scale).unwrap();
        let p = plan(t, false);
        let mut e = SumEngine::new(&p, limits()).unwrap();
        let mut bag = BTreeMap::new();
        accum(&mut bag, e.output());
        check(
            &p,
            &bag,
            vec![],
            BTreeMap::from([(out(&p, vec![Value::Null]), 1)]),
        );
        let a = row(t, None, Some(1));
        accum(
            &mut bag,
            e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 2)])
                .unwrap(),
        );
        check(
            &p,
            &bag,
            vec![(a, 2)],
            BTreeMap::from([(out(&p, vec![n(2, scale)]), 1)]),
        );
        let entries = bag.iter().collect::<Vec<_>>();
        let [(r, _)] = entries.as_slice() else {
            panic!()
        };
        let [Value::Numeric(v)] = r.values() else {
            panic!()
        };
        assert_eq!(v.scale(), scale);
    }
    let t = DecimalType::new(38, 2).unwrap();
    let p = plan(t, false);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    accum(&mut bag, e.output());
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let input = vec![
        (row(t, Some(1), Some(max)), i64::MAX),
        (row(t, Some(2), Some(max)), i64::MAX),
    ];
    accum(&mut bag, e.apply(Epoch(0), RelationId(1), &input).unwrap());
    let exact: NumericInteger = "1844674407370955161399999999999999999981553255926290448386"
        .parse()
        .unwrap();
    check(
        &p,
        &bag,
        input,
        BTreeMap::from([(
            out(
                &p,
                vec![Value::Numeric(ScaledNumeric::new(exact, 2).unwrap())],
            ),
            1,
        )]),
    );
}

#[test]
fn max_decimal_coefficient_and_weight_preserve_extreme_scales() {
    let coefficient = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    let exact: NumericInteger = "922337203685477580699999999999999999990776627963145224193"
        .parse()
        .unwrap();

    for scale in [-1000, 1000] {
        let t = DecimalType::new(38, scale).unwrap();
        let p = plan(t, false);
        assert_eq!(p.schema().fields()[0].data_type, LogicalType::Numeric);

        let empty = out(&p, vec![Value::Null]);
        let mut engine = SumEngine::new(&p, limits()).unwrap();
        assert_eq!(engine.output(), &[(empty.clone(), 1)]);
        let mut bag = BTreeMap::new();
        accum(&mut bag, engine.output());
        check(&p, &bag, vec![], BTreeMap::from([(empty.clone(), 1)]));

        let source = row(t, Some(1), Some(coefficient));
        let input = vec![(source.clone(), i64::MAX)];
        let expected = out(
            &p,
            vec![Value::Numeric(ScaledNumeric::new(exact, scale).unwrap())],
        );
        let changes = engine
            .apply(Epoch(0), RelationId(1), &input)
            .unwrap()
            .to_vec();
        assert_eq!(
            changes.as_slice(),
            &[(empty.clone(), -1), (expected.clone(), 1)]
        );
        let [Value::Numeric(value)] = changes[1].0.values() else {
            panic!("expected derived NUMERIC output")
        };
        assert_eq!(value.scale(), scale);
        accum(&mut bag, &changes);
        check(&p, &bag, input, BTreeMap::from([(expected.clone(), 1)]));

        let changes = engine
            .apply(Epoch(1), RelationId(1), &vec![(source, -i64::MAX)])
            .unwrap()
            .to_vec();
        assert_eq!(changes.as_slice(), &[(expected, -1), (empty.clone(), 1)]);
        accum(&mut bag, &changes);
        check(&p, &bag, vec![], BTreeMap::from([(empty, 1)]));
    }
}

#[test]
fn output_limit_rejection_does_not_commit_input() {
    let t = DecimalType::new(4, 2).unwrap();
    let p = plan(t, false);
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = SumEngine::new(&p, bound).unwrap();
    let a = row(t, None, Some(1));
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), before);
    assert!(
        e.apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
}

#[test]
fn all_null_support_remains_wide_and_live() {
    let t = DecimalType::new(5, -3).unwrap();
    let p = plan(t, false);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let a = row(t, Some(1), None);
    let b = row(t, Some(2), None);
    let v = row(t, Some(3), Some(2));
    assert!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), i64::MAX), (b.clone(), 1)]
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        e.apply(Epoch(1), RelationId(1), &vec![(v.clone(), 1)])
            .unwrap(),
        &[
            (out(&p, vec![Value::Null]), -1),
            (out(&p, vec![n(2, -3)]), 1)
        ]
    );
    assert_eq!(
        e.apply(Epoch(2), RelationId(1), &vec![(v, -1)]).unwrap(),
        &[
            (out(&p, vec![n(2, -3)]), -1),
            (out(&p, vec![Value::Null]), 1)
        ]
    );
}

#[test]
fn decimal_sum_injective_projection_is_supported() {
    use rock_algebra::{Expr, Projection};
    let t = DecimalType::new(5, 2).unwrap();
    let direct = plan(t, false);
    let projected = Plan::project(
        direct,
        vec![Projection {
            id: FieldId(10),
            name: "s".into(),
            expr: Expr::Column(FieldId(3)),
        }],
    )
    .unwrap();
    assert!(SumEngine::new(&projected, limits()).is_ok());
}

#[test]
fn signed_decimal_cancellation_and_retraction() {
    let t = DecimalType::new(8, 2).unwrap();
    let p = plan(t, false);
    let positive = row(t, Some(1), Some(123));
    let negative = row(t, Some(2), Some(-123));
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    accum(&mut bag, e.output());
    accum(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(positive.clone(), 2), (negative.clone(), 2)],
        )
        .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(positive.clone(), 2), (negative.clone(), 2)],
        BTreeMap::from([(out(&p, vec![n(0, 2)]), 1)]),
    );
    accum(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(negative.clone(), -1)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(positive, 2), (negative, 1)],
        BTreeMap::from([(out(&p, vec![n(123, 2)]), 1)]),
    );
}

#[test]
fn filtered_count_and_unfiltered_decimal_sum_keep_separate_modes() {
    use rock_algebra::Expr;
    use rock_engine::CountEngine;
    let t = DecimalType::new(8, 2).unwrap();
    let source = Plan::source(RelationId(1), schema(t));
    let filtered = Plan::filter(
        source,
        Expr::Greater(
            Box::new(Expr::Column(FieldId(1))),
            Box::new(Expr::Literal {
                value: Value::BigInt(0),
                data_type: LogicalType::BigInt,
            }),
        ),
    )
    .unwrap();
    let count = Plan::count(
        filtered,
        vec![],
        Some(Expr::Column(FieldId(2))),
        FieldId(3),
        "count".into(),
    )
    .unwrap();
    let sum = plan(t, false);
    let a = row(t, Some(1), Some(123));
    let b = row(t, Some(-1), Some(222));
    let mut c = CountEngine::new(&count, limits()).unwrap();
    let mut s = SumEngine::new(&sum, limits()).unwrap();
    let count_row = |n| Row::new(count.schema(), vec![Value::BigInt(n)]).unwrap();
    assert_eq!(
        c.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 1), (b.clone(), 1)]
        )
        .unwrap(),
        &[(count_row(0), -1), (count_row(1), 1)]
    );
    assert_eq!(
        s.apply(Epoch(0), RelationId(1), &vec![(a, 1), (b, 1)])
            .unwrap(),
        &[
            (out(&sum, vec![Value::Null]), -1),
            (out(&sum, vec![n(345, 2)]), 1)
        ]
    );
}

// Recovered from independently reviewed PR #286.
#[test]
fn wide_decimal_cancellation_is_independent_of_row_order() {
    let t = DecimalType::new(38, 2).unwrap();
    let p = plan(t, false);
    let max = 99_999_999_999_999_999_999_999_999_999_999_999_999i128;
    for signs in [[max, max, -max, -max], [-max, -max, max, max]] {
        let input: Vec<_> = signs
            .into_iter()
            .enumerate()
            .map(|(i, value)| (row(t, Some(i as i64), Some(value)), i64::MAX))
            .collect();
        let mut engine = SumEngine::new(&p, limits()).unwrap();
        let mut bag = BTreeMap::new();
        accum(&mut bag, engine.output());
        assert_eq!(bag, BTreeMap::from([(out(&p, vec![Value::Null]), 1)]));
        accum(
            &mut bag,
            engine.apply(Epoch(0), RelationId(1), &input).unwrap(),
        );
        check(
            &p,
            &bag,
            input.clone(),
            BTreeMap::from([(out(&p, vec![n(0, 2)]), 1)]),
        );
        let [(output, 1)] = engine
            .output()
            .iter()
            .filter(|(_, weight)| *weight == 1)
            .collect::<Vec<_>>()
            .as_slice()
        else {
            panic!("expected one inserted sum")
        };
        let [Value::Numeric(value)] = output.values() else {
            panic!("expected numeric sum")
        };
        assert_eq!(value.scale(), 2);
        assert_eq!(value.to_string(), "0.00");

        let replacement = row(t, Some(9), Some(123));
        let mut changes: Vec<_> = input.into_iter().map(|(r, w)| (r, -w)).collect();
        changes.push((replacement.clone(), 1));
        accum(
            &mut bag,
            engine.apply(Epoch(1), RelationId(1), &changes).unwrap(),
        );
        check(
            &p,
            &bag,
            vec![(replacement, 1)],
            BTreeMap::from([(out(&p, vec![n(123, 2)]), 1)]),
        );
    }
}
