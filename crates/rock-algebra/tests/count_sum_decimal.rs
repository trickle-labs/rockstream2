use rock_algebra::{EvaluationError, Expr, Plan, PlanError, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};
use std::collections::BTreeMap;

fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 10_000_000,
        rows: 10_000,
        bytes: 10_000_000,
    }
}
fn schemas() -> (Schema, Schema) {
    let field = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    };
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
        ])
        .unwrap(),
        Schema::new(vec![
            field(3, LogicalType::BigInt),
            field(4, LogicalType::Decimal(DecimalType::new(38, 2).unwrap())),
        ])
        .unwrap(),
    )
}
fn join() -> Plan {
    let (l, r) = schemas();
    Plan::inner_join(
        Plan::source(RelationId(1), l),
        Plan::source(RelationId(2), r),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap()
}
fn plan(groups: Vec<FieldId>) -> Plan {
    Plan::count_sum_decimal(
        join(),
        groups,
        FieldId(4),
        FieldId(5),
        "n".into(),
        FieldId(6),
        "s".into(),
    )
    .unwrap()
}
fn left(key: Option<i64>, group: Option<i64>) -> Row {
    Row::new(
        &schemas().0,
        vec![
            key.map_or(Value::Null, Value::BigInt),
            group.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn right(key: Option<i64>, value: Option<i128>) -> Row {
    Row::new(
        &schemas().1,
        vec![
            key.map_or(Value::Null, Value::BigInt),
            value.map_or(Value::Null, |n| {
                Value::Decimal(Decimal::new(DecimalType::new(38, 2).unwrap(), n).unwrap())
            }),
        ],
    )
    .unwrap()
}
fn num(n: i128) -> Value {
    Value::Numeric(ScaledNumeric::new(NumericInteger::from(n), 2).unwrap())
}
fn out(plan: &Plan, fields: Vec<Value>) -> Row {
    Row::new(plan.schema(), fields).unwrap()
}
#[test]
fn independent_empty_null_duplicate_and_retraction_snapshots() {
    let grouped = plan(vec![FieldId(2)]);
    let all = plan(vec![]);
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    assert_eq!(
        evaluate(&grouped, &empty, limits()).unwrap(),
        BTreeMap::new()
    );
    assert_eq!(
        evaluate(&all, &empty, limits()).unwrap(),
        BTreeMap::from([(out(&all, vec![Value::BigInt(0), Value::Null]), 1)])
    );
    let rows = Sources::from([
        (
            RelationId(1),
            vec![
                (left(Some(1), Some(7)), 2),
                (left(Some(2), None), 1),
                (left(None, Some(9)), 1),
            ],
        ),
        (
            RelationId(2),
            vec![
                (right(Some(1), Some(123)), 3),
                (right(Some(2), None), 1),
                (right(None, Some(999)), 1),
            ],
        ),
    ]);
    let got = evaluate(&grouped, &rows, limits()).unwrap();
    assert_eq!(
        got,
        BTreeMap::from([
            (
                out(&grouped, vec![Value::BigInt(7), Value::BigInt(6), num(738)]),
                1
            ),
            (
                out(&grouped, vec![Value::Null, Value::BigInt(1), Value::Null]),
                1
            ),
        ])
    );
    let numeric = got
        .keys()
        .find_map(|row| match row.values() {
            [Value::BigInt(7), _, Value::Numeric(n)] => Some(n),
            _ => None,
        })
        .unwrap();
    assert_eq!(numeric.scale(), 2);
    assert_eq!(numeric.to_string(), "7.38");
    let after = Sources::from([
        (RelationId(1), vec![(left(Some(1), Some(7)), 1)]),
        (RelationId(2), vec![(right(Some(1), Some(123)), 1)]),
    ]);
    assert_eq!(
        evaluate(&grouped, &after, limits()).unwrap(),
        BTreeMap::from([(
            out(&grouped, vec![Value::BigInt(7), Value::BigInt(1), num(123)]),
            1
        )])
    );
}
#[test]
fn count_bound_preserves_sum_and_validates_opposite_source() {
    let p = plan(vec![FieldId(2)]);
    let maximum = Sources::from([
        (RelationId(1), vec![(left(Some(1), Some(7)), i64::MAX)]),
        (RelationId(2), vec![(right(Some(1), Some(1)), 1)]),
    ]);
    assert_eq!(
        evaluate(&p, &maximum, limits()).unwrap(),
        BTreeMap::from([(
            out(
                &p,
                vec![
                    Value::BigInt(7),
                    Value::BigInt(i64::MAX),
                    num(i64::MAX.into())
                ]
            ),
            1
        )])
    );
    let max_decimal = 10_i128.pow(38) - 1;
    let wide = Sources::from([
        (RelationId(1), vec![(left(Some(1), Some(7)), i64::MAX)]),
        (RelationId(2), vec![(right(Some(1), Some(max_decimal)), 1)]),
    ]);
    let result = evaluate(&p, &wide, limits()).unwrap();
    let [
        Value::BigInt(7),
        Value::BigInt(i64::MAX),
        Value::Numeric(value),
    ] = result.keys().next().unwrap().values()
    else {
        panic!("unexpected aggregate")
    };
    assert_eq!(value.scale(), 2);
    assert_eq!(
        value.to_string(),
        "9223372036854775806999999999999999999907766279631452241.93"
    );
    let cancellation = Sources::from([
        (RelationId(1), vec![(left(Some(1), Some(7)), 1)]),
        (
            RelationId(2),
            vec![
                (right(Some(1), Some(max_decimal)), 1),
                (right(Some(1), Some(-max_decimal)), 1),
            ],
        ),
    ]);
    assert_eq!(
        evaluate(&p, &cancellation, limits()).unwrap(),
        BTreeMap::from([(out(&p, vec![Value::BigInt(7), Value::BigInt(2), num(0)]), 1)])
    );
    let mut over = maximum.clone();
    over.insert(RelationId(2), vec![(right(Some(1), Some(0)), 2)]);
    assert_eq!(
        evaluate(&p, &over, limits()),
        Err(EvaluationError::Overflow)
    );
    let distinct = Sources::from([
        (
            RelationId(1),
            vec![
                (left(Some(1), Some(7)), i64::MAX),
                (left(Some(2), Some(7)), 1),
            ],
        ),
        (
            RelationId(2),
            vec![(right(Some(1), Some(0)), 1), (right(Some(2), Some(0)), 1)],
        ),
    ]);
    assert_eq!(
        evaluate(&p, &distinct, limits()),
        Err(EvaluationError::Overflow)
    );
    let invalid = Sources::from([
        (RelationId(1), vec![]),
        (RelationId(2), vec![(right(None, None), -1)]),
    ]);
    assert_eq!(
        evaluate(&p, &invalid, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
    let invalid_opposite = Sources::from([
        (RelationId(1), vec![(left(Some(1), Some(7)), i64::MAX)]),
        (
            RelationId(2),
            vec![(right(Some(1), Some(0)), 2), (right(Some(2), None), -1)],
        ),
    ]);
    assert_eq!(
        evaluate(&p, &invalid_opposite, limits()),
        Err(EvaluationError::InvalidMultiplicity)
    );
}
#[test]
fn rejects_nondirect_inputs_wrong_field_and_duplicate_output() {
    let j = join();
    let make = |input, field, sum| {
        Plan::count_sum_decimal(
            input,
            vec![FieldId(2)],
            field,
            FieldId(5),
            "n".into(),
            sum,
            "s".into(),
        )
    };
    assert!(matches!(
        make(j.clone(), FieldId(2), FieldId(6)),
        Err(PlanError::WrongExpressionType)
    ));
    assert!(matches!(
        make(j.clone(), FieldId(4), FieldId(5)),
        Err(PlanError::DuplicateOutput(_))
    ));
    let filtered = Plan::filter(
        j,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert!(matches!(
        make(filtered, FieldId(4), FieldId(6)),
        Err(PlanError::WrongExpressionType)
    ));
}

#[test]
fn paired_join_rejects_a_reordered_source_projection() {
    let (left, right) = schemas();
    // Both source fields are BIGINT, so the swap is type-correct but moves the join key.
    let renamed = [FieldId(2), FieldId(1)]
        .into_iter()
        .zip(left.fields())
        .map(|(source_id, output)| rock_algebra::Projection {
            id: output.id,
            name: output.name.clone(),
            expr: Expr::Column(source_id),
        })
        .collect();
    let left = Plan::project(Plan::source(RelationId(1), left), renamed).unwrap();
    let join = Plan::inner_join(
        left,
        Plan::source(RelationId(2), right),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    assert!(matches!(
        Plan::count_sum_decimal(
            join,
            vec![FieldId(2)],
            FieldId(4),
            FieldId(5),
            "n".into(),
            FieldId(6),
            "s".into()
        ),
        Err(PlanError::WrongExpressionType)
    ));
}

#[test]
fn reference_budgets_reject_without_result() {
    let p = plan(vec![FieldId(2)]);
    let input = join();
    let rows = Sources::from([
        (RelationId(1), vec![(left(Some(1), Some(7)), 1)]),
        (RelationId(2), vec![(right(Some(1), Some(123)), 1)]),
    ]);
    assert!(evaluate(&p, &rows, limits()).is_ok());
    for (dimension, error) in [
        (0, EvaluationError::WorkLimit),
        (1, EvaluationError::RowLimit),
        (2, EvaluationError::ByteLimit),
    ] {
        let with_limit = |n| {
            let mut bound = limits();
            match dimension {
                0 => bound.work = n,
                1 => bound.rows = n,
                2 => bound.bytes = n,
                _ => unreachable!(),
            }
            bound
        };
        let mut low = 0;
        let mut high = match dimension {
            0 => limits().work,
            1 => limits().rows,
            2 => limits().bytes,
            _ => unreachable!(),
        };
        assert!(evaluate(&input, &rows, with_limit(high)).is_ok());
        while low < high {
            let mid = low + (high - low) / 2;
            if evaluate(&input, &rows, with_limit(mid)).is_ok() {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        // The paired node itself spends one work unit before evaluating its join.
        let bound = with_limit(low + usize::from(dimension == 0));
        assert!(evaluate(&input, &rows, bound).is_ok());
        assert_eq!(evaluate(&p, &rows, bound), Err(error));
    }
}

#[test]
fn paired_schema_capacity_is_admitted_before_growth() {
    const MAX_BYTES: usize = 16 * 1024 * 1024;
    let count = Plan::count(join(), vec![FieldId(2)], None, FieldId(5), "n".into()).unwrap();
    let oversized_name = "x".repeat(MAX_BYTES - count.schema().allocated_bytes().unwrap());
    let result = Plan::count_sum_decimal(
        join(),
        vec![FieldId(2)],
        FieldId(4),
        FieldId(5),
        "n".into(),
        FieldId(6),
        oversized_name,
    );
    assert!(matches!(result, Err(PlanError::ResourceLimit)));
    let names = count
        .schema()
        .fields()
        .iter()
        .map(|field| field.name.capacity())
        .sum::<usize>();
    let field_bytes = (count.schema().fields().len() + 1) * std::mem::size_of::<Field>();
    let accepted_name = "x".repeat(MAX_BYTES - names - field_bytes - 4096);
    let admitted = Plan::count_sum_decimal(
        join(),
        vec![FieldId(2)],
        FieldId(4),
        FieldId(5),
        "n".into(),
        FieldId(6),
        accepted_name,
    )
    .unwrap();
    assert!(admitted.schema().allocated_bytes().unwrap() <= MAX_BYTES);
}
