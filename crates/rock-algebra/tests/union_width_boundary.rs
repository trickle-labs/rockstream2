//! Invisible UNION weights remain exact until the final materialized boundary.
use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use std::collections::BTreeMap;

#[test]
fn union_width_remains_wide_before_nullable_join() {
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "key".into(),
        data_type: LogicalType::BigInt,
        nullable: true,
    }])
    .unwrap();
    let source = Plan::source(RelationId(1), schema.clone());
    let union = Plan::union_all(source.clone(), source.clone()).unwrap();
    let alias = Plan::project(
        source,
        vec![Projection {
            id: FieldId(2),
            name: "key".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    let join =
        Plan::inner_join(union.clone(), alias.clone(), vec![(FieldId(1), FieldId(2))]).unwrap();
    let null = Row::new(&schema, vec![Value::Null]).unwrap();
    let one = Row::new(&schema, vec![Value::BigInt(1)]).unwrap();
    let pair = Row::new(join.schema(), vec![Value::BigInt(1), Value::BigInt(1)]).unwrap();
    let limits = ReferenceLimits {
        rows: 1000,
        bytes: 10_000_000,
        work: 100_000_000,
    };
    let m = i64::MAX / 2;
    let run = |p: &Plan, row: Row, weight| {
        evaluate(
            p,
            &Sources::from([(RelationId(1), vec![(row, weight)])]),
            limits,
        )
    };
    let run_with_limits = |p: &Plan, row: Row, weight, limits| {
        evaluate(
            p,
            &Sources::from([(RelationId(1), vec![(row, weight)])]),
            limits,
        )
    };

    // Standalone UNION has 2*m = MAX-1 rows; at m+1 it has MAX+1.
    assert_eq!(
        run(&union, null.clone(), m),
        Ok(BTreeMap::from([(null.clone(), i64::MAX - 1)]))
    );
    assert_eq!(
        run(&union, null.clone(), m + 1),
        Err(EvaluationError::Overflow)
    );
    // NULL never joins itself: the handwritten final bag is empty in both cases.
    assert_eq!(run(&join, null.clone(), m), Ok(BTreeMap::new()));
    assert_eq!(run(&join, null.clone(), m + 1), Ok(BTreeMap::new()));
    // A real matching pair has weight 2*m*m, too large for the final i64 bag.
    assert!(2_i128 * i128::from(m) * i128::from(m) > i128::from(i64::MAX));
    assert_eq!(run(&join, one.clone(), m), Err(EvaluationError::Overflow));
    assert_eq!(run(&join, one, 1), Ok(BTreeMap::from([(pair, 2)])));

    let work_limited = ReferenceLimits {
        work: 1_024,
        ..limits
    };
    let byte_limited = ReferenceLimits {
        bytes: 8_192,
        ..limits
    };
    // Each child fits these limits alone; the complete plan shares one budget.
    for limited in [work_limited, byte_limited] {
        assert_eq!(
            run_with_limits(&union, null.clone(), m + 1, limited),
            Err(EvaluationError::Overflow)
        );
        assert_eq!(
            run_with_limits(&alias, null.clone(), m + 1, limited),
            Ok(BTreeMap::from([(null.clone(), m + 1)]))
        );
    }
    assert_eq!(
        run_with_limits(&join, null.clone(), m + 1, work_limited),
        Err(EvaluationError::WorkLimit)
    );
    assert_eq!(
        run_with_limits(&join, null, m + 1, byte_limited),
        Err(EvaluationError::ByteLimit)
    );
}
