use rock_algebra::{EvaluationError, Plan, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
    scaled_numeric::ScaledNumeric,
};
fn schema() -> Schema {
    Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap()
}
fn row(value: ScaledNumeric) -> Row {
    Row::new(&schema(), vec![Value::Numeric(value)]).unwrap()
}
fn limits() -> ReferenceLimits {
    ReferenceLimits {
        work: 10_000_000,
        rows: 100,
        bytes: 1_000_000,
    }
}
#[test]
fn reference_admits_wide_owned_backing_and_rejects_byte_exhaustion() {
    let p = Plan::source(RelationId(1), schema());
    let n = row(ScaledNumeric::new(NumericInteger::from(1), 0).unwrap());
    let mut limbs = vec![0; 112];
    limbs[0] = 1;
    limbs[111] = 1;
    let w = row(ScaledNumeric::try_from_limbs(&limbs, false, 999).unwrap());
    let source = |row: &Row| Sources::from([(RelationId(1), vec![(row.clone(), 1)])]);
    let mut low = 0;
    let mut high = limits().bytes;
    while low < high {
        let mid = low + (high - low) / 2;
        let mut bound = limits();
        bound.bytes = mid;
        if evaluate(&p, &source(&n), bound).is_ok() {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    let mut bound = limits();
    bound.bytes = low;
    assert!(evaluate(&p, &source(&n), bound).is_ok());
    assert_eq!(
        evaluate(&p, &source(&w), bound),
        Err(EvaluationError::ByteLimit)
    );
    assert_eq!(
        evaluate(&p, &source(&w), limits()).unwrap(),
        std::collections::BTreeMap::from([(w, 1)])
    );
}
