//! G1 P1.1, #141. Owning contract: docs/design/semantics-and-compiler.md §1–2.
//! INV-01: schema and row constructors reject invalid input before relational
//! execution; epoch advance and weight operations reject overflow before state
//! mutation. Expected values and failures below are specified directly.
//! Coverage is for the core contract. SQL/Arrow conversion, composed epoch
//! rejection and accumulator finalization require their own boundary evidence.

use rock_core::decimal::{Decimal, DecimalType};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, Row, RowError, Schema, Value, Weight, WeightOverflow,
};

#[test]
fn cast_decimal_is_admitted_only_by_its_target_descriptor() {
    let source = DecimalType::new(3, 2).unwrap();
    let target = DecimalType::new(2, 1).unwrap();
    let schema = Schema::new(vec![field(
        7,
        "amount",
        LogicalType::Decimal(target),
        false,
    )])
    .unwrap();
    let original = Decimal::new(source, 125).unwrap();
    assert_eq!(
        Row::new(&schema, vec![Value::Decimal(original)]),
        Err(RowError::WrongType(FieldId(7)))
    );
    let converted = original.cast(target).unwrap();
    assert_eq!(converted.coefficient(), 13);
    assert!(Row::new(&schema, vec![Value::Decimal(converted)]).is_ok());
}

#[test]
fn decimal_rows_require_exact_declared_type_and_order_coefficients() {
    let ty = DecimalType::new(3, -1000).unwrap();
    let schema = Schema::new(vec![field(7, "amount", LogicalType::Decimal(ty), true)]).unwrap();
    let make = |coefficient| Value::Decimal(Decimal::new(ty, coefficient).unwrap());
    let mut rows = [999, -999, 0, -1, 1].map(|n| Row::new(&schema, vec![make(n)]).unwrap());
    rows.sort();
    assert_eq!(
        rows.map(|row| row.values()[0].clone()),
        [-999, -1, 0, 1, 999].map(make)
    );
    assert!(Row::new(&schema, vec![Value::Null]).is_ok());
    for other in [
        DecimalType::new(2, -1000).unwrap(),
        DecimalType::new(3, 1000).unwrap(),
    ] {
        let value = Value::Decimal(Decimal::new(other, 1).unwrap());
        assert_eq!(
            Row::new(&schema, vec![value]),
            Err(RowError::WrongType(FieldId(7)))
        );
        assert_ne!(
            schema,
            Schema::new(vec![field(7, "amount", LogicalType::Decimal(other), true)]).unwrap()
        );
    }
    assert_eq!(
        Row::new(&schema, vec![Value::BigInt(1)]),
        Err(RowError::WrongType(FieldId(7)))
    );
    let required = Schema::new(vec![field(7, "amount", LogicalType::Decimal(ty), false)]).unwrap();
    assert_eq!(
        Row::new(&required, vec![Value::Null]),
        Err(RowError::UnexpectedNull(FieldId(7)))
    );
}

fn field(id: u64, name: &str, data_type: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type,
        nullable,
    }
}

#[test]
fn schemas_use_full_structural_identity() {
    let id = field(1, "id", LogicalType::BigInt, false);
    let flag = field(2, "flag", LogicalType::Boolean, true);
    let original = Schema::new(vec![id.clone(), flag.clone()]).unwrap();
    assert_eq!(
        original,
        Schema::new(vec![id.clone(), flag.clone()]).unwrap()
    );
    assert_ne!(
        original,
        Schema::new(vec![flag.clone(), id.clone()]).unwrap()
    );
    let renamed = field(1, "customer_id", LogicalType::BigInt, false);
    assert_eq!(renamed.id, id.id);
    assert_ne!(
        original,
        Schema::new(vec![renamed.clone(), flag.clone()]).unwrap()
    );
    assert_eq!(Schema::new(vec![id, renamed]), Err(FieldId(1)));
    let non_null_flag = field(2, "flag", LogicalType::Boolean, false);
    let int_flag = field(2, "flag", LogicalType::BigInt, true);
    for changed in [non_null_flag, int_flag] {
        assert_ne!(Schema::new(vec![flag.clone()]), Schema::new(vec![changed]));
    }
}

#[test]
fn rows_preserve_types_nulls_and_binary_text() {
    let schema = Schema::new(vec![
        field(1, "id", LogicalType::BigInt, false),
        field(2, "flag", LogicalType::Boolean, true),
        field(3, "region", LogicalType::BinaryUtf8V1, false),
    ])
    .unwrap();
    let raw = [
        Value::BigInt(i64::MIN),
        Value::Null,
        Value::Text("Å".into()),
    ];
    let canonical = Row::new(&schema, raw.to_vec()).unwrap();
    assert_eq!(
        canonical.values(),
        &[
            Value::BigInt(-9223372036854775808),
            Value::Null,
            Value::Text("Å".into())
        ]
    );
    assert_eq!(canonical, Row::new(&schema, raw.to_vec()).unwrap());
    assert_eq!(
        Row::new(&schema, raw[..2].to_vec()),
        Err(RowError::Arity {
            expected: 3,
            actual: 2
        })
    );
    let mut target = schema.fields().to_vec();
    target[1].nullable = false;
    assert_eq!(
        canonical.validate(&Schema::new(target).unwrap()),
        Err(RowError::UnexpectedNull(FieldId(2)))
    );
    let mut invalid = raw;
    invalid[0] = Value::Null;
    assert_eq!(
        Row::new(&schema, invalid.to_vec()),
        Err(RowError::UnexpectedNull(FieldId(1)))
    );
    invalid[0] = Value::Boolean(false);
    assert_eq!(
        Row::new(&schema, invalid.to_vec()),
        Err(RowError::WrongType(FieldId(1)))
    );

    // Adapt the pinned v1 binary UTF-8 ordering case to logical values.
    let text = Schema::new(vec![field(3, "region", LogicalType::BinaryUtf8V1, false)]).unwrap();
    let mut rows = ["banana", "Apple", "Banana", "apple", ""]
        .map(|s| Row::new(&text, vec![Value::Text(s.into())]).unwrap());
    rows.sort();
    assert_eq!(
        rows.map(|row| row.values().to_vec()),
        ["", "Apple", "Banana", "apple", "banana"].map(|s| vec![Value::Text(s.into())])
    );
}

#[test]
fn weights_are_checked_and_consolidation_is_order_independent() {
    assert_eq!(Weight(2).checked_add(Weight(-2)), Ok(Weight(0)));
    assert_eq!(Weight(-2).checked_mul(Weight(3)), Ok(Weight(-6)));
    assert_eq!(Weight(i64::MAX).checked_add(Weight(1)), Err(WeightOverflow));
    assert_eq!(
        Weight(i64::MIN).checked_mul(Weight(-1)),
        Err(WeightOverflow)
    );
    assert_eq!(Weight::consolidate(&[]), Ok(Weight(0)));
    assert_eq!(
        Weight::consolidate(&[Weight(3), Weight(3), Weight(-6)]),
        Ok(Weight(0))
    );

    let max = Weight(i64::MAX);
    let one = Weight(1);
    let retract = Weight(-1);
    for changes in [
        [max, one, retract],
        [max, retract, one],
        [one, max, retract],
        [one, retract, max],
        [retract, max, one],
        [retract, one, max],
    ] {
        assert_eq!(Weight::consolidate(&changes), Ok(max));
    }
    assert_eq!(Weight::consolidate(&[max, one]), Err(WeightOverflow));
    assert_eq!(
        Weight::consolidate(&[Weight(i64::MIN), retract]),
        Err(WeightOverflow)
    );
}

#[test]
fn exclusive_upper_does_not_wrap() {
    assert_eq!(Epoch(0).checked_next(), Some(Epoch(1)));
    assert_eq!(Epoch(u64::MAX).checked_next(), None);
}

#[test]
fn signed_integer_widths_are_distinct_and_ordered_within_schema() {
    let types = [
        LogicalType::SmallInt,
        LogicalType::Integer,
        LogicalType::BigInt,
    ];
    let values = [Value::SmallInt(1), Value::Integer(1), Value::BigInt(1)];
    for (i, data_type) in types.into_iter().enumerate() {
        let schema = Schema::new(vec![field(9, "n", data_type, true)]).unwrap();
        assert_eq!(
            Row::new(&schema, vec![Value::Null]).unwrap().values(),
            &[Value::Null]
        );
        for (j, value) in values.iter().enumerate() {
            let actual = Row::new(&schema, vec![value.clone()]);
            if i == j {
                assert_eq!(actual.unwrap().values(), std::slice::from_ref(value));
            } else {
                assert_eq!(actual, Err(RowError::WrongType(FieldId(9))));
            }
        }
        for other in types {
            if data_type != other {
                assert_ne!(
                    schema,
                    Schema::new(vec![field(9, "n", other, true)]).unwrap()
                );
            }
        }
    }
    for value in [
        Value::SmallInt(i16::MIN),
        Value::SmallInt(i16::MAX),
        Value::Integer(i32::MIN),
        Value::Integer(i32::MAX),
    ] {
        assert_eq!(value.try_clone().unwrap(), value);
    }
    let small = Schema::new(vec![field(1, "n", LogicalType::SmallInt, false)]).unwrap();
    let integer = Schema::new(vec![field(1, "n", LogicalType::Integer, false)]).unwrap();
    let small_row = Row::new(&small, vec![Value::SmallInt(1)]).unwrap();
    assert_eq!(
        small_row.validate(&integer),
        Err(RowError::WrongType(FieldId(1)))
    );
    let mut small_rows =
        [i16::MAX, 0, i16::MIN, -1, 1].map(|n| Row::new(&small, vec![Value::SmallInt(n)]).unwrap());
    small_rows.sort();
    assert_eq!(
        small_rows.map(|r| r.values()[0].clone()),
        [i16::MIN, -1, 0, 1, i16::MAX].map(Value::SmallInt)
    );
    let mut int_rows = [i32::MAX, 0, i32::MIN, -1, 1]
        .map(|n| Row::new(&integer, vec![Value::Integer(n)]).unwrap());
    int_rows.sort();
    assert_eq!(
        int_rows.map(|r| r.values()[0].clone()),
        [i32::MIN, -1, 0, 1, i32::MAX].map(Value::Integer)
    );
    assert_eq!(
        Row::new(&small, vec![Value::Null]),
        Err(RowError::UnexpectedNull(FieldId(1)))
    );
}

#[test]
fn combined_value_metadata_counts_each_numeric_and_actual_backing() {
    use rock_core::{NumericInteger, scaled_numeric::ScaledNumeric};
    let mut text = String::with_capacity(257);
    text.push('x');
    let text_capacity = text.capacity();
    let small = ScaledNumeric::new(NumericInteger::from(12), 2).unwrap();
    let mut limbs = vec![0; 112];
    limbs[0] = 1;
    limbs[111] = 1;
    let wide = ScaledNumeric::try_from_limbs(&limbs, false, 9).unwrap();
    let wide_bytes = wide.allocated_bytes().unwrap();
    let mut values = Vec::with_capacity(8);
    values.push(Value::Text(text));
    values.push(Value::Numeric(small));
    values.push(Value::Numeric(wide));
    values.push(Value::Null);
    let value_capacity = values.capacity() * std::mem::size_of::<Value>();
    let schema = Schema::new(vec![
        field(1, "text", LogicalType::BinaryUtf8V1, false),
        field(2, "small", LogicalType::Numeric, false),
        field(3, "wide", LogicalType::Numeric, false),
        field(4, "null", LogicalType::BigInt, true),
    ])
    .unwrap();
    let row = Row::new(&schema, values).unwrap();
    let backing = text_capacity + wide_bytes;
    assert_eq!(
        rock_core::values_allocated_bytes_and_numeric_count(row.values()),
        Some((backing, 2))
    );
    assert_eq!(
        row.allocated_bytes_and_numeric_count(),
        Some((value_capacity + backing, 2))
    );
    assert_eq!(row.allocated_bytes(), Some(value_capacity + backing));
    assert_eq!(
        rock_core::numeric_comparison_work(row.values()),
        Some(2 * rock_core::scaled_numeric::COMPARISON_WORK)
    );
    assert_eq!(
        rock_core::numeric_comparison_work_for_count(2),
        rock_core::numeric_comparison_work(row.values())
    );
    assert_eq!(
        rock_core::numeric_comparison_work_for_count(usize::MAX),
        None
    );
}
