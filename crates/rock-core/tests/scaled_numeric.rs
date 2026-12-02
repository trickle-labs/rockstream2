use rock_core::{NumericInteger, Value, scaled_numeric::ScaledNumeric};
use std::cmp::Ordering;
fn n(v: i128, scale: i16) -> ScaledNumeric {
    ScaledNumeric::new(NumericInteger::from(v), scale).unwrap()
}
#[test]
fn scale_independent_equality_order_and_display() {
    for (a, b) in [
        (n(1, 0), n(100, 2)),
        (n(-1, 0), n(-100, 2)),
        (n(0, -1000), n(0, 1000)),
        (n(1, -3), n(100000, 2)),
    ] {
        assert_eq!(a, b);
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(Value::Numeric(a), Value::Numeric(b));
    }
    assert!(n(-1, -1000) < n(-1, 0));
    assert!(n(-1, 1000) < n(0, 0));
    assert!(n(0, 1000) < n(1, 1000));
    assert!(n(1, 1000) < n(1, 999));
    assert_eq!(n(-123, 2).to_string(), "-1.23");
    assert_eq!(n(123, 5).to_string(), "0.00123");
    assert_eq!(n(12, -3).to_string(), "12000");
    assert_eq!(n(0, 3).to_string(), "0.000");
    assert_eq!(n(0, -1000).to_string(), "0");
    assert_eq!(n(1, -1000).to_string(), format!("1{}", "0".repeat(1000)));
    assert_eq!(n(1, 1000).to_string(), format!("0.{}1", "0".repeat(999)));
    assert!(ScaledNumeric::new(NumericInteger::ZERO, 1001).is_none());
}
#[test]
fn full_i256_endpoints_are_ordered_without_negation_overflow() {
    let min = ScaledNumeric::new(NumericInteger::MIN, 0).unwrap();
    let max = ScaledNumeric::new(NumericInteger::MAX, 0).unwrap();
    assert!(min < n(-1, -1));
    assert!(max > n(1, -1));
    assert_eq!(
        min.to_string(),
        "-57896044618658097711785492504343953926634992332820282019728792003956564819968"
    );
    assert_eq!(
        max.to_string(),
        "57896044618658097711785492504343953926634992332820282019728792003956564819967"
    );
}

fn from_decimal_digits(digits: &str, negative: bool, scale: i16) -> ScaledNumeric {
    let limbs = digits
        .as_bytes()
        .rchunks(9)
        .map(|chunk| std::str::from_utf8(chunk).unwrap().parse::<u32>().unwrap())
        .collect::<Vec<_>>();
    ScaledNumeric::try_from_limbs(&limbs, negative, scale).unwrap()
}

#[test]
fn wide_order_display_and_canonical_small_values() {
    use rock_core::scaled_numeric::NumericError;
    for top in 1..=9 {
        let a = format!("{}{}0", "8".repeat(top), "7".repeat(80));
        let b = format!("{}{}1", "8".repeat(top), "7".repeat(80));
        let av = from_decimal_digits(&a, false, 0);
        let bv = from_decimal_digits(&b, false, 0);
        assert_eq!(av.to_string(), a);
        assert_eq!(bv.to_string(), b);
        assert!(av < bv);
        assert!(bv > av);
        assert!(from_decimal_digits(&a, true, 0) > from_decimal_digits(&b, true, 0));
        let scaled = from_decimal_digits(&format!("{a}00"), false, 2);
        assert_eq!(av, scaled);
        assert_eq!(scaled.to_string(), format!("{a}.00"));
    }
    let one_wide = from_decimal_digits(&format!("1{}", "0".repeat(80)), false, 80);
    let one_small = n(1, 0);
    assert_eq!(one_wide, one_small);
    assert_eq!(one_small, one_wide);
    let near = from_decimal_digits(&format!("1{}1", "0".repeat(79)), false, 80);
    assert!(one_small < near);
    assert!(near > one_small);
    assert_eq!(
        ScaledNumeric::try_from_limbs(&[0, 0], true, 3)
            .unwrap()
            .to_string(),
        "0.000"
    );
    assert_eq!(
        ScaledNumeric::try_from_limbs(&[1_000_000_000], false, 0).unwrap_err(),
        NumericError::Digit
    );
    assert_eq!(
        ScaledNumeric::try_from_limbs(&[0; 232], false, 0).unwrap_err(),
        NumericError::TooWide
    );
    let mut at_limit = vec![999_999_999; 231];
    at_limit[230] = 99_999_999;
    let wide = ScaledNumeric::try_from_limbs(&at_limit, false, 0).unwrap();
    assert_eq!(wide.to_string(), "9".repeat(2078));
    assert_eq!(wide.wide_coefficient(), Some((false, at_limit.as_slice())));
    at_limit[230] = 100_000_000;
    assert_eq!(
        ScaledNumeric::try_from_limbs(&at_limit, false, 0).unwrap_err(),
        NumericError::TooWide
    );
    assert_eq!(
        ScaledNumeric::try_from_limbs(&[1], false, 1001).unwrap_err(),
        NumericError::Scale
    );
}

#[test]
fn wide_values_keep_row_size_compact_and_account_owned_capacity() {
    use rock_core::{Field, FieldId, LogicalType, Row, Schema, decimal::Decimal};
    #[allow(dead_code)]
    struct InlineBefore {
        coefficient: [u8; 32],
        scale: i16,
    }
    #[allow(dead_code)]
    enum ValueBefore {
        Null,
        Boolean(bool),
        BigInt(i64),
        Numeric(InlineBefore),
        Decimal(Decimal),
        Text(String),
    }
    assert!(std::mem::size_of::<Value>() <= std::mem::size_of::<ValueBefore>());
    let numeric = from_decimal_digits(&"9".repeat(1000), false, 2);
    assert!(numeric.try_coefficient().is_none());
    assert!(numeric.allocated_bytes().unwrap() >= 112 * std::mem::size_of::<u32>());
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "n".into(),
        data_type: LogicalType::Numeric,
        nullable: false,
    }])
    .unwrap();
    let row = Row::new(&schema, vec![Value::Numeric(numeric)]).unwrap();
    assert!(
        row.allocated_bytes().unwrap()
            >= std::mem::size_of::<Value>() + 112 * std::mem::size_of::<u32>()
    );
    let copy = row.try_clone().unwrap();
    assert_eq!(row, copy);
    assert!(
        copy.allocated_bytes().unwrap()
            >= std::mem::size_of::<Value>() + 112 * std::mem::size_of::<u32>()
    );
}

#[test]
fn limb_constructor_canonicalizes_signed_i256_boundaries() {
    let max = "57896044618658097711785492504343953926634992332820282019728792003956564819967";
    let min_magnitude =
        "57896044618658097711785492504343953926634992332820282019728792003956564819968";
    let beyond_min =
        "57896044618658097711785492504343953926634992332820282019728792003956564819969";
    let max_inline = from_decimal_digits(max, false, 0);
    let beyond_max = from_decimal_digits(min_magnitude, false, 0);
    let min_inline = from_decimal_digits(min_magnitude, true, 0);
    let below_min = from_decimal_digits(beyond_min, true, 0);
    assert_eq!(max_inline.try_coefficient(), Some(NumericInteger::MAX));
    assert_eq!(min_inline.try_coefficient(), Some(NumericInteger::MIN));
    assert!(beyond_max.try_coefficient().is_none());
    assert!(below_min.try_coefficient().is_none());
    assert!(max_inline < beyond_max);
    assert!(below_min < min_inline);
    assert_eq!(beyond_max.to_string(), min_magnitude);
    assert_eq!(below_min.to_string(), format!("-{beyond_min}"));
}
