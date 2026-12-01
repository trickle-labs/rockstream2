//! #141 logical decimal descriptor/value contract, INV-01.
//! Raw coefficients and descriptors below are independent boundary expectations.
//! SQL coercion, arithmetic and Arrow conversion are separate work.

use rock_core::decimal::{Decimal, DecimalOverflow, DecimalType, DecimalTypeError};

#[test]
fn declared_precision_and_scale_boundaries_are_checked() {
    for (precision, scale) in [(1, -1000), (38, -1000), (1, 1000), (38, 1000), (38, 0)] {
        let descriptor = DecimalType::new(precision, scale).unwrap();
        assert_eq!(descriptor.precision(), precision);
        assert_eq!(descriptor.scale(), scale);
    }
    assert_eq!(DecimalType::new(0, 0), Err(DecimalTypeError::Precision));
    assert_eq!(DecimalType::new(39, 0), Err(DecimalTypeError::Precision));
    assert_eq!(DecimalType::new(38, -1001), Err(DecimalTypeError::Scale));
    assert_eq!(DecimalType::new(38, 1001), Err(DecimalTypeError::Scale));
}

#[test]
fn coefficients_match_declared_precision_at_both_scale_extremes() {
    let largest = 99_999_999_999_999_999_999_999_999_999_999_999_999_i128;
    for scale in [-1000, 0, 1000] {
        let descriptor = DecimalType::new(38, scale).unwrap();
        for coefficient in [-largest, 0, largest] {
            let value = Decimal::new(descriptor, coefficient).unwrap();
            assert_eq!(value.data_type(), descriptor);
            assert_eq!(value.coefficient(), coefficient);
        }
        assert_eq!(Decimal::new(descriptor, largest + 1), Err(DecimalOverflow));
        assert_eq!(Decimal::new(descriptor, -largest - 1), Err(DecimalOverflow));
        assert_eq!(Decimal::new(descriptor, i128::MIN), Err(DecimalOverflow));
        assert_eq!(Decimal::new(descriptor, i128::MAX), Err(DecimalOverflow));
    }

    let tiny = DecimalType::new(1, 1000).unwrap();
    assert_eq!(Decimal::new(tiny, 9).unwrap().coefficient(), 9);
    assert_eq!(Decimal::new(tiny, -9).unwrap().coefficient(), -9);
    assert_eq!(Decimal::new(tiny, 10), Err(DecimalOverflow));
    assert_eq!(Decimal::new(tiny, -10), Err(DecimalOverflow));
}

#[test]
fn precision_and_scale_are_part_of_structural_identity() {
    let base = Decimal::new(DecimalType::new(2, 1).unwrap(), 10).unwrap();
    let another_scale = Decimal::new(DecimalType::new(2, 0).unwrap(), 10).unwrap();
    let another_precision = Decimal::new(DecimalType::new(3, 1).unwrap(), 10).unwrap();
    assert_ne!(base, another_scale);
    assert_ne!(base, another_precision);
    assert_eq!(
        base,
        Decimal::new(DecimalType::new(2, 1).unwrap(), 10).unwrap()
    );
}

#[test]
fn precision_boundaries_use_independent_raw_coefficients() {
    for (precision, max, too_large) in [
        (1, 9_i128, 10_i128),
        (2, 99_i128, 100_i128),
        (
            18,
            999_999_999_999_999_999_i128,
            1_000_000_000_000_000_000_i128,
        ),
        (
            38,
            99_999_999_999_999_999_999_999_999_999_999_999_999_i128,
            100_000_000_000_000_000_000_000_000_000_000_000_000_i128,
        ),
    ] {
        let ty = DecimalType::new(precision, 2).unwrap();
        assert_eq!(Decimal::new(ty, max).unwrap().coefficient(), max);
        assert_eq!(Decimal::new(ty, -max).unwrap().coefficient(), -max);
        assert_eq!(Decimal::new(ty, too_large), Err(DecimalOverflow));
        assert_eq!(Decimal::new(ty, -too_large), Err(DecimalOverflow));
    }
}

#[test]
fn decimal_cast_rounds_ties_away_and_checks_the_rounded_result() {
    // (source precision, source scale, coefficient, target precision, target scale, result)
    let cases = [
        (3, 2, 124, 2, 1, Some(12)),
        (3, 2, 125, 2, 1, Some(13)),
        (3, 2, -125, 2, 1, Some(-13)),
        (3, 2, -124, 2, 1, Some(-12)),
        (3, 2, 995, 2, 1, None),
        (3, 2, -995, 2, 1, None),
        (3, 2, 994, 2, 1, Some(99)),
        (2, 0, 9, 3, 2, Some(900)),
        (2, 0, -9, 2, 2, None),
        (1, 1000, 1, 1, -1000, Some(0)),
        (1, 1000, -1, 1, -1000, Some(0)),
        (1, -1000, 1, 38, 1000, None),
        (1, -1000, 0, 1, 1000, Some(0)),
        (1, 1000, 0, 1, -1000, Some(0)),
        (
            38,
            38,
            50_000_000_000_000_000_000_000_000_000_000_000_000,
            1,
            0,
            Some(1),
        ),
        (
            38,
            38,
            -50_000_000_000_000_000_000_000_000_000_000_000_000,
            1,
            0,
            Some(-1),
        ),
        (
            38,
            39,
            99_999_999_999_999_999_999_999_999_999_999_999_999,
            1,
            0,
            Some(0),
        ),
        (
            38,
            0,
            1,
            38,
            37,
            Some(10_000_000_000_000_000_000_000_000_000_000_000_000),
        ),
        (38, 0, 1, 38, 38, None),
        (2, -1, 15, 2, -2, Some(2)),
        (2, -1, -15, 2, -2, Some(-2)),
        (2, 5, 10, 1, 4, Some(1)),
    ];
    for (p, s, coefficient, target_p, target_s, expected) in cases {
        let source = Decimal::new(DecimalType::new(p, s).unwrap(), coefficient).unwrap();
        let target = DecimalType::new(target_p, target_s).unwrap();
        let observed = source.cast(target);
        match expected {
            Some(value) => {
                let cast = observed.unwrap();
                assert_eq!(
                    cast.data_type(),
                    target,
                    "{p},{s},{coefficient} to {target_p},{target_s}"
                );
                assert_eq!(
                    cast.coefficient(),
                    value,
                    "{p},{s},{coefficient} to {target_p},{target_s}"
                );
            }
            None => assert_eq!(
                observed,
                Err(DecimalOverflow),
                "{p},{s},{coefficient} to {target_p},{target_s}"
            ),
        }
    }
}
