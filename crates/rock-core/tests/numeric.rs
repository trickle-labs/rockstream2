//! P1.1 exact weighted coefficient preparation, INV-01.
//! Expected integer values are specified independently of the implementation.
//! Scope excludes final type/scale, NULL/group state, and composed-epoch bounds.

use arrow_buffer::i256;
use rock_core::numeric::{MAX_COEFFICIENT, SumError, checked_weighted_sum};

#[test]
fn weighted_sum_preserves_cancellation_and_existing_state() {
    let old = i256::from(1000);
    assert_eq!(
        checked_weighted_sum(old, 1, &[(250, 1), (750, 1)], 2),
        Ok(i256::from(2000))
    );
    assert_eq!(
        checked_weighted_sum(old, 1, &[(500, 1), (500, -1)], 2),
        Ok(old)
    );

    // 10^38-1 times i64::MAX exceeds i128. All orders still sum to zero.
    let product = (MAX_COEFFICIENT, i64::MAX);
    let retraction = (MAX_COEFFICIENT, -i64::MAX);
    let orders = [
        [product, product, retraction, retraction],
        [product, retraction, product, retraction],
        [retraction, retraction, product, product],
    ];
    for changes in orders {
        assert_eq!(
            checked_weighted_sum(i256::ZERO, 0, &changes, 4),
            Ok(i256::ZERO)
        );
    }
}

#[test]
fn range_and_work_errors_are_explicit() {
    assert_eq!(
        checked_weighted_sum(i256::ZERO, 0, &[(1, 1)], 0),
        Err(SumError::WorkLimit)
    );
    assert_eq!(
        checked_weighted_sum(i256::ZERO, i64::MAX as u64 + 1, &[], 0),
        Err(SumError::InvalidPreviousCount)
    );
    assert_eq!(
        checked_weighted_sum(i256::from(1), 0, &[], 0),
        Err(SumError::InvalidPreviousSum)
    );
    assert_eq!(
        checked_weighted_sum(i256::ZERO, 0, &[(MAX_COEFFICIENT + 1, 0)], 1),
        Err(SumError::InvalidCoefficient)
    );
    assert_eq!(
        checked_weighted_sum(i256::ZERO, 0, &[(i128::MIN, 1)], 1),
        Err(SumError::InvalidCoefficient)
    );
    assert_eq!(
        checked_weighted_sum(i256::ZERO, 0, &[(MAX_COEFFICIENT, i64::MIN)], 1),
        Ok("-922337203685477580799999999999999999990776627963145224192"
            .parse::<i256>()
            .unwrap())
    );
    assert_eq!(
        checked_weighted_sum(
            "922337203685477580699999999999999999990776627963145224193"
                .parse::<i256>()
                .unwrap(),
            i64::MAX as u64,
            &[(MAX_COEFFICIENT, -i64::MAX)],
            1
        ),
        Ok(i256::ZERO)
    );
    assert_eq!(
        checked_weighted_sum(i256::ZERO, 0, &[(i64::MIN as i128, -1)], 1),
        Ok(i256::from(9_223_372_036_854_775_808_i128))
    );
}
