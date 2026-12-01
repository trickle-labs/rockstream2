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
