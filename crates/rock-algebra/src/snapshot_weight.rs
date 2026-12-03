//! Bounded nonnegative multiplicities for independent snapshot evaluation.
#[cfg(test)]
use super::ReferenceLimits;
use super::{Budget, EvaluationError};
#[cfg(test)]
use std::cmp::Ordering;

const _: () = assert!(usize::BITS <= 64);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Weight(Vec<u32>);

fn storage(len: usize, budget: &mut Budget) -> Result<Vec<u32>, EvaluationError> {
    let bytes = len
        .checked_mul(size_of::<u32>())
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(bytes)?;
    budget.work(len)?;
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| EvaluationError::Allocation)?;
    let extra = out
        .capacity()
        .saturating_sub(len)
        .checked_mul(size_of::<u32>())
        .ok_or(EvaluationError::ByteLimit)?;
    budget.bytes(extra)?;
    budget.work(extra)?;
    out.resize(len, 0);
    Ok(out)
}

impl Weight {
    pub(super) fn zero() -> Self {
        Self(Vec::new())
    }
    pub(super) fn to_u64(&self) -> Option<u64> {
        if self.0.len() > 2 {
            return None;
        }
        Some(
            u64::from(*self.0.first().unwrap_or(&0))
                | (u64::from(*self.0.get(1).unwrap_or(&0)) << 32),
        )
    }
    pub(super) fn to_i64(&self) -> Option<i64> {
        i64::try_from(self.to_u64()?).ok()
    }
    pub(super) fn to_i256(
        &self,
        budget: &mut Budget,
    ) -> Result<rock_core::NumericInteger, EvaluationError> {
        budget.work(
            self.0
                .len()
                .checked_add(65)
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        budget.bytes(64)?;
        if self.0.len() > 8 {
            return Err(EvaluationError::Overflow);
        }
        let mut bytes = [0u8; 32];
        for (i, limb) in self.0.iter().enumerate() {
            bytes[i * 4..i * 4 + 4].copy_from_slice(&limb.to_le_bytes());
        }
        if bytes[31] & 0x80 != 0 {
            return Err(EvaluationError::Overflow);
        }
        Ok(rock_core::NumericInteger::from_le_bytes(bytes))
    }
    pub(super) fn from_u64(n: u64, budget: &mut Budget) -> Result<Self, EvaluationError> {
        if n == 0 {
            return Ok(Self(Vec::new()));
        }
        let len = if n > u64::from(u32::MAX) { 2 } else { 1 };
        let mut out = storage(len, budget)?;
        out[0] = n as u32;
        if len == 2 {
            out[1] = (n >> 32) as u32;
        }
        Ok(Self(out))
    }
    #[cfg(test)]
    fn compare(&self, other: &Self, budget: &mut Budget) -> Result<Ordering, EvaluationError> {
        budget.work(
            self.0
                .len()
                .max(other.0.len())
                .checked_add(1)
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        Ok(self
            .0
            .len()
            .cmp(&other.0.len())
            .then_with(|| self.0.iter().rev().cmp(other.0.iter().rev())))
    }
    pub(super) fn add(&self, other: &Self, budget: &mut Budget) -> Result<Self, EvaluationError> {
        let len = self.0.len().max(other.0.len());
        budget.work(
            len.checked_mul(3)
                .and_then(|n| n.checked_add(1))
                .ok_or(EvaluationError::WorkLimit)?,
        )?;
        let mut out = storage(
            len.checked_add(1).ok_or(EvaluationError::ByteLimit)?,
            budget,
        )?;
        let mut carry = 0u64;
        for (i, slot) in out[..len].iter_mut().enumerate() {
            let sum = u64::from(*self.0.get(i).unwrap_or(&0))
                + u64::from(*other.0.get(i).unwrap_or(&0))
                + carry;
            *slot = sum as u32;
            carry = sum >> 32;
        }
        out[len] = carry as u32;
        if carry == 0 {
            out.pop();
        }
        Ok(Self(out))
    }
    pub(super) fn mul(&self, other: &Self, budget: &mut Budget) -> Result<Self, EvaluationError> {
        if self.0.is_empty() || other.0.is_empty() {
            return Ok(Self(Vec::new()));
        }
        let len = self
            .0
            .len()
            .checked_add(other.0.len())
            .ok_or(EvaluationError::ByteLimit)?;
        let work = self
            .0
            .len()
            .checked_mul(other.0.len())
            .and_then(|n| n.checked_mul(4))
            .and_then(|n| n.checked_add(len))
            .ok_or(EvaluationError::WorkLimit)?;
        budget.work(work)?;
        let mut out = storage(len, budget)?;
        for (i, &a) in self.0.iter().enumerate() {
            let mut carry = 0u64;
            for (j, &b) in other.0.iter().enumerate() {
                // (2^32-1)^2 plus existing digit and carry fits u64.
                let term = u64::from(a) * u64::from(b) + u64::from(out[i + j]) + carry;
                out[i + j] = term as u32;
                carry = term >> 32;
            }
            out[i + other.0.len()] = carry as u32;
        }
        while out.last() == Some(&0) {
            out.pop();
        }
        Ok(Self(out))
    }
}

#[cfg(test)]
fn budget(bytes: usize, work: usize) -> Budget {
    Budget {
        remaining: ReferenceLimits {
            rows: usize::MAX,
            bytes,
            work,
        },
    }
}

#[test]
fn raw_python_6m_and_m7() {
    let mut b = budget(1_000_000, 1_000_000);
    let m = Weight::from_u64(i64::MAX as u64, &mut b).unwrap();
    let six = Weight::from_u64(6, &mut b).unwrap();
    let six_m = m.mul(&six, &mut b).unwrap();
    assert_eq!(six_m.0, [0xffff_fffa, 0xffff_ffff, 2]);
    // Python: (2**63-1)**7, in little-endian base 2^32.
    let mut power = Weight::from_u64(1, &mut b).unwrap();
    for _ in 0..7 {
        power = power.mul(&m, &mut b).unwrap();
    }
    assert_eq!(
        power.0,
        [
            0xffffffff, 0x7fffffff, 3, 0xc0000000, 0xfffffffa, 0x5fffffff, 4, 0xd0000000,
            0xfffffffd, 0xa7ffffff, 0, 0xe4000000, 0xffffffff, 0x01ffffff
        ]
    );
    assert_eq!(power.compare(&six_m, &mut b), Ok(Ordering::Greater));
    // A forced early i64 fence loses a representable NULL COUNT result.
    assert!(six_m.0.len() > 2);
}

#[test]
fn zero_carry_normalization_and_limits() {
    let mut b = budget(100_000, 100_000);
    let zero = Weight::from_u64(0, &mut b).unwrap();
    let one = Weight::from_u64(1, &mut b).unwrap();
    let max = Weight::from_u64(u64::MAX, &mut b).unwrap();
    assert_eq!(max.add(&one, &mut b).unwrap().0, [0, 0, 1]);
    assert_eq!(zero.mul(&max, &mut b).unwrap(), zero);
    assert_eq!(one.mul(&one, &mut b).unwrap().0, [1]);
    assert_eq!(zero.compare(&one, &mut b), Ok(Ordering::Less));
    let compute = |b: &mut Budget| {
        let left = Weight::from_u64(u64::MAX, b)?;
        let right = Weight::from_u64(u64::MAX, b)?;
        left.mul(&right, b)
    };
    let mut measure = budget(100_000, 100_000);
    let expected = compute(&mut measure).unwrap();
    let bytes = 100_000 - measure.remaining.bytes;
    let work = 100_000 - measure.remaining.work;
    assert_eq!(compute(&mut budget(bytes, work)).unwrap(), expected);
    assert_eq!(
        compute(&mut budget(bytes - 1, work)),
        Err(EvaluationError::ByteLimit)
    );
    assert_eq!(
        compute(&mut budget(bytes, work - 1)),
        Err(EvaluationError::WorkLimit)
    );
}

#[test]
fn source_weight_validation_scan_is_precharged_for_each_distinct_row() {
    use super::{
        Field, FieldId, LogicalType, Plan, RelationId, Row, Schema, Sources, Value, evaluate_node,
    };
    let schema = Schema::new(vec![Field {
        id: FieldId(1),
        name: "k".into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap();
    let plan = Plan::source(RelationId(1), schema.clone());
    for n in [1usize, 3] {
        let rows: Vec<_> = (0..n)
            .map(|i| (Row::new(&schema, vec![Value::BigInt(i as i64)]).unwrap(), 1))
            .collect();
        let bytes = rows[0].0.allocated_bytes().unwrap();
        // Per row: validation, two row metadata scans, copy, limb reserve,
        // row metadata before insert, then source-weight validation scan.
        let expected = 1 + n * (10 + 2 * (bytes + 1)) + (bytes + 1) * (n * (n - 1) / 2 + 2 * n);
        let sources = Sources::from([(RelationId(1), rows)]);
        let mut exact = budget(10_000_000, expected);
        assert_eq!(
            evaluate_node(&plan, &sources, &mut exact, 0).unwrap().len(),
            n
        );
        assert_eq!(exact.remaining.work, 0);
        assert_eq!(
            evaluate_node(&plan, &sources, &mut budget(10_000_000, expected - 1), 0),
            Err(EvaluationError::WorkLimit)
        );
    }
}

#[test]
fn wide_integer_conversion_checks_sign_and_work() {
    let mut b = budget(1_000_000, 1_000_000);
    assert_eq!(
        Weight::zero().to_i256(&mut b).unwrap(),
        rock_core::NumericInteger::ZERO
    );
    let m = Weight::from_u64(i64::MAX as u64, &mut b).unwrap();
    assert_eq!(
        m.to_i256(&mut b).unwrap(),
        rock_core::NumericInteger::from(i64::MAX)
    );
    let above = Weight::from_u64(i64::MAX as u64 + 1, &mut b).unwrap();
    assert_eq!(
        above.to_i256(&mut b).unwrap(),
        rock_core::NumericInteger::from(i128::from(i64::MAX) + 1)
    );
    let high = Weight(vec![0, 0, 0, 0, 0, 0, 0, 0x4000_0000]);
    let mut expected = [0u8; 32];
    expected[31] = 0x40;
    assert_eq!(
        high.to_i256(&mut b).unwrap(),
        rock_core::NumericInteger::from_le_bytes(expected)
    );
    let overflow = Weight(vec![0, 0, 0, 0, 0, 0, 0, 0x8000_0000]);
    assert_eq!(overflow.to_i256(&mut b), Err(EvaluationError::Overflow));
    assert_eq!(
        Weight(vec![0; 9]).to_i256(&mut b),
        Err(EvaluationError::Overflow)
    );
    assert_eq!(
        m.to_i256(&mut budget(64, 67)).unwrap(),
        rock_core::NumericInteger::from(i64::MAX)
    );
    assert_eq!(
        m.to_i256(&mut budget(64, 66)),
        Err(EvaluationError::WorkLimit)
    );
    assert_eq!(
        m.to_i256(&mut budget(63, 67)),
        Err(EvaluationError::ByteLimit)
    );
    assert_eq!(
        m.to_i256(&mut budget(1_000_000, 0)),
        Err(EvaluationError::WorkLimit)
    );
}
