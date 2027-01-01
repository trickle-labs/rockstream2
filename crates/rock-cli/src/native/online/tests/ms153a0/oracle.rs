//! Frozen independent input schedules and expected state rules for MS-153A.0.
//!
//! Never derive expected keys, sequences, counts, or logical values from observed WAL
//! or product verification output.
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const H0_INITIAL_BALANCE: usize = 8192;
pub(super) const H0_SEED_CUT: u64 = 1;
pub(super) const H0_LAST_CUT: u64 = 14;
pub(super) const H0_SEED_DEBIT: usize = 39; // 32 source images + 7 derived/control rows
pub(super) const H0_UPDATE_DEBIT: usize = 4; // order 101 + sales/paired/head
pub(super) const H0_CUT14_REMAINING: usize = 8101;
pub(super) const H1_CUT13_REMAINING: usize = 8105;
pub(super) const H1_CHECKPOINT_NAME: &str = "ms153a0-h1-writer";
pub(super) const H2_KEY: &[u8] = b"k";
pub(super) const H2_TOTAL_WRITES: u64 = 12;

/// Expected cumulative debit through `cut` (inclusive) for H0/H1.
pub(super) fn expected_cumulative_debit(cut: u64) -> usize {
    assert!(cut >= 1);
    H0_SEED_DEBIT + usize::try_from(cut - 1).unwrap() * H0_UPDATE_DEBIT
}

/// Expected remaining version balance through `cut` (inclusive) for H0/H1.
pub(super) fn expected_remaining(cut: u64) -> usize {
    H0_INITIAL_BALANCE
        .checked_sub(expected_cumulative_debit(cut))
        .unwrap()
}

/// Frozen H0/H1 order 101 amount at a given cut (mirrors ms148_windows::orders).
pub(super) fn expected_order_101_cents(cut: u64) -> i64 {
    if cut.is_multiple_of(2) { 300 } else { 200 }
}

/// Frozen H0/H1 order 101 customer at a given cut (mirrors ms148_windows::orders).
pub(super) fn expected_order_101_customer(cut: u64) -> i64 {
    if cut.is_multiple_of(32) { 2 } else { 1 }
}

/// Frozen sales rows expected at a given cut for H0/H1 (32-row fixture).
pub(super) fn expected_sales(cut: u64) -> Vec<(String, i64, String)> {
    let o101_c = expected_order_101_customer(cut);
    let o101_x = expected_order_101_cents(cut);
    let orders = [(101, o101_c, o101_x), (102, 1, 2000), (103, 2, 700)];
    [(1, "North"), (2, "South")]
        .into_iter()
        .map(|(id, name)| {
            let cents: Vec<_> = orders
                .into_iter()
                .filter_map(|(_, c, x)| (c == id).then_some(x))
                .collect();
            (
                name.to_owned(),
                i64::try_from(cents.len()).unwrap(),
                cents.iter().sum::<i64>().to_string(),
            )
        })
        .collect()
}

/// Frozen key-class counts expected for a fresh seed or update append in H0/H1.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct ExpectedAppendClasses {
    pub cut: u64,
    pub non_owner_count: usize,
    pub counts_by_prefix: BTreeMap<String, usize>,
}

/// For the 32-row MS-147 Semi fixture:
/// - Seed (cut 1): 29 customers (1, 2, 9..35) + 3 orders (101, 102, 103) = 32 source rows
///   plus 2 sales rows (`S`), 3 paired rows (`P`), 1 `0head`, 1 `catalog` = 39 non-owner rows.
/// - Update (cut >= 2): 1 order (`O` 101) + 1 sales row (`S` North) + 1 paired row (`P` 101)
///   + 1 `0head` = 4 non-owner rows.
pub(super) fn expected_h0_append_classes(cut: u64) -> ExpectedAppendClasses {
    let mut counts = BTreeMap::new();
    if cut == 1 {
        counts.insert("C".to_owned(), 29);
        counts.insert("O".to_owned(), 3);
        counts.insert("S".to_owned(), 2);
        counts.insert("P".to_owned(), 3);
        counts.insert("0head".to_owned(), 1);
        counts.insert("catalog".to_owned(), 1);
        ExpectedAppendClasses {
            cut,
            non_owner_count: H0_SEED_DEBIT,
            counts_by_prefix: counts,
        }
    } else {
        counts.insert("O".to_owned(), 1);
        counts.insert("S".to_owned(), 1);
        counts.insert("P".to_owned(), 1);
        counts.insert("0head".to_owned(), 1);
        ExpectedAppendClasses {
            cut,
            non_owner_count: H0_UPDATE_DEBIT,
            counts_by_prefix: counts,
        }
    }
}

/// Key class prefix matching the MS-147/MS-148 keyspace.
pub(super) fn key_class(key: &[u8]) -> Result<&'static str, String> {
    match key {
        b"owner" => Ok("owner"),
        b"0head" => Ok("0head"),
        b"catalog" => Ok("catalog"),
        [b'B', ..] => Ok("B"),
        [b'O', ..] => Ok("O"),
        [b'C', ..] => Ok("C"),
        [b'S', ..] => Ok("S"),
        [b'P', ..] => Ok("P"),
        other => Err(format!("unexpected key prefix in oracle: {other:?}")),
    }
}

/// Exact expected H2a write schedule: key `b"k"`, single-byte values `[1]`..=`[12]`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct H2WriteExpectation {
    pub seq: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

pub(super) fn h2_schedule() -> Vec<H2WriteExpectation> {
    (1..=H2_TOTAL_WRITES)
        .map(|i| H2WriteExpectation {
            seq: i,
            key: H2_KEY.to_vec(),
            value: vec![u8::try_from(i).unwrap()],
        })
        .collect()
}

/// Frozen oracle manifest exported alongside each MS-153A.0 archive.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct OracleManifest {
    pub schema_version: u32,
    pub h0_initial_balance: usize,
    pub h0_last_cut: u64,
    pub h0_appends: Vec<ExpectedAppendClasses>,
    pub h0_sales_by_cut: BTreeMap<u64, Vec<(String, i64, String)>>,
    pub h1_cut13_remaining: usize,
    pub h1_checkpoint_name: String,
    pub h2_schedule: Vec<H2WriteExpectation>,
    pub h2_expected_group_values: [u8; 3],
}

pub(super) fn frozen_oracle_manifest() -> OracleManifest {
    let h0_appends = (H0_SEED_CUT..=H0_LAST_CUT)
        .map(expected_h0_append_classes)
        .collect();
    let h0_sales_by_cut = (H0_SEED_CUT..=H0_LAST_CUT)
        .map(|c| (c, expected_sales(c)))
        .collect();
    OracleManifest {
        schema_version: 1,
        h0_initial_balance: H0_INITIAL_BALANCE,
        h0_last_cut: H0_LAST_CUT,
        h0_appends,
        h0_sales_by_cut,
        h1_cut13_remaining: H1_CUT13_REMAINING,
        h1_checkpoint_name: H1_CHECKPOINT_NAME.to_owned(),
        h2_schedule: h2_schedule(),
        h2_expected_group_values: [4, 8, 12],
    }
}

/// Validate a fresh non-owner append's decoded keys against the frozen H0/H1 class counts.
pub(super) fn validate_h0_append_classes(
    cut: u64,
    pairs: &BTreeSet<(u64, Vec<u8>)>,
) -> Result<(), String> {
    let expected = expected_h0_append_classes(cut);
    if pairs.len() != expected.non_owner_count {
        return Err(format!(
            "cut {cut}: expected {} non-owner pairs, got {}",
            expected.non_owner_count,
            pairs.len()
        ));
    }
    let mut actual: BTreeMap<String, usize> = BTreeMap::new();
    for (_, key) in pairs {
        let cls = key_class(key)?;
        if cls == "owner" {
            return Err(format!("cut {cut}: owner row appeared in non-owner set"));
        }
        *actual.entry(cls.to_owned()).or_insert(0) += 1;
    }
    if actual != expected.counts_by_prefix {
        return Err(format!(
            "cut {cut}: expected class counts {:?}, got {:?}",
            expected.counts_by_prefix, actual
        ));
    }
    Ok(())
}
