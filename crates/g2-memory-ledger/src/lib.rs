//! Test-support process allocation accounting for the G2 P2.5 resource work.
//!
//! Install [`AllocationLedger`] as the process global allocator in a dedicated
//! test binary to count live Rust global-allocator requests by explicit owner,
//! lifetime class, and shared-backing marker. The ledger uses pointer identity
//! and requested allocation sizes. It does not measure physical residency,
//! allocator metadata/fragmentation, allocations that bypass Rust's
//! `GlobalAlloc`, native `malloc`, memory mappings, or cgroup usage.
//!
//! The ledger has a fixed live-allocation capacity. A capacity overflow or
//! identity inconsistency permanently poisons that ledger instance; every later
//! snapshot returns the failure and future allocations fail closed. The G2
//! recovery reserve is a separate process-level budget and must never be folded
//! into an attribution residual.

#![deny(unsafe_code)]

mod scope;

mod allocator;

pub use allocator::{AllocationLedger, LedgerError, LedgerSnapshot, OwnerSnapshot};
pub use scope::{Lifetime, Owner, OwnerFuture, Scope, current_scope, with_scope};

#[cfg(test)]
mod tests;
