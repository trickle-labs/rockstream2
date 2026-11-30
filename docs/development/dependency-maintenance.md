# Dependency maintenance

The separate Rust advisories workflow installs `cargo-audit` 0.22.2 with its
locked dependencies and checks both Cargo lockfiles on pull requests, main and
weekly. It updates the RustSec database when it runs. Vulnerability findings,
scanner failures and database failures fail the job. Unsound and unmaintained
advisories also fail, except for the individually listed temporary exceptions
below. Yanked-version checks are best effort: cargo-audit can return success
when registry access fails, so a green job does not establish that yanked checks
completed. Review scanner warnings and changes on each update; this is not a license audit, a
complete supply-chain review, or a release qualification. Dependabot proposes
updates for both Cargo roots and Actions; proposals do not authorize automerge.

The following unmaintained warnings were observed on the #148 candidate
lockfiles with RustSec database commit `8cfccd2c20916f01964332b40623bc7cb8e1f211`
on 2026-11-30. These narrowly scoped ignored advisory IDs require independent review before
integration. Owner for each is the #148 implementation agent (Codex `/root`);
expiry for each is 2027-02-28, or sooner if a security advisory appears. Before
expiry, the owner must determine whether a compatible upstream replacement exists
and remove or explicitly re-review the exception. The ignore applies to the
specified advisory ID, not every advisory for that dependency.

| Advisory | Dependency | Lockfile | Reason for interim warning treatment |
| --- | --- | --- | --- |
| RUSTSEC-2026-0543 | chrono 0.4.45 | Both | Transitive Arrow/SlateDB dependency; no vulnerability reported in this scan. |
| RUSTSEC-2025-0141 | bincode 1.3.3 | Storage | Transitive dependency; no vulnerability reported in this scan. |
| RUSTSEC-2026-0542 | humantime 2.4.0 | Storage | Transitive dependency; no vulnerability reported in this scan. |
| RUSTSEC-2024-0436 | paste 1.0.15 | Storage | Transitive dependency; no vulnerability reported in this scan. |
| RUSTSEC-2024-0449 | unsafe-libyaml 0.2.11 | Storage | Transitive dependency; no vulnerability reported in this scan. |

The RustSec database and registry change; a dated scan is only evidence for the
versions and database actually scanned. Report scanner errors and incomplete registry/yanked checks separately from
RustSec advisory results. Any future vulnerability
exception must identify an advisory, owner, reason, scope and expiry, and receive
independent review; there are no blanket exemptions.
