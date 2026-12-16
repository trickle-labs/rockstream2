# Dependency maintenance

The dependency advisory workflow installs the official `cargo-audit` 0.22.2
Linux x86-64 release executable (archive SHA-256 pinned to [release asset 439291614](https://api.github.com/repos/rustsec/rustsec/releases/assets/439291614), checked before extraction) instead of recompiling the same scanner on each run. The upstream release workflow builds with `--locked`; the pinned official binary replaces the local source build. It checks the repository root, G0-2 storage and P5.5a DataFusion Cargo lockfiles on pull requests, main and weekly; no scan or trigger is removed. It updates the RustSec database when it runs. A scanner or database
failure, a vulnerability, an unsound finding, an unrecognized informational
warning, or an expired disposition fails the job. The checker runs with a fresh temporary Cargo home and working directory,
fetches the official RustSec database, records its revision, validates the
scanner's unfiltered JSON and scans all three lockfiles even if one fails. It
also runs `npm audit --package-lock-only --ignore-scripts --no-fund --json` in
`models/g2`; any new or changed npm finding fails. It does not perform yanked-
version checks or a license or complete supply-chain audit.
Dependabot proposes updates for all three Cargo roots, the G2 npm root and Actions; proposals do not
authorize automerge. A successful check is not release qualification.

The temporary npm disposition is limited to `tar@7.5.24` in
`models/g2/package-lock.json` and the exact 22 GHSA records listed in
`scripts/audit-dependencies.py`. The audit prints every finding and fails if
the lockfile path/version, advisory set, severity, affected range or aggregate
report changes, if any other package is vulnerable, or after **2027-01-31**.
Remove the disposition when Quint supports a compatible fixed `tar` release;
do not override Quint's dependency range. This covers only repository-supported
checks that preseed Apalache from a checksum-verified archive. Standalone
cold-cache Quint installation remains exposed to the vulnerable Node `tar`
extractor until upstream resolves it.

The following *unmaintained* advisories have no patched versions in the reviewed
RustSec database revision `6ec1da012ca7d3ca50dbd106194d42cbf6d84f3b`
(2026-12-16). They are not
vulnerability findings. The narrowly scoped temporary dispositions below apply
only to the exact advisory, package version, lockfile and unmaintained
classification listed. Here, Root is `Cargo.lock`, Storage is
`probes/g0-2/slate/Cargo.lock`, and DataFusion is
`probes/p55a/datafusion/Cargo.lock`. No advisory is ignored by cargo-audit; a newly reported
vulnerability or reclassified advisory fails. The repository maintainer,
**grove**, owns review and removal of each disposition by **2026-12-31**;
the checker fails if an applicable disposition is used after that date. This
short review window avoids silently carrying an unmaintained dependency into G1
or G2 qualification. Reassess sooner if new security evidence appears.

The prior `RUSTSEC-2026-0542` exception for `humantime 2.4.0` was removed on
2026-12-16 after `object_store 0.14.3` removed `humantime` from all three Cargo
lockfiles audited here. The exact-candidate RustSec check verifies the updated
graphs.

| Advisory | Dependency | Lockfile | Interim reason and follow-up |
| --- | --- | --- | --- |
| RUSTSEC-2026-0543 | chrono 0.4.45 | Root, Storage, DataFusion | Required transitively by Arrow and by object_store/SlateDB; assess compatible upstream replacements before changing either graph. |
| RUSTSEC-2025-0141 | bincode 1.3.3 | Storage | Foyer depends on it; assess upstream replacement and any serialized-format effects before changing it. |
| RUSTSEC-2026-0555 | chrono-tz 0.10.4 | DataFusion | Arrow and DataFusion functions depend on it; assess an upstream replacement and timezone behavior before changing it. |
| RUSTSEC-2024-0436 | paste 1.0.15 | Storage | Foyer uses this procedural macro; assess its upstream replacement rather than patching it blindly. |
| RUSTSEC-2024-0449 | unsafe-libyaml 0.2.11 | Root, Storage | SlateDB depends on it through figment/serde_yaml in both dependency graphs; assess an upstream replacement and configuration semantics. |

The [independent review](https://github.com/trickle-labs/rockstream2/issues/148#issuecomment-7294051654)
records their scope and remaining limits. The dispositions do not assert that alternatives are incompatible or that an unmaintained crate is
safe. Security advisories and the registry evolve; retain the database revision
and exact lockfiles when reporting a scan. G2 provider, format and resource
qualification remain separate obligations.
