# G0 object-store probes

Silo is the default local object store. To run the disposable Silo smoke test,
start Docker and use a `curl` build with `--aws-sigv4` support:

```sh
scripts/check-silo.sh
```

The runner uses a pinned Silo image, a temporary container and local-only test
credentials. It removes the container on normal exit; if it is forcibly killed,
remove any remaining `rockstream-g0-2-*` container. Port 19020 must be free.

The routine command builds the pinned SlateDB probe and passes it to the Silo
runner. The equivalent commands are:

```sh
cargo build --locked --manifest-path probes/g0-2/slate/Cargo.toml
python3 probes/g0-2/silo_smoke.py probes/g0-2/slate/target/debug/g0-2-slate-probe
```

The runner also checks the layout-neutral durable input root: segment and
manifest failures, root CAS conflicts, a lost CAS response followed by another
root advance, and `SIGKILL` recovery with an accepted identity replayed. These
checks exercise the local acceptance boundary; they do not select or qualify a
G2 storage layout.

Run the local Python tests without Docker using:

```sh
python3 -B -m unittest discover -s probes/g0-2 -p 'test_*.py'
```

Silo exercises local object-store behavior and the selected local probe; it does
not establish Azure availability, durability, latency, cost or compatibility.
The separately documented `AZURE_RECOVERY_SMOKE.md` covers the bounded integration
against the actual pinned SlateDB and a dedicated Azure Blob account. It does
not establish broader provider durability or performance guarantees.

## Earlier trial and cleanup

A later bounded Azure SlateDB 0.17.0 test passed a write, a read from a new
process after a clean close, and deletion of current objects under its unique
prefix. An independent list found zero current blobs. The account has versioning
and soft delete enabled, so retained data and costs remain unmeasured; this does
not prove crash recovery or durability under provider failures. The redacted
record is `evidence/g0-2/azure-slatedb-restart-2026-11-30.md`.

An earlier fake-transport test found that the pinned Azure adapter returned success
for HTTP 202 copy responses reporting pending, failed, or no copy status; an
HTTP 500 was an error. This was a local simulated response, not a live Azure
result or proof of Azure copy behavior. The Rust regression remains in the
SlateDB probe.

The 2026-11-30 Azure cutoff witness was **inconclusive**: its first blob write
received HTTP 403. A separate later diagnostic wrote and read a blob successfully
after the owner's identity received container-scoped access. That diagnostic did
not turn the failed witness into a passing trial. The raw private receipts remain
on the owner's machine. The [evidence directory](../../evidence/g0-2/README.md)
retains the earlier local and pricing captures; none establishes cloud performance
or a final bill.

On 2026-11-30 the owner confirmed that both disposable trial resource groups
and both Automation resource groups were deleted and absent, and that the
four trial-created custom role definitions were absent. The
[cleanup record](../../evidence/g0-2/azure-trial-cleanup-2026-11-30.md)
lists the checked resources. Preserve private receipts and leave unrelated
Azure resources alone.

The previous orchestration scripts and guides were removed from the current
working tree after simplifying G0. Their exact prior code remains available in
Git at commit `1fc714ec8ca6e23b11d248d125ca57d4384e2ef4`. For example:

```sh
git show 1fc714ec8ca6e23b11d248d125ca57d4384e2ef4:probes/g0-2/azure_finalizer_evidence.py
```
