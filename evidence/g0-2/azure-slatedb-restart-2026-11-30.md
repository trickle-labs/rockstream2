# Azure SlateDB clean restart smoke, 2026-11-30

Around 15:07 UTC on 2026-11-30, the `azure_recovery_smoke` integration
ran against a dedicated Azure Blob test account in North Europe, StorageV2,
Standard_GZRS, Hot. Its SlateDB dependency was the locked `slatedb = 0.17.0`
with `object_store = 0.14.2`. The repository candidate was commit `fe0ed20`.
Network access for both Azure commands used host execution outside the sandbox.
No Azure account or container settings were modified.

The build and run were:

```bash
cargo build --offline --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin azure_recovery_smoke
AZURE_STORAGE_ACCOUNT=DEDICATED_TEST_ACCOUNT \
  AZURE_STORAGE_CONTAINER=DEDICATED_TEST_CONTAINER \
  AZURE_STORAGE_ACCESS_KEY_FILE=PRIVATE_KEY_FILE \
  python3 probes/g0-2/azure_recovery_smoke.py probes/g0-2/slate/target/debug/azure_recovery_smoke
```

The private file path and account identifiers are replaced above; no credential
was printed. The test created a unique prefix
`rockstream-g02-smoke-0f974c13-3c80-4102-a217-60de6796325a`. Its output was:

```text
write: passed
read: passed
cleanup: passed
SlateDB restart test passed and its prefix was cleaned up
```

The runner launches a separate process for each phase; the write process closed
before the read process opened the same SlateDB path. The read process checked
the exact value written by the first process. A third process listed and deleted
the test prefix. An independent read-only check of the exact prefix then returned
`0` current blobs:

```bash
AZURE_STORAGE_KEY="$(cat PRIVATE_KEY_FILE)" az storage blob list \
  --account-name DEDICATED_TEST_ACCOUNT --container-name DEDICATED_TEST_CONTAINER \
  --prefix rockstream-g02-smoke-0f974c13-3c80-4102-a217-60de6796325a/ \
  --query 'length(@)' --output tsv --only-show-errors
```

The test did not inspect retained blob versions or soft-deleted data. The
account had versioning, point-in-time restore, and seven-day blob soft delete
enabled in the owner's earlier account observations, so deleted data may be
retained and incur charges. No cost was measured. This is one clean process
restart, not a crash test or a proof of durability under failures, and does not
qualify provider durability.

The existing local regression also passed on the same candidate:

```bash
cargo build --offline --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin g0-2-slate-probe
python3 probes/g0-2/silo_smoke.py probes/g0-2/slate/target/debug/g0-2-slate-probe
```

Docker ran outside the sandbox with the pinned Silo image
`pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329`.
The command reported `result: pass`, `slatedb_recovery: pass` and
`lost_response_transport: pass`; its disposable container was stopped. This
local test is not Azure qualification.

After adding a post-delete prefix re-list at candidate `b1fce6a`, the same
build and run commands above were repeated on the dedicated Azure account.
The second prefix was `rockstream-g02-smoke-a6f61c38-b3dc-47e8-9b9d-099e903d3b7e`;
the separate `write`, `read`, and `cleanup` processes each reported `passed`.
The cleanup process itself also checked that no current blobs remained under
that prefix. Retained versions and soft-deleted data were not inspected.
