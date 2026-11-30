# Small Azure SlateDB restart test

This opt-in smoke test writes one fixed key/value with the pinned SlateDB version,
closes the database, and starts a separate process to reopen it and verify the
value. A third process deletes only objects under the UUID-named test prefix.
It does not change the storage account or container configuration. Routine local
coverage continues to use Silo.

Use an existing dedicated test account and container. The access-key file must
contain only the key and should be readable only by its owner. An account key
can access the entire account, so never use a key from a production account.
Alternatively, set `AZURE_STORAGE_BEARER_TOKEN` to an existing Blob data token
with read, write, list, and delete permission for the container. Never print or
commit either credential.

```bash
cargo build --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin azure_recovery_smoke
export AZURE_STORAGE_ACCOUNT=YOUR_DEDICATED_ACCOUNT
export AZURE_STORAGE_CONTAINER=YOUR_DEDICATED_CONTAINER
export AZURE_STORAGE_ACCESS_KEY_FILE=/private/path/to/key
python3 probes/g0-2/azure_recovery_smoke.py probes/g0-2/slate/target/debug/azure_recovery_smoke
```

Each phase has a 120-second process timeout; this bounds elapsed runtime, not
Azure charges or the number of requests. The script prints the unique prefix.
On a failed or timed-out write or read it reports failure or inconclusive and
leaves that prefix for inspection: a timed-out request may still complete.
The cleanup phase is also bounded and may leave objects after an error. Inspect
and delete only that prefix after outstanding writes have settled. Blob soft
delete, versioning, or point-in-time restore may retain deleted data and incur
charges even after successful cleanup; this probe does not change those settings
or prove billing has stopped. This is a clean process restart test, not a crash,
concurrency, durability qualification, or a provider-wide guarantee.
