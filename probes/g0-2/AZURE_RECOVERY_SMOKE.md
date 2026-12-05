# Small Azure SlateDB restart test

This opt-in smoke test writes one fixed key/value with the pinned SlateDB version,
closes the database, and starts a separate process to reopen it and verify the
value. The write phase first requires the UUID-named test prefix to be empty; a
third process deletes only objects under that owned prefix. Each process caps
Azure HTTP work at 256 attempts, 256 KiB of request bodies and 64 KiB per
response, and reports its HTTP counters. The smoke does not change storage
account or container configuration. Routine local coverage continues to use
Silo.

This run is restricted to the explicitly authorized `grovetest3` account and
`rockstream-g2-qualification` container. Set `AZURE_STORAGE_BEARER_TOKEN` to a
short-lived Entra token for `https://storage.azure.com/` with read, write, list,
and delete permission on that container. Never retrieve a storage account key,
print the token, or commit it.

```bash
cargo build --locked --manifest-path probes/g0-2/slate/Cargo.toml --bin azure_recovery_smoke
set +x
export AZURE_CONFIG_DIR="$HOME/.rockstream/azure-cli"
az login --service-principal \
  --username "4af1bd2c-2e3b-49c3-bd15-5e3679f95021" \
  --certificate "$HOME/.rockstream/auth/login.pem" \
  --tenant "1ad9c2fd-8502-4923-ad04-74783e68b311" --output none
az account set --subscription "f8630753-f67d-4346-85ea-086f6f825ba4"
export AZURE_STORAGE_ACCOUNT=grovetest3
export AZURE_STORAGE_CONTAINER=rockstream-g2-qualification
export AZURE_STORAGE_BEARER_TOKEN="$(az account get-access-token \
  --resource https://storage.azure.com/ --query accessToken --output tsv)"
python3 probes/g0-2/azure_recovery_smoke.py probes/g0-2/slate/target/debug/azure_recovery_smoke
unset AZURE_STORAGE_BEARER_TOKEN
```

Each phase has a 120-second process timeout; this bounds elapsed runtime, not
Azure charges. The connector also enforces the per-process attempt and byte
caps above. The script prints the unique prefix.
On a failed or timed-out write or read it reports failure or inconclusive and
leaves that prefix for inspection: a timed-out request may still complete.
The cleanup phase is also bounded and may leave objects after an error. Inspect
and delete only that prefix after outstanding writes have settled. Blob soft
delete, versioning, or point-in-time restore may retain deleted data and incur
charges even after successful cleanup; this probe does not change those settings
or prove billing has stopped. This is a clean process restart test, not a crash,
concurrency, durability qualification, or a provider-wide guarantee.
