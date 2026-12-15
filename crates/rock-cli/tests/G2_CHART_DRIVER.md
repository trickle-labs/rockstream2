# Local G2 chart driver

The opt-in `chart_w1g_task_driver` reuses the local CLI test's frozen W1-G
fixture and independent oracle against an explicitly prepared, isolated local
chart deployment. It never starts a cluster or configures a storage backend.
The ordinary `chart_w1g_driver_checks_nonempty_recovery_and_continuation` test
exercises the same phases against the local CLI and needs no cluster.

Before running, independently establish that the loopback port-forward reaches
only the task-owned empty deployment. Set `ROCKSTREAM_G2_ISOLATED=1`,
`ROCKSTREAM_G2_PORT` to its loopback port, `ROCKSTREAM_G2_PASSWORD_FILE` to the
task's private password file, and `ROCKSTREAM_G2_TOKENS_FILE` to a new private
path. The driver creates the token file with mode 0600 and refuses to overwrite
it. It connects only to `127.0.0.1`; no password or token values are printed.

Set `ROCKSTREAM_G2_PHASE=write` and run:

```sh
cargo test -p rock-cli --locked --offline --test local_quickstart chart_w1g_task_driver -- --ignored --exact
```

The write phase checks bad-password rejection and an empty result, durably
accepts two complete W1-G transactions, stores their tokens and checks each
published cut. After the separately controlled stop, local-state loss and
recovery of the same deployment, set `ROCKSTREAM_G2_PHASE=recover` and run the
same command. Recovery checks the durable tokens and exact recovered cut, then
applies and checks each remaining fixture transaction. If sequence 3 was
accepted before the crash, its preserved token is checked and recovery starts
from cut 3, applying only sequence 4. The driver appends and syncs new tokens
to the same file. Once the deployment method
has selected a winner and confirmed the predecessor is stopped, set
`ROCKSTREAM_G2_PHASE=winner` and run the same command for a read-only check of
all four durable tokens and the final published cut. Preserve token-file
ownership and remove it after the authorized task.

This driver does **not** provide the request budget, deletion restrictions,
network isolation, cluster lifecycle, fencing or evidence collection. A local
qualification method must independently provide and review those controls,
including exact executable and fixture identities, before any workload. A
passing driver alone does not qualify P2.7, a provider or G2.

The optional [isolation preflight component](../../../probes/g2-local/README.md)
provides a diagnostic TCP-only negative probe for a separately reviewed local
method; it does not provide the request or cleanup controls.
