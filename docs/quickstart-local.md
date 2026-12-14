# Local W1-G quickstart

This executable is a local development profile for the frozen W1-G workload. It serves one named view through PostgreSQL wire protocol and persists its catalog, accepted inputs, SlateDB working state and publications under one local data directory.

The supported envelope is one process on one machine, loopback clients, the `customers` and `orders` input tables, and `analytics.sales_by_region`. It uses cleartext password authentication over loopback (`sslmode=disable`) and is not protected from other local processes. Do not expose the listener to an untrusted network. By default, only the local owner principal is configured; optional query-only principals can receive explicit view `SELECT` grants. The local owner lock rejects a second process using the same data directory. The executable reports its effective Tokio worker and blocking thread limits, SQL limits, connection limit and selected runtime bounds on its `READY` line.

## Start

Use a clean local directory and configure exactly one password source. The environment-value source is convenient for the native quickstart:

```sh
export ROCKSTREAM_LOCAL_PASSWORD='local-development-password'
export PGPASSWORD="$ROCKSTREAM_LOCAL_PASSWORD"
cargo run -p rock-cli -- --data-dir ./rockstream-data --port 55432
```

For a mounted secret file, unset `ROCKSTREAM_LOCAL_PASSWORD` and set `ROCKSTREAM_LOCAL_PASSWORD_FILE` to the file path instead:

```sh
unset ROCKSTREAM_LOCAL_PASSWORD
export ROCKSTREAM_LOCAL_PASSWORD_FILE=/run/secrets/rockstream-local-password
unset PGPASSWORD
cargo run -p rock-cli -- --data-dir ./rockstream-data --port 55432
```

The referenced regular file is read once at startup. Its contents are used verbatim and must be 12–1024 UTF-8 bytes without NUL; do not add a trailing newline. With the file source, `psql` prompts for the password unless a separate protected `PGPASSFILE` is configured.

To add a query-only role, keep its password in a separate environment variable or absolute file path and pass only the external reference plus a per-view grant:

```sh
export ROCKSTREAM_REPORTS_PASSWORD='separate-query-password'
cargo run -p rock-cli -- --data-dir ./rockstream-data --port 55432 \
  --query-identity reports_reader=env:ROCKSTREAM_REPORTS_PASSWORD \
  --grant-select reports_reader
```

Connect with `user=reports_reader` and that role's password. Configure the same principal and grant on later starts to retain access; changing the bootstrap policy advances its durable authorization revision. The metadata root stores the owner, principal names, credential references, and grants, never password bytes. The owner alone can perform DML, query write status or wait on write tokens, and change view lifecycle. A reader's catalog lists only granted objects; progress is exposed only for a grant to the configured single-view group. The CLI does not expose SQL `GRANT` or `REVOKE`, row policies, or immediate revocation of cached reads.

The server listens on `127.0.0.1` only. This initial resource profile fixes Tokio at 1 worker thread and at most 1 blocking thread. It admits at most 4 concurrent pgwire connections; `--max-connections` may lower that to 1–4. The Tokio settings are held to the low-concurrency baseline used to compare the local runtime against #483's measured profiles. This is an explicit candidate configuration, not a P2.5 resource qualification; #483's prior higher-thread reserve failures remain open.

| Option | Default | Allowed |
| --- | ---: | ---: |
| Tokio worker threads | 1 | fixed at 1 |
| Tokio blocking threads | 1 | fixed at 1 |
| `--max-connections` | 4 | 1–4 |
| `--port` | 55432 | 0–65535 (`0` selects an ephemeral port) |
| `--allow-view-drop` | disabled | explicitly authorizes `DROP VIEW` for the configured local principal |
| `--query-identity name=env:VARIABLE` | none | configures a query principal using an environment secret reference; repeatable |
| `--query-identity name=file:/absolute/path` | none | configures a query principal using an absolute secret-file reference; repeatable |
| `--grant-select name` | none | grants the named query principal `SELECT` on the configured W1-G view; repeatable |

`--data-dir PATH` selects the local durable root. The `READY` line prints the actual bound address and the effective thread, connection and request bounds. The local profile does not change allocator behavior or the frozen qualification caps and reserves.

### Disposable Silo integration

Run `scripts/check-silo.sh` to start a disposable local Silo and exercise the actual CLI through authentication, W1-G writes, publication, exact reads, and recovery after process termination alongside the existing Silo/SlateDB probe. Docker and a cached or downloadable pinned Silo image are required. The script removes its own Silo container when it exits. Separate CLI tests kill the process after publication and after acceptance but before publication; they do not establish competing-owner fencing or physical resource qualification.

For a separately prepared local Silo, use `--backend silo --silo-port PORT --silo-bucket BUCKET`. The port selects `127.0.0.1` only; the bucket must already exist and be dedicated to this installation, because Rockstream writes a fixed metadata root. The CLI uses the local test credentials from the Silo probe. Silo evidence does not qualify an external provider, and this path does not establish physical resource containment.

## Write, wait and read

Connect with `psql` using the readiness address:

```sh
psql "host=127.0.0.1 port=55432 user=rockstream_local dbname=rockstream sslmode=disable"
```

The fixed W1-G tables are:

```sql
-- customers(customer_id BIGINT PRIMARY KEY, region TEXT)
-- orders(order_id BIGINT PRIMARY KEY, customer_id BIGINT, amount DECIMAL(18, 2))
```

Use keyed SQL in a sequenced transaction. `COMMIT` reports durable acceptance; the status token can be retained and passed to the explicit publication wait:

```sql
SET rockstream.sequence = 1;
BEGIN;
INSERT INTO customers (customer_id, region) VALUES (7, 'north');
INSERT INTO orders (order_id, customer_id, amount) VALUES (70, 7, 1.25);
COMMIT;

SELECT rockstream_write_status(1);
-- The status value starts with `accepted:`. Remove that prefix and use only
-- the opaque token that follows in the quoted literal below.
WAIT FOR PUBLICATION '<token>' IN VIEW analytics.sales_by_region;

BEGIN READ ONLY;
SELECT * FROM analytics.sales_by_region;
COMMIT;
```

The pinned result is one row: `north | 1 | 1.25`. Apply a keyed change at the next sequence. This restart check resolves its accepted token and result after restarting:

```sql
SET rockstream.sequence = 2;
BEGIN;
UPDATE customers SET region = 'west' WHERE customer_id = 7;
COMMIT;
-- Stop the server with Ctrl-C before querying status or waiting for publication.
```

Restart the server with the same `--data-dir` before querying sequence 2's status or explicitly waiting for publication. Then reconcile and wait for the accepted token:

```sql
SELECT rockstream_write_status(2);
-- Remove the `accepted:` prefix and use only the opaque token that follows.
WAIT FOR PUBLICATION '<token>' IN VIEW analytics.sales_by_region;
BEGIN READ ONLY;
SELECT * FROM analytics.sales_by_region;
COMMIT;
```

The pinned result is now `west | 1 | 1.25`. The executable test uses `tokio-postgres` with typed primary-key parameters, replays the canonical four-epoch W1-G fixture through the same binary and compares every cut against its frozen rows and the independent batch oracle.

## Restart

The process test acknowledges sequence 2 with `COMMIT`, closes the client, sends SIGTERM before querying its status or explicitly waiting for publication, waits for the predecessor process to exit, then restarts with the same data directory. It reads the durable acceptance status, waits for the token and checks the exact pinned result. Ctrl-C and SIGTERM stop the server after client work is complete; shutdown does not promise to drain arbitrary in-flight clients.

This demonstrates process stop and restart while the complete local data directory remains available. It does not establish recovery after losing local files, a storage provider's durability, cold-loss recovery, Kubernetes lifecycle behavior, or the full P2.7 acceptance profile.

## OCI image

Build the same executable from a committed revision using only tracked source paths, so local data and credentials are not sent as the Docker context:

```sh
git archive --format=tar HEAD .dockerignore Cargo.toml Cargo.lock Dockerfile rust-toolchain.toml crates fixtures | docker build -t rockstream2:dev -
```

The image contains the same loopback-only local profile, runs as UID/GID 10001, and stores state under `/var/lib/rockstream`. No container port or client Service is declared. A direct Docker Desktop connection from macOS to the container's loopback listener failed in the local smoke, so use the native binary or the local Kubernetes port-forward below for SQL on this host. Do not publish or expose this cleartext-password local profile to an untrusted network.

## Local Kubernetes chart

The minimal chart at `deploy/helm/rockstream` runs one owner with a local persistent volume and a pre-created Kubernetes Secret mounted as a read-only password file. It creates no client Service; connect only through `kubectl port-forward` to the loopback listener. This is a local lifecycle smoke profile, not a qualified network, object-store or production deployment. Its 512 MiB memory limit reuses the frozen #483 cgroup cap; it does not close #483's physical attribution gaps. The probes check that the initialized loopback listener is reachable; they do not measure maintenance progress.

The chart keeps `backend: local` by default. Its opt-in `backend: azure` mode passes the existing CLI's Azure backend settings and references a pre-created Kubernetes Secret containing `AZURE_STORAGE_SAS_TOKEN`; set `azure.account`, `azure.container`, and `azure.sasTokenSecret.name`/`key`. `azure.endpoint` optionally sets `AZURE_STORAGE_ENDPOINT` for an emulator or a compatible custom endpoint; leave it empty for the account endpoint. Keep the token out of Helm values and rendered manifests. Use a narrowly scoped, expiring token for a fresh, empty container dedicated to this installation. The executable writes a fixed `metadata/root` key, so do not reuse a nonempty or shared container. This configuration only wires the existing CLI path; Azure provider and deployment behavior remain unqualified until the applicable #483 and #507 evidence passes.

For a disposable local k3d cluster:

```sh
k3d cluster create rockstream-g2 --servers 1 --agents 0 --wait
platform="$(docker info --format '{{.OSType}}/{{.Architecture}}')"
git archive --format=tar HEAD .dockerignore Cargo.toml Cargo.lock Dockerfile rust-toolchain.toml crates fixtures | docker build --platform "$platform" -t rockstream2:local -
k3d image import rockstream2:local -c rockstream-g2
kubectl create secret generic rockstream-local-password --from-file=password=/secure/path/rockstream-password
helm upgrade --install rockstream deploy/helm/rockstream --wait --timeout 3m
kubectl port-forward pod/rockstream-0 55432:55432
```

The password file must contain 12–1024 UTF-8 bytes without NUL and without a trailing newline. Reuse the SQL write/wait/read transcript above with `psql` at `127.0.0.1:55432`. To check persistence across a pod restart, stop the port-forward, run `kubectl rollout restart statefulset/rockstream`, wait with `kubectl rollout status statefulset/rockstream --timeout=3m`, then port-forward again and query the accepted token and exact result. The StatefulSet's PVC is retained when the Helm release is removed; delete it explicitly when discarding the disposable data. The single-node local-path storage and same-volume restart do not establish provider durability, recovery after losing all local files, cross-node failover, or P2.7 qualification.

## Retire and recover the local view

View retirement is denied by default. To authorize the configured local principal, restart with `--allow-view-drop`; then the executable can durably drop its W1-G view outside a transaction:

```sql
DROP VIEW analytics.sales_by_region;
SELECT * FROM rockstream_catalog();
SELECT * FROM rockstream_progress();
```

The catalog retains the view tombstone and progress reports `dropped = true`. After stopping and restarting with the same data directory, the executable serves the catalog and progress functions without an active result view; selecting the dropped view returns SQLSTATE `42P01`. This checks the selected local tombstone path only and does not claim recovery after local files are lost.
