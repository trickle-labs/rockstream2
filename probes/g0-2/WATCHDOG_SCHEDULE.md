# Disposable watchdog registration and scheduling

`watchdog_schedule.py` is a scheduling entry point for the existing
lease-conditional container worker. `register` checks the disposable naming and
configuration contract, performs fresh read-only ARM capture, runs the preflight
on the captured snapshots, requires the account's `properties.creationTime`,
and writes an exclusive, fsynced, private registration. Its deadline must fall
at least 120 seconds before 24 hours from the observed account creation time.
The lease ID is supplied to registration through `ROCKSTREAM_G02_CONTAINER_LEASE_ID`;
it is kept in the private registration, never printed or placed in arguments.

```sh
python3 probes/g0-2/watchdog_schedule.py register ABSOLUTE_PRIVATE_DIR CONFIG.json DEADLINE_UTC
python3 probes/g0-2/watchdog_schedule.py run ABSOLUTE_PRIVATE_DIR RUN_UUID
python3 -m unittest discover -s probes/g0-2 -p test_watchdog_schedule.py
```

Run the `run` process independently of the writer, under the trusted watchdog
identity. It waits using a monotonic timer, reads the registered target rather
than requiring the original snapshots to remain fresh, obtains a Storage Entra
token at the deadline through `az account get-access-token`, and invokes the
existing worker. Its `AZURE_CONFIG_DIR` must name an absolute private directory
belonging to the watchdog identity. The token is captured in memory and is not
passed to or inherited by the writer. Register and run must use the same trusted
registration directory and OS identity; a separate writer identity must not
be able to read or modify that directory or the watchdog's Azure CLI profile.
The trusted launcher must protect all ancestor directories and prevent any
same-identity process from modifying or replacing registration files.

This script does **not** install or guarantee an OS or cloud schedule. A trusted
external scheduler must start and restart the watchdog independently, supply its
private Azure profile, keep the lease valid, and detect failures. The local test
kills an independent writer and observes the scheduled process invoke the
actual worker with a fake transport after the source snapshots have aged; the
worker's 30-second wait is mocked in this test. It does not establish host-loss,
scheduler, credential isolation across users, Azure behavior, or 24-hour cleanup
in a provider outage. Preflight's ARM snapshots do not establish nonproduction
subscription status, absence of inherited locks/policy, cost visibility, or
that the lease is actually held. The account creation timestamp is not evidence
of the earlier resource-group or watchdog-resource creation time. All such ADR
0015 checks and an independent cleanup drill remain mandatory before any cloud
write or campaign qualification.
