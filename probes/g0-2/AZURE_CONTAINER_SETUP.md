# Owner-approved container setup window

The owner approved a short exception to ADR 0015 only for run
`bd5012ff-0690-41e8-87f9-1f531e50437b`, for the interval after the two empty
trial containers are created and before their independent cleanup
jobs have been armed. If the host stops in that interval, unknown account
immutability may prevent the existing group finalizer from deleting the
account within 24 hours. Preserve partial receipts and arrange cleanup.

This preparatory slice creates only the exact target and control containers
and their infinite leases. It does not install the cleanup jobs, verify their
execution, authorize a writer, or write any blob data. Do not use it until the
pending role-assignment probe has been inspected and a bounded session is ready
to arm and verify both cleanup jobs immediately afterward. Do not launch a
witness or a worker before all existing guard checks pass.

From the reviewed checkout, run on the signed-in owner's host:

```sh
python3 probes/g0-2/azure_trial_containers.py PRIVATE_RECEIPT_DIRECTORY SUBSCRIPTION_ID
```

The private `container-setup-attempt.json` contains lease IDs. Keep it private,
do not print it or upload it, and preserve it across interruption. Each attempted
run is one-use. A stopped or ambiguous run requires read-only inspection and
recovery, not a repeat of the create commands. This slice has only fake-transport
tests; it is not a live-provider cleanup proof.
