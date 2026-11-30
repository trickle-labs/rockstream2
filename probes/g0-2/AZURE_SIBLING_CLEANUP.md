# Scheduled cleanup of the disposable control container

This optional third job runs in the existing Blob Automation account, after the
target cutoff and control observation but before the independent account
finalizer. It uses a separate infinite control-container lease, stored only in
the encrypted variable `rockstream-g02-control-lease-<run UUID>`. Its role must
be assigned directly at the exact control container: Actions are container
read and delete, and the sole DataAction is blob read for the bounded empty
listing. Do not change the target-container assignment.

The control container must be newly created, empty, and exclusively controlled.
Never give a writer or its target-container SAS access to the control. A
container lease fences container deletion, not blob writes; neither the lease
nor a container ETag prevents another principal writing after the empty listing.
The check and deletion are safe only while that exclusive-control condition holds.

Render the source using `azure_sibling_cleanup_runbook.py`, the registered target,
the frozen account finalizer, whole-minute start and expiry, and the control
lease supplied as `ROCKSTREAM_G02_SIBLING_LEASE_ID`. Publish the rendered source,
create a new one-time schedule and link, and retain their exact IDs and source
hash in a separate sibling plan. Render `azure_cleanup_lease_probe.py` with the
same registration and sibling lease. Publish it in the same Automation account,
run it once, and save the probe runbook name, job UUID and source hash in a
separate plan. It prints only whether both encrypted lease assets match their
registered hashes. Keep exclusive control of both assets after this check.

Before any trial write, use
`azure_sibling_cleanup_readback.py` with the existing owner plan and sibling plan
to independently verify the original two schedules, sibling source and link,
its exact direct role, both encrypted lease assets, and the completed probe job
and executed source. It also checks both exact lease IDs with Entra-authenticated
HEADs, checks both ARM leases are infinite, and lists the control before writes.
The owner needs read/list access to the control for these checks. The sibling plan has the same fields as the Blob job plus
`starts`; the probe plan has `runbook`, `job_id`, and `source_sha256`. Pass both
plans to the v2 `azure_cutoff_witness.py before` invocation using
`--sibling-plan` and `--lease-probe-plan`, and supply the sibling lease through
`ROCKSTREAM_G02_SIBLING_LEASE_ID`. The witness independently repeats the guard
before its first write and binds it in the receipt. The probe must remain fresh.

This reuses the Blob Automation identity, which therefore has access to both
containers. The sibling observation verifies that a particular cutoff job left
the control intact; it does not prove identity-level isolation. Actual provider
cleanup and final account absence must still be observed. Cost and request
estimates must include this extra job, its bounded listing, and its readback.
