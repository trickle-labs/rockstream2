# G0.2 storage integration evidence

The revised, bounded G0.2 integration passed: the pinned SlateDB build was
exercised locally on Silo and against Azure Blob Storage, including a clean
write, process exit, reopen in a separate process and verification of the
written value. The [Azure SlateDB restart evidence](azure-slatedb-restart-2026-11-30.md)
records the commands, versions, test profile, Silo result and cleanup outcome.
This is not a crash test, a provider durability or conformance qualification,
or a production storage-layout decision. Retained versions and soft-deleted
data were not inspected, and cost was not measured.

## Earlier local and pricing observations

Earlier failed and inconclusive observations retain their original scope; the
revised integration result does not change them.

The [archive](local-probe-review.tar.gz) records local Silo and SlateDB probe
checks on 2026-11-28, including source hashes, command output and exit status.
Its SHA-256 is `2cef78d1470ca3d373ae3f1abdfff341f58ca77fb9cae679ce196a0a6a3503ce`.
The `recovery-final-wording` directory records the final run and selected source
hashes; the earlier directories preserve the readiness and control-sensitivity
investigations. The archive does not identify every input to the build.
The before checks are minimized reproductions of the old expressions, not runs
of an old checkout. The final smoke test and three focused Python tests passed.

These are local diagnostic results. They do not qualify a real object-storage
provider, establish cloud costs or latency, or select a production storage layout.

The [North Europe retail price capture](azure-northeurope-retail-inputs-2026-11-29.md)
records public rates for forecasting the GZRS campaign. It does not include
usage, invoice data, or a G0.2 verdict.

The [Norway East retail price capture](azure-norwayeast-retail-inputs-2026-11-30.md)
records public Hot ZRS rates and the source response for the planned disposable
trial forecast. Posted account usage is still pending.

## G2 Azure qualification (#139)

The separate [G2 Azure qualification record](azure-qualification-2026-12-05.md)
preserves the real provider, metadata, capacity, layout, crash and cleanup
experiments. It includes failed and inconclusive results and does not represent
the earlier bounded restart smoke as crash conformance or a final layout choice.
The [sanitized publisher-wide crash accounting receipts](azure-crash-accounting-receipts-2026-12-06.json)
retain all six per-phase snapshots and the post-run attempt-credit audit.
The Rust quota-admission floors are separate from the frozen observed-attempt
credit minima: each grant used the 512-attempt cap and met admission, but all
six observed phases remain below their credit minima with no crash credit.
The [retention history follow-up receipt](azure-retention-history-followup-2026-12-06.json)
preserves the failed pure-history attempt, both exact-prefix cleanup checks,
resource and cost observations, and the remaining unknowns.
The [2026-12-07 retention-stage diagnostic receipt](azure-retention-stage-diagnostic-2026-12-07.json)
preserves the original `481e1152` failure, the request-level `2237d623`
diagnostic, exact-prefix cleanup verification and the response-cap diagnosis.

The [2026-12-07 128 KiB response-cap confirmation receipt](azure-retention-cap-confirmation-2026-12-07.json)
preserves the writer-phase transport failure, additive batch reconciliation,
scoped cleanup verification, retained-version inventory and cost estimates. It
does not qualify a reader or storage layout.

The [separate 2026-12-07 128 KiB retention confirmation](azure-retention-response-cap-confirmation-2026-12-07.json)
records the passing writer, hybrid reader and pure-history reader phases,
including the complete 67,703-byte pure-history LIST body and a later
independent Entra exact-prefix recheck that found zero current blobs. It does
not change the earlier failed or inconclusive outcomes or qualify the overall
layout while crash credit is outstanding.

The preceding paragraph records the historical credit decision under the original criteria. The [2026-12-07 revised-method reassessment](azure-revised-methodology-assessment-2026-12-07.md)
adds an offline evaluation under the correctness/workload/upper-bound method.
It preserves every historical receipt and classification, selects pure
SlateDB history for the narrow initial storage profile, and distinguishes that
layout decision from full G2 public-path and P2.5 resource qualification.
