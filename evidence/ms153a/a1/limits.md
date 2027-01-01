# MS-153A.1 v8 — Preregistered Fixtures, Limits & Expected Outcomes (`limits.md`)

Frozen **before** running any MS-153A.1 qualification history.

## Global Envelopes (MS-148 Caps, Unchanged)

- At most `8,192` offered transactions or `90 minutes` per history (whichever comes first).
- Deadlines: `12s` open, `20s` activation, `8s` heartbeat timeout (strictly `age > 8,000 ms`). No resetting elapsed time across retry.
- Memory & object caps: `384 MiB` simultaneous RSS, `48 MiB` fetched per verification, `128` selected heads, `96 KiB` head, `512 KiB` online WAL reserve, `1 MiB` inspected WAL, `4 MiB` captured inventory identity, `4,096` calls per applicable pool, `< 2,560` objects and `< 256 MiB` store exposure.
- Capture cap: `2,114` rows (`MS147_MAX_CAPTURE_ROWS`); `2,115` rejected.
- Logical work: `2,000,000,000` (`1,789,226,154` spendable after `210,773,846` unavailable); `F = 339,269,010`; `Stock = 425,588,092`; `Drain = 673,853,836`; `ReconcileSelected = 773,624,816`.
- Recorder caps (reused from A.0): `100,000` events, `64 MiB` trace bytes, `64` events / `256 KiB` reserved for cleanup.

## Preregistered Case Matrix

| Selector / Case | Expected First Outcome |
| --- | --- |
| `ms153a1_unit` | C5b pure classifier, C5c decoder, C3b injection, synthetic release (`8063→129`, `8064→refuse`), raw capture `2114/2115`, exact/one-short `128/129`, `2828/2829`, `8192/8193`, `128/129`, `1535/1536`. |
| `ms153a1_funding` | Exact and one-short checks for `F`, `Stock`, `Drain`, `ReconcileSelected` (`773,624,816`), heartbeat inclusive of capture, historical MS-148 arithmetic reconciliation. |
| `ms153a1_histories` | C1/C2a/C2b/C3a/C3c/C4a/C4b/C5a, R1–R14, L1–L5, deletion/overlap, correction+32. |
| `ms153a1_replay` | Untouched sealed archive + single-fault overlays rejecting at first offending predicate. |

## Stop Conditions

Stop affected expansion on any legal counterexample, unsupported refusal of a valid state, missing provenance, unaccounted work, lost obligation, unproved cut, overrun, or checker miss. No increased limits or weakened assertions.
