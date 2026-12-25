# MS-147 · Gate-1 boundary probes

[Tracking issue #765](https://github.com/trickle-labs/rockstream2/issues/765) · [Specification](../../docs/planning/ms147.md) · [Gate-1 probe commit](https://github.com/trickle-labs/rockstream2/commit/211bcbf4055f050d6b9a22669515ae25ca280b04)

[Gate-2 exact-resource probe commit](https://github.com/trickle-labs/rockstream2/commit/3f7f5ede5cecbafe4a4cb94033f75a048b065121)

**Scope:** inert/test-only deterministic measurements authorized by MS-147 Gate 1. These tests do not add a selectable `ms147-v1/` prefix, durable format, admission path, recovery path, or live service configuration. They do not approve Gate 2.

## Reproduction

```sh
cargo test -p rock-engine --locked --offline \
  ms147_gate1_seed_work_probe -- --nocapture

cargo test -p rock-cli --locked --offline \
  ms147_gate1 -- --nocapture
```

## Results

| Probe | Observed result |
| --- | ---: |
| Current 1,024-row `JoinCountEngine` seed under 40M | Refused with `WorkLimit` |
| Current seed work measured with 1B diagnostic ceiling | `778,425,826` |
| Real native grouped `sales` / `filtered` seed work, 32-byte regions and 32 groups | `1,182,719,088` / `1,167,719,589` (`2,350,438,677` total, 32 outputs / 31 filtered outputs) |
| Measured kernel state rows / bytes, `sales` / `filtered` | `1,056` / `2,755,072 B`; `1,054` / `2,749,328 B` |
| Checked aggregate row / byte reservation | `7,392` rows; `29.625 MiB` < `32 MiB` (`2,368` kernel rows, `4,096` native source/snapshot rows, `928` production-derived fixed rows, pin/heads/scratch) |
| Join `ENTRY_BYTES` | `2,416` B |
| Real native all-positive seed work, `sales` / `filtered` | `1,182,719,088` / `1,182,719,088` (`2,365,438,176` total) |
| Real native cold hydration, one kernel, 32-byte regions | `197,751,198` |
| Real native legal 32-order update, `sales` / `filtered` | `506,014,608` / `502,709,457` (`1,008,724,065` total) |
| Real native legal 32-customer region move, `sales` / `filtered` | `972,091,472` / `913,722,480` (`1,885,813,952` total) |
| Real native legal 32-to-1 join skew, `sales` / `filtered` | `284,928,926` / `284,928,926` (`569,857,852` total) |
| Real native all-positive 32-customer region move | `972,091,472` / `972,091,472` (`1,944,182,944` total) |
| Real native mixed 16-customer + 16-order update | `258,230,176` / `258,230,176` (`516,460,352` total) |
| 992 ASCII customers + 32 orders canonical source bytes | `55,304` B, below candidate 64-KiB cap |
| Same rows with 32 control-character region bytes | `214,024` B, above candidate 64-KiB cap |
| Canonical rows at the exact source boundary / one over | `65,536 B` admitted; `65,537 B` refused before any object exists |
| 1,024 per-row B values + worst-case 96-KiB head, ASCII | `169,985` B L0, `167,436` B WAL |
| Same per-row snapshot with control-character JSON escaping | `333,170` B L0 / `327,234` B WAL, above 256-KiB `DRAIN_WORK` |
| Inert 1,024-byte binary B chunks + 96-KiB head | `143,061` B L0 / `141,977` B WAL for both data cases |
| B start plus four separately flushed 32-change tail batches, 32-KiB tail heads | maximum L0 `169,985` B, maximum WAL `167,436` B |
| Same pending lifecycle with 96-KiB tail heads | maximum L0 `169,985` B, maximum WAL `167,436` B |
| Real four-L0 reopen/compaction with live C/O/P/S plus B state | `247,918` B new compaction/manifest PUT bytes |
| Exact-boundary seed, B snapshot, four tails and inline cancellation | maximum L0 `180,443` B; maximum WAL `177,732` B |
| Worst one-pass `selected()` including owner records, 8,192 versions and 128 surviving heads | `517,012,467` |
| Indexed 1,024-row lifecycle `TURN = 32` reconstruction/verification | `286,531,584` |
| Exact restore, activation and terminal turn | `51,683,536` |
| 1,024-tombstone/head/owner cleanup formula | `21,483,704` |
| Worst double `selected()` + lifecycle + cleanup + fixed recovery + two-kernel cold hydration | `1,789,226,154` |
| Unconsumed protected retry reserve below the 2B operation cap | `210,773,846` |
| Seed batch records | `1,091` |
| B control records | `1,025` |
| Inline cancellation accounting / distinct WAL rows | `1,185` / `1,153` |
| Recovery live-key capture excluding / including owner | `2,114` / `2,115` |
| Conservative version debt: non-owner seed / control cycle / inline cycle | `1,090` / `2,566` / `2,694` |
| Conservative inline-cycle debt after two / three cycles | `6,478` / `9,172` |

## Decisions for Gate 2

- A single 1,024-row `JoinCountEngine::apply_with_precharged_work` batch cannot satisfy the unchanged 40M work ceiling on the simplified BigInt/ungrouped COUNT plan. Repeated one-row execution was then measured on the real grouped native plan as cold hydration; it costs `197,751,198` for one kernel.
- With legal 32-byte regions, 32 output groups and one negative order, the real grouped `sales` / `filtered` seed paths consume `1,182,719,088` / `1,167,719,589` and pass exact independent `(region, count, revenue)` expectations. A legal 32-order in-place update (64 weighted rows) consumes `506,014,608` / `502,709,457`; a legal 32-customer region move with 64 group transitions consumes up to `972,091,472` per kernel (`1,944,182,944` aggregate all-positive). A mixed 32-change transaction consumes `516,460,352`; a 32:1 join skew consumes `569,857,852`. These measurements rule out the existing `40M` profile and support a separate 1.5B per-kernel / 4B fresh aggregate operation while retaining 100M/40M for existing formats. Recovery is bounded by its own 2B operation assertion rather than adding two fresh 1.5B maxima.
- The candidate 64-KiB source-byte cap admits canonical valid rows totaling exactly `65,536 B` and refuses `65,537 B` before a SlateDB write or manifest can exist. The accepted case is then replayed through B start, four 32-change tails and inline cancellation using production WAL-flush plus profile checkpoint ordering.
- The test profile uses one mandatory MemTable checkpoint after seed and one after B start; intervening tails use the existing production sequence-gap `online::checkpoint`. This avoids both seed+B and B+tail coalescing without forcing an otherwise unrelated flush after every tail. B/L0 remains below `256 KiB` and every WAL remains below `512 KiB`.
- The real four-L0 reopen/compaction probe containing live C/O/P/S plus B state writes `247,918 B` of new compaction/manifest bytes, below `OPEN_WORK = 768 KiB`.
- A worst 8,192-version `selected()` pass including owner records, 48-MiB fetch work and the retained 128-head space charges `517,012,467`. One production `Counters` budget then adds exact restore/activation/turn, `286,531,584` of Indexed lifecycle reconstruction, the `21,483,704` production tombstone/head/owner cleanup formula and two cold hydrations: `1,789,226,154` total, leaving `210,773,846` retry work below 2B. Exact consumption succeeds; 2B+1 refuses.
- The single-batch B-only + 96-KiB-head probe and profile-checkpoint B/tail sequence both fit the ASCII case at `169,985 B` L0 and `167,436 B` WAL. Binary chunking measured `143,061 B` L0 and remains an inert fallback, not the selected representation.
- A version-debt ledger can conservatively admit two complete inline-cancel B lifecycle cycles (`6,478`) and must refuse the third projection (`9,172`) before it exceeds 8,192 unless a separately proven compaction transition is available. Inter-cycle ordinary/delivery/drop commits consume additional headroom.
- The test-only ledger is initialized from production `selected()`/WAL verification and checks ordinary `+129`, control `+1`, pending-recovery and terminal cancellation reserves, including exact 8,192 and one-over initialization controls. Durable persistence remains Phase B.
- The test profile unconditionally selects Indexed for both initial and replacement plan targets. A 1,024-row pending build is driven through the production `State::select`/`run_step`/activation loop with `TURN = 32`; post-activation `Intent::active()`, `check_live()` and the exact source/result state all remain Indexed. The guard refuses 1,025 source rows. Separately, NOT IN accepts 32 outputs and refuses exactly 33; output cardinality is not folded into source admission.
- 10,000 live source rows are statically impossible under 8,192 versions and will be retained as a Gate-2 deterministic refusal test.

## Production implementation remains

These probes establish the Gate-2 discriminator, not production behavior. The implementation phase must:

- connect the measured and test-profile wired seed, cold, legal-update and recovery charges to selectable durable admission guards;
- enforce the reviewed `ms147-v1/` profile and preserve the unchanged legacy `40M/100M` interpretation;
- persist/admit the version ledger across SlateDB manifests with the fixed `ONLINE_L0 = 4` envelope;
- activate the reviewed source cap and profile checkpoint policy through the production format selector and reopen path;
- verify failure/cleanup reservations, PostgreSQL oracle comparisons and complete local-state loss.

The deterministic probes do not alter production format, CDC wire, direct, lifecycle, delivery or cold-recovery behavior. A fresh independent `gemini-4-neon:high` review remains required before any durable `ms147-v1/` path is introduced.

The chunked fallback probe uses 13-byte `b'B'` keys rather than the existing 18-byte per-row key. Adopting it later would require a format-isolated recovery-key contract and review; the current probe is only a byte-bound comparison.
