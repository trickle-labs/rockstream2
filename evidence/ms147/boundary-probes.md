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
| Checked aggregate byte reservation | `29.375 MiB` < `32 MiB` (`2 * 8 MiB kernels + 2 MiB native rows + 3.375 MiB other STATE_ROWS + 2 MiB pin + 2 MiB heads + 4 MiB scratch`) |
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
| 1,024 per-row B values + worst-case 96-KiB head, ASCII | `169,985` B L0, `167,436` B WAL |
| Same per-row snapshot with control-character JSON escaping | `333,170` B L0 / `327,234` B WAL, above 256-KiB `DRAIN_WORK` |
| Inert 1,024-byte binary B chunks + 96-KiB head | `143,061` B L0 / `141,977` B WAL for both data cases |
| B start plus four separately flushed 32-change tail batches, 32-KiB tail heads | maximum L0 `169,985` B, maximum WAL `167,436` B |
| Same pending lifecycle with 96-KiB tail heads | maximum L0 `169,985` B, maximum WAL `167,436` B |
| Real four-L0 reopen/compaction with live C/O/P/S plus B state | `247,815` B new compaction/manifest PUT bytes |
| Worst one-pass `selected()` including owner records, 8,192 versions and 128 surviving heads | `517,012,467` |
| Exact restore/activation/turn plus 100M cleanup reserve | `151,683,536` |
| Worst double `selected()` plus fixed recovery and two-kernel cold hydration | `1,581,210,866` |
| Seed batch records | `1,091` |
| B control records | `1,025` |
| Inline cancellation accounting / distinct WAL rows | `1,185` / `1,153` |
| Recovery live-key capture excluding / including owner | `2,114` / `2,115` |
| Conservative version debt: non-owner seed / control cycle / inline cycle | `1,090` / `2,566` / `2,694` |
| Conservative inline-cycle debt after two / three cycles | `6,478` / `9,172` |

## Decisions for Gate 2

- A single 1,024-row `JoinCountEngine::apply_with_precharged_work` batch cannot satisfy the unchanged 40M work ceiling on the simplified BigInt/ungrouped COUNT plan. Repeated one-row execution was then measured on the real grouped native plan as cold hydration; it costs `197,751,198` for one kernel.
- With legal 32-byte regions, 32 output groups and one negative order, the real grouped `sales` / `filtered` seed paths consume `1,182,719,088` / `1,167,719,589` and pass exact independent `(region, count, revenue)` expectations. A legal 32-order in-place update (64 weighted rows) consumes `506,014,608` / `502,709,457`; a legal 32-customer region move with 64 group transitions consumes up to `972,091,472` per kernel (`1,944,182,944` aggregate all-positive). A mixed 32-change transaction consumes `516,460,352`; a 32:1 join skew consumes `569,857,852`. These measurements rule out the existing `40M` profile and support a separate 1.5B per-kernel / 4B fresh aggregate operation while retaining 100M/40M for existing formats. Recovery is bounded by its own 2B operation assertion rather than adding two fresh 1.5B maxima.
- The candidate 64-KiB source-byte cap admits the target 32-byte ASCII fixture while refusing the measured escaped-row case before it can create an unbounded drain object.
- Every simulated production commit is flushed before the next commit. The B-start L0/WAL is `169,985` / `167,436 B`, while separately flushed 32-KiB and 96-KiB tail commits peak at the same B-start size (individual tail L0/WAL objects are below it). `ONLINE_WAL = 512 KiB` is therefore charged per committed object/operation; no coalesced 580-KiB one-WAL artifact is admitted.
- The real four-L0 reopen/compaction probe containing live C/O/P/S plus B state writes `247,815 B` of new compaction/manifest bytes, below `OPEN_WORK = 768 KiB`.
- A worst 8,192-version `selected()` pass including owner records, 48-MiB fetch work and the retained 128-head space charges `517,012,467`. Exact restore/activation/turn terms plus an explicit 100M cleanup reserve add `151,683,536`; two selection passes plus both one-row cold hydrations therefore charge `1,581,210,866`, below the distinct 2B recovery operation budget. The conservative release assertion will perform these checked charges before recovery work is admitted.
- The single-batch B-only + 96-KiB-head probe and independently flushed production-style B/tail sequence both fit the ASCII case at `169,985 B` L0 and `167,436 B` WAL. Binary chunking measured `143,061 B` L0 and remains an inert fallback, not the selected representation.
- A version-debt ledger can conservatively admit two complete inline-cancel B lifecycle cycles (`6,478`) and must refuse the third projection (`9,172`) before it exceeds 8,192 unless a separately proven compaction transition is available. Inter-cycle ordinary/delivery/drop commits consume additional headroom.
- 10,000 live source rows are statically impossible under 8,192 versions and will be retained as a Gate-2 deterministic refusal test.

## Production implementation remains

These probes establish the Gate-2 discriminator, not production behavior. The implementation phase must:

- connect the measured seed, cold, legal-update and recovery charges to executable production admission guards through full native `Engine` conversion;
- enforce the reviewed `ms147-v1/` profile and preserve the unchanged legacy `40M/100M` interpretation;
- persist/admit the version ledger across SlateDB manifests with the fixed `ONLINE_L0 = 4` envelope;
- enforce the 64-KiB source and combined `DRAIN_WORK`/`OPEN_WORK` reservations through the production flush/reopen path;
- verify failure/cleanup reservations, PostgreSQL oracle comparisons and complete local-state loss.

The deterministic probes do not alter production format, CDC wire, direct, lifecycle, delivery or cold-recovery behavior. A fresh independent `gemini-4-neon:high` review remains required before any durable `ms147-v1/` path is introduced.

The chunked fallback probe uses 13-byte `b'B'` keys rather than the existing 18-byte per-row key. Adopting it later would require a format-isolated recovery-key contract and review; the current probe is only a byte-bound comparison.
