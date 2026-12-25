# MS-147 · Gate-1 boundary probes

[Tracking issue #765](https://github.com/trickle-labs/rockstream2/issues/765) · [Specification](../../docs/planning/ms147.md) · [Gate-1 probe commit](https://github.com/trickle-labs/rockstream2/commit/211bcbf4055f050d6b9a22669515ae25ca280b04)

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
| Real native cold hydration, one kernel, 32-byte regions | `197,751,198` |
| Real native legal 32-order update, `sales` / `filtered` | `506,014,608` / `502,709,457` (`1,008,724,065` total) |
| Real native legal 32-customer region move, `sales` / `filtered` | `972,091,472` / `913,722,480` (`1,885,813,952` total) |
| 992 ASCII customers + 32 orders canonical source bytes | `55,304` B, below provisional 112-KiB cap |
| Same rows with 32 control-character region bytes | `214,024` B, above provisional 112-KiB cap |
| 1,024 per-row B values + worst-case 96-KiB head, ASCII | `170,703` B drain PUT/manifest |
| Same per-row snapshot with control-character JSON escaping | `333,888` B, above 256-KiB `DRAIN_WORK` |
| Inert 1,024-byte binary B chunks + 96-KiB head | `143,771` B for both ASCII and control-character data |
| Seed batch records | `1,091` |
| B control records | `1,025` |
| Inline cancellation accounting / distinct WAL rows | `1,185` / `1,153` |
| Recovery live-key capture excluding / including owner | `2,114` / `2,115` |
| Conservative version debt: non-owner seed / control cycle / inline cycle | `1,090` / `2,566` / `2,694` |
| Conservative inline-cycle debt after two / three cycles | `6,478` / `9,172` |

## Decisions for Gate 2

- A single 1,024-row `JoinCountEngine::apply_with_precharged_work` batch cannot satisfy the unchanged 40M work ceiling on the simplified BigInt/ungrouped COUNT plan. Repeated one-row execution was then measured on the real grouped native plan as cold hydration; it costs `197,751,198` for one kernel.
- With legal 32-byte regions, 32 output groups and one negative order, the real grouped `sales` / `filtered` seed paths consume `1,182,719,088` / `1,167,719,589` and pass exact independent `(region, count, revenue)` expectations. A legal 32-order in-place update (64 weighted rows) consumes `506,014,608` / `502,709,457`; a legal 32-customer region move with 64 group transitions consumes `972,091,472` / `913,722,480`. These measurements rule out the existing `40M` profile and support evaluating a profile-specific ceiling while retaining `100M/40M` for every existing default format. A literal `1.5B` per-kernel / `3B` aggregate pair has zero non-kernel headroom because `2 * 1.5B = 3B`; final values must satisfy `2 * kernel_work + non_kernel_work <= aggregate_work`.
- The proposed 112-KiB source-byte cap admits the target 32-byte ASCII fixture while refusing the measured escaped-row case before it can create an unbounded drain object.
- The single-batch B-only + 96-KiB-head probe fits the ASCII case at `170,703 B`; it does not establish the full 112-KiB cap or a combined uncompacted WAL drain. Those remain blocking Gate-2 measurements. Binary chunking measured `143,771 B` and remains an inert fallback.
- A version-debt ledger can conservatively admit two complete inline-cancel B lifecycle cycles (`6,478`) and must refuse the third projection (`9,172`) before it exceeds 8,192 unless a separately proven compaction transition is available. Inter-cycle ordinary/delivery/drop commits consume additional headroom.
- 10,000 live source rows are statically impossible under 8,192 versions and will be retained as a Gate-2 deterministic refusal test.

## Open Gate-2 work

This probe does not prove:

- exact kernel `init_work`/state bytes and complete 1.5B/3B recovery margin through full native `Engine` conversion; the direct `JoinCountEngine` probe currently owns the measured seed, cold and legal-update evidence;
- either an engine work reduction that preserves the existing `40M/100M` contract, or a reviewed reconciliation of `docs/planning/ms147.md` and ADR 0024 before Gate-2 adopts any larger profile work ceiling;
- complete `recovery_tail` plus double-`selected()` work under the proposed aggregate profile ceiling;
- open/compaction bytes for live C/O plus B state;
- prospective version-ledger integration with SlateDB manifests and `ONLINE_L0 = 4`;
- exact `DRAIN_WORK`/`OPEN_WORK` allocation at the 112-KiB boundary and for combined uncompacted WALs;
- production format, CDC wire, direct, lifecycle, delivery or cold-recovery behavior.

Those items remain blocking Gate-2 evidence. A fresh independent `gemini-4-neon:high` Gate-2 review is required before any durable `ms147-v1/` path is introduced.

The chunked fallback probe uses 13-byte `b'B'` keys rather than the existing 18-byte per-row key. Adopting it later would require a format-isolated recovery-key contract and review; the current probe is only a byte-bound comparison.
