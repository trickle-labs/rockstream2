# MS-147 · Gate-1 boundary probes

[Tracking issue #765](https://github.com/trickle-labs/rockstream2/issues/765) · [Specification](../../docs/planning/ms147.md) · [Gate-1 probe commit](https://github.com/trickle-labs/rockstream2/commit/31a96718150af538b7436fe342574ba59acd8cab)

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
| Test-only bulk `Prepared`/join/Count/Budget candidate | `32,029,954` under 40M for the simplified BigInt/ungrouped probe |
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

- A single 1,024-row `JoinCountEngine::apply_with_precharged_work` batch cannot satisfy the unchanged 40M work ceiling on this simplified BigInt/ungrouped COUNT plan. It is a lower-bound diagnostic for the native grouped `Text`/`Decimal` plans; repeated one-row execution was not measured.
- The test-only bulk candidate uses production `Prepared`, join emission, `Budget` and Count transition types, emits the correct `0 -> 32` signed COUNT delta, and consumes `32,029,954` on that simplified plan. It is not a released path and does not establish native `Text`/`Decimal`, two-kernel, recovery or first-subsequent-delta bounds.
- The proposed 112-KiB source-byte cap admits the target 32-byte ASCII fixture while refusing the measured escaped-row case before it can create an unbounded drain object.
- The single-batch B-only + 96-KiB-head probe fits the ASCII case at `170,703 B`; it does not establish the full 112-KiB cap or a combined uncompacted WAL drain. Those remain blocking Gate-2 measurements. Binary chunking measured `143,771 B` and remains an inert fallback.
- A version-debt ledger can conservatively admit two complete inline-cancel B lifecycle cycles (`6,478`) and must refuse the third projection (`9,172`) before it exceeds 8,192 unless a separately proven compaction transition is available. Inter-cycle ordinary/delivery/drop commits consume additional headroom.
- 10,000 live source rows are statically impossible under 8,192 versions and are retained only as a deterministic refusal test.

## Open Gate-2 work

This probe does not prove:

- exact `JoinCountEngine` bulk construction work/bytes and independent output parity for the real grouped `sales` and `filtered` plans;
- complete `recovery_tail` plus double-`selected()` work under 100M;
- open/compaction bytes for live C/O plus B state;
- prospective version-ledger integration with SlateDB manifests and `ONLINE_L0 = 4`;
- exact `DRAIN_WORK`/`OPEN_WORK` allocation at the 112-KiB boundary and for combined uncompacted WALs;
- production format, CDC wire, direct, lifecycle, delivery or cold-recovery behavior.

Those items remain blocking Gate-2 evidence. A fresh independent `gemini-4-neon:high` Gate-2 review is required before any durable `ms147-v1/` path is introduced.

The chunked fallback probe uses 13-byte `b'B'` keys rather than the existing 18-byte per-row key. Adopting it later would require a format-isolated recovery-key contract and review; the current probe is only a byte-bound comparison.
