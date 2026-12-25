# MS-147 · Gate-1 boundary probes

[Tracking issue #765](https://github.com/trickle-labs/rockstream2/issues/765) · [Specification](../../docs/planning/ms147.md) · [Gate-1 probe commit](https://github.com/trickle-labs/rockstream2/commit/13d24364193cffd8d4e65edd4575a4e9e2595789)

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
| Inert sorted/bulk candidate work bound | `15,860,768` under the 40M per-kernel cap |
| 992 ASCII customers + 32 orders canonical source bytes | `55,304` B, below provisional 112-KiB cap |
| Same rows with 32 control-character region bytes | `214,024` B, above provisional 112-KiB cap |
| 1,024 per-row B values + worst-case 96-KiB head, ASCII | `170,703` B drain PUT/manifest |
| Same per-row snapshot with control-character JSON escaping | `333,888` B, above 256-KiB `DRAIN_WORK` |
| Inert 1,024-byte binary B chunks + 96-KiB head | `143,771` B for both ASCII and control-character data |
| Seed batch records | `1,091` |
| B control records | `1,025` |
| Inline cancellation accounting / distinct WAL rows | `1,185` / `1,153` |
| Recovery live-key capture excluding / including owner | `2,114` / `2,115` |
| Conservative version debt: seed / B cycle | `1,091` / `2,564` |
| Conservative version debt after two / three B cycles | `6,219` / `8,783` |

## Decisions for Gate 2

- Repeated one-row `JoinCountEngine::advance` cannot satisfy the unchanged 40M work ceiling. Gate 2 must implement and verify a production bulk-load boundary with independently checked output and a correct first subsequent delta.
- The proposed 112-KiB source-byte cap admits the target 32-byte ASCII fixture while refusing the measured escaped-row case before it can create an unbounded drain object.
- The accepted MS-146 per-row B representation fits the target ASCII drain (`170,703 B`) under 256 KiB when the 112-KiB source-byte cap holds. Binary chunking measured `143,771 B` and remains a reviewed fallback; no format churn is earned unless Gate-2 byte/work evidence requires it.
- A version-debt ledger can conservatively admit two complete B lifecycle cycles (`6,219`) and must refuse the third projection (`8,783`) before it exceeds 8,192 unless a separately proven compaction transition is available.
- 10,000 live source rows are statically impossible under 8,192 versions and are retained only as a deterministic refusal test.

## Open Gate-2 work

This probe does not prove:

- exact `JoinCountEngine` bulk construction bytes and independent output parity;
- complete `recovery_tail` plus double-`selected()` work under 100M;
- open/compaction bytes for live C/O plus B state;
- prospective version-ledger integration with SlateDB manifests and `ONLINE_L0 = 4`;
- exact `DRAIN_WORK`/`OPEN_WORK` object allocation in every legal schedule;
- production format, CDC wire, direct, lifecycle, delivery or cold-recovery behavior.

Those items remain blocking Gate-2 evidence. A fresh independent `gemini-4-neon:high` Gate-2 review is required before any durable `ms147-v1/` path is introduced.
