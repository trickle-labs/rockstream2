# MS-153A.1 v8 — Inherited Job Classifier (`inherited.md`)

Implementation: `crates/rock-cli/src/native/db/inherited.rs` (`classify_inherited`, `CompactedIds`, `InheritedDisposition`, `InheritedRefusal`), called from `db.rs::prepare` on nonfresh `NativeFormat::Ms147` (both stock and exclusive drain) before builder, fence, owner write, fallback GC, deletion, or drain.

## Dispositions

| Condition | Disposition / Predicate |
| --- | --- |
| No active compaction job | `Idle` (continue normal cold verification) |
| All `J` present, exact oldest L0 suffix, matching run 0, all input & output SSTs in `CompactedIds` | `SourcesPresent` |
| All `J` absent, `Compacted`, `last_compacted_l0_sst_view_id == J[0]`, run 0 matches `job.output_ssts()` exactly (view ID, no projection, handle equality), all SSTs in `CompactedIds` | `OutputAlreadySelected { job_id }` |
| Uninitialized / external DBs / bad epoch / bad runs / projected view / duplicate view or SST ID / multiple active jobs / bad spec / contradictory worker-status / malformed or gapped subcompaction context / mixed presence / wrong suffix / run mismatch / missing SST / non-Compacted all-absent / bad marker / output mismatch | Refused pre-mutation with typed `InheritedRefusal` predicate |

## Subcompaction Context Projection & Trust Boundary

- Uses a bounded `serde::Serialize` writer (`MAX_CONTEXT_JSON_BYTES = 64 KiB`) on `job.ctx()` to validate contiguous range coverage without gaps or overlap. No debug-string parsing, unbounded JSON, or private SlateDB APIs.
- Fixed-width 26-byte canonical ULID representation (`UlidKey = [u8; 26]`), zero new dependencies.
- `CompactedIds` is populated during the single existing `inventory_with_snapshot` `LIST` traversal (no extra scan).
- Trust boundary: exclusive custody and canonical scheduler history justify predecessor provenance; current handles cannot prove contents of missing inputs.
