# MS-110 resumption handoff

Date: 2026-12-23

## Current state

The candidate is the isolated worktree `/private/tmp/ms110-postboot.ss5z2VC1/replacement`, based on commit `19bef84c1c4339c210e6df8a95d678cdbad13669` (tree `95479d9eaf48ce388b88ee5564c6266e63148000`). Before the handoff commit it contained 48 modified tracked files. The user’s original checkout remains untouched. No live experiment, PR merge, issue update, or roadmap update happened in this turn.

The latest known state from retained context is PR #721 open on `codex/ms110-replacement`; the live `gh pr view` check failed because the GitHub API connection was unavailable. The handoff will be pushed on a separate branch so the existing PR branch is not updated.

## User’s boundary decision

- At most 68 files may be in flight.
- Writable reopen is verified through 66 files.
- A safe recovery path after a second interruption at 67–68 files is required before replacement can be enabled.
- Precharge IDs for each admitted recovery. Preserve durable state on a checked refusal at eventual Low ID exhaustion; do not add counter rollover.
- Physical object and byte ceilings are unchanged. SlateDB and ADR 0024 remain selected.

## Independent source-review blockers

1. A flushed Normal owner at tail 1821 or 1637 with 0–1 files falls through to the Low tail parser and returns `invalid Low identifier stage`. The proposed normalization is Normal/1821 or Normal/1637 to Normal/1080 for small-file reopen, which needs a 13L demand and a 12L Low/896 successor floor. Normalize the interrupted drain path for both markers.
2. Low/136 can consume a durable ownerless fence without changing the owner. The next admission currently asks for the full 9L current suffix plus the 35L successor again. Count ownerless WAL fences separately from manifest-only epoch gaps and debit each prior fence from the current suffix. Keep a finite `k + g <= 2` bound.
3. High/1637’s raw demand is not enough for High/1451→Low/1264. Use the componentwise floor `H′(d) = max(H(d), 14L + (d−3)D)` across the High path, and preserve the successor floor through interruptions. The vector order is `(manifest, compactions, writer epoch, compactor epoch, sequence, WAL before guard, sorted run)`:

   - `L=(184,165,3,1,772,3,167)` per Low stock round.
   - `D=(62,54,1,1,1,1,56)` per drain attempt.
   - `F=(62,54,1,1,0,1,56)` per ownerless durable fence.
   - `M=(1,0,1,0,0,0,0)` per manifest-only gap.
   - Low/136 uses `9L − kF − gM` current demand with a protected `35L` successor, for `k+g<=2`. Add the 128-ID lookup guard once and pending checkpoint-prune IDs separately. The combined current+successor WAL headroom before failures is 132 IDs plus the guard.
   - `H(d)=(1782+62d,1593+54d,25+d,11+d,190448+d,269+d,1615+56d)`. Use `d=9−g` at High/1637 and `d=6−g` at High/1451, for `g=0..2`. This yields `H′(9)=(2948,2634,48,20,190457,278,2674)` and `H′(6)=(2762,2472,45,17,190454,275,2506)`.
   - Flushed Normal/1821 or /1637 with at most 62 files normalizes to Normal/1080, attaches `13L=(2392,2145,39,13,10036,39,2171)`, and protects a `12L=(2208,1980,36,12,9264,36,2004)` Low/896 successor. For unflushed Normal states, the reviewed suggestion is `H′(9)+2L` at 63–64 files and `H′(9)+L` at 65–66, with floors `H′(9)+L` and `H′(9)` respectively.

   The reviewer noted a scope extension: if the admitted path must also include Low/896→709→392 cold recovery, propagate a `34L+3D` floor from Low/896 through Low/1080, Low/1264 and High. Resolve this explicitly against the user’s no-stranding boundary before implementation.
4. Existing model tests do not compose every exact-limit path with actual attached ID ledgers and durable restart normalization. Add exact and one-short cases for every typed counter, and exercise 0–2 interruptions with fence-only and manifest-only histories. The final evidence must prove physical 67–68 recovery and a later writable update.

## Last verified checks

These checks passed on the dirty candidate before this handoff; they do not cover the review blockers or the physical 67–68 path:

- `cargo test -p rock-cli --locked --offline` (173 passed, 2 ignored in the retained run).
- Focused replacement work-budget, cumulative hydration, and 256-row restore tests passed.
- `python3 scripts/native_replacement_tests.py -v` (11 passed).
- `cargo fmt --all -- --check` and `git diff --check` passed.

A later full-CLI tool invocation did not dispatch. No claim is made that the current exact handoff commit has passed required CI.

## Live diagnostic status

The previous 67-file attempts stopped on WAL-unavailable at the first interrupted owner reopen; no second-interruption result exists. The successful storage diagnostic remains limited to its tested conditions: 17 objects / 7,675 bytes fell to 8 objects / 3,479 bytes after checkpoint expiry and watermark advancement. It does not prove sustained reclamation or enforceable reserves.

A data-free topology probe was prepared but independently blocked before execution. Its current runner/plan/pins are only in `/private/tmp/ms110-experiment-evidence/` and are not part of this repository handoff. Review found the wrong Silo config-ID pin in the runner, a three-second helper wait that conflicts with the host’s 15-second readiness delay, and non-absolute read deadlines. No container or process was launched for that probe.

## Resume order

1. Re-derive the reviewed ID vectors and implement the Normal, Low and High retry transitions without changing physical ceilings.
2. Add composed typed-counter exact/one-short tests and actual durable restart tests; have an independent reviewer inspect the resulting code.
3. Re-establish the reviewed topology probe pins/deadlines and obtain independent approval before running it.
4. Run the 67–68 physical boundary and repeated reclamation experiments, then the PostgreSQL 18.7/Silo replacement acceptance matrix.
5. Remediate findings, obtain exact-commit review and checks, and only then update the existing PR/issue and consider merge.

Replacement remains disabled. No production qualification or MS-110 acceptance is claimed.
