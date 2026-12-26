# Fixed-size lifetime investigation · 26 December 2026

[Charter proposal](../../docs/planning/ms148.md) · [MS-147 reference](../ms147/README.md) · [Resource derivation](../../docs/planning/ms147.md)

Base `f6b532ccea6ae7768b8f675a1b62537b4c234dfd`, verified against origin/main. No production changes. The post-MS-147 assessment (Rockstream-roadmap.md SHA-256 `74e5c2922cd04f140be60d46fff91ae838230b780f814af733ce40429fdb57c9`, §§3–5, independent Neon review and revisions) raised hypotheses. The assessment is a private maintainer decision packet, identified by digest. The maintainer declined the partner gate for lack of a partner. This baseline tests the highest ranked engineering fallback.

## Reproduction and scope

On the base tree, `cargo test --locked --offline -p rock-cli ms147` passed 18 tests. The same package with `--features test-publication-gate native::online::tests::ms147` passed 15. Python unittest discovery with `python3 -B -m unittest discover -s scripts -p 'native_ms147*_tests.py'` passed six and `-s evidence/ms147 -p '*test*.py'` passed three. With the temporary probe present, `cargo test --locked --offline -p rock-cli native::cdc::` passed 11. Python discovery for native_lifecycle*_tests.py passed 36 tests and scripts/native_replacement_tests.py passed 11. These are overlapping filters.

Verified the retained 4,207-line trace SHA-256 `f9e9bb34e8df2c3a428cfa791383cbf13aabf8fd3a3a4347ea984c44a6507520`. Running `python3 -B evidence/ms147/report.py "$TRACE" --json-out "$OUT"` and `cmp "$OUT" evidence/ms147/report.json` reproduced the report exactly. The private input requires maintainer custody access under [#765](https://github.com/trickle-labs/rockstream2/issues/765). This replays the original PostgreSQL 18.7 and pinned Silo evidence at `55c3db36`, without a new live campaign.

The seven original arms (3 small, 1 intermediate, 3 target) grew by one row, made 12 cuts each and forced three settlements. At target the median maximum settled count was 12, activation about 695M work and peak worker RSS about 40.6 MiB. The 1.393 s cold component excludes drain and age wait. Work-phase physical PUT bytes were 2.026 times control despite flat logical data writes. None establishes a steady state or attributes the extra bytes to a particular compaction. Stage 2d records two activations separated by a fifth-tail inline cancellation, rejection, Drop, kill, supervised drain and successful rebuild with subsequent CDC. The generic rejection alone does not identify which guard fired. Independently, the driver uses Sales, valid next operation 4, active parent 3 and current cut. The three B put and retirement pairs at 1,023 rows alone charge 6,138, leaving at most 2,054 against 2,692 required. That predicts ledger refusal before the later pending admission barrier.

## Ordinary updates · structural writer limit

In [native](../../crates/rock-cli/src/native/mod.rs), ordinary CDC checks admission before apply and feedback. Direct intake also gates on reserve. [Authority](../../crates/rock-cli/src/native/db.rs) charges distinct non-owner WAL rows before writing. The [version ledger](../../crates/rock-cli/src/native/recovery_tail.rs) starts from verified selected SST and WAL survivors. Its only in-writer change subtracts. A positive debit per changing commit therefore bounds the uninterrupted writer even at constant live size. If the initial remainder is R and every debit is at least d, the ordinary guard allows at most floor((R − 129)/d) + 1 commits for R ≥ 129. Controls can shorten this. Recovery's 128 surviving online heads are a separate limit. A cumulative transaction count does not measure those heads.

All new probe measurements are provisional pending independent Phase A reproduction. The in-memory seed used N−3 customers, three orders, Semi, and a checkpoint. Alternating one order amount between 2 and 3 generated exactly four WAL rows per update (order, paired key, Sales key and head), checked on every transition. Order moves can touch two Sales keys. Delivery control debits add separately. Applying the production state transition and reserving its WAL rows until the next ordinary check refused gave these results.

| N | Verified remaining after seed | Updates | Charged | Remaining |
| ---: | ---: | ---: | ---: | ---: |
| 32 | 8,152 | 2,006 | 8,024 | 128 |
| 256 | 7,928 | 1,950 | 7,800 | 128 |
| 1,024 | 7,160 | 1,758 | 7,032 | 128 |

Generated update batches were discarded. These are admission-only counts without transport, durable update I/O, delivery controls, source feedback or competition from other guards. An initial harness incorrectly began activation work repeatedly without finishing it and hit WorkLimit. The normal CDC loop finishes activation and does not start that counter on each ordinary update. Matching that loop removed the harness error without increasing any budget. Closed-loop live refusal frequency and autonomous restoration remain unmeasured.

## Build and retirement · component observations, missing service evidence

[Build selection and retirement](../../crates/rock-cli/src/native/state/lifecycle.rs) and [command routing](../../crates/rock-cli/src/native/online.rs) distinguish a requested Build, automatic tick work and explicit activation. The debug publication gate skips tick progress if ROCKSTREAM_NATIVE_FAULT is present. A manual drain success gives no automatic liveness evidence. Decision, pending retirement and physical barriers can also reject.

At 1,024 rows the guard projects 1,025 + 4 × 129 + 1,153 = 2,694. With no intervening input, the observed build and activation actually debited 1,025 each. For each of two schedules, real SlateDB batches at one cut gave 7,160 → 5,110 → 3,060 → 1,010 remaining, generations 1–3 and zero visible B keys after each activation. Build 4 failed the isolated ledger predicate. Each build needed 33 calls to run_step(false) or one run_step(true). This exercises the stepping function, without an event loop or Authority. MS-147's two-cycle calculation describes worst-case funding. It is not a hard two-intent counter. Keep the accepted profile unchanged.

A final flush left 1,010 on the writer and **1,012** on a separate verification, both below the build threshold. After close and reopen using the production OnlineSupplier scheduler, compaction and fresh verification gave **7,160** on both schedules. Restore retained 1,024 rows and generation 3, and private Build 4 selection succeeded. The prior ledger still refused. A separate control flushed every activation before the next build. That changed verified remaining from 1,012 to 1,010 with the same writer charge. This isolates the two shared flush intervals where activation and next build rewrite the same head. Confirm the exact two superseded sequences in Phase A before relying on this accounting explanation. Verification-only work in the final replay was 7,511,715, 7,511,637 and 7,512,736 respectively. Restore used a separate engine. This does not measure shared recovery work, prove durable fourth activation or qualify PI-01. The store remained in memory. Losing visible B keys, reclaiming selected versions and deleting old objects are three separate observations.

## Remaining uncertainties

- **Intentional resource limits.** [Recovery accounting](../../crates/rock-cli/src/native/recovery_budget.rs) protects drain, open and cleanup independently. Count distinct selected-SST head sequences separately from the validated WAL overlap. The 128/129-head component fixture raises L0 capacity for isolation. It does not show a normal writer can reach 129. The [accepted derivation](../../docs/planning/ms147.md) uses 1,789,226,154 of 2B with two selected passes and cleanup. Test composed work near the boundary. A smaller observed pass cannot enlarge the limit.
- **Missing verification.** The scheduler requires at least four L0s, no active competing job and at most eight inputs including the prior sorted run. Flush, manifest selection, physical deletion and writer credit can diverge. The one-second monitor defers during pending work or acknowledgement grace, and stops on 32 compaction metadata revisions without watermark or run progress. Repeat against real foreground contention, low L0 counts, interruptions, servicing and no-service controls. [Maintenance](../../models/g2/maintenance.qnt) resets to one head and 1,090 versions on abstract compaction. It lacks production churn. [Lifecycle](../../models/g2/lifecycle.qnt) models worst-case reserves. [Reconstruction](../../models/g2/reconstruction.qnt) bounds cuts and crashes. These checks do not establish recurrent progress.
- **Unresolved hypotheses.** [CDC](../../crates/rock-cli/src/native/cdc.rs) imports the exported snapshot, pauses between scans, commits the snapshot and starts logical replication. Slot and coverage checks before apply plus relation decoding cannot be treated as a proof of catalog history. Existing tests exercise partial feedback, repeated ends, bounds and fixed online mapping. The between-scan pause misses the post-scan handoff. Catalog A after reconnect alone cannot distinguish A→B→A. Use the two targeted schedules in the charter. Neither input loss nor acceptance of an incompatible change is established.
- **Decision.** No confirmed production safety defect or fundamental architectural impossibility in this evidence. A writer with no credit path must eventually stop. Whether finite, fully funded supervision can repeat safely before other resources run out remains open. No claim about endless identifier or lease lifetimes.

## Component probe replay

From a fresh disposable worktree at the base, run the following. It appends only a test to the existing private helper module. Retain stdout and discard the disposable edit after inspection.

```sh
sed -n '/^```rust$/,/^```$/p' evidence/ms148/README.md | sed '1d;$d' >> crates/rock-cli/src/native/online/tests/ms147.rs
cargo test -p rock-cli --locked --offline lifetime_component_probe -- --nocapture
```

```rust

#[tokio::test]
async fn lifetime_component_probe() -> Outcome<()> {
    use recovery_tail::{ProfileVersionLedger, verify_with_versions};
    for n in [32, 256, 1024] {
        let (db, store, mut state, mut engine) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(n - 3, 3),
        )
        .await?;
        let (_, start) =
            verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None).await?;
        let mut ledger = ProfileVersionLedger::from_verified(start)?;
        let mut updates = 0;
        while ledger.admits_ordinary_data() {
            assert!(updates < 8192);
            let old = Row::O(10001, 1, 2 + updates % 2);
            let new = Row::O(10001, 1, 3 - updates % 2);
            let _batch = state.apply_bound(
                &mut engine,
                &tx(2 + updates as u64, vec![upd(old, new)]),
                SOURCE,
                1,
            )?;
            assert_eq!(state.source_rows(), n);
            assert_eq!(state.wal_rows(), 4);
            ledger.reserve(state.wal_rows())?;
            updates += 1;
        }
        println!(
            "data n={n} start={start} tx={updates} left={}",
            ledger.remaining()
        );
        db.close().await?;
    }
    for (drain, separate) in [(false, false), (true, false), (false, true)] {
        let (db, store, mut state, _) = seed_store(
            MS147_PATH,
            NativeFormat::Ms147,
            ApplicationQuery::Semi,
            fixture_1024(1021, 3),
        )
        .await?;
        let (_, start) =
            verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None).await?;
        let mut ledger = ProfileVersionLedger::from_verified(start)?;
        for op in 1..=4 {
            if !ledger.admits_build(1024)? {
                println!("refused op={op} left={}", ledger.remaining());
                break;
            }
            state.select(Control::Build(op, op - 1, SourceEnd(1)), 1)?;
            let (batch, rows) = state.control_batch()?;
            assert_eq!(rows, 1025);
            ledger.reserve(rows)?;
            append(&db, batch).await?;
            profile_build_checkpoint(&db).await?;
            let mut turns = 0;
            while state.needs_step() {
                assert!(turns < 2048 && state.run_step(1, drain)?);
                turns += 1;
            }
            state.select(Control::Activate(op, SourceEnd(1)), 1)?;
            let (batch, rows) = state.control_batch()?;
            assert_eq!(rows, 1025);
            ledger.reserve(rows)?;
            append(&db, batch).await?;
            if separate {
                profile_build_checkpoint(&db).await?;
            }
            assert_eq!(count_live_b_keys(&db).await?, 0);
            assert_eq!(state.read("view")["generation"], json!(op));
            println!(
                "build drain={drain} start={start} op={op} turns={turns} left={}",
                ledger.remaining()
            );
        }
        profile_build_checkpoint(&db).await?;
        let (_, verified) =
            verify_with_versions(store.clone(), MS147_PATH, &db.manifest(), None).await?;
        println!(
            "after flush separate={separate} left={} verified={verified}",
            ledger.remaining()
        );
        assert!(!ledger.admits_build(1024)?);
        assert!(!ProfileVersionLedger::from_verified(verified)?.admits_build(1024)?);
        db.close().await?;
        let mut settings = crate::native::db::writer_settings(true, MS147_PATH);
        let options = settings
            .compactor_options
            .take()
            .ok_or("missing compactor")?;
        let builder = CompactorBuilder::new(MS147_PATH.to_owned(), store.clone())
            .with_options(options)
            .with_scheduler_supplier(Arc::new(crate::native::db::OnlineSupplier));
        let reopened = Db::builder(MS147_PATH.to_owned(), store.clone())
            .with_settings(settings)
            .with_compactor_builder(builder)
            .build()
            .await?;
        tokio::time::timeout(Duration::from_secs(10), async {
            while reopened.manifest().compacted().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
        let mut counters = Counters::with_work_budget(MS147_RECOVERY_WORK);
        counters.begin_work();
        let (_, fresh) = verify_with_versions(
            store.clone(),
            MS147_PATH,
            &reopened.manifest(),
            Some(&mut counters),
        )
        .await?;
        let mut engine = make_engine(NativeFormat::Ms147, MS147_RECOVERY_WORK)?;
        let mut restored =
            State::restore_mode_ms146(&reopened, &mut engine, Some(5), NativeFormat::Ms147).await?;
        assert_eq!(restored.source_rows(), 1024);
        assert_eq!(restored.read("view")["generation"], json!(3));
        assert!(ProfileVersionLedger::from_verified(fresh)?.admits_build(1024)?);
        assert!(!ledger.admits_build(1024)?);
        restored.select(Control::Build(4, 3, SourceEnd(1)), 1)?;
        println!(
            "after compaction fresh={fresh} verify_only={}",
            counters.work_spent()
        );
        reopened.close().await?;
    }
    Ok(())
}
```
