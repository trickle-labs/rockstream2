//! In-memory command and reservation boundaries. No HTTP dispatch or CDC feedback.
use super::*;
use crate::native::{MS147_AGGREGATE_LIMITS, MS147_LIMITS, NativeFormat, direct, subscription};
use rock_sql::ApplicationQuery;

const PATH: &str = "ms147-v1/test";
const DIRECT: &str = "ms147-v1/direct-test";

async fn seed(
    path: &str,
    view: bool,
) -> Outcome<(Authority, Arc<InMemory>, State, Engine<'static>)> {
    seed_with_compaction(path, view, false).await
}

async fn seed_with_compaction(
    path: &str,
    view: bool,
    compact: bool,
) -> Outcome<(Authority, Arc<InMemory>, State, Engine<'static>)> {
    static PROFILE: std::sync::OnceLock<(rock_algebra::Plan, [rock_meta::RelationSchema; 2])> =
        std::sync::OnceLock::new();
    let (plan, schemas) = PROFILE.get_or_init(|| crate::w1g_profile().unwrap());
    let mut engine = Engine {
        sales: JoinCountEngine::new(plan, MS147_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(plan, MS147_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Counters::with_work_budget(MS147_AGGREGATE_LIMITS.work),
    };
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let a = Authority::ms148_fixture(path, store.clone(), compact).await?;
    let source = if path == DIRECT {
        direct::source_identity("test", NativeFormat::Ms147)
    } else {
        SOURCE.into()
    };
    let mut s = State::new_overlap(source, 5);
    s.init_application(ApplicationQuery::Semi);
    s.init_delivery("test")?;
    if view {
        s.test_view_target();
    }
    s.init_ms147()?;
    let changes = if path == DIRECT {
        s.init_direct("test")?;
        vec![]
    } else {
        (0..1021)
            .map(|i| Row::C(i, format!("R{:031}", i % 16)))
            .chain((0..3).map(|i| Row::O(10_000 + i, i, 2)))
            .map(|new| Change {
                old: None,
                new: Some(new),
                note: None,
            })
            .collect()
    };
    let batch = s.apply(
        &mut engine,
        &Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes,
        },
    )?;
    a.commit_with_wal_rows(batch, BatchKind::Owner, s.batch_rows(), s.wal_rows())
        .await?;
    a.activate().await?;
    s.set_owner_sequence(a.db.snapshot()?.seq());
    Ok((a, store, s, engine))
}

// Synthetic additional debt isolates exact guards without refunding the writer.
fn leave(a: &Authority, remaining: usize) -> Outcome<()> {
    let mut ledger = a.ms148_ledger();
    let debit = ledger
        .remaining()
        .checked_sub(remaining)
        .ok_or("unexpected debt")?;
    ledger.reserve(debit)
}

// Inspect the actual write separately from the State row counters.
async fn check_wal(store: &Arc<InMemory>, rows: usize, puts: usize, deletes: usize) -> Outcome<()> {
    use slatedb::{ValueDeletable, WalReader};
    let file = WalReader::new(PATH, store.clone())
        .list(..)
        .await?
        .pop()
        .ok_or("missing WAL")?;
    let mut iter = file.iterator().await?;
    let mut keys = std::collections::BTreeSet::new();
    let mut counts = (0, 0);
    while let Some(row) = iter.next().await? {
        if row.key.starts_with(b"B") {
            match row.value {
                ValueDeletable::Value(_) => counts.0 += 1,
                ValueDeletable::Tombstone => counts.1 += 1,
                ValueDeletable::Merge(_) => return Err("unexpected merge".into()),
            }
        }
        assert!(keys.insert(row.key));
    }
    assert_eq!(keys.len(), rows);
    assert!(keys.contains(b"0head".as_slice()));
    assert_eq!(counts, (puts, deletes));
    Ok(())
}

async fn refused(a: &Authority, s: &mut State, cmd: Control) -> Outcome<()> {
    let seq = a.db.snapshot()?.seq();
    let status = s.status();
    let left = a.ms148_ledger().remaining();
    assert_eq!(command(a, s, cmd).await?, json!({"status":"rejected"}));
    assert_eq!(a.db.snapshot()?.seq(), seq);
    assert_eq!(s.status(), status);
    assert_eq!(a.ms148_ledger().remaining(), left);
    Ok(())
}

#[tokio::test]
async fn command_charges_actual_build_and_retirement_until_fourth_refusal() -> Outcome<()> {
    let (a, store, mut s, _) = seed(PATH, false).await?;
    assert_eq!(a.ms148_ledger().remaining(), 7_160);
    for (op, after) in [(1, 5_110), (2, 3_060), (3, 1_010)] {
        let start = Control::Build(op, op - 1, SourceEnd(1));
        assert_eq!(command(&a, &mut s, start).await?["status"], "pending");
        assert_eq!(a.ms148_ledger().remaining(), after + 1_025);
        check_wal(&store, 1_025, 1_024, 0).await?;
        assert_eq!(
            command(&a, &mut s, Control::Verify(op)).await?["status"],
            "verified"
        );
        let finish = Control::Activate(op, SourceEnd(1));
        assert_eq!(command(&a, &mut s, finish).await?["status"], "active");
        assert_eq!(s.read("view")["generation"], op);
        assert_eq!(a.ms148_ledger().remaining(), after);
        check_wal(&store, 1_025, 0, 1_024).await?;
    }
    let fourth = Control::Build(4, 3, SourceEnd(1));
    assert!(matches!(s.decide(fourth, a.epoch), Decision::Start));
    assert!(!s.awaiting_retirement(subscription::now()?));
    assert!(!a.admit_ms147_build(1024)?);
    assert!(
        a.db.scan(b"B".as_slice()..b"C".as_slice())
            .await?
            .next()
            .await?
            .is_none()
    );
    refused(&a, &mut s, fourth).await?;
    assert!(a.admit_pending(&s).await?);
    assert_eq!(a.control_stats().2, 6);
    recovery_tail::verify(store, PATH, &a.db.manifest()).await?;
    close_full_l0(&a).await
}

// Compaction is disabled here. Do not request a fifth L0 during fixture teardown.
async fn close_full_l0(a: &Authority) -> Outcome<()> {
    assert_eq!(a.db.manifest().l0().len(), 4);
    a.check()?;
    use slatedb::config::CloseOptions;
    bounded("close WAL", async {
        a.db.close_with_options(CloseOptions::default().with_flush_type(Some(FlushType::Wal)))
            .await?;
        Ok(())
    })
    .await?;
    Ok(())
}

const BUILD: Control = Control::Build(1, 0, SourceEnd(1));

#[tokio::test]
async fn exact_build_wrong_epoch_proof_and_drop_boundaries() -> Outcome<()> {
    for (left, controls) in [(2_828, 0), (2_829, 0), (2_829, 1)] {
        let (a, store, mut s, _) = seed(PATH, false).await?;
        leave(&a, left)?;
        assert!(matches!(s.decide(BUILD, a.epoch), Decision::Start));
        assert!(!s.awaiting_retirement(subscription::now()?));
        assert_eq!(a.admit_ms147_build(1024)?, left == 2_829);
        if left == 2_828 {
            refused(&a, &mut s, BUILD).await?;
            assert!(a.admit_pending(&s).await?);
        } else {
            assert_eq!(command(&a, &mut s, BUILD).await?["status"], "pending");
            assert_eq!(a.ms148_ledger().remaining(), 1_804);
            let activate = Control::Activate(1, SourceEnd(1));
            assert!(s.run_step(a.epoch + 1, true)?);
            refused(&a, &mut s, activate).await?;
            assert_eq!(
                command(&a, &mut s, Control::Verify(1)).await?["status"],
                "verified"
            );
            assert_eq!(command(&a, &mut s, activate).await?["status"], "active");
            assert_eq!(a.ms148_ledger().remaining(), 779);
            leave(&a, controls)?;
            let drop = Control::Drop(2, 1, SourceEnd(1));
            assert!(matches!(s.decide(drop, a.epoch), Decision::Finish));
            if controls == 1 {
                assert_eq!(command(&a, &mut s, drop).await?["status"], "dropped");
                check_wal(&store, 1, 0, 0).await?;
            } else {
                refused(&a, &mut s, drop).await?;
            }
            assert_eq!(a.ms148_ledger().remaining(), 0);
            assert!(!a.admit_ms147_control()?);
        }
        recovery_tail::verify(store, PATH, &a.db.manifest()).await?;
        a.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn direct_offer_refuses_before_commit_one_short() -> Outcome<()> {
    for left in [128, 129] {
        let (a, store, mut s, mut engine) = seed(DIRECT, false).await?;
        leave(&a, left)?;
        let token = direct::generation_token("test", 1, NativeFormat::Ms147)?;
        let insert = json!([{"op":"insert","table":"customers","id":1,"region":"N"}]);
        let cmd = format!("direct write {token} 1 {insert}");
        let seq = a.db.snapshot()?.seq();
        let mut turns = subscription::Turns::default();
        let reply = direct::request(&a, &mut s, &mut engine, &mut turns, &cmd).await?;
        if left == 128 {
            assert_eq!(reply, json!({"error":"MS-147 recovery version reserve"}));
            assert_eq!(a.db.snapshot()?.seq(), seq);
            assert_eq!(a.ms148_ledger().remaining(), 128);
            assert!(s.direct_receipt().is_none());
        } else {
            assert_eq!(reply["status"], "accepted");
            assert_eq!(a.db.snapshot()?.seq(), seq + 1);
            assert_eq!(a.ms148_ledger().remaining(), 127);
            let retry = direct::request(&a, &mut s, &mut engine, &mut turns, &cmd).await?;
            assert_eq!(retry["replayed"], true);
            assert_eq!(reply["token"], retry["token"]);
            assert_eq!(a.db.snapshot()?.seq(), seq + 1);
        }
        recovery_tail::verify(store, DIRECT, &a.db.manifest()).await?;
        a.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn pending_recovery_guard_requires_full_extension_or_cancels() -> Outcome<()> {
    for (tail, exact) in [(0, 1_804), (4, 1_288)] {
        for short in [false, true] {
            let (a, store, mut s, mut engine) = seed(PATH, false).await?;
            assert_eq!(command(&a, &mut s, BUILD).await?["status"], "pending");
            for n in 0..tail {
                assert!(a.admit_pending(&s).await?);
                assert!(a.admit_ms147_pending_extension(n, 1_024)?);
                update(&a, &mut s, &mut engine, n).await?;
                assert_eq!(a.ms148_ledger().remaining(), 6_135 - 4 * (n + 1));
                check_wal(&store, 4, 0, 0).await?;
            }
            assert_eq!(s.pending_tail_len(), Some(tail));
            assert_eq!(s.pending_snapshot_count(), Some(1_024));
            let balance = exact - usize::from(short);
            leave(&a, balance)?;
            assert!(a.admit_pending(&s).await?);
            assert!(!s.expired());
            let seq = a.db.snapshot()?.seq();
            recover(&a, &mut s).await?;
            if short {
                assert_eq!(s.status()["reason"], "capacity");
                assert_eq!(a.ms148_ledger().remaining(), balance - 1_025);
                check_wal(&store, 1_025, 0, 1_024).await?;
            } else {
                assert!(s.pending());
                assert_eq!(a.db.snapshot()?.seq(), seq);
                assert_eq!(a.ms148_ledger().remaining(), balance);
                if tail == 4 {
                    update(&a, &mut s, &mut engine, tail).await?;
                    check_wal(&store, 1_028, 0, 1_024).await?;
                    assert_eq!(a.ms148_ledger().remaining(), 260);
                    assert!(a.admit_ms147_ordinary_data()?);
                    assert_eq!(s.cut, SourceEnd(6));
                } else {
                    command(&a, &mut s, Control::Cancel(1)).await?;
                    check_wal(&store, 1_025, 0, 1_024).await?;
                    assert_eq!(a.ms148_ledger().remaining(), 779);
                }
            }
            assert_eq!(s.status()["status"], "cancelled");
            assert_eq!(a.db.snapshot()?.seq(), seq + 1);
            recovery_tail::verify(store, PATH, &a.db.manifest()).await?;
            a.close().await?;
        }
    }
    Ok(())
}

async fn update(a: &Authority, s: &mut State, engine: &mut Engine<'_>, n: usize) -> Outcome<()> {
    let xid = u32::try_from(n)?.checked_add(2).unwrap();
    let odd = i64::from(xid % 2);
    let tx = Tx {
        xid,
        lsn: SourceEnd(xid.into()),
        bytes: 0,
        changes: vec![Change {
            old: Some(Row::O(10_001, 1, 2 + odd)),
            new: Some(Row::O(10_001, 1, 3 - odd)),
            note: None,
        }],
    };
    let batch = s.apply_bound(engine, &tx, SOURCE, 1)?;
    a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
        .await
}

#[tokio::test]
async fn startup_expiry_rechecks_ordinary_admission_after_reserved_cancellation() -> Outcome<()> {
    use object_store::{ObjectStoreExt, path::Path};
    for pressure in [false, true] {
        let (a, store, mut s, _) = seed(PATH, false).await?;
        assert_eq!(command(&a, &mut s, BUILD).await?["status"], "pending");
        recover(&a, &mut s).await?;
        crate::native::expire_before_ready(&a, &mut s).await?;
        assert!(s.pending());
        if pressure {
            for id in 0..1536 {
                let key = Path::from(format!("{PATH}/compacted/{id:026}.sst"));
                store.put(&key, vec![0].into()).await?;
            }
        }
        s.age_pending_build();
        let ready = crate::native::expire_before_ready(&a, &mut s).await;
        assert_eq!(s.status()["reason"], "timeout");
        check_wal(&store, 1025, 0, 1024).await?;
        if pressure {
            assert_eq!(ready.unwrap_err().to_string(), "storage pressure");
        } else {
            ready?;
        }
        a.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn physical_inventory_can_refuse_a_funded_build() -> Outcome<()> {
    use object_store::{ObjectStoreExt, path::Path};
    for objects in [26, 27, 31, 134, 135] {
        let (a, store, mut s, _) = seed(PATH, false).await?;
        // Unreferenced placeholders affect inventory only, never the selected manifest.
        let initial = a.stats(&s).await?["objects"].as_u64().unwrap();
        for id in initial..objects {
            let key = Path::from(format!("{PATH}/compacted/{id:026}.sst"));
            store.put(&key, vec![0].into()).await?;
        }
        assert_eq!(a.stats(&s).await?["objects"], objects);
        assert!(matches!(s.decide(BUILD, a.epoch), Decision::Start));
        assert!(!s.awaiting_retirement(subscription::now()?));
        assert!(a.admit_ms147_build(1_024)?);
        if objects == 135 {
            refused(&a, &mut s, BUILD).await?;
            assert!(!a.admit_pending(&s).await?);
        } else {
            assert_eq!(command(&a, &mut s, BUILD).await?["status"], "pending");
            assert_eq!(
                command(&a, &mut s, Control::Cancel(1)).await?["status"],
                "cancelled"
            );
            assert_eq!(a.ms148_ledger().remaining(), 5_110);
        }
        recovery_tail::verify(store, PATH, &a.db.manifest()).await?;
        a.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn tick_then_sealed_view_blocks_rebuild_until_subscriber_retires() -> Outcome<()> {
    let (a, store, mut s, _) = seed(PATH, true).await?;
    command(&a, &mut s, BUILD).await?;
    for _ in 0..33 {
        assert!(s.needs_step());
        tick(&a, &mut s).await?;
    }
    assert!(!s.needs_step());
    let activate = Control::Activate(1, SourceEnd(1));
    assert_eq!(command(&a, &mut s, activate).await?["status"], "active");
    subscription::request(&a, &mut s, "grant 0 1 1").await?;
    let sub = subscription::request(&a, &mut s, "sub 0 0 1 register").await?;
    assert!(sub["token"].is_string());
    let drop = Control::Drop(2, 1, SourceEnd(1));
    assert_eq!(command(&a, &mut s, drop).await?["status"], "dropped");
    let restart = Control::Build(3, 0, SourceEnd(1));
    assert!(matches!(s.decide(restart, a.epoch), Decision::Start));
    assert!(s.awaiting_retirement(subscription::now()?));
    assert!(a.admit_ms147_build(1024)?);
    refused(&a, &mut s, restart).await?;
    let release = subscription::request(&a, &mut s, "sub 0 1 2 cancel").await?;
    assert_eq!(release["status"], "cancelled");
    assert!(!s.awaiting_retirement(subscription::now()?));
    assert_eq!(command(&a, &mut s, restart).await?["status"], "pending");
    assert_eq!(
        command(&a, &mut s, Control::Cancel(3)).await?["status"],
        "cancelled"
    );
    check_wal(&store, 1_025, 0, 1_024).await?;
    close_full_l0(&a).await
}

pub(super) async fn snapshot_ends(a: &Authority, s: &mut State) -> Outcome<Vec<String>> {
    let mut ends = Vec::new();
    for i in 0..3 {
        subscription::request(a, s, &format!("grant {i} 1 1")).await?;
        let reply = subscription::request(a, s, &format!("sub {i} 0 1 register")).await?;
        ends.push(super::delivery::pull_end(
            s,
            i,
            reply["token"].as_str().ok_or("snapshot")?,
        )?);
    }
    Ok(ends)
}

#[tokio::test]
async fn lag_three_funds_three_snapshot_acks_three_tail_acks_and_next_data() -> Outcome<()> {
    let (a, store, mut s, mut engine) = seed_with_compaction(PATH, false, true).await?;
    let ends = snapshot_ends(&a, &mut s).await?;
    let mut turns = subscription::Turns::default();
    leave(&a, 2_829)?;
    assert_eq!(command(&a, &mut s, BUILD).await?["status"], "pending");
    let revision = s.delivery_revision();
    for (i, end) in ends.iter().enumerate() {
        let ack = format!("sub {i} 1 2 ack {end}");
        assert_eq!(turns.handle(&a, &mut s, &ack).await?["status"], "pending");
    }
    assert_eq!(s.delivery_revision(), revision);
    for n in 0..3 {
        assert!(turns.before_input(&a, &mut s).await?);
        assert!(a.admit_pending(&s).await?);
        assert!(a.admit_ms147_pending_extension(n, 1_024)?);
        update(&a, &mut s, &mut engine, n).await?;
    }
    assert_eq!(s.pending_tail_len(), Some(3));
    assert_eq!(a.ms148_ledger().remaining(), 1_804 - 3 * 4);
    assert!(!turns.before_input(&a, &mut s).await?);
    assert_eq!(s.status()["reason"], "capacity");
    assert_eq!(s.delivery_revision(), revision + 3);
    assert_eq!(a.ms148_ledger().remaining(), 764);
    for (i, end) in ends.iter().enumerate() {
        let ack = format!("sub {i} 1 2 ack {end}");
        assert_eq!(turns.handle(&a, &mut s, &ack).await?["status"], "acked");
    }
    assert_eq!(s.delivery_revision(), revision + 3);
    assert_eq!(a.ms148_ledger().remaining(), 764);
    for (i, snapshot) in ends.iter().enumerate() {
        assert!(s.lag_three(i, subscription::now()?)?);
        let end = super::delivery::pull_end(&mut s, i, snapshot)?;
        let ack = format!("sub {i} 1 3 ack {end}");
        assert_eq!(turns.handle(&a, &mut s, &ack).await?["status"], "acked");
        assert!(!s.lag_three(i, subscription::now()?)?);
    }
    assert_eq!(s.delivery_revision(), revision + 6);
    assert_eq!(a.ms148_ledger().remaining(), 761);
    assert!(turns.before_input(&a, &mut s).await?);
    assert!(a.admit_ms147_ordinary_data()?);
    subscription::barrier(&a).await?;
    update(&a, &mut s, &mut engine, 3).await?;
    checkpoint(&a.db).await?;
    assert_eq!(s.cut, SourceEnd(5));
    let expected: Vec<_> = (0..3)
        .map(|i| json!([format!("R{i:031}"), 1, "2"]))
        .collect();
    assert_eq!(s.read("sales")["rows"], json!(expected));
    assert_eq!(a.ms148_ledger().remaining(), 757);
    for i in 0..3 {
        assert!(s.lag_three(i, subscription::now()?)?);
    }
    bounded("close", a.close()).await?;
    recovery_tail::verify(store, PATH, &a.db.manifest()).await?;
    Ok(())
}

#[tokio::test]
async fn cold_ack_precedes_input_even_when_queued_hint_was_lost() -> Outcome<()> {
    use std::time::{Duration, Instant};
    for crash_lag in [2, 3] {
        let (a, store, mut s, mut engine) = seed_with_compaction(PATH, false, true).await?;
        let ends = snapshot_ends(&a, &mut s).await?;
        let first = format!("sub 0 1 2 ack {}", ends[0]);
        let lost = format!("sub 1 1 2 ack {}", ends[1]);
        assert_eq!(
            subscription::request(&a, &mut s, &lost).await?["status"],
            "acked"
        );
        assert_eq!(command(&a, &mut s, BUILD).await?["status"], "pending");
        let mut old = subscription::Turns::default();
        assert_eq!(old.handle(&a, &mut s, &first).await?["status"], "pending");
        for n in 0..crash_lag {
            update(&a, &mut s, &mut engine, n).await?;
        }
        drop(old);
        let mut turns = subscription::Turns::on_ready(&s);
        if crash_lag == 2 {
            assert!(turns.before_input(&a, &mut s).await?);
            update(&a, &mut s, &mut engine, 2).await?;
        }
        assert!(
            !turns.before_input(&a, &mut s).await?,
            "cannot evict an unconfirmed Ack"
        );
        assert!(!s.pending());
        let started = Instant::now();
        assert!(turns.responding(started));
        // The owner resumes late after settlement. An Ack could have
        // arrived at 1,999 ms while the worker was off CPU.
        assert!(!turns.after_settle(&s, true, started + Duration::from_millis(2001))?);
        // Even if a poll immediately preceding the deadline sees no command,
        // the owner owes another poll before advancing over a queued retry.
        assert!(!turns.input_allowed(
            &s,
            started + Duration::from_millis(1900),
            subscription::now()?
        )?);
        let rev = s.delivery_revision();
        assert_eq!(turns.handle(&a, &mut s, &lost).await?["status"], "acked");
        assert_eq!(rev, s.delivery_revision());
        assert!(!turns.responding(started + Duration::from_secs(2)));
        assert_eq!(turns.handle(&a, &mut s, &first).await?["status"], "acked");
        let end = super::delivery::pull_end(&mut s, 0, &ends[0])?;
        assert_eq!(
            turns
                .handle(&a, &mut s, &format!("sub 0 1 3 ack {end}"))
                .await?["status"],
            "acked"
        );
        assert!(!s.lag_three(0, subscription::now()?)?);
        assert!(
            !turns.before_input(&a, &mut s).await?,
            "siblings retain independent opportunities"
        );
        assert!(turns.input_allowed(
            &s,
            Instant::now() + Duration::from_secs(2),
            subscription::now()?
        )?);
        bounded("close", a.close()).await?;
        recovery_tail::verify(store, PATH, &a.db.manifest()).await?;
    }
    Ok(())
}

#[tokio::test]
async fn immutable_grant_deadline_and_delayed_control() -> Outcome<()> {
    use std::time::Duration;

    use subscription::request_with_clock;
    let (a, _, mut s, _) = seed_with_compaction(PATH, false, true).await?;
    let tick = |ms| Ok(Duration::from_millis(ms));
    subscription::request(&a, &mut s, "grant 0 1 1").await?;
    subscription::request(&a, &mut s, "grant 1 1 1").await?;
    let register = "sub 0 0 1 register";
    let first = request_with_clock(&a, &mut s, register, || tick(1_000)).await?;
    assert_eq!(first["status"], "registered");
    let mut token = first["token"].as_str().unwrap().to_owned();
    for kind in ["begin", "rows", "end"] {
        let cmd = format!("sub 0 1 0 pull {token}");
        let frame = request_with_clock(&a, &mut s, &cmd, || tick(60_999)).await?;
        assert_eq!(frame["kind"], kind);
        token = frame["token"].as_str().unwrap().to_owned();
    }
    assert_eq!(
        request_with_clock(&a, &mut s, register, || tick(60_999)).await?,
        first
    );
    let seq = a.db.snapshot()?.seq();
    for ms in [60_999, 61_000, 61_001] {
        let renewed = request_with_clock(&a, &mut s, "sub 0 1 2 renew", || tick(ms)).await?;
        assert_eq!(renewed, json!({"error":"renew unsupported"}));
        if ms >= 61_000 {
            let retry = request_with_clock(&a, &mut s, register, || tick(ms)).await?;
            assert_eq!(retry["error"], "RS_CURSOR_EXPIRED");
            assert_eq!(
                (retry["generation"].as_u64(), retry["request"].as_u64()),
                (Some(1), Some(1))
            );
            let stale =
                request_with_clock(&a, &mut s, &format!("sub 0 1 0 pull {token}"), || tick(ms))
                    .await?;
            assert_eq!(stale["error"], "RS_CURSOR_EXPIRED");
        }
        assert_eq!(a.db.snapshot()?.seq(), seq);
    }
    // The End selected before expiry still allows the client to finish its
    // snapshot. The expired grant must stay unavailable after that write.
    let ack = format!("sub 0 1 2 ack {token}");
    for expected_seq in [seq + 1, seq + 1] {
        assert_eq!(
            request_with_clock(&a, &mut s, &ack, || tick(61_001)).await?,
            json!({"status":"acked"})
        );
        assert_eq!(a.db.snapshot()?.seq(), expected_seq);
    }
    assert_eq!(
        request_with_clock(&a, &mut s, "sub 0 1 0 status", || tick(61_001)).await?["error"],
        "RS_CURSOR_EXPIRED"
    );

    let before = a.db.snapshot()?.seq();
    let mut samples = [62_000, 122_000].into_iter();
    let second = "sub 1 0 1 register";
    let delayed = request_with_clock(&a, &mut s, second, || {
        let ms = samples.next().expect("only authorize and release");
        // The existing fenced control really selected between our samples.
        assert_eq!(a.db.snapshot()?.seq(), before + u64::from(ms == 122_000));
        tick(ms)
    })
    .await?;
    assert_eq!(delayed["error"], "RS_CURSOR_EXPIRED");
    assert_eq!(delayed["request"], 1);
    let retry = request_with_clock(&a, &mut s, second, || tick(122_001)).await?;
    assert_eq!(retry, delayed);
    assert_eq!(a.db.snapshot()?.seq(), before + 1);
    a.close().await
}
