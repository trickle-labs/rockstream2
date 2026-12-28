//! Observe the cold nine-WAL continuation below the charged in-memory adapter.
use super::*;
use crate::native::online::tests::{delivery::pull_end, ms148::snapshot_ends};

#[tokio::test]
async fn ms148_charged_six_acks() -> Outcome<()> {
    if std::env::var_os("ROCKSTREAM_MS147_ENV_CHILD").is_none() {
        return with_ms147_env(
            concat!(module_path!(), "::ms148_charged_six_acks")
                .split_once("::")
                .unwrap()
                .1,
            |child| {
                let out = child("acks")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                assert!(
                    out.status.success()
                        && String::from_utf8_lossy(&out.stdout).contains("1 passed"),
                    "{}",
                    String::from_utf8_lossy(&out.stdout)
                );
                Ok(())
            },
        );
    }
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    let store = Arc::new(Store::default());
    tokio::time::timeout(
        Duration::from_secs(60),
        MEMORY.scope(store.clone(), replay(store)),
    )
    .await?
}

async fn replay(store: Arc<Store>) -> Outcome<()> {
    let ends = {
        let rows = fixture_1024(992, 32).into_iter().map(ins).collect();
        let (a, mut s, mut e) = fresh(ApplicationQuery::Semi, rows).await?;
        let ends = snapshot_ends(&a, &mut s).await?;
        assert_eq!(
            command(&a, &mut s, Control::Build(1, 0, SourceEnd(1))).await?["status"],
            "pending"
        );
        let mut turns = subscription::Turns::default();
        for (i, end) in ends.iter().enumerate() {
            let ack = format!("sub {i} 1 2 ack {end}");
            assert_eq!(turns.handle(&a, &mut s, &ack).await?["status"], "pending");
        }
        for n in 0..2 {
            assert!(turns.before_input(&a, &mut s).await?);
            assert!(a.admit_pending(&s).await? && a.admit_ms147_pending_extension(n, 1024)?);
            let amount = i64::try_from(n)? + 2;
            change(&a, &mut s, &mut e, amount, amount + 1).await?;
        }
        finish(a, store.inner.clone()).await?;
        ends
    };

    // Reopen without the volatile hints. Only clients keep the snapshot tokens.
    let mut e = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let a = open(&mut e, false).await?;
    let mut s = State::restore_overlap_ms146(&a.db, &mut e, 5, FORMAT).await?;
    let work = e.counters.work_spent();
    activate(&a, &mut s, &mut e, work).await?;
    recover(&a, &mut s).await?;
    assert_eq!(s.pending_tail_len(), Some(2));
    let mut turns = subscription::Turns::on_ready(&s);
    assert!(turns.before_input(&a, &mut s).await?);
    assert!(a.admit_pending(&s).await? && a.admit_ms147_pending_extension(2, 1024)?);
    let before = a.ms148_telemetry(&s)?;
    let first = before["budget"]["terminal_wal"].as_u64().unwrap() - 1;
    let stats = store.stats();
    let seq = a.db.snapshot()?.seq();
    // A replacement touches four keys in six operations. Cancellation retires 1,024 B keys and writes the head.
    let through_cancel = 6 + 1_025;
    let check = |s: &State, wals: u64, rows: u64| -> Outcome<()> {
        let now = a.ms148_telemetry(s)?;
        let physical = store.stats();
        let puts = physical["puts"][0].as_u64().unwrap() - stats["puts"][0].as_u64().unwrap();
        let b = &now["budget"];
        let start = &before["budget"];
        let debited = |name: &str| {
            start["remaining"][name].as_u64().unwrap() - b["remaining"][name].as_u64().unwrap()
        };
        assert!(puts >= wals);
        // The terminal WAL uses the pending grant. The cold checkpoint needs one LIST,
        // then one per changed Ack and one for the first ordinary data grant.
        let lists = wals - 1;
        assert!(physical["lists"].as_u64().unwrap() - stats["lists"].as_u64().unwrap() >= lists);
        assert_eq!(
            b["successor_puts"].as_u64().unwrap() - start["successor_puts"].as_u64().unwrap(),
            puts
        );
        assert_eq!(
            b["attempts"].as_u64().unwrap() - start["attempts"].as_u64().unwrap(),
            puts + ["gets", "lists"]
                .iter()
                .map(|&key| physical[key].as_u64().unwrap() - stats[key].as_u64().unwrap())
                .sum::<u64>()
                + physical["deletes"][0].as_u64().unwrap()
                - stats["deletes"][0].as_u64().unwrap()
        );
        assert_eq!(debited("wal"), wals);
        assert_eq!(a.db.snapshot()?.seq(), seq + wals);
        assert_eq!(debited("sequence"), rows);
        assert_eq!(debited("sorted_run"), debited("compactions"));
        assert_eq!(debited("writer_epoch"), 0);
        assert_eq!(debited("compactor_epoch"), 0);
        assert_eq!(b["successor"], start["successor"]);
        assert_eq!(b["ready_tail"], start["ready_tail"]);
        assert_eq!(b["terminal_wal"].is_null(), wals >= 2);
        // Two fresh MS-147 horizons remain untouched across every service grant.
        for (name, fresh) in [
            ("manifest", 8_838),
            ("compactions", 7_911),
            ("sorted_run", 8_019),
            ("wal", 305),
            ("sequence", 257 * 1_185 + 29),
        ] {
            let remaining = b["remaining"][name].as_u64().unwrap();
            let active = b["spendable"][name].as_u64().unwrap();
            let successor = b["successor"][name].as_u64().unwrap();
            assert_eq!(remaining - active, successor.max(2 * fresh), "{name}");
        }
        Ok(())
    };
    let rev = s.delivery_revision();
    change(&a, &mut s, &mut e, 4, 5).await?;
    check(&s, 1, 6)?;
    assert!(!turns.before_input(&a, &mut s).await?);
    assert_eq!(s.status()["reason"], "capacity");
    assert_eq!(s.delivery_revision(), rev);
    check(&s, 2, through_cancel)?;
    for (i, end) in ends.iter().enumerate() {
        let ack = format!("sub {i} 1 2 ack {end}");
        assert_eq!(turns.handle(&a, &mut s, &ack).await?["status"], "acked");
        assert!(s.lag_three(i, subscription::now()?)?);
        let acks = u64::try_from(i)? + 1;
        check(&s, 2 + acks, through_cancel + acks)?;
    }
    assert_eq!(s.delivery_revision(), rev + 3);
    // The six-write reservation predates incarnation-bound access. Price
    // the remaining writes with synthetic end receipts from the pure encoder.
    // A recovered client cannot get these new frames with its old access.
    for (i, snapshot) in ends.iter().enumerate() {
        let denied =
            subscription::request(&a, &mut s, &format!("sub {i} 1 0 pull {snapshot}")).await?;
        assert_eq!(denied["error"], "RS_CURSOR_EXPIRED");
        let end = pull_end(&mut s, i, snapshot)?;
        let ack = format!("sub {i} 1 3 ack {end}");
        assert_eq!(turns.handle(&a, &mut s, &ack).await?["status"], "acked");
        assert!(!s.lag_three(i, subscription::now()?)?);
        let acks = u64::try_from(i)? + 4;
        check(&s, 2 + acks, through_cancel + acks)?;
    }
    assert_eq!(s.delivery_revision(), rev + 6);
    assert!(turns.before_input(&a, &mut s).await? && a.admit_ms147_ordinary_data()?);
    subscription::barrier(&a).await?;
    change(&a, &mut s, &mut e, 5, 6).await?;
    checkpoint(&a.db).await?;
    assert_eq!(s.cut, SourceEnd(5));
    for i in 0..3 {
        assert!(s.lag_three(i, subscription::now()?)?);
    }
    check(&s, 9, through_cancel + 6 + 6)?;
    assert!(a.db.manifest().last_l0_seq() >= seq + 6);
    assert_eq!(
        before["remaining"].as_u64().unwrap() - (4 + 1_025 + 6 + 4),
        u64::try_from(a.ms148_ledger().remaining())?
    );
    let files = WalReader::new(MS147_PATH, store.inner.clone())
        .list(first..)
        .await?;
    assert_eq!(files.len(), 9);
    for (i, (file, rows)) in files.iter().zip([4, 1025, 1, 1, 1, 1, 1, 1, 4]).enumerate() {
        assert_eq!(file.id, first + u64::try_from(i)?);
        let mut iter = file.iterator().await?;
        let mut keys = BTreeSet::new();
        while let Some(row) = iter.next().await? {
            assert!(keys.insert(row.key));
        }
        assert_eq!(keys.len(), rows);
        assert!(keys.contains(b"0head".as_slice()));
    }
    finish(a, store.inner.clone()).await
}
