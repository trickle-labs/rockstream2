//! #773 seven-L0 reachability, adapted from workers/jobs.patch on db446f71.
//! Each fork copies only the object store. The discarded owner cannot reach
//! the copy. This isolates in-memory senders, not live provider finality.
use super::*;
use db::compaction_test::{CountPuts, Seven};
use slatedb::compactor::{CompactionStatus, SourceId};
use std::sync::atomic::Ordering;

fn entry() -> Outcome<Engine<'static>> {
    cold(Counters::with_work_budget(MS147_RECOVERY_WORK))
}

async fn cuts() -> Outcome<(Arc<InMemory>, Arc<InMemory>, Value)> {
    let store = Arc::new(InMemory::new());
    let probe = CountPuts::seven(store.clone(), Seven::Capture);
    MEMORY
        .scope(probe.clone(), async {
            let rows = fixture_1024(992, 32).into_iter().map(ins).collect();
            let (a, mut s, mut engine) = fresh(ApplicationQuery::Semi, rows).await?;
            // Seed at seq=1, normal four-batch barriers only.
            for i in 2..=27 {
                if i == 27 {
                    subscription::request(&a, &mut s, "grant 0 1 1").await?;
                    subscription::request(&a, &mut s, "sub 0 0 1 register").await?;
                    subscription::request(&a, &mut s, "protect 1").await?;
                    assert_eq!(a.db.snapshot()?.seq(), 29);
                    assert_eq!(a.db.manifest().l0().len(), 3);
                    probe.arm();
                }
                assert!(a.admit_ms147_ordinary_data()?);
                bounded("barrier", subscription::barrier(&a)).await?;
                change(&a, &mut s, &mut engine, i, i + 1).await?;
                bounded("source checkpoint", checkpoint(&a.db)).await?;
                if i == 14 {
                    bounded("first merge", async {
                        while a.db.manifest().l0().len() >= 4 {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        Ok(())
                    })
                    .await?;
                    assert_eq!(a.db.manifest().compacted().len(), 1);
                }
            }
            let pin = subscription::request(&a, &mut s, "protected 1").await?;
            assert_eq!(pin["status"], "protected");
            assert_eq!(pin["cut"], 26);
            let expected: Vec<_> = (0..16)
                .map(|id| json!([format!("R{id:031}"), 2, if id == 0 { "29" } else { "4" }]))
                .collect();
            assert_eq!(pin["rows"], json!(expected));
            bounded("second job", async {
                while !probe.delayed() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(())
            })
            .await?;
            let running = Arc::new(store.fork());
            let scheduled = Arc::new(probe.captured.lock().unwrap().take().unwrap());
            eprintln!("DETACHED parent close");

            bounded("close parent", a.close()).await?;
            Ok((scheduled, running, pin))
        })
        .await
}

struct Cut {
    l0: usize,
    files: usize,
    tail: u64,
    job: String,
    status: CompactionStatus,
}

async fn observe(store: &Arc<InMemory>, label: &str) -> Outcome<Cut> {
    let admin = Admin::builder(MS147_PATH, store.clone()).build();
    let m = admin.read_manifest(None).await?.unwrap();
    let v = recovery_tail::verify(store.clone(), MS147_PATH, &m).await?;
    let objects = store.list(None).try_collect::<Vec<_>>().await?;
    let bytes: u64 = objects.iter().map(|o| o.size).sum();
    let jobs = admin.read_compactions(None).await?.unwrap();
    let job = jobs
        .recent_compactions()
        .find(|j| j.active())
        .ok_or("expected active job")?;
    assert_eq!(job.spec().sources().len(), 5);
    assert!(job.spec().sources().contains(&SourceId::SortedRun(0)));
    assert_eq!(m.compacted().len(), 1);
    assert_eq!(m.writer_epoch() - v.epoch, u64::from(label == "gap"));
    eprintln!(
        "CUT {label} manifest={} jobs={} seq={} epoch={} gap={} k={} files={} stage={:?}/{} objects={} bytes={} l0={} job={} status={:?} sources={}",
        m.id(),
        jobs.id(),
        v.seq,
        v.epoch,
        m.writer_epoch() - v.epoch,
        v.ownerless_fences,
        v.files,
        v.continuation,
        v.ready_tail,
        objects.len(),
        bytes,
        m.l0().len(),
        job.id(),
        job.status(),
        job.spec().sources().len()
    );
    assert_eq!(v.ownerless_fences, 0);
    Ok(Cut {
        l0: m.l0().len(),
        files: v.files,
        tail: v.ready_tail,
        job: job.id().to_string(),
        status: job.status(),
    })
}

async fn drain(store: Arc<InMemory>, must: bool) -> Outcome<()> {
    eprintln!("BEGIN drain must={must}");
    let mut engine = entry()?;
    let mut s = Supervisor::explicit(0, "test", QUERY);
    let result = MEMORY
        .scope(
            store,
            bounded("drain", db::drain(s.dispatch()?, &mut engine, Some(5))),
        )
        .await;
    eprintln!(
        "END drain work={} result={result:?}",
        engine.counters.work_spent()
    );
    assert!(engine.counters.work_spent() + RETRY <= MS147_RECOVERY_WORK);
    if must {
        result
    } else {
        assert_eq!(
            result.unwrap_err().to_string(),
            "drain requires a 63–68 file suffix or an interrupted open"
        );
        Ok(())
    }
}

async fn interrupt(store: &Arc<InMemory>) -> Outcome<Arc<InMemory>> {
    eprintln!("BEGIN owner");
    let probe = CountPuts::seven(store.clone(), Seven::Claim);
    let mut engine = entry()?;
    let start = tokio::time::Instant::now();
    let a = MEMORY
        .scope(
            probe.clone(),
            bounded("Authority::open", open(&mut engine, false)),
        )
        .await?;
    let mut s = bounded(
        "State::restore",
        State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT),
    )
    .await?;
    s.check_delivery_time()?;
    sales(&s, 28);
    assert_eq!(s.cut, SourceEnd(27));
    let work = engine.counters.work_spent();
    assert!(work + RETRY <= MS147_RECOVERY_WORK);
    s.record_activation_work(work)?;
    bounded(
        "authority.commit",
        a.commit(WriteBatch::new(), BatchKind::Owner, 0),
    )
    .await?;
    assert!(start.elapsed() < Duration::from_secs(20));
    // Hold exactly the first rejected claim until the owner WAL is selected.
    tokio::time::timeout(Duration::from_secs(12), probe.held.notified()).await?;
    let child = Arc::new(store.fork());
    probe.release.notify_one();
    eprintln!(
        "END owner epoch={} work={work} elapsed={:?}",
        a.epoch,
        start.elapsed()
    );
    eprintln!("DETACHED interrupted writer close");
    bounded("discard", async {
        a.db.close_with_options(slatedb::config::CloseOptions { flush_type: None })
            .await?;
        Ok(())
    })
    .await?;
    assert_eq!(probe.hits.load(Ordering::SeqCst), 3);
    eprintln!("CUSTODY isolated owner epoch={}", a.epoch);
    Ok(child)
}

async fn delivered(a: &Authority, s: &mut State) -> Outcome<()> {
    // An expired cursor resnapshots; a live cursor replays its retained frames.
    let mut reply = subscription::request(a, s, "sub 0 0 1 register").await?;
    let (generation, cuts, resnapshot): (u64, Vec<u64>, bool) =
        if reply["error"] == "RS_CURSOR_EXPIRED" {
            assert_eq!(reply["resnapshot"], true);
            assert_eq!(reply["earliest"], 26);
            reply = subscription::request(a, s, "sub 0 1 2 register").await?;
            assert_eq!(reply["status"], "registered");
            (
                reply["generation"]
                    .as_u64()
                    .ok_or("missing new generation")?,
                vec![s.cut.0],
                true,
            )
        } else {
            assert_eq!(reply["status"], "registered", "{reply}");
            (1, vec![26, 27, 28], false)
        };
    for cut in cuts {
        let snapshot = resnapshot || cut == 26;
        let expected: Vec<_> = if resnapshot {
            let mut rows = s.read("sales")["rows"]
                .as_array()
                .cloned()
                .ok_or("missing recovered sales rows")?;
            for row in &mut rows {
                row.as_array_mut()
                    .ok_or("invalid recovered row")?
                    .push(json!(1));
            }
            rows
        } else if snapshot {
            (0..16)
                .map(|id| json!([format!("R{id:031}"), 2, if id == 0 { "29" } else { "4" }, 1]))
                .collect()
        } else {
            let region = format!("R{:031}", 0);
            vec![
                json!([region, 2, (cut + 2).to_string(), -1]),
                json!([region, 2, (cut + 3).to_string(), 1]),
            ]
        };
        let mut actual = Vec::new();
        for kind in std::iter::once("begin")
            .chain(std::iter::repeat_n("rows", if snapshot { 2 } else { 1 }))
            .chain(["end"])
        {
            let token = reply["token"].as_str().ok_or("missing cursor")?;
            reply =
                subscription::request(a, s, &format!("sub 0 {generation} 0 pull {token}")).await?;
            assert_eq!(reply["kind"], kind);
            assert_eq!(reply["snapshot"], snapshot);
            assert_eq!(reply["cut"], cut);
            assert_eq!(reply["sequence"], cut);
            assert_eq!(reply["xid"], cut);
            actual.extend_from_slice(reply["rows"].as_array().ok_or("missing page")?);
        }
        assert_eq!(actual, expected);
        let end = reply["token"].as_str().ok_or("missing end token")?;
        let request = if resnapshot { 3 } else { cut - 24 };
        let ack =
            subscription::request(a, s, &format!("sub 0 {generation} {request} ack {end}")).await?;
        assert_eq!(ack["status"], "acked");
        eprintln!("ACK cut={cut} snapshot={snapshot} rows={}", json!(actual));
    }
    let status = subscription::request(a, s, &format!("sub 0 {generation} 0 status")).await?;
    assert_eq!(status["last"], s.cut.0);
    Ok(())
}

async fn successor(store: Arc<InMemory>, pin: Value, prior: String, mode: Seven) -> Outcome<()> {
    let probe = CountPuts::seven(store.clone(), mode);
    let admin = Admin::builder(MS147_PATH, store.clone()).build();
    let start_id = admin.read_compactions(None).await?.unwrap().id() + 1;
    eprintln!("BEGIN successor");
    let mut engine = entry()?;
    let start = tokio::time::Instant::now();
    let a = MEMORY
        .scope(
            probe.clone(),
            bounded("Authority::open", open(&mut engine, false)),
        )
        .await?;
    let mut s = bounded(
        "State::restore",
        State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT),
    )
    .await?;
    sales(&s, 28);
    assert_eq!(s.cut, SourceEnd(27));
    let work = engine.counters.work_spent();
    assert!(work + RETRY <= MS147_RECOVERY_WORK);
    if let Err(error) = bounded("activate", activate(&a, &mut s, &mut engine, work)).await {
        let close = bounded("standard close", a.close()).await;
        eprintln!(
            "REFUSED successor elapsed={:?} work={work} error={error} close={close:?}",
            start.elapsed()
        );
        return Err(error);
    }
    // Serve funds the first WAL before any foreground work or collection.
    assert!(!s.pending());
    a.check_ms147_sequence(recovery_tail::ms147_data_rows())?;
    bounded("initial WAL admission", a.admit()).await?;
    s.check_delivery_time()?;
    assert!(start.elapsed() < Duration::from_secs(20));
    assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
    let m = admin.read_manifest(None).await?.unwrap();
    let observed = probe
        .captured
        .lock()
        .unwrap()
        .take()
        .ok_or("missing jobs capture")?;
    let history = Admin::builder(MS147_PATH, Arc::new(observed)).build();
    let jobs = admin.read_compactions(None).await?.unwrap();
    let mut completions = BTreeMap::new();
    assert!(jobs.id() - start_id < 54);
    for id in start_id..=jobs.id() {
        let frame = history
            .read_compactions(Some(id))
            .await?
            .ok_or("missing jobs revision")?;

        for j in frame.recent_compactions() {
            eprintln!(
                "FRAME {id} {} {:?} {:?}",
                j.id(),
                j.status(),
                j.spec().sources()
            );
            if j.status() == CompactionStatus::Completed && j.spec().sources().len() == 5 {
                let sources = j.spec().sources();
                assert!(sources.contains(&SourceId::SortedRun(0)));
                completions
                    .entry(j.id().to_string())
                    .or_insert_with(|| sources.to_vec());
            }
        }
    }
    assert_eq!(completions.len(), 2);
    let first = &completions[&prior];
    let second = completions.iter().find(|(id, _)| **id != prior).unwrap().1;
    assert!(
        second
            .iter()
            .all(|src| *src == SourceId::SortedRun(0) || !first.contains(src))
    );
    let attempts = match mode {
        Seven::Reject(n) => n + 2,
        Seven::Delay => 2,
        _ => 0,
    };
    assert_eq!(probe.hits.load(Ordering::SeqCst), attempts);
    for j in jobs.recent_compactions() {
        eprintln!(
            "JOB {} status={:?} sources={}",
            j.id(),
            j.status(),
            j.spec().sources().len()
        );
    }
    eprintln!(
        "END successor work={work} elapsed={:?} l0={} seq={} epoch={}",
        start.elapsed(),
        m.l0().len(),
        m.last_l0_seq(),
        a.epoch
    );
    assert_eq!(m.compacted().len(), 1);
    assert!(matches!((m.last_l0_seq(), a.epoch), (97, 69) | (98, 70)));
    assert!(m.l0().len() <= 4, "stock L0 reserve used: {}", m.l0().len());
    eprintln!("BEGIN ordinary");
    if mode != Seven::Clean {
        tokio::time::sleep(Duration::from_millis(2400)).await;
        bounded("settle", a.collect()).await?;
        let start = command(&a, &mut s, Control::Build(1, 0, SourceEnd(27))).await?;
        assert_eq!(start["status"], "pending");
        assert_eq!(count_live_b_keys(&a.db).await?, 1024);
        eprintln!("BUILD cut=27 keys=1024");
        let terminal = command(&a, &mut s, Control::Cancel(1)).await?;
        assert_eq!(terminal["status"], "cancelled");
        assert_eq!(count_live_b_keys(&a.db).await?, 0);
        eprintln!("CANCEL cut=27 keys=0");
    }
    assert!(a.admit_ms147_ordinary_data()?);
    subscription::barrier(&a).await?;
    change(&a, &mut s, &mut engine, 28, 29).await?;
    bounded("source checkpoint", checkpoint(&a.db)).await?;
    assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
    bounded("delivery", delivered(&a, &mut s)).await?;
    assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
    assert_eq!(s.cut, SourceEnd(28));
    let mut protection = json!({});
    s.inspect_protection(&mut protection, subscription::now()?)?;
    eprintln!("PIN {}", protection["protection"]);
    assert_eq!(protection["protection"]["pin_cut"], 26);
    assert_eq!(
        protection["protection"]["acknowledged"],
        json!([28, null, null])
    );
    assert!(a.admit_ms147_ordinary_data()?);
    finish(a, store).await?;
    eprintln!("END ordinary");
    Ok(())
}

#[tokio::test]
#[ignore = "64 explicit interrupted owners, run with --ignored --nocapture"]
async fn ms148_seven_l0() -> Outcome<()> {
    let Ok(mode) = std::env::var("ROCKSTREAM_MS147_ENV_CHILD") else {
        let case = std::env::var("MS148_SEVEN_CASE").unwrap_or_else(|_| "reach-seven-jobs".into());
        return with_ms147_env(
            "native::online::tests::ms147::recovery::seven::ms148_seven_l0",
            |child| {
                let output = child(&case)
                    .arg("--ignored")
                    .env("MS148_SEVEN_TRACE", "1")
                    .stderr(std::process::Stdio::inherit())
                    .output()?;
                assert!(
                    output.status.success()
                        && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                    "{}",
                    String::from_utf8_lossy(&output.stdout)
                );
                Ok(())
            },
        );
    };
    let arm = match mode.as_str() {
        "reach-seven-jobs" => Seven::Clean,
        "reach-seven-delay" => Seven::Delay,
        "reach-seven-reject" => Seven::Reject(1),
        "reach-seven-three" => Seven::Reject(3),
        _ => return Err("unknown seven-L0 case".into()),
    };
    subscription::configure(QUERY)?;
    assert_eq!(crate::native::native_format(QUERY)?, FORMAT);
    eprintln!("BEGIN reach mode={mode}");
    let (scheduled, running, pin) = cuts().await?;
    let s = observe(&scheduled, "scheduled").await?;
    let r = observe(&running, "running").await?;
    assert_eq!(s.job, r.job);
    assert_eq!(s.status, CompactionStatus::Scheduled);
    assert_eq!(r.status, CompactionStatus::Running);
    let mut store = scheduled;
    let probe = CountPuts::seven(store.clone(), Seven::Fence);
    let mut engine = entry()?;
    eprintln!("BEGIN reject");
    let result = MEMORY
        .scope(
            probe.clone(),
            bounded("Authority::open", open(&mut engine, false)),
        )
        .await;
    eprintln!(
        "END reject work={} error={}",
        engine.counters.work_spent(),
        result.err().ok_or("fence accepted")?
    );
    assert_eq!(probe.hits.load(Ordering::SeqCst), 1);
    let gap = observe(&store, "gap").await?;
    assert_eq!((gap.l0, gap.tail), (4, 1080));
    drain(store.clone(), true).await?;
    let cut = observe(&store, "five").await?;
    assert_eq!((cut.files, cut.tail), (0, 709));
    assert!(cut.l0 <= 8, "candidate L0 occupancy {}", cut.l0);
    assert_eq!(cut.job, r.job);
    drain(store.clone(), false).await?;

    for next in 6..=7 {
        for i in 1..=32 {
            if i % 10 == 0 {
                std::thread::sleep(Duration::from_millis(2400));
            }
            store = match interrupt(&store).await {
                Err(e) if e.to_string().contains("after offline collection") => {
                    eprintln!("CLEANUP ONLY {e}, new explicit authorization");
                    let check = observe(&store, "post-collection").await?;
                    assert_eq!(check.job, r.job);
                    interrupt(&store).await?
                }
                other => other?,
            };
            let cut = observe(&store, "interrupted").await?;
            assert!(
                cut.l0 <= 8,
                "candidate L0 occupancy {} at {next}/{i}",
                cut.l0
            );
            eprintln!(
                "CANDIDATE INTERMEDIATE next={next} i={i} l0={} files={}",
                cut.l0, cut.files
            );
            assert_eq!(cut.job, r.job);
        }
        let before_drain = observe(&store, "before-cycle-drain").await?;
        if next == 6 && before_drain.files > 0 {
            drain(store.clone(), true).await?;
        } else {
            eprintln!(
                "FOLLOW STOCK RECOVERY next={next} l0={} files={}",
                before_drain.l0, before_drain.files
            );
        }
        let cut = observe(&store, "early").await?;
        if next == 6 {
            assert_eq!((cut.files, cut.tail), (0, 709));
        } else {
            assert_eq!((cut.files, cut.tail), (64, 328));
        }
        assert!(
            cut.l0 <= 8,
            "candidate L0 occupancy {} after {next}",
            cut.l0
        );
        assert_eq!(cut.job, r.job);
    }
    successor(store, pin, r.job, arm).await?;

    eprintln!("END reach mode={mode}");
    Ok(())
}
