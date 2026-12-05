use crate::{
    count::{CountingStore, Counts},
    http_metrics::{self, HttpMetrics},
};
use futures_util::StreamExt;
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use slatedb::{Db, WriteBatch};
use std::{
    error::Error,
    fmt::Write as _,
    io::{self, Write},
    sync::{atomic::Ordering, Arc},
    time::Instant,
};

type HttpSnapshot = [http_metrics::ClassSnapshot; http_metrics::CLASS_NAMES.len()];

struct WriteObservation {
    write_elapsed_us: u128,
    verify_elapsed_us: u128,
    before: HttpSnapshot,
    after_write: HttpSnapshot,
    after_verify: HttpSnapshot,
}

async fn write_and_verify(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    delta_layout: bool,
    metrics: Option<&HttpMetrics>,
) -> Result<(Option<String>, Option<WriteObservation>), Box<dyn Error>> {
    let before = metrics.map(HttpMetrics::class_snapshot);
    let start = Instant::now();
    let db = Db::open(format!("{name}/index"), store.clone()).await?;
    let mut root_version = None;
    let mut checkpoint_id = String::new();
    let mut checkpoint_cuts = Vec::new();
    let mut published = 0_u32;
    let mut overlay: Vec<u32> = Vec::new();
    for cut in 1_u32..=32 {
        let value = cut.to_string();
        if delta_layout {
            if overlay.len() >= 8 {
                return Err("synthetic overlay exhausted".into());
            }
            let delta = Path::from(format!("{name}/delta/{cut}"));
            store
                .put_opts(&delta, "1".into(), PutMode::Create.into())
                .await?;
            let mode = match root_version.take() {
                Some(v) => PutMode::Update(v),
                None => PutMode::Create,
            };
            root_version = Some(
                store
                    .put_opts(
                        &Path::from(format!("{name}/root")),
                        format!("{cut}:{checkpoint_id}").into(),
                        mode.into(),
                    )
                    .await?
                    .into(),
            );
            overlay.push(cut);
            assert_eq!(overlay.last(), Some(&cut));
            if cut % 8 == 0 && cut < 32 {
                let mut batch = WriteBatch::new();
                batch.put(b"value", value.as_bytes());
                batch.put(b"_meta/applied_cut", value.as_bytes());
                db.write(batch).await?.await_durable().await?;
                let ckpt = db
                    .create_checkpoint(
                        slatedb::config::CheckpointScope::All,
                        &slatedb::config::CheckpointOptions::default(),
                    )
                    .await?;
                checkpoint_id = ckpt.id.to_string();
                let version = root_version.take().ok_or("missing synthetic root")?;
                root_version = Some(
                    store
                        .put_opts(
                            &Path::from(format!("{name}/root")),
                            format!("{cut}:{}", ckpt.id).into(),
                            PutMode::Update(version).into(),
                        )
                        .await?
                        .into(),
                );
                checkpoint_cuts.push(cut);
                overlay.clear();
            }
        } else {
            root_version = Some(write_history_cut(&db, store, name, cut, root_version).await?);
        }
        published = cut;
    }
    let key = if delta_layout { "value" } else { "cut/32" };
    let checkpoint_value = if delta_layout {
        b"24".as_slice()
    } else {
        b"32".as_slice()
    };
    // The one-process diagnostic also checks its still-open writer before closing.
    if metrics.is_none() {
        assert_eq!(db.get(key).await?.as_deref(), Some(checkpoint_value));
        if !delta_layout {
            assert_eq!(db.get("cut/8").await?.as_deref(), Some(b"8".as_slice()));
        }
    }
    db.close().await?;
    let write_elapsed_us = start.elapsed().as_micros();
    let after_write = metrics.map(HttpMetrics::class_snapshot);
    assert_eq!(published, 32);
    let expected_checkpoints: &[u32] = if delta_layout { &[8, 16, 24] } else { &[] };
    assert_eq!(checkpoint_cuts, expected_checkpoints);
    assert_eq!(overlay.len(), if delta_layout { 8 } else { 0 });
    let verify_start = Instant::now();
    let reopened = Db::open(format!("{name}/index"), store.clone()).await?;
    assert_eq!(reopened.get(key).await?.as_deref(), Some(checkpoint_value));
    let root = store
        .get(&Path::from(format!("{name}/root")))
        .await?
        .bytes()
        .await?;
    let root = std::str::from_utf8(&root)?;
    let mut registered_checkpoint = None;
    if delta_layout {
        let (root_cut, checkpoint) = root.split_once(':').ok_or("invalid synthetic root")?;
        assert_eq!(root_cut, "32");
        assert_eq!(checkpoint, checkpoint_id);
        registered_checkpoint = Some(checkpoint.to_owned());
        let mut reconstructed = 0_u32;
        for cut in 1_u32..=32 {
            let stored = store
                .get(&Path::from(format!("{name}/delta/{cut}")))
                .await?
                .bytes()
                .await?;
            let increment = std::str::from_utf8(&stored)?.parse::<u32>()?;
            reconstructed = reconstructed.checked_add(increment).ok_or("sum overflow")?;
            assert_eq!(reconstructed, cut);
        }
        assert_eq!(reconstructed, 32);
    } else {
        assert_eq!(root, "32");
        for cut in 1_u32..=32 {
            assert_eq!(
                reopened.get(format!("cut/{cut}")).await?.as_deref(),
                Some(cut.to_string().as_bytes())
            );
        }
    }
    reopened.close().await?;
    let observation = metrics.map(|metrics| WriteObservation {
        write_elapsed_us,
        verify_elapsed_us: verify_start.elapsed().as_micros(),
        before: before.expect("measurement start was sampled"),
        after_write: after_write.expect("writer close was sampled"),
        after_verify: metrics.class_snapshot(),
    });
    Ok((registered_checkpoint, observation))
}

async fn exercise(
    inner: Arc<dyn ObjectStore>,
    delta_layout: bool,
    metrics: Option<&HttpMetrics>,
) -> Result<(), Box<dyn Error>> {
    let counts = Arc::new(Counts::default());
    let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
        inner,
        counts: counts.clone(),
    });
    let (kind, checkpoints) = if delta_layout {
        ("delta", "8,16,24")
    } else {
        ("history", "none")
    };
    let name = &format!("synthetic-{kind}");
    let (registered_checkpoint, observation) =
        write_and_verify(&store, name, delta_layout, metrics).await?;
    // Freeze both layouts at the same lifecycle boundary, before delta-only
    // recovery and negative controls. Background work may cross this boundary.
    let baseline = [
        counts.puts.load(Ordering::Relaxed),
        counts.put_ok.load(Ordering::Relaxed),
        counts.put_bytes.load(Ordering::Relaxed),
        counts.put_ok_bytes.load(Ordering::Relaxed),
        counts.gets.load(Ordering::Relaxed),
        counts.get_ok.load(Ordering::Relaxed),
        counts.get_range_bytes.load(Ordering::Relaxed),
        counts.lists.load(Ordering::Relaxed),
        counts.deletes.load(Ordering::Relaxed),
        counts.copies.load(Ordering::Relaxed),
        counts.multiparts.load(Ordering::Relaxed),
    ];
    if delta_layout {
        // Recovery must use the registered checkpoint, not pre-checkpoint deltas.
        store.delete(&Path::from(format!("{name}/delta/1"))).await?;
        let checkpoint = registered_checkpoint
            .as_deref()
            .ok_or("missing registered checkpoint")?;
        recover_checkpoint(store.clone(), name, checkpoint, "recovered-index", false).await?;
        // The paired read phase promises every logical cut remains available.
        store
            .put_opts(
                &Path::from(format!("{name}/delta/1")),
                "1".into(),
                PutMode::Create.into(),
            )
            .await?;
        for cut in [27_u32, 32] {
            let path = Path::from(format!("{name}/delta/{cut}"));
            store.delete(&path).await?;
            let target = format!("recovered-missing-{cut}");
            let error = recover_checkpoint(store.clone(), name, checkpoint, &target, false)
                .await
                .expect_err("missing trailing delta must fail");
            match error.downcast_ref::<slatedb::object_store::Error>() {
                Some(slatedb::object_store::Error::NotFound { path, .. })
                    if path.ends_with(&format!("{name}/delta/{cut}")) => {}
                _ => return Err(error),
            }
            store
                .put_opts(&path, "1".into(), PutMode::Create.into())
                .await?;
        }
        let path = Path::from(format!("{name}/delta/27"));
        for bad_increment in ["0", "2"] {
            store.put(&path, bad_increment.into()).await?;
            let target = format!("recovered-bad-{bad_increment}");
            let error = recover_checkpoint(store.clone(), name, checkpoint, &target, false)
                .await
                .expect_err("omitted or doubled increment must fail");
            assert_eq!(error.to_string(), "synthetic replay count mismatch");
        }
        store.put(&path, "1".into()).await?;
    }
    let puts = counts.puts.load(Ordering::Relaxed);
    let put_ok = counts.put_ok.load(Ordering::Relaxed);
    let gets = counts.gets.load(Ordering::Relaxed);
    let get_ok = counts.get_ok.load(Ordering::Relaxed);
    assert_eq!(
        counts.multiparts.load(Ordering::Relaxed),
        0,
        "multipart payloads not measured"
    );
    println!("SYNTHETIC-BASELINE layout={name} updates=32 object_put_calls={} object_put_success={} attempted_put_bytes={} successful_put_bytes={} object_get_calls={} object_get_success={} advertised_get_bytes={} list_calls={} delete_stream_calls={} copy_calls={} multipart_starts={}", baseline[0], baseline[1], baseline[2], baseline[3], baseline[4], baseline[5], baseline[6], baseline[7], baseline[8], baseline[9], baseline[10]);
    println!("SYNTHETIC layout={name} updates=32 object_put_calls={puts} object_put_success={put_ok} attempted_put_bytes={} successful_put_bytes={} object_get_calls={gets} object_get_success={get_ok} advertised_get_bytes={} list_calls={} delete_stream_calls={} copy_calls={} multipart_starts=0", counts.put_bytes.load(Ordering::Relaxed), counts.put_ok_bytes.load(Ordering::Relaxed), counts.get_range_bytes.load(Ordering::Relaxed), counts.lists.load(Ordering::Relaxed), counts.deletes.load(Ordering::Relaxed), counts.copies.load(Ordering::Relaxed));
    if let Some(observation) = observation {
        println!("PAIRED-WRITE layout={kind} published=32 retained=32 checkpoints={checkpoints} elapsed_us={}", observation.write_elapsed_us);
        report_paired_http(kind, "write", observation.before, observation.after_write)?;
    }
    Ok(())
}

pub(crate) async fn guarded_paired_write(
    inner: Arc<dyn ObjectStore>,
    metrics: &HttpMetrics,
) -> Result<String, Box<dyn Error>> {
    let mut report = String::new();
    for (kind, checkpoints, delta) in [("delta", "8,16,24", true), ("history", "none", false)] {
        let name = format!("synthetic-{kind}");
        let (_, observation) = write_and_verify(&inner, &name, delta, Some(metrics)).await?;
        let observation = observation.ok_or("missing synthetic HTTP observations")?;
        writeln!(report, "SYNTHETIC-WRITE layout={kind} published=32 retained=32 checkpoints={checkpoints} write_elapsed_us={} verify_elapsed_us={}", observation.write_elapsed_us, observation.verify_elapsed_us)?;
        for (phase, before, after) in [
            ("write", observation.before, observation.after_write),
            ("verify", observation.after_write, observation.after_verify),
        ] {
            report_http_delta(before, after, |row| {
                writeln!(report, "SYNTHETIC {kind} {phase} {row}")?;
                Ok(())
            })?;
        }
    }
    Ok(report)
}

/// Four independent historical reads at the same published cut and retention
/// obligation. This is a diagnostic read mix, not a production layout vote.
pub async fn paired_read(
    inner: Arc<dyn ObjectStore>,
    kind: &str,
    metrics: &crate::http_metrics::HttpMetrics,
) -> Result<(), Box<dyn Error>> {
    let (name, delta) = match kind {
        "delta" => ("synthetic-delta", true),
        "history" => ("synthetic-history", false),
        _ => return Err("invalid paired layout".into()),
    };
    let before_preflight = metrics.class_snapshot();
    verify_paired_retention(&inner, name, delta).await?;
    let before_read = metrics.class_snapshot();
    let counts = Arc::new(Counts::default());
    let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
        inner,
        counts: counts.clone(),
    });
    let start = std::time::Instant::now();
    let db = Db::open(format!("{name}/index"), store.clone()).await?;
    read_schedule(&db, &store, name, delta).await?;
    db.close().await?;
    let elapsed = start.elapsed().as_micros();
    let after_read = metrics.class_snapshot();
    println!("PAIRED-READ layout={kind} root=32 retained=32 queries=4 elapsed_us={elapsed} object_get_calls={} object_get_success={} advertised_get_bytes={} object_put_calls={} list_calls={} delete_stream_calls={} copy_calls={} multipart_starts={}", counts.gets.load(Ordering::Relaxed), counts.get_ok.load(Ordering::Relaxed), counts.get_range_bytes.load(Ordering::Relaxed), counts.puts.load(Ordering::Relaxed), counts.lists.load(Ordering::Relaxed), counts.deletes.load(Ordering::Relaxed), counts.copies.load(Ordering::Relaxed), counts.multiparts.load(Ordering::Relaxed));
    for (phase, before, after) in [
        ("preflight", before_preflight, before_read),
        ("read", before_read, after_read),
    ] {
        report_paired_http(kind, phase, before, after)?;
    }
    Ok(())
}

fn report_paired_http(
    kind: &str,
    phase: &str,
    before: HttpSnapshot,
    after: HttpSnapshot,
) -> Result<(), Box<dyn Error>> {
    report_http_delta(before, after, |row| {
        let fields = row
            .strip_prefix("HTTP_CLASS ")
            .ok_or("invalid class record")?;
        println!("PAIRED-HTTP layout={kind} phase={phase} {fields}");
        Ok(())
    })
}

fn report_http_delta(
    before: HttpSnapshot,
    after: HttpSnapshot,
    mut report: impl FnMut(&str) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    for (index, class) in http_metrics::CLASS_NAMES.into_iter().enumerate() {
        let difference = after[index]
            .checked_difference(before[index])
            .ok_or("paired HTTP counter regressed")?;
        report(&http_metrics::format_class(class, difference))?;
    }
    Ok(())
}

async fn verify_paired_retention(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    delta: bool,
) -> Result<(), Box<dyn Error>> {
    let db = Db::open(format!("{name}/index"), store.clone()).await?;
    for cut in 1_u32..=32 {
        if delta {
            let value = store
                .get(&Path::from(format!("{name}/delta/{cut}")))
                .await?
                .bytes()
                .await?;
            if value.as_ref() != b"1" {
                return Err("missing or invalid retained increment".into());
            }
        } else {
            let value = db
                .get(format!("cut/{cut}"))
                .await?
                .ok_or("missing retained history cut")?;
            if value.as_ref() != cut.to_string().as_bytes() {
                return Err("invalid retained history cut".into());
            }
        }
    }
    db.close().await?;
    Ok(())
}

async fn read_schedule(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    name: &str,
    delta: bool,
) -> Result<(), Box<dyn Error>> {
    for cut in [8_u32, 16, 24, 32] {
        let root = store
            .get(&Path::from(format!("{name}/root")))
            .await?
            .bytes()
            .await?;
        let root = std::str::from_utf8(&root)?;
        if delta {
            let (published, checkpoint) = root.split_once(':').ok_or("invalid delta root")?;
            if published != "32" || uuid::Uuid::parse_str(checkpoint).is_err() {
                return Err("unexpected delta root".into());
            }
        } else if root != "32" {
            return Err("unexpected history root".into());
        }
        let result = if delta {
            let mut total = 0_u32;
            for epoch in 1..=cut {
                let bytes = store
                    .get(&Path::from(format!("{name}/delta/{epoch}")))
                    .await?
                    .bytes()
                    .await?;
                let n = std::str::from_utf8(&bytes)?.parse::<u32>()?;
                total = total.checked_add(n).ok_or("paired sum overflow")?;
            }
            total
        } else {
            let bytes = db
                .get(format!("cut/{cut}"))
                .await?
                .ok_or("missing retained history cut")?;
            std::str::from_utf8(&bytes)?.parse::<u32>()?
        };
        if result != cut {
            return Err("paired read differs from expected cut".into());
        }
    }
    Ok(())
}

async fn write_history_cut(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    name: &str,
    cut: u32,
    previous: Option<UpdateVersion>,
) -> Result<UpdateVersion, Box<dyn Error>> {
    stage_history_cut(db, cut).await?;
    publish_history_cut(store, name, cut, previous).await
}

async fn stage_history_cut(db: &Db, cut: u32) -> Result<(), Box<dyn Error>> {
    let value = cut.to_string();
    let mut batch = WriteBatch::new();
    batch.put(format!("cut/{cut}"), value.as_bytes());
    batch.put(b"_meta/applied_cut", value.as_bytes());
    db.write(batch).await?.await_durable().await?;
    Ok(())
}

async fn publish_history_cut(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    cut: u32,
    previous: Option<UpdateVersion>,
) -> Result<UpdateVersion, Box<dyn Error>> {
    let mode = previous.map_or(PutMode::Create, PutMode::Update);
    Ok(store
        .put_opts(
            &Path::from(format!("{name}/root")),
            cut.to_string().into(),
            mode.into(),
        )
        .await?
        .into())
}

pub async fn history_crash(
    store: Arc<dyn ObjectStore>,
    post_cas: bool,
) -> Result<(), Box<dyn Error>> {
    let name = "synthetic-history";
    let db = Db::open(format!("{name}/index"), store.clone()).await?;
    let mut version = None;
    for cut in 1..=26 {
        version = Some(write_history_cut(&db, &store, name, cut, version).await?);
    }
    stage_history_cut(&db, 27).await?;
    if post_cas {
        publish_history_cut(&store, name, 27, version).await?;
    }
    println!("READY");
    io::stdout().flush()?;
    std::future::pending::<()>().await;
    Ok(())
}

pub async fn history_crash_recover(
    store: Arc<dyn ObjectStore>,
    expected: u32,
    bad: bool,
) -> Result<(), Box<dyn Error>> {
    let name = "synthetic-history";
    if expected != 26 && expected != 27 {
        return Err("invalid expected cut".into());
    }
    let path = Path::from(format!("{name}/root"));
    let result = store.get(&path).await?;
    let mut version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    let body = result.bytes().await?;
    let root: u32 = std::str::from_utf8(&body)?.parse()?;
    if root != expected {
        return Err("wrong published cut after crash".into());
    }
    let db = Db::open(format!("{name}/index"), store.clone()).await?;
    let selected = if bad { 27 } else { root };
    let value = db
        .get(format!("cut/{selected}"))
        .await?
        .ok_or("missing selected value")?;
    if value.as_ref() != expected.to_string().as_bytes() {
        return Err("negative-control: unpublished history became visible".into());
    }
    if db.get("cut/27").await?.as_deref() != Some(b"27".as_slice())
        || db.get("_meta/applied_cut").await?.as_deref() != Some(b"27".as_slice())
    {
        return Err("durable staged cut missing".into());
    }
    if bad {
        return Err("negative-control unexpectedly matched".into());
    }
    if expected == 26 {
        version = publish_history_cut(&store, name, 27, Some(version)).await?;
    }
    write_history_cut(&db, &store, name, 28, Some(version)).await?;
    db.close().await?;
    let reopened = Db::open(format!("{name}/index"), store.clone()).await?;
    if reopened.get("cut/28").await?.as_deref() != Some(b"28".as_slice())
        || reopened.get("_meta/applied_cut").await?.as_deref() != Some(b"28".as_slice())
        || store.get(&path).await?.bytes().await?.as_ref() != b"28"
    {
        return Err("writable progress was not durable".into());
    }
    reopened.close().await?;
    println!("PURE-HISTORY-RECOVERED visible={expected} progressed=28");
    Ok(())
}

async fn recover_checkpoint(
    store: Arc<dyn ObjectStore>,
    name: &str,
    checkpoint_id: &str,
    target_name: &str,
    crash_during_replay: bool,
) -> Result<(), Box<dyn Error>> {
    let mut before_ready = || Ok(());
    recover_checkpoint_with_ready_hook(
        store,
        name,
        checkpoint_id,
        target_name,
        crash_during_replay,
        &mut before_ready,
    )
    .await
}

async fn recover_checkpoint_with_ready_hook(
    store: Arc<dyn ObjectStore>,
    name: &str,
    checkpoint_id: &str,
    target_name: &str,
    crash_during_replay: bool,
    before_ready: &mut dyn FnMut() -> io::Result<()>,
) -> Result<(), Box<dyn Error>> {
    let source = format!("{name}/index");
    let target = format!("{name}/{target_name}");
    let checkpoint = uuid::Uuid::parse_str(checkpoint_id)?;
    let admin = slatedb::admin::AdminBuilder::new(target.clone(), store.clone()).build();
    admin
        .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
            source, checkpoint,
        ))
        .build()
        .await?;
    let recovered = Db::open(target.clone(), store.clone()).await?;
    let applied = recovered
        .get(b"_meta/applied_cut")
        .await?
        .ok_or("missing checkpoint cut")?;
    let applied: u32 = std::str::from_utf8(&applied)?.parse()?;
    assert_eq!(applied, 24);
    assert_eq!(
        recovered.get(b"value").await?.as_deref(),
        Some(b"24".as_slice())
    );
    replay_trailing(
        &store,
        name,
        &recovered,
        false,
        crash_during_replay,
        before_ready,
    )
    .await?;
    recovered.close().await?;
    let reopened = Db::open(target, store).await?;
    assert_eq!(
        reopened.get(b"value").await?.as_deref(),
        Some(b"32".as_slice())
    );
    assert_eq!(
        reopened.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"32".as_slice())
    );
    reopened.close().await?;
    Ok(())
}

async fn replay_trailing(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    recovered: &Db,
    replay_from_checkpoint: bool,
    crash_during_replay: bool,
    before_ready: &mut dyn FnMut() -> io::Result<()>,
) -> Result<(), Box<dyn Error>> {
    let applied = recovered
        .get(b"_meta/applied_cut")
        .await?
        .ok_or("missing applied cut")?;
    let applied: u32 = std::str::from_utf8(&applied)?.parse()?;
    let total = recovered
        .get(b"value")
        .await?
        .ok_or("missing replay value")?;
    let mut total: u32 = std::str::from_utf8(&total)?.parse()?;
    let first = if replay_from_checkpoint {
        25
    } else {
        applied.checked_add(1).ok_or("cut overflow")?
    };
    for cut in first..=32 {
        let delta = store
            .get(&Path::from(format!("{name}/delta/{cut}")))
            .await?
            .bytes()
            .await?;
        let increment = std::str::from_utf8(&delta)?.parse::<u32>()?;
        total = total.checked_add(increment).ok_or("sum overflow")?;
        if !replay_from_checkpoint && total != cut {
            return Err("synthetic replay count mismatch".into());
        }
        let mut batch = WriteBatch::new();
        batch.put(b"value", total.to_string().as_bytes());
        batch.put(b"_meta/applied_cut", cut.to_string().as_bytes());
        recovered.write(batch).await?.await_durable().await?;
        if crash_during_replay && cut == 27 {
            before_ready()?;
            println!("READY");
            io::stdout().flush()?;
            std::future::pending::<()>().await;
        }
    }
    if replay_from_checkpoint {
        assert_eq!(total, 35);
        return Err("negative-control: replayed increments produced 35 instead of 32".into());
    }
    Ok(())
}

const GUARDED_REPLAY_TARGET: &str = "replay-interrupted";

pub(crate) async fn guarded_replay_crash_with_ready_hook(
    store: Arc<dyn ObjectStore>,
    before_ready: impl FnMut() -> io::Result<()>,
) -> Result<(), Box<dyn Error>> {
    write_and_verify(&store, "synthetic-delta", true, None).await?;
    crash_replay_with_ready_hook(store, GUARDED_REPLAY_TARGET, before_ready).await
}

pub(crate) async fn guarded_resume_replay(
    store: Arc<dyn ObjectStore>,
    observe: impl FnMut(&'static str),
) -> Result<(), Box<dyn Error>> {
    resume_replay_observed(store, GUARDED_REPLAY_TARGET, false, observe).await?;
    println!("SYNTHETIC-REPLAY-RECOVERED resumed=27 completed=32 writable=37");
    Ok(())
}

pub async fn crash_replay(store: Arc<dyn ObjectStore>, target: &str) -> Result<(), Box<dyn Error>> {
    crash_replay_with_ready_hook(store, target, || Ok(())).await
}

async fn crash_replay_with_ready_hook(
    store: Arc<dyn ObjectStore>,
    target: &str,
    mut before_ready: impl FnMut() -> io::Result<()>,
) -> Result<(), Box<dyn Error>> {
    let root = store
        .get(&Path::from("synthetic-delta/root"))
        .await?
        .bytes()
        .await?;
    let root = std::str::from_utf8(&root)?;
    let (cut, checkpoint) = root.split_once(':').ok_or("invalid synthetic root")?;
    if cut != "32" {
        return Err("unexpected synthetic root cut".into());
    }
    recover_checkpoint_with_ready_hook(
        store,
        "synthetic-delta",
        checkpoint,
        target,
        true,
        &mut before_ready,
    )
    .await
}

pub async fn resume_replay(
    store: Arc<dyn ObjectStore>,
    target: &str,
    bad: bool,
) -> Result<(), Box<dyn Error>> {
    resume_replay_observed(store, target, bad, |_| {}).await?;
    println!("REPLAY-RECOVERED");
    Ok(())
}

async fn resume_replay_observed(
    store: Arc<dyn ObjectStore>,
    target: &str,
    bad: bool,
    mut observe: impl FnMut(&'static str),
) -> Result<(), Box<dyn Error>> {
    let path = format!("synthetic-delta/{target}");
    let reopened = Db::open(path.clone(), store.clone()).await?;
    assert_eq!(
        reopened.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"27".as_slice())
    );
    assert_eq!(
        reopened.get(b"value").await?.as_deref(),
        Some(b"27".as_slice())
    );
    observe("restore");
    let mut before_ready = || Ok(());
    replay_trailing(
        &store,
        "synthetic-delta",
        &reopened,
        bad,
        false,
        &mut before_ready,
    )
    .await?;
    reopened.close().await?;
    let writable = Db::open(path.clone(), store.clone()).await?;
    let value = writable
        .get(b"value")
        .await?
        .ok_or("missing replay value")?;
    let value: u32 = std::str::from_utf8(&value)?.parse()?;
    assert_eq!(value, 32);
    assert_eq!(
        writable.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"32".as_slice())
    );
    observe("advance");
    let mut batch = WriteBatch::new();
    batch.put(
        b"value",
        value.checked_add(5).ok_or("sum overflow")?.to_string(),
    );
    writable.write(batch).await?.await_durable().await?;
    writable.close().await?;
    let check = Db::open(path, store).await?;
    assert_eq!(
        check.get(b"value").await?.as_deref(),
        Some(b"37".as_slice())
    );
    assert_eq!(
        check.get(b"_meta/applied_cut").await?.as_deref(),
        Some(b"32".as_slice())
    );
    check.close().await?;
    observe("verify");
    Ok(())
}

async fn check_instrumentation(inner: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    let counts = Arc::new(Counts::default());
    let check: Arc<dyn ObjectStore> = Arc::new(CountingStore {
        inner,
        counts: counts.clone(),
    });
    let path = Path::from("instrumentation-check");
    check
        .put_opts(&path, "abc".into(), PutMode::Create.into())
        .await?;
    assert!(check
        .put_opts(&path, "xyz".into(), PutMode::Create.into())
        .await
        .is_err());
    assert_eq!(check.get(&path).await?.bytes().await?.as_ref(), b"abc");
    assert_eq!(
        (
            counts.puts.load(Ordering::Relaxed),
            counts.put_ok.load(Ordering::Relaxed),
            counts.put_bytes.load(Ordering::Relaxed),
            counts.put_ok_bytes.load(Ordering::Relaxed)
        ),
        (2, 1, 6, 3)
    );
    assert_eq!(
        (
            counts.gets.load(Ordering::Relaxed),
            counts.get_ok.load(Ordering::Relaxed),
            counts.get_range_bytes.load(Ordering::Relaxed)
        ),
        (1, 1, 3)
    );
    let copied = Path::from("instrumentation-check-copy");
    check.copy(&path, &copied).await?;
    let mut listing = check.list(Some(&path));
    while let Some(item) = listing.next().await {
        item?;
    }
    check.delete(&copied).await?;
    assert_eq!(
        (
            counts.copies.load(Ordering::Relaxed),
            counts.lists.load(Ordering::Relaxed),
            counts.deletes.load(Ordering::Relaxed)
        ),
        (1, 1, 1)
    );
    Ok(())
}

pub async fn run(inner: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    check_instrumentation(inner.clone()).await?;
    exercise(inner.clone(), true, None).await?;
    exercise(inner, false, None).await
}

pub async fn paired_write(
    inner: Arc<dyn ObjectStore>,
    kind: &str,
    metrics: &HttpMetrics,
) -> Result<(), Box<dyn Error>> {
    let delta = match kind {
        "delta" => true,
        "history" => false,
        _ => return Err("invalid paired layout".into()),
    };
    if delta {
        check_instrumentation(inner.clone()).await?;
    }
    exercise(inner, delta, Some(metrics)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn guarded_replay_resumes_non_idempotent_increments_after_cut_27() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        for cut in 25..=32 {
            store
                .put(
                    &Path::from(format!("synthetic-delta/delta/{cut}")),
                    "1".into(),
                )
                .await
                .unwrap();
        }
        for target in [GUARDED_REPLAY_TARGET, "replay-negative"] {
            let db = Db::open(format!("synthetic-delta/{target}"), store.clone())
                .await
                .unwrap();
            let mut batch = WriteBatch::new();
            batch.put(b"_meta/applied_cut", "27");
            batch.put(b"value", "27");
            db.write(batch)
                .await
                .unwrap()
                .await_durable()
                .await
                .unwrap();
            db.close().await.unwrap();
        }
        let mut phases = Vec::new();
        guarded_resume_replay(store.clone(), |phase| phases.push(phase))
            .await
            .unwrap();
        assert_eq!(phases, ["restore", "advance", "verify"]);
        let mut rejected_phases = Vec::new();
        let error = resume_replay_observed(store, "replay-negative", true, |phase| {
            rejected_phases.push(phase)
        })
        .await
        .unwrap_err();
        assert_eq!(rejected_phases, ["restore"]);
        assert_eq!(
            error.to_string(),
            "negative-control: replayed increments produced 35 instead of 32"
        );
    }

    #[tokio::test]
    async fn guarded_write_verifies_each_layout_without_destructive_controls() {
        let counts = Arc::new(Counts::default());
        let store: Arc<dyn ObjectStore> = Arc::new(CountingStore {
            inner: Arc::new(InMemory::new()),
            counts: counts.clone(),
        });
        let metrics = HttpMetrics::default();
        let report = guarded_paired_write(store.clone(), &metrics).await.unwrap();
        let mut lines = report.lines();
        for (kind, checkpoints) in [("delta", "8,16,24"), ("history", "none")] {
            assert!(lines.next().unwrap().starts_with(&format!(
                "SYNTHETIC-WRITE layout={kind} published=32 retained=32 checkpoints={checkpoints} write_elapsed_us="
            )));
            for phase in ["write", "verify"] {
                for class in http_metrics::CLASS_NAMES {
                    assert!(lines.next().unwrap().starts_with(&format!(
                        "SYNTHETIC {kind} {phase} HTTP_CLASS class={class} "
                    )));
                }
            }
            verify_paired_retention(&store, &format!("synthetic-{kind}"), kind == "delta")
                .await
                .unwrap();
        }
        assert_eq!(lines.next(), None);
        assert_eq!(counts.copies.load(Ordering::Relaxed), 0);
        assert_eq!(counts.deletes.load(Ordering::Relaxed), 0);
        assert_eq!(counts.multiparts.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn paired_schedule_requires_all_retained_history_and_exact_results() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let metrics = HttpMetrics::default();
        paired_write(store.clone(), "delta", &metrics)
            .await
            .unwrap();
        paired_write(store.clone(), "history", &metrics)
            .await
            .unwrap();
        paired_read(
            store.clone(),
            "delta",
            &crate::http_metrics::HttpMetrics::default(),
        )
        .await
        .unwrap();
        paired_read(
            store.clone(),
            "history",
            &crate::http_metrics::HttpMetrics::default(),
        )
        .await
        .unwrap();
        store
            .delete(&Path::from("synthetic-delta/delta/1"))
            .await
            .unwrap();
        assert!(paired_read(
            store.clone(),
            "delta",
            &crate::http_metrics::HttpMetrics::default()
        )
        .await
        .is_err());
        store
            .put(&Path::from("synthetic-delta/delta/1"), "2".into())
            .await
            .unwrap();
        assert!(paired_read(
            store.clone(),
            "delta",
            &crate::http_metrics::HttpMetrics::default()
        )
        .await
        .is_err());
        let db = Db::open("synthetic-history/index", store.clone())
            .await
            .unwrap();
        db.put("cut/17", "99")
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        db.close().await.unwrap();
        assert!(paired_read(
            store,
            "history",
            &crate::http_metrics::HttpMetrics::default()
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn synthetic_delta_restores_checkpoint_with_a_missing_old_delta() {
        exercise(Arc::new(InMemory::new()), true, None)
            .await
            .unwrap();
    }
}
