use crate::{
    count::{CountingStore, Counts},
    http_metrics::{self, HttpMetrics},
};
use futures_util::StreamExt;
use slatedb::config::{ReadOptions, ScanOptions, Settings};
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use slatedb::{Db, DbReader, DbReaderMode, WriteBatch};
use std::{
    error::Error,
    fmt::Write as _,
    future::Future,
    io::{self, Write},
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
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
    owned_lifecycle: bool,
) -> Result<(Option<String>, Option<WriteObservation>), Box<dyn Error>> {
    let before = metrics.map(HttpMetrics::class_snapshot);
    let start = Instant::now();
    let db = open_profile_db(format!("{name}/index"), store.clone(), owned_lifecycle).await?;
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
    let reopened = open_profile_db(format!("{name}/index"), store.clone(), owned_lifecycle).await?;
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

fn synthetic_profile_settings(owned_lifecycle: bool) -> Settings {
    let mut settings = Settings {
        manifest_poll_interval: Duration::from_secs(1),
        ..Settings::default()
    };
    // Bounded retention fixtures own checkpoints and GC explicitly; paired
    // qualification workers retain SlateDB's default background lifecycle.
    if owned_lifecycle {
        settings.compactor_options = None;
        settings.garbage_collector_options = None;
    }
    settings
}

async fn open_profile_db(
    path: String,
    store: Arc<dyn ObjectStore>,
    owned_lifecycle: bool,
) -> Result<Db, Box<dyn Error>> {
    let builder =
        Db::builder(path, store).with_settings(synthetic_profile_settings(owned_lifecycle));
    Ok(if owned_lifecycle {
        builder.with_db_cache_disabled().build().await?
    } else {
        builder.build().await?
    })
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
        write_and_verify(&store, name, delta_layout, metrics, false).await?;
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
        let (_, observation) = write_and_verify(&inner, &name, delta, Some(metrics), false).await?;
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

/// The bounded retention fixture is intentionally separate from the paired
/// all-history baseline above. Its root is the authority for which cuts a
/// caller may read; physical keys/checkpoints alone never grant retention.
#[derive(Clone, Debug, PartialEq, Eq)]
struct RetentionRoot {
    pinned: Option<u32>,
    recent: Vec<u32>,
    checkpoint24: Option<uuid::Uuid>,
    checkpoint32: Option<uuid::Uuid>,
}

impl RetentionRoot {
    fn bounded_history() -> Self {
        Self {
            pinned: Some(24),
            recent: vec![29, 30, 31, 32],
            checkpoint24: None,
            checkpoint32: None,
        }
    }

    fn bounded_hybrid(checkpoint24: uuid::Uuid, checkpoint32: uuid::Uuid) -> Self {
        Self {
            pinned: Some(24),
            recent: vec![29, 30, 31, 32],
            checkpoint24: Some(checkpoint24),
            checkpoint32: Some(checkpoint32),
        }
    }

    fn encode(&self) -> String {
        let pinned = self
            .pinned
            .map_or_else(|| "none".to_owned(), |cut| cut.to_string());
        let recent = self
            .recent
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let checkpoint24 = self
            .checkpoint24
            .map_or_else(|| "none".to_owned(), |id| id.to_string());
        let checkpoint32 = self
            .checkpoint32
            .map_or_else(|| "none".to_owned(), |id| id.to_string());
        format!(
            "retained-v1;latest=32;pinned={pinned};recent={recent};checkpoint24={checkpoint24};checkpoint32={checkpoint32}"
        )
    }

    fn parse(raw: &str) -> Result<Self, Box<dyn Error>> {
        let mut fields = raw.split(';');
        if fields.next() != Some("retained-v1")
            || fields.next() != Some("latest=32")
            || fields.next().is_none()
            || fields.next().is_none()
            || fields.next().is_none()
            || fields.next().is_none()
            || fields.next().is_some()
        {
            return Err("invalid bounded retention root".into());
        }
        let mut fields = raw.split(';').skip(2);
        let pinned = parse_optional_cut(
            fields
                .next()
                .and_then(|field| field.strip_prefix("pinned="))
                .ok_or("invalid bounded retention pin")?,
        )?;
        let recent_field = fields
            .next()
            .and_then(|field| field.strip_prefix("recent="))
            .ok_or("invalid bounded retention window")?;
        let recent = recent_field
            .split(',')
            .map(str::parse::<u32>)
            .collect::<Result<Vec<_>, _>>()?;
        let checkpoint24 = parse_optional_checkpoint(
            fields
                .next()
                .and_then(|field| field.strip_prefix("checkpoint24="))
                .ok_or("invalid checkpoint-24 reference")?,
        )?;
        let checkpoint32 = parse_optional_checkpoint(
            fields
                .next()
                .and_then(|field| field.strip_prefix("checkpoint32="))
                .ok_or("invalid checkpoint-32 reference")?,
        )?;
        if recent.is_empty() || recent.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err("invalid bounded retention window".into());
        }
        Ok(Self {
            pinned,
            recent,
            checkpoint24,
            checkpoint32,
        })
    }

    fn validate_history(&self) -> Result<(), Box<dyn Error>> {
        if self == &Self::bounded_history() {
            Ok(())
        } else {
            Err("unexpected bounded history retention".into())
        }
    }

    fn validate_hybrid(&self) -> Result<(), Box<dyn Error>> {
        let full = self.pinned == Some(24)
            && self.recent == [29, 30, 31, 32]
            && self.checkpoint24.is_some()
            && self.checkpoint32.is_some();
        // The unpinned state still references cp24 as the replay base for the
        // recent cuts. The retired state drops that base only after the window.
        let released = self.pinned.is_none()
            && self.recent == [29, 30, 31, 32]
            && self.checkpoint24.is_some()
            && self.checkpoint32.is_some();
        let retired = self.pinned.is_none()
            && self.recent == [32]
            && self.checkpoint24.is_none()
            && self.checkpoint32.is_some();
        if full || released || retired {
            Ok(())
        } else {
            Err("unexpected bounded hybrid retention".into())
        }
    }

    fn retains(&self, cut: u32) -> bool {
        self.pinned == Some(cut) || self.recent.contains(&cut)
    }
}

fn parse_optional_cut(raw: &str) -> Result<Option<u32>, Box<dyn Error>> {
    if raw == "none" {
        Ok(None)
    } else {
        Ok(Some(raw.parse()?))
    }
}

fn parse_optional_checkpoint(raw: &str) -> Result<Option<uuid::Uuid>, Box<dyn Error>> {
    if raw == "none" {
        Ok(None)
    } else {
        Ok(Some(uuid::Uuid::parse_str(raw)?))
    }
}

async fn load_retention_root(
    store: &Arc<dyn ObjectStore>,
    name: &str,
) -> Result<(RetentionRoot, UpdateVersion), Box<dyn Error>> {
    let result = store.get(&Path::from(format!("{name}/root"))).await?;
    let version = UpdateVersion {
        e_tag: result.meta.e_tag.clone(),
        version: result.meta.version.clone(),
    };
    let body = result.bytes().await?;
    let root = RetentionRoot::parse(std::str::from_utf8(&body)?)?;
    Ok((root, version))
}

async fn cas_retention_root(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    expected: &str,
    root: &RetentionRoot,
) -> Result<(), Box<dyn Error>> {
    let path = Path::from(format!("{name}/root"));
    let current = store.get(&path).await?;
    let version = UpdateVersion {
        e_tag: current.meta.e_tag.clone(),
        version: current.meta.version.clone(),
    };
    let body = current.bytes().await?;
    if std::str::from_utf8(&body)? != expected {
        return Err("bounded retention root changed".into());
    }
    store
        .put_opts(&path, root.encode().into(), PutMode::Update(version).into())
        .await?;
    Ok(())
}

/// Writes all 32 synthetic cuts, then publishes the retained-cut contract
/// before removing the other history rows. `name` must be a run-owned prefix.
pub(crate) async fn write_bounded_history(
    store: Arc<dyn ObjectStore>,
    name: &str,
) -> Result<(), Box<dyn Error>> {
    write_and_verify(&store, name, false, None, true).await?;
    cas_retention_root(&store, name, "32", &RetentionRoot::bounded_history()).await?;

    let db = open_profile_db(format!("{name}/index"), store.clone(), true).await?;
    let mut batch = WriteBatch::new();
    for cut in 1_u32..=32 {
        if cut != 24 && !(29..=32).contains(&cut) {
            batch.delete(format!("cut/{cut}"));
        }
    }
    db.write(batch).await?.await_durable().await?;
    db.close().await?;
    let admin = slatedb::admin::AdminBuilder::new(format!("{name}/index"), store).build();
    admin
        .run_gc_once(slatedb::config::GarbageCollectorOptions::default())
        .await?;
    Ok(())
}

/// Reuses the 32-update hybrid fixture. It registers durable checkpoints for
/// cuts 24 and 32 in the root before pruning every delta except 25–31.
pub(crate) async fn write_bounded_hybrid(
    store: Arc<dyn ObjectStore>,
    name: &str,
) -> Result<(), Box<dyn Error>> {
    let (checkpoint24, _) = write_and_verify(&store, name, true, None, true).await?;
    let checkpoint24 =
        uuid::Uuid::parse_str(checkpoint24.as_deref().ok_or("missing cut-24 checkpoint")?)?;

    let db = open_profile_db(format!("{name}/index"), store.clone(), true).await?;
    let mut batch = WriteBatch::new();
    batch.put(b"value", b"32");
    batch.put(b"_meta/applied_cut", b"32");
    db.write(batch).await?.await_durable().await?;
    let checkpoint32 = db
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions {
                lifetime: None,
                source: None,
                name: Some("bounded-retention-32".to_owned()),
            },
        )
        .await?
        .id;
    db.close().await?;

    let admin = slatedb::admin::AdminBuilder::new(format!("{name}/index"), store.clone()).build();
    let checkpoints = admin.list_checkpoints(None).await?;
    if !checkpoints
        .iter()
        .any(|checkpoint| checkpoint.id == checkpoint24)
        || !checkpoints
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint32)
    {
        return Err("required hybrid checkpoint is not durable".into());
    }
    let old_root = format!("32:{checkpoint24}");
    let root = RetentionRoot::bounded_hybrid(checkpoint24, checkpoint32);
    cas_retention_root(&store, name, &old_root, &root).await?;

    // The root CAS above is the retention linearization point. Pruning before
    // it could leave a visible root without its promised data or checkpoint.
    for checkpoint in checkpoints {
        if checkpoint.id != checkpoint24 && checkpoint.id != checkpoint32 {
            admin.delete_checkpoint(checkpoint.id).await?;
        }
    }
    for cut in 1_u32..=32 {
        if !(25..=31).contains(&cut) {
            store
                .delete(&Path::from(format!("{name}/delta/{cut}")))
                .await?;
        }
    }
    admin
        .run_gc_once(slatedb::config::GarbageCollectorOptions::default())
        .await?;
    Ok(())
}

/// Counts current objects under this run's storage prefix after bounded
/// retention pruning/GC. The object limit keeps the diagnostic listing finite.
pub(crate) async fn measure_bounded_retained_bytes(
    store: Arc<dyn ObjectStore>,
    name: &str,
) -> Result<(u64, u64), Box<dyn Error>> {
    const MAX_OBJECTS: u64 = 1000;
    let prefix = Path::from(format!("{name}/"));
    let mut objects = store.list(Some(&prefix));
    let mut count = 0_u64;
    let mut bytes = 0_u64;
    while let Some(object) = objects.next().await {
        let object = match object {
            Ok(object) => object,
            Err(_) => return Err(retained_inventory_list_item_error()),
        };
        count = count
            .checked_add(1)
            .ok_or("retained object count overflow")?;
        if count > MAX_OBJECTS {
            return Err("bounded retention object listing limit exceeded".into());
        }
        let size = u64::try_from(object.size)?;
        bytes = bytes
            .checked_add(size)
            .ok_or("retained object byte count overflow")?;
    }
    Ok((count, bytes))
}

fn retained_inventory_list_item_error() -> Box<dyn Error> {
    println!("RETENTION-INVENTORY-ERROR category=list_item");
    Box::new(io::Error::other("retained inventory list item error"))
}

#[derive(Clone, Copy, Default)]
struct ReopenHttpCounts {
    attempts: u128,
    status_2xx: u128,
    status_4xx: u128,
    status_5xx: u128,
    transport_errors: u128,
    request_bytes: u128,
    response_bytes: u128,
    body_errors: u128,
    body_incomplete: u128,
    batch_requests: u128,
    batch_parts: u128,
}

fn reopen_http_counts(snapshots: &HttpSnapshot) -> ReopenHttpCounts {
    snapshots
        .iter()
        .fold(ReopenHttpCounts::default(), |mut total, row| {
            total.attempts += u128::from(row.attempts);
            total.status_2xx += u128::from(row.responses_2xx);
            total.status_4xx += u128::from(row.responses_4xx);
            total.status_5xx += u128::from(row.responses_5xx);
            total.transport_errors += u128::from(row.transport_errors);
            total.request_bytes += u128::from(row.request_bytes);
            total.response_bytes += u128::from(row.response_consumed_bytes);
            total.body_errors += u128::from(row.response_body_errors);
            total.body_incomplete += u128::from(row.response_body_incomplete);
            total.batch_requests += u128::from(row.blob_batch_requests);
            total.batch_parts += u128::from(row.blob_batch_delete_parts);
            total
        })
}

fn format_reopen_stage(
    layout: &str,
    stage: &str,
    outcome: &str,
    elapsed_us: u128,
    before: ReopenHttpCounts,
    after: ReopenHttpCounts,
) -> String {
    format!(
        "RETENTION-REOPEN-STAGE layout={layout} id={stage} outcome={outcome} elapsed_us={elapsed_us} attempts_before={} attempts_after={} status_2xx={} status_4xx={} status_5xx={} transport_errors={} request_bytes={} response_bytes={} response_body_errors={} response_body_incomplete={} batch_requests={} batch_parts={}\n",
        before.attempts,
        after.attempts,
        after.status_2xx - before.status_2xx,
        after.status_4xx - before.status_4xx,
        after.status_5xx - before.status_5xx,
        after.transport_errors - before.transport_errors,
        after.request_bytes - before.request_bytes,
        after.response_bytes - before.response_bytes,
        after.body_errors - before.body_errors,
        after.body_incomplete - before.body_incomplete,
        after.batch_requests - before.batch_requests,
        after.batch_parts - before.batch_parts,
    )
}

fn emit_reopen_stage(
    layout: &str,
    stage: &str,
    outcome: &str,
    elapsed_us: u128,
    before: ReopenHttpCounts,
    after: ReopenHttpCounts,
) {
    let marker = format_reopen_stage(layout, stage, outcome, elapsed_us, before, after);
    let mut output = io::stdout().lock();
    let _ = output.write_all(marker.as_bytes());
    let _ = output.flush();
}

pub(crate) async fn retention_reopen_stage<T, E, F>(
    metrics: &HttpMetrics,
    started: Instant,
    layout: &str,
    stage: &str,
    future: F,
) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
{
    let before = reopen_http_counts(&metrics.class_snapshot());
    emit_reopen_stage(
        layout,
        stage,
        "start",
        started.elapsed().as_micros(),
        before,
        before,
    );
    let result = future.await;
    let after = reopen_http_counts(&metrics.class_snapshot());
    emit_reopen_stage(
        layout,
        stage,
        if result.is_ok() { "pass" } else { "error" },
        started.elapsed().as_micros(),
        before,
        after,
    );
    result
}

pub(crate) async fn reopen_bounded_layout(
    store: Arc<dyn ObjectStore>,
    name: &str,
    hybrid: bool,
    metrics: &HttpMetrics,
) -> Result<(u128, u128, u128, u64, u64), Box<dyn Error>> {
    let layout = if hybrid { "hybrid" } else { "history" };
    let started = Instant::now();
    let root_response = retention_reopen_stage(metrics, started, layout, "root-get", async {
        Ok::<_, Box<dyn Error>>(store.get(&Path::from(format!("{name}/root"))).await?)
    })
    .await?;
    let root_bytes = retention_reopen_stage(metrics, started, layout, "root-body", async {
        Ok::<_, Box<dyn Error>>(root_response.bytes().await?)
    })
    .await?;
    let root = retention_reopen_stage(metrics, started, layout, "root-parse", async {
        Ok::<_, Box<dyn Error>>(RetentionRoot::parse(std::str::from_utf8(&root_bytes)?)?)
    })
    .await?;
    if hybrid {
        retention_reopen_stage(metrics, started, layout, "root-validate", async {
            root.validate_hybrid()?;
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
        let admin =
            slatedb::admin::AdminBuilder::new(format!("{name}/index"), store.clone()).build();
        retention_reopen_stage(metrics, started, layout, "checkpoint-precheck", async {
            let checkpoints = admin.list_checkpoints(None).await?;
            if [root.checkpoint24, root.checkpoint32]
                .into_iter()
                .flatten()
                .any(|id| !checkpoints.iter().any(|checkpoint| checkpoint.id == id))
            {
                return Err("registered checkpoint missing before writable reopen".into());
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
    } else {
        retention_reopen_stage(metrics, started, layout, "root-validate", async {
            root.validate_history()?;
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
    }

    let open_started = Instant::now();
    let db = retention_reopen_stage(metrics, started, layout, "writable-open", async {
        Ok::<_, Box<dyn Error>>(
            open_profile_db(format!("{name}/index"), store.clone(), true).await?,
        )
    })
    .await?;
    let open_us = open_started.elapsed().as_micros();
    let options = ReadOptions::new()
        .with_cache_blocks(false)
        .with_max_concurrent_sources(1);
    if hybrid {
        for key in ["value", "_meta/applied_cut"] {
            retention_reopen_stage(metrics, started, layout, "hybrid-committed-cut", async {
                if db.get_with_options(key, &options).await?.as_deref() != Some(b"32".as_slice()) {
                    return Err("hybrid writable reopen did not recover the committed cut".into());
                }
                Ok::<_, Box<dyn Error>>(())
            })
            .await?;
        }
    } else {
        for cut in [24_u32, 29, 30, 31, 32] {
            let stage = format!("history-cut-{cut}");
            retention_reopen_stage(metrics, started, layout, &stage, async {
                if db
                    .get_with_options(format!("cut/{cut}"), &options)
                    .await?
                    .as_deref()
                    != Some(cut.to_string().as_bytes())
                {
                    return Err("history writable reopen lost a retained cut".into());
                }
                Ok::<_, Box<dyn Error>>(())
            })
            .await?;
        }
        retention_reopen_stage(metrics, started, layout, "history-cut-28", async {
            if db.get_with_options("cut/28", &options).await?.is_some() {
                return Err("history writable reopen exposed an unretained cut".into());
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
    }

    let write_started = Instant::now();
    let mut batch = WriteBatch::new();
    batch.put("_meta/qualification_reopen", b"32");
    let write = retention_reopen_stage(metrics, started, layout, "durable-marker-write", async {
        Ok::<_, Box<dyn Error>>(db.write(batch).await?)
    })
    .await?;
    retention_reopen_stage(metrics, started, layout, "durable-marker-wait", async {
        write.await_durable().await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?;
    let write_us = write_started.elapsed().as_micros();
    retention_reopen_stage(metrics, started, layout, "first-close", async {
        db.close().await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?;

    let reopen_started = Instant::now();
    let reopened = retention_reopen_stage(metrics, started, layout, "second-open", async {
        Ok::<_, Box<dyn Error>>(
            open_profile_db(format!("{name}/index"), store.clone(), true).await?,
        )
    })
    .await?;
    retention_reopen_stage(metrics, started, layout, "durable-marker-read", async {
        if reopened
            .get_with_options("_meta/qualification_reopen", &options)
            .await?
            .as_deref()
            != Some(b"32".as_slice())
        {
            return Err("writable reopen marker was not durable".into());
        }
        Ok::<_, Box<dyn Error>>(())
    })
    .await?;
    let reopen_us = reopen_started.elapsed().as_micros();
    retention_reopen_stage(metrics, started, layout, "second-close", async {
        reopened.close().await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?;

    let admin = slatedb::admin::AdminBuilder::new(format!("{name}/index"), store.clone()).build();
    if hybrid {
        let root_response =
            retention_reopen_stage(metrics, started, layout, "retire-root-get", async {
                Ok::<_, Box<dyn Error>>(store.get(&Path::from(format!("{name}/root"))).await?)
            })
            .await?;
        let root_bytes =
            retention_reopen_stage(metrics, started, layout, "retire-root-body", async {
                Ok::<_, Box<dyn Error>>(root_response.bytes().await?)
            })
            .await?;
        let retained =
            retention_reopen_stage(metrics, started, layout, "retire-root-validation", async {
                let root = RetentionRoot::parse(std::str::from_utf8(&root_bytes)?)?;
                root.validate_hybrid()?;
                Ok::<_, Box<dyn Error>>(
                    [root.checkpoint24, root.checkpoint32]
                        .into_iter()
                        .flatten()
                        .collect::<std::collections::HashSet<_>>(),
                )
            })
            .await?;
        let checkpoints =
            retention_reopen_stage(metrics, started, layout, "checkpoint-list", async {
                Ok::<_, Box<dyn Error>>(admin.list_checkpoints(None).await?)
            })
            .await?;
        retention_reopen_stage(metrics, started, layout, "checkpoint-delete-loop", async {
            for checkpoint in &checkpoints {
                if !retained.contains(&checkpoint.id) {
                    admin.delete_checkpoint(checkpoint.id).await?;
                }
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
        retention_reopen_stage(metrics, started, layout, "checkpoint-verify", async {
            let checkpoints = admin.list_checkpoints(None).await?;
            if checkpoints.len() != retained.len()
                || checkpoints
                    .iter()
                    .any(|checkpoint| !retained.contains(&checkpoint.id))
            {
                return Err("hybrid checkpoint inventory differs from the retention root".into());
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
    }
    retention_reopen_stage(metrics, started, layout, "gc-once", async {
        admin
            .run_gc_once(slatedb::config::GarbageCollectorOptions::default())
            .await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?;
    if hybrid {
        let root_response =
            retention_reopen_stage(metrics, started, layout, "post-gc-root-get", async {
                Ok::<_, Box<dyn Error>>(store.get(&Path::from(format!("{name}/root"))).await?)
            })
            .await?;
        let root_bytes =
            retention_reopen_stage(metrics, started, layout, "post-gc-root-body", async {
                Ok::<_, Box<dyn Error>>(root_response.bytes().await?)
            })
            .await?;
        let retained =
            retention_reopen_stage(metrics, started, layout, "post-gc-root-validation", async {
                let root = RetentionRoot::parse(std::str::from_utf8(&root_bytes)?)?;
                root.validate_hybrid()?;
                Ok::<_, Box<dyn Error>>(
                    [root.checkpoint24, root.checkpoint32]
                        .into_iter()
                        .flatten()
                        .collect::<std::collections::HashSet<_>>(),
                )
            })
            .await?;
        retention_reopen_stage(metrics, started, layout, "post-gc-checkpoint-list", async {
            let checkpoints = admin.list_checkpoints(None).await?;
            if checkpoints.len() != retained.len()
                || checkpoints
                    .iter()
                    .any(|checkpoint| !retained.contains(&checkpoint.id))
            {
                return Err("checkpoint inventory changed during bounded GC".into());
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
    }
    let (current_objects, current_bytes) =
        retention_reopen_stage(metrics, started, layout, "retained-inventory", async {
            Ok::<_, Box<dyn Error>>(measure_bounded_retained_bytes(store, name).await?)
        })
        .await?;
    Ok((open_us, write_us, reopen_us, current_objects, current_bytes))
}

pub(crate) async fn open_bounded_writable_layout(
    store: Arc<dyn ObjectStore>,
    name: &str,
    hybrid: bool,
    metrics: &HttpMetrics,
    started: Instant,
) -> Result<Db, Box<dyn Error>> {
    let layout = if hybrid { "hybrid" } else { "history" };
    let diagnostic_layout = format!("writer-{layout}");
    let (root, _) = retention_reopen_stage(metrics, started, &diagnostic_layout, "root-load", async {
        Ok::<_, Box<dyn Error>>(load_retention_root(&store, name).await?)
    })
    .await?;
    retention_reopen_stage(metrics, started, &diagnostic_layout, "root-validate", async {
        if hybrid {
            root.validate_hybrid()?;
        } else {
            root.validate_history()?;
        }
        Ok::<_, Box<dyn Error>>(())
    })
    .await?;
    let db = retention_reopen_stage(metrics, started, &diagnostic_layout, "writable-open", async {
        Ok::<_, Box<dyn Error>>(open_profile_db(format!("{name}/index"), store, true).await?)
    })
    .await?;
    let options = ReadOptions::new()
        .with_cache_blocks(false)
        .with_max_concurrent_sources(1);
    if hybrid {
        retention_reopen_stage(metrics, started, &diagnostic_layout, "hybrid-cut-value", async {
            if db
                .get_with_options("value", &options)
                .await?
                .as_deref()
                != Some(b"32".as_slice())
            {
                return Err("hybrid idle writer lost the latest committed cut".into());
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await?;
    } else {
        for cut in [24_u32, 29, 30, 31, 32] {
            let stage = format!("history-cut-{cut}");
            retention_reopen_stage(metrics, started, &diagnostic_layout, &stage, async {
                if db
                    .get_with_options(format!("cut/{cut}"), &options)
                    .await?
                    .as_deref()
                    != Some(cut.to_string().as_bytes())
                {
                    return Err("history idle writer lost a retained cut".into());
                }
                Ok::<_, Box<dyn Error>>(())
            })
            .await?;
        }
    }
    Ok(db)
}

pub(crate) struct BoundedHistoryReader {
    store: Arc<dyn ObjectStore>,
    name: String,
    db: DbReader,
}

pub(crate) async fn open_bounded_history_reader(
    store: Arc<dyn ObjectStore>,
    name: &str,
) -> Result<BoundedHistoryReader, Box<dyn Error>> {
    let (root, _) = load_retention_root(&store, name).await?;
    root.validate_history()?;
    let db = DbReader::builder(format!("{name}/index"), store.clone())
        .with_reader_mode(DbReaderMode::FollowLatest)
        .with_db_cache_disabled()
        .build()
        .await?;
    Ok(BoundedHistoryReader {
        store,
        name: name.to_owned(),
        db,
    })
}

impl BoundedHistoryReader {
    pub(crate) async fn read_cut(&self, cut: u32) -> Result<u32, Box<dyn Error>> {
        let (root, _) = load_retention_root(&self.store, &self.name).await?;
        root.validate_history()?;
        if !root.retains(cut) {
            return Err("requested history cut is not retained".into());
        }
        let options = ReadOptions::new()
            .with_cache_blocks(false)
            .with_max_concurrent_sources(1);
        let value = self
            .db
            .get_with_options(format!("cut/{cut}"), &options)
            .await?
            .ok_or("missing retained history cut")?;
        if value.as_ref() != cut.to_string().as_bytes() {
            return Err("history cut differs from requested cut".into());
        }
        Ok(cut)
    }

    pub(crate) async fn scan_retained_cuts(&self) -> Result<Vec<u32>, Box<dyn Error>> {
        let (root, _) = load_retention_root(&self.store, &self.name).await?;
        root.validate_history()?;
        let options = ScanOptions::new()
            .with_cache_blocks(false)
            .with_max_fetch_tasks(1);
        let mut scan = self
            .db
            .scan_prefix_with_options("cut/", .., &options)
            .await?;
        let mut cuts = Vec::new();
        while let Some(entry) = scan.next().await? {
            let key = std::str::from_utf8(&entry.key)?;
            let cut: u32 = key
                .strip_prefix("cut/")
                .ok_or("history scan returned an unexpected key")?
                .parse()?;
            if !root.retains(cut) || entry.value.as_ref() != cut.to_string().as_bytes() {
                return Err("history scan exposed invalid or unretained data".into());
            }
            cuts.push(cut);
        }
        if cuts != [24, 29, 30, 31, 32] {
            return Err("history scan did not return the complete retained set".into());
        }
        Ok(cuts)
    }

    pub(crate) async fn close(self) -> Result<(), Box<dyn Error>> {
        self.db.close().await?;
        Ok(())
    }
}

pub(crate) struct BoundedHybridReader {
    store: Arc<dyn ObjectStore>,
    name: String,
    checkpoint24_id: Option<uuid::Uuid>,
    checkpoint24: Option<DbReader>,
    checkpoint32_id: uuid::Uuid,
    checkpoint32: DbReader,
}

pub(crate) async fn open_bounded_hybrid_reader(
    store: Arc<dyn ObjectStore>,
    name: &str,
) -> Result<BoundedHybridReader, Box<dyn Error>> {
    let (root, _) = load_retention_root(&store, name).await?;
    root.validate_hybrid()?;
    let checkpoint24_id = root.checkpoint24;
    let checkpoint32_id = root
        .checkpoint32
        .ok_or("missing required latest checkpoint reference")?;
    let admin = slatedb::admin::AdminBuilder::new(format!("{name}/index"), store.clone()).build();
    let checkpoints = admin.list_checkpoints(None).await?;
    if !checkpoints
        .iter()
        .any(|checkpoint| checkpoint.id == checkpoint32_id)
        || checkpoint24_id
            .is_some_and(|id| !checkpoints.iter().any(|checkpoint| checkpoint.id == id))
    {
        return Err("root references a missing hybrid checkpoint".into());
    }
    let checkpoint24 = match checkpoint24_id {
        Some(id) => Some(
            DbReader::builder(format!("{name}/index"), store.clone())
                .with_reader_mode(DbReaderMode::Checkpoint(id))
                .with_db_cache_disabled()
                .build()
                .await?,
        ),
        None => None,
    };
    let checkpoint32 = DbReader::builder(format!("{name}/index"), store.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(checkpoint32_id))
        .with_db_cache_disabled()
        .build()
        .await?;
    if let Some(reader) = checkpoint24.as_ref() {
        read_slate_cut(reader, 24).await?;
    }
    read_slate_cut(&checkpoint32, 32).await?;
    Ok(BoundedHybridReader {
        store,
        name: name.to_owned(),
        checkpoint24_id,
        checkpoint24,
        checkpoint32_id,
        checkpoint32,
    })
}

impl BoundedHybridReader {
    pub(crate) async fn read_cut(&self, cut: u32) -> Result<u32, Box<dyn Error>> {
        let (root, _) = load_retention_root(&self.store, &self.name).await?;
        root.validate_hybrid()?;
        if !root.retains(cut) {
            return Err("requested hybrid cut is not retained".into());
        }
        if cut == 32 {
            if root.checkpoint32 != Some(self.checkpoint32_id) {
                return Err("latest checkpoint reference changed".into());
            }
            return read_slate_cut(&self.checkpoint32, 32).await;
        }
        if !(cut == 24 || (29..=31).contains(&cut)) || root.checkpoint24 != self.checkpoint24_id {
            return Err("pinned checkpoint reference changed".into());
        }
        let checkpoint24 = self
            .checkpoint24
            .as_ref()
            .ok_or("missing required pinned checkpoint reference")?;
        let mut total = read_slate_cut(checkpoint24, 24).await?;
        if cut == 24 {
            return Ok(total);
        }
        for epoch in 25..=cut {
            let bytes = self
                .store
                .get(&Path::from(format!("{}/delta/{epoch}", self.name)))
                .await?
                .bytes()
                .await?;
            if bytes.as_ref() != b"1" {
                return Err("invalid required hybrid delta".into());
            }
            total = total.checked_add(1).ok_or("hybrid replay overflow")?;
        }
        if total != cut {
            return Err("hybrid retained read differs from requested cut".into());
        }
        Ok(total)
    }

    pub(crate) async fn scan_retained_cuts(&self) -> Result<Vec<u32>, Box<dyn Error>> {
        let (root, _) = load_retention_root(&self.store, &self.name).await?;
        root.validate_hybrid()?;
        let mut cuts = Vec::new();
        if root.checkpoint24.is_some() {
            let checkpoint24 = self
                .checkpoint24
                .as_ref()
                .ok_or("missing required replay checkpoint")?;
            read_slate_cut(checkpoint24, 24).await?;
            let prefix = Path::from(format!("{}/delta/", self.name));
            let mut objects = self.store.list(Some(&prefix));
            let mut deltas = std::collections::BTreeMap::new();
            while let Some(object) = objects.next().await {
                let object = object?;
                let path = object.location.to_string();
                let epoch: u32 = path
                    .strip_prefix(&format!("{}/delta/", self.name))
                    .ok_or("hybrid scan returned an object outside the exact delta prefix")?
                    .parse()?;
                if !(25..=31).contains(&epoch) || deltas.insert(epoch, path).is_some() {
                    return Err("hybrid scan returned an unexpected delta".into());
                }
            }
            if deltas.len() != 7
                || deltas.keys().copied().collect::<Vec<_>>() != (25..=31).collect::<Vec<_>>()
            {
                return Err("hybrid scan did not discover all retained deltas".into());
            }
            if root.retains(24) {
                cuts.push(24);
            }
            let mut total = 24_u32;
            for epoch in 25..=31 {
                let path = deltas.get(&epoch).ok_or("missing scanned delta")?;
                let body = self
                    .store
                    .get(&Path::from(path.as_str()))
                    .await?
                    .bytes()
                    .await?;
                if body.as_ref() != b"1" {
                    return Err("hybrid scan read an invalid delta".into());
                }
                total = total.checked_add(1).ok_or("hybrid scan overflow")?;
                if root.retains(epoch) {
                    cuts.push(total);
                }
            }
            if total != 31 {
                return Err("hybrid scan did not cover its retained prefix".into());
            }
        } else if self
            .store
            .list(Some(&Path::from(format!("{}/delta/", self.name))))
            .next()
            .await
            .transpose()?
            .is_some()
        {
            return Err("retired hybrid replay window still has deltas".into());
        }
        if root.retains(32) {
            read_slate_cut(&self.checkpoint32, 32).await?;
            cuts.push(32);
        }
        let mut expected = root
            .pinned
            .into_iter()
            .chain(root.recent.iter().copied())
            .collect::<Vec<_>>();
        expected.sort_unstable();
        if cuts != expected {
            return Err("hybrid scan returned the wrong retained cuts".into());
        }
        Ok(cuts)
    }

    pub(crate) async fn close(self) -> Result<(), Box<dyn Error>> {
        let checkpoint24_result = match self.checkpoint24 {
            Some(reader) => reader.close().await.map_err(Box::<dyn Error>::from),
            None => Ok(()),
        };
        let checkpoint32_result = self
            .checkpoint32
            .close()
            .await
            .map_err(Box::<dyn Error>::from);
        checkpoint24_result?;
        checkpoint32_result?;
        Ok(())
    }
}

async fn read_slate_cut(db: &DbReader, cut: u32) -> Result<u32, Box<dyn Error>> {
    let expected = cut.to_string();
    let options = ReadOptions::new()
        .with_cache_blocks(false)
        .with_max_concurrent_sources(1);
    for key in ["value", "_meta/applied_cut"] {
        let value = db
            .get_with_options(key, &options)
            .await?
            .ok_or("missing checkpoint state")?;
        if value.as_ref() != expected.as_bytes() {
            return Err("checkpoint state does not match its registered cut".into());
        }
    }
    Ok(cut)
}

/// Temporarily removes the run-owned delta for cut 30. The expected result is
/// the provider's NotFound error from the bounded read; the object is restored
/// before this helper returns, including when the negative control fails.
pub(crate) struct MissingDeltaControlResult {
    pub(crate) delete_response: &'static str,
    pub(crate) restore_response: &'static str,
}

async fn restore_control_delta(
    store: &Arc<dyn ObjectStore>,
    path: &Path,
    expected: &slatedb::object_store::PutPayload,
) -> Result<&'static str, Box<dyn Error>> {
    let first = store
        .put_opts(path, expected.clone(), PutMode::Create.into())
        .await;
    match store.get(path).await {
        Ok(result) => {
            if result.bytes().await?.as_ref() == b"1" {
                Ok(if first.is_ok() {
                    "ok_present"
                } else {
                    "error_present"
                })
            } else {
                Err("hybrid negative-control delta changed before restoration".into())
            }
        }
        Err(slatedb::object_store::Error::NotFound { .. }) => {
            // A failed restore may not have committed. Retry only this
            // run-owned create to avoid leaving the injected control damaged.
            let _ = store
                .put_opts(path, expected.clone(), PutMode::Create.into())
                .await;
            match store.get(path).await {
                Ok(result) => {
                    if result.bytes().await?.as_ref() == b"1" {
                        Err("hybrid negative-control delta required a restoration retry".into())
                    } else {
                        Err("hybrid negative-control delta restoration is unverified".into())
                    }
                }
                _ => Err("hybrid negative-control delta restoration is unverified".into()),
            }
        }
        Err(_) => {
            // Create mode cannot overwrite an existing object; use it as a
            // safe recovery attempt, then refuse to pass on uncertain state.
            let _ = store
                .put_opts(path, expected.clone(), PutMode::Create.into())
                .await;
            match store.get(path).await {
                Ok(result) => {
                    if result.bytes().await?.as_ref() == b"1" {
                        Err("hybrid negative-control restoration read needed recovery".into())
                    } else {
                        Err("hybrid negative-control delta restoration is unverified".into())
                    }
                }
                _ => Err("hybrid negative-control delta restoration is unverified".into()),
            }
        }
    }
}

pub(crate) async fn assert_bounded_hybrid_missing_delta_fails_closed(
    store: Arc<dyn ObjectStore>,
    name: &str,
    redacted_prefix: &str,
) -> Result<MissingDeltaControlResult, Box<dyn Error>> {
    // Open before deleting so only the exact delta read occurs while the
    // required object is absent; a cancelled control is then prefix-cleanable.
    let reader = open_bounded_hybrid_reader(store.clone(), name).await?;
    let path = Path::from(format!("{name}/delta/30"));
    let existing = store.get(&path).await?.bytes().await?;
    if existing.as_ref() != b"1" {
        return Err("required hybrid delta is not in its expected state".into());
    }
    let delete_result = store.delete(&path).await;
    let delete_was_successful = delete_result.is_ok();
    // A provider error does not establish whether the DELETE committed.
    // Read the owned object back and proceed only when absence is observed.
    match store.get(&path).await {
        Ok(result) => {
            if result.bytes().await?.as_ref() != b"1" {
                return Err("required hybrid delta changed during negative control".into());
            }
            return Err("negative-control delete left required delta present".into());
        }
        Err(slatedb::object_store::Error::NotFound { .. }) => {}
        Err(_) => {
            // The delete's state cannot be established. Attempt a conditional
            // create to restore an absent object without overwriting a present
            // one, then confirm the expected bytes before reporting incomplete.
            let _ = store
                .put_opts(&path, existing.clone().into(), PutMode::Create.into())
                .await;
            match store.get(&path).await {
                Ok(result) => {
                    if result.bytes().await?.as_ref() == b"1" {
                        return Err(
                            "negative-control delete outcome unreadable; delta restored".into()
                        );
                    }
                    return Err("negative-control delete outcome and restoration unverified".into());
                }
                _ => {
                    return Err("negative-control delete outcome and restoration unverified".into())
                }
            }
        }
    }
    let observed = {
        let result = reader.read_cut(30).await;
        let close = reader.close().await;
        match (result, close) {
            (Err(error), Ok(())) => Err(error),
            (Ok(value), Ok(())) => Ok(value),
            (_, Err(error)) => Err(error),
        }
    };
    let restore_response = restore_control_delta(&store, &path, &existing.into()).await?;
    // SAS-backed errors retain only a digest, which still identifies this exact missing delta.
    match observed {
        Err(error) if is_not_found_for_path(error.as_ref(), &path, redacted_prefix) => {
            Ok(MissingDeltaControlResult {
                delete_response: if delete_was_successful {
                    "ok_absent"
                } else {
                    "error_absent"
                },
                restore_response,
            })
        }
        _ => Err("missing hybrid delta did not fail closed with NotFound".into()),
    }
}

fn is_not_found_for_path(
    error: &(dyn Error + 'static),
    expected: &Path,
    redacted_prefix: &str,
) -> bool {
    let expected = if redacted_prefix.is_empty() {
        expected.to_string()
    } else {
        format!("{redacted_prefix}/{expected}")
    };
    let redacted = crate::sas_redact::redacted_path_digest(&expected);
    matches!(
        error.downcast_ref::<slatedb::object_store::Error>(),
        Some(slatedb::object_store::Error::NotFound { path, .. })
            if path == &expected || path == &redacted
    )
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
    let mut before_ready = || async { Ok(()) };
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

async fn recover_checkpoint_with_ready_hook<F, Fut>(
    store: Arc<dyn ObjectStore>,
    name: &str,
    checkpoint_id: &str,
    target_name: &str,
    crash_during_replay: bool,
    before_ready: &mut F,
) -> Result<(), Box<dyn Error>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = io::Result<()>>,
{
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

async fn replay_trailing<F, Fut>(
    store: &Arc<dyn ObjectStore>,
    name: &str,
    recovered: &Db,
    replay_from_checkpoint: bool,
    crash_during_replay: bool,
    before_ready: &mut F,
) -> Result<(), Box<dyn Error>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = io::Result<()>>,
{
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
            before_ready().await?;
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

pub(crate) async fn guarded_replay_crash_with_ready_hook<F, Fut>(
    store: Arc<dyn ObjectStore>,
    before_ready: F,
) -> Result<(), Box<dyn Error>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = io::Result<()>>,
{
    write_and_verify(&store, "synthetic-delta", true, None, false).await?;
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
    crash_replay_with_ready_hook(store, target, || async { Ok(()) }).await
}

async fn crash_replay_with_ready_hook<F, Fut>(
    store: Arc<dyn ObjectStore>,
    target: &str,
    mut before_ready: F,
) -> Result<(), Box<dyn Error>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = io::Result<()>>,
{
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
    let mut before_ready = || async { Ok(()) };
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
    use async_trait::async_trait;
    use futures_util::stream::{BoxStream, StreamExt};
    use slatedb::object_store as os;
    use slatedb::object_store::memory::InMemory;

    #[test]
    fn only_owned_lifecycle_profiles_disable_background_maintenance() {
        let qualification = synthetic_profile_settings(false);
        assert!(qualification.compactor_options.is_some());
        assert!(qualification.garbage_collector_options.is_some());

        let bounded_retention = synthetic_profile_settings(true);
        assert!(bounded_retention.compactor_options.is_none());
        assert!(bounded_retention.garbage_collector_options.is_none());
    }

    #[derive(Debug)]
    struct LostMutationResponseStore {
        inner: Arc<dyn ObjectStore>,
        lose_delete_response: std::sync::atomic::AtomicBool,
        lose_restore_response: std::sync::atomic::AtomicBool,
        fail_restore_before_commit: std::sync::atomic::AtomicBool,
        fail_list: std::sync::atomic::AtomicBool,
    }

    impl std::fmt::Display for LostMutationResponseStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "lost-mutation-response({})", self.inner)
        }
    }

    fn dropped_response(operation: &'static str) -> os::Error {
        os::Error::Generic {
            store: "synthetic-retention-response-loss",
            source: Box::new(io::Error::new(io::ErrorKind::Other, operation)),
        }
    }

    #[async_trait]
    impl ObjectStore for LostMutationResponseStore {
        async fn put_opts(
            &self,
            path: &Path,
            payload: os::PutPayload,
            options: os::PutOptions,
        ) -> os::Result<os::PutResult> {
            if self
                .fail_restore_before_commit
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                return Err(dropped_response("restore failed before commit"));
            }
            let result = self.inner.put_opts(path, payload, options).await?;
            if self
                .lose_restore_response
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                Err(dropped_response("restore response dropped after commit"))
            } else {
                Ok(result)
            }
        }

        async fn put_multipart_opts(
            &self,
            path: &Path,
            options: os::PutMultipartOptions,
        ) -> os::Result<Box<dyn os::MultipartUpload>> {
            self.inner.put_multipart_opts(path, options).await
        }

        async fn get_opts(
            &self,
            path: &Path,
            options: os::GetOptions,
        ) -> os::Result<os::GetResult> {
            self.inner.get_opts(path, options).await
        }

        fn delete_stream(
            &self,
            paths: BoxStream<'static, os::Result<Path>>,
        ) -> BoxStream<'static, os::Result<Path>> {
            let result = self.inner.delete_stream(paths);
            if self
                .lose_delete_response
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                Box::pin(result.map(|item| match item {
                    Ok(_) => Err(dropped_response("delete response dropped after commit")),
                    Err(error) => Err(error),
                }))
            } else {
                result
            }
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, os::Result<os::ObjectMeta>> {
            if self
                .fail_list
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                Box::pin(futures_util::stream::once(async {
                    Err(dropped_response("list item error"))
                }))
            } else {
                self.inner.list(prefix)
            }
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> os::Result<os::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: os::CopyOptions,
        ) -> os::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    fn response_loss_store(
        inner: Arc<dyn ObjectStore>,
        lose_delete: bool,
        lose_restore: bool,
        fail_restore_before_commit: bool,
    ) -> Arc<dyn ObjectStore> {
        Arc::new(LostMutationResponseStore {
            inner,
            lose_delete_response: std::sync::atomic::AtomicBool::new(lose_delete),
            lose_restore_response: std::sync::atomic::AtomicBool::new(lose_restore),
            fail_restore_before_commit: std::sync::atomic::AtomicBool::new(
                fail_restore_before_commit,
            ),
            fail_list: std::sync::atomic::AtomicBool::new(false),
        })
    }

    #[tokio::test]
    async fn retained_inventory_list_error_has_a_safe_category() {
        let store: Arc<dyn ObjectStore> = Arc::new(LostMutationResponseStore {
            inner: Arc::new(InMemory::new()),
            lose_delete_response: std::sync::atomic::AtomicBool::new(false),
            lose_restore_response: std::sync::atomic::AtomicBool::new(false),
            fail_restore_before_commit: std::sync::atomic::AtomicBool::new(false),
            fail_list: std::sync::atomic::AtomicBool::new(true),
        });
        let error = measure_bounded_retained_bytes(store, "run")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "retained inventory list item error");
    }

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

    #[tokio::test]
    async fn bounded_retention_reads_exact_cuts_and_rejects_unretained_cuts() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let history_name = "bounded-history-test";
        write_bounded_history(store.clone(), history_name)
            .await
            .unwrap();
        reopen_bounded_layout(store.clone(), history_name, false, &HttpMetrics::default())
            .await
            .unwrap();
        open_bounded_writable_layout(
            store.clone(),
            history_name,
            false,
            &HttpMetrics::default(),
            Instant::now(),
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        let (history_objects, history_bytes) =
            measure_bounded_retained_bytes(store.clone(), history_name)
                .await
                .unwrap();
        assert!(history_objects > 0 && history_bytes > 0);
        let history = open_bounded_history_reader(store.clone(), history_name)
            .await
            .unwrap();
        assert_eq!(
            history.scan_retained_cuts().await.unwrap(),
            [24, 29, 30, 31, 32]
        );
        for cut in [24, 29, 30, 31, 32] {
            assert_eq!(history.read_cut(cut).await.unwrap(), cut);
        }
        for cut in [1, 23, 25, 28, 33] {
            assert!(history.read_cut(cut).await.is_err());
        }
        history.close().await.unwrap();
        let history_db = Db::open(format!("{history_name}/index"), store.clone())
            .await
            .unwrap();
        for cut in 1_u32..=32 {
            let value = history_db.get(format!("cut/{cut}")).await.unwrap();
            if cut == 24 || (29..=32).contains(&cut) {
                assert_eq!(value.as_deref(), Some(cut.to_string().as_bytes()));
            } else {
                assert_eq!(value, None);
            }
        }
        history_db.close().await.unwrap();

        let hybrid_name = "bounded-hybrid-test";
        write_bounded_hybrid(store.clone(), hybrid_name)
            .await
            .unwrap();
        reopen_bounded_layout(store.clone(), hybrid_name, true, &HttpMetrics::default())
            .await
            .unwrap();
        open_bounded_writable_layout(
            store.clone(),
            hybrid_name,
            true,
            &HttpMetrics::default(),
            Instant::now(),
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        let hybrid_admin = slatedb::admin::AdminBuilder::new(format!("{hybrid_name}/index"), store.clone())
            .build();
        let checkpoints_after_writer_reopen = hybrid_admin.list_checkpoints(None).await.unwrap();
        assert_eq!(checkpoints_after_writer_reopen.len(), 2);
        let (hybrid_objects, hybrid_bytes) =
            measure_bounded_retained_bytes(store.clone(), hybrid_name)
                .await
                .unwrap();
        assert!(hybrid_objects > 0 && hybrid_bytes > 0);
        let hybrid = open_bounded_hybrid_reader(store.clone(), hybrid_name)
            .await
            .unwrap();
        assert_eq!(
            hybrid.scan_retained_cuts().await.unwrap(),
            [24, 29, 30, 31, 32]
        );
        for cut in [24, 29, 30, 31, 32] {
            assert_eq!(hybrid.read_cut(cut).await.unwrap(), cut);
        }
        for cut in [1, 23, 25, 28, 33] {
            assert!(hybrid.read_cut(cut).await.is_err());
        }
        hybrid.close().await.unwrap();

        for cut in 1_u32..=32 {
            let path = Path::from(format!("{hybrid_name}/delta/{cut}"));
            if (25..=31).contains(&cut) {
                assert_eq!(
                    store
                        .get(&path)
                        .await
                        .unwrap()
                        .bytes()
                        .await
                        .unwrap()
                        .as_ref(),
                    b"1"
                );
            } else {
                assert!(matches!(
                    store.get(&path).await,
                    Err(slatedb::object_store::Error::NotFound { .. })
                ));
            }
        }

        let (root, _) = load_retention_root(&store, hybrid_name).await.unwrap();
        root.validate_hybrid().unwrap();
        let checkpoint24 = root.checkpoint24.unwrap();
        let checkpoint32 = root.checkpoint32.unwrap();
        let admin =
            slatedb::admin::AdminBuilder::new(format!("{hybrid_name}/index"), store.clone())
                .build();
        let checkpoints = admin.list_checkpoints(None).await.unwrap();
        assert_eq!(checkpoints.len(), 2);
        assert!(checkpoints
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint24));
        assert!(checkpoints
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint32));

        assert_bounded_hybrid_missing_delta_fails_closed(store.clone(), hybrid_name, "")
            .await
            .unwrap();
        let restored = open_bounded_hybrid_reader(store.clone(), hybrid_name)
            .await
            .unwrap();
        assert_eq!(restored.read_cut(30).await.unwrap(), 30);
        restored.close().await.unwrap();
    }

    #[test]
    fn reopen_stage_marker_reports_aggregate_http_deltas_without_paths() {
        let mut before = [http_metrics::ClassSnapshot::default(); http_metrics::CLASS_NAMES.len()];
        before[0].attempts = 7;
        before[0].responses_2xx = 6;
        let mut after = before;
        after[0].attempts = 9;
        after[0].responses_2xx = 7;
        after[0].responses_4xx = 1;
        after[0].transport_errors = 1;
        after[0].request_bytes = 23;
        after[0].response_consumed_bytes = 41;
        let line = format_reopen_stage(
            "history",
            "history-cut-24",
            "error",
            123,
            reopen_http_counts(&before),
            reopen_http_counts(&after),
        );
        assert!(line.contains(
            "layout=history id=history-cut-24 outcome=error elapsed_us=123 attempts_before=7 attempts_after=9"
        ));
        assert!(line.contains("status_2xx=1 status_4xx=1 status_5xx=0 transport_errors=1"));
        assert!(line.contains("request_bytes=23 response_bytes=41"));
        assert!(!line.contains("cut/24"));
    }

    #[tokio::test]
    async fn bounded_history_reopen_fails_at_a_missing_required_cut() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "bounded-history-missing-cut-test";
        write_bounded_history(store.clone(), name).await.unwrap();
        let db = open_profile_db(format!("{name}/index"), store.clone(), true)
            .await
            .unwrap();
        let mut batch = WriteBatch::new();
        batch.delete("cut/24");
        db.write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        db.close().await.unwrap();

        let error = reopen_bounded_layout(store, name, false, &HttpMetrics::default())
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "history writable reopen lost a retained cut"
        );
    }

    #[tokio::test]
    async fn missing_delta_control_reconciles_delete_error_after_commit() {
        let base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "bounded-hybrid-delete-response-test";
        write_bounded_hybrid(base.clone(), name).await.unwrap();
        let store = response_loss_store(base.clone(), true, false, false);
        let result = assert_bounded_hybrid_missing_delta_fails_closed(store, name, "")
            .await
            .unwrap();
        assert_eq!(result.delete_response, "error_absent");
        assert_eq!(result.restore_response, "ok_present");
        assert_eq!(
            base.get(&Path::from(format!("{name}/delta/30")))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"1"
        );
    }

    #[tokio::test]
    async fn missing_delta_control_accepts_redacted_not_found_path() {
        let base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "bounded-hybrid-redacted-not-found-test";
        let prefix = "bounded-hybrid-run-prefix";
        let redacted: Arc<dyn ObjectStore> =
            Arc::new(crate::sas_redact::RedactedStore(base.clone()));
        let store: Arc<dyn ObjectStore> = Arc::new(
            slatedb::object_store::prefix::PrefixStore::new(redacted, Path::from(prefix)),
        );
        write_bounded_hybrid(store.clone(), name).await.unwrap();

        let result = assert_bounded_hybrid_missing_delta_fails_closed(store, name, prefix)
            .await
            .unwrap();
        assert_eq!(result.delete_response, "ok_absent");
        assert_eq!(result.restore_response, "ok_present");
        assert_eq!(
            base.get(&Path::from(format!("{prefix}/{name}/delta/30")))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"1"
        );
    }

    #[test]
    fn missing_delta_control_rejects_redacted_not_found_for_another_path() {
        let expected = Path::from("bounded-hybrid-redacted-not-found-test/delta/30");
        let prefix = "bounded-hybrid-run-prefix";
        let error = slatedb::object_store::Error::NotFound {
            path: crate::sas_redact::redacted_path_digest(
                "bounded-hybrid-run-prefix/bounded-hybrid-redacted-not-found-test/root",
            ),
            source: Box::new(io::Error::other("test")),
        };
        assert!(!is_not_found_for_path(&error, &expected, prefix));
    }

    #[tokio::test]
    async fn missing_delta_control_reconciles_restore_error_after_commit() {
        let base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "bounded-hybrid-restore-response-test";
        write_bounded_hybrid(base.clone(), name).await.unwrap();
        let store = response_loss_store(base.clone(), false, true, false);
        let result = assert_bounded_hybrid_missing_delta_fails_closed(store, name, "")
            .await
            .unwrap();
        assert_eq!(result.delete_response, "ok_absent");
        assert_eq!(result.restore_response, "error_present");
        assert_eq!(
            base.get(&Path::from(format!("{name}/delta/30")))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"1"
        );
    }

    #[tokio::test]
    async fn missing_delta_control_restores_after_precommit_restore_failure_and_fails_closed() {
        let base: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "bounded-hybrid-precommit-restore-test";
        write_bounded_hybrid(base.clone(), name).await.unwrap();
        let store = response_loss_store(base.clone(), false, false, true);
        assert!(
            assert_bounded_hybrid_missing_delta_fails_closed(store, name, "")
                .await
                .is_err()
        );
        assert_eq!(
            base.get(&Path::from(format!("{name}/delta/30")))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"1"
        );
    }

    #[tokio::test]
    async fn hybrid_pin_release_keeps_checkpoint_until_recent_window_retires() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "bounded-hybrid-pin-test";
        write_bounded_hybrid(store.clone(), name).await.unwrap();
        let (root, _) = load_retention_root(&store, name).await.unwrap();
        root.validate_hybrid().unwrap();
        let checkpoint24 = root.checkpoint24.unwrap();
        let checkpoint32 = root.checkpoint32.unwrap();
        let admin =
            slatedb::admin::AdminBuilder::new(format!("{name}/index"), store.clone()).build();
        let checkpoints = admin.list_checkpoints(None).await.unwrap();
        assert!(checkpoints
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint24));

        // Releasing the explicit pin does not release its checkpoint while the
        // recent cuts still replay from it.
        let mut unpinned = root;
        unpinned.pinned = None;
        cas_retention_root(
            &store,
            name,
            &RetentionRoot::bounded_hybrid(checkpoint24, checkpoint32).encode(),
            &unpinned,
        )
        .await
        .unwrap();
        let (observed, _) = load_retention_root(&store, name).await.unwrap();
        assert_eq!(observed, unpinned);
        let recent = open_bounded_hybrid_reader(store.clone(), name)
            .await
            .unwrap();
        assert!(recent.read_cut(24).await.is_err());
        for cut in [29, 30, 31, 32] {
            assert_eq!(recent.read_cut(cut).await.unwrap(), cut);
        }
        assert_eq!(recent.scan_retained_cuts().await.unwrap(), [29, 30, 31, 32]);
        recent.close().await.unwrap();
        assert!(admin
            .list_checkpoints(None)
            .await
            .unwrap()
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint24));

        // Retire the replay window from the root. Only then release checkpoint24.
        let retired = RetentionRoot {
            pinned: None,
            recent: vec![32],
            checkpoint24: None,
            checkpoint32: Some(checkpoint32),
        };
        cas_retention_root(&store, name, &unpinned.encode(), &retired)
            .await
            .unwrap();
        let (observed, _) = load_retention_root(&store, name).await.unwrap();
        assert_eq!(observed, retired);
        admin.delete_checkpoint(checkpoint24).await.unwrap();
        for epoch in 25..=31 {
            store
                .delete(&Path::from(format!("{name}/delta/{epoch}")))
                .await
                .unwrap();
        }
        admin
            .run_gc_once(slatedb::config::GarbageCollectorOptions::default())
            .await
            .unwrap();
        let after_release = admin.list_checkpoints(None).await.unwrap();
        assert!(!after_release
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint24));
        assert!(after_release
            .iter()
            .any(|checkpoint| checkpoint.id == checkpoint32));
        let latest = open_bounded_hybrid_reader(store, name).await.unwrap();
        assert_eq!(latest.read_cut(32).await.unwrap(), 32);
        assert_eq!(latest.scan_retained_cuts().await.unwrap(), [32]);
        assert!(latest.read_cut(24).await.is_err());
        assert!(latest.read_cut(30).await.is_err());
        latest.close().await.unwrap();
    }

    #[tokio::test]
    async fn two_phase_checkpoint_excludes_later_writes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = "two-phase-checkpoint-cut";
        let db = Db::builder(path, store.clone())
            .with_settings(Settings {
                flush_interval: Some(Duration::from_secs(3600)),
                ..Settings::default()
            })
            .build()
            .await
            .unwrap();
        db.put(b"before", b"v1").await.unwrap();
        let handle = db
            .begin_checkpoint(
                slatedb::config::CheckpointScope::All,
                &slatedb::config::CheckpointOptions::default(),
            )
            .await
            .unwrap();
        db.put(b"after", b"v2").await.unwrap();
        let checkpoint = handle.wait().await.unwrap();
        let reader = DbReader::builder(path, store)
            .with_reader_mode(DbReaderMode::Checkpoint(checkpoint.id))
            .build()
            .await
            .unwrap();
        assert_eq!(
            reader.get(b"before").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        assert_eq!(reader.get(b"after").await.unwrap(), None);
        reader.close().await.unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn dropping_two_phase_checkpoint_handle_does_not_cancel_accepted_work() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = "two-phase-checkpoint-dropped-handle";
        let db = Db::builder(path, store.clone())
            .with_settings(Settings {
                flush_interval: Some(Duration::from_secs(3600)),
                ..Settings::default()
            })
            .build()
            .await
            .unwrap();
        db.put(b"before", b"v1").await.unwrap();
        let handle = db
            .begin_checkpoint(
                slatedb::config::CheckpointScope::All,
                &slatedb::config::CheckpointOptions::default(),
            )
            .await
            .unwrap();
        let checkpoint_id = handle.id();
        drop(handle);
        db.put(b"after", b"v2").await.unwrap();

        let admin = slatedb::admin::AdminBuilder::new(path, store.clone()).build();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if admin
                    .list_checkpoints(None)
                    .await
                    .unwrap()
                    .iter()
                    .any(|checkpoint| checkpoint.id == checkpoint_id)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropping the handle must not cancel the checkpoint");

        let reader = DbReader::builder(path, store)
            .with_reader_mode(DbReaderMode::Checkpoint(checkpoint_id))
            .build()
            .await
            .unwrap();
        assert_eq!(
            reader.get(b"before").await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        assert_eq!(reader.get(b"after").await.unwrap(), None);
        reader.close().await.unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn finite_lifetime_checkpoint_records_expiry() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = "finite-lifetime-checkpoint";
        let db = Db::builder(path, store.clone()).build().await.unwrap();
        db.put(b"key", b"value").await.unwrap();
        db.close().await.unwrap();

        let admin = slatedb::admin::AdminBuilder::new(path, store.clone()).build();
        let created = admin
            .create_detached_checkpoint(&slatedb::config::CheckpointOptions {
                lifetime: Some(Duration::from_secs(60)),
                ..slatedb::config::CheckpointOptions::default()
            })
            .await
            .unwrap();
        let checkpoint = admin.list_checkpoints(None).await.unwrap();
        let checkpoint = checkpoint
            .iter()
            .find(|checkpoint| checkpoint.id == created.id)
            .expect("completed checkpoint must be listed");
        assert!(checkpoint.expire_time.is_some());
        assert!(store
            .get(&Path::from(format!("{path}/root")))
            .await
            .is_err());

        // Expire the unregistered orphan deterministically instead of sleeping through its TTL.
        admin
            .refresh_checkpoint(created.id, Some(Duration::ZERO))
            .await
            .unwrap();

        admin
            .run_gc_once(slatedb::config::GarbageCollectorOptions::default())
            .await
            .unwrap();
        assert!(!admin
            .list_checkpoints(None)
            .await
            .unwrap()
            .iter()
            .any(|checkpoint| checkpoint.id == created.id));
        assert!(admin.refresh_checkpoint(created.id, None).await.is_err());
        assert!(store
            .get(&Path::from(format!("{path}/root")))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn two_phase_checkpoint_registers_before_overlay_trim() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let name = "two-phase-checkpoint-registration";
        let db_path = format!("{name}/index");
        let db = Db::builder(db_path.as_str(), store.clone())
            .with_settings(Settings {
                flush_interval: Some(Duration::from_secs(3600)),
                garbage_collector_options: None,
                ..Settings::default()
            })
            .build()
            .await
            .unwrap();

        for cut in 1_u32..=24 {
            store
                .put(&Path::from(format!("{name}/delta/{cut}")), "1".into())
                .await
                .unwrap();
        }
        let mut cut24 = WriteBatch::new();
        cut24.put(b"value", b"24");
        cut24.put(b"_meta/applied_cut", b"24");
        db.write(cut24).await.unwrap();

        let handle = db
            .begin_checkpoint(
                slatedb::config::CheckpointScope::All,
                &slatedb::config::CheckpointOptions::default(),
            )
            .await
            .unwrap();
        let mut cut32 = WriteBatch::new();
        cut32.put(b"value", b"32");
        cut32.put(b"_meta/applied_cut", b"32");
        db.write(cut32).await.unwrap();
        for cut in 25_u32..=32 {
            store
                .put(&Path::from(format!("{name}/delta/{cut}")), "1".into())
                .await
                .unwrap();
        }
        let checkpoint24 = handle.wait().await.unwrap();
        assert_eq!(
            db.get("value").await.unwrap().as_deref(),
            Some(b"32".as_slice())
        );
        let checkpoint24_reader = DbReader::builder(db_path.as_str(), store.clone())
            .with_reader_mode(DbReaderMode::Checkpoint(checkpoint24.id))
            .build()
            .await
            .unwrap();
        assert_eq!(read_slate_cut(&checkpoint24_reader, 24).await.unwrap(), 24);
        checkpoint24_reader.close().await.unwrap();

        let checkpoint32 = db
            .create_checkpoint(
                slatedb::config::CheckpointScope::All,
                &slatedb::config::CheckpointOptions::default(),
            )
            .await
            .unwrap();
        db.close().await.unwrap();
        let admin = slatedb::admin::AdminBuilder::new(db_path.as_str(), store.clone()).build();
        let checkpoints = admin.list_checkpoints(None).await.unwrap();
        for id in [checkpoint24.id, checkpoint32.id] {
            assert!(checkpoints.iter().any(|checkpoint| checkpoint.id == id));
        }

        let root_path = Path::from(format!("{name}/root"));
        let old_root = format!("24:{}", checkpoint24.id);
        store
            .put_opts(&root_path, old_root.clone().into(), PutMode::Create.into())
            .await
            .unwrap();
        let retained = RetentionRoot::bounded_hybrid(checkpoint24.id, checkpoint32.id);
        cas_retention_root(&store, name, &old_root, &retained)
            .await
            .unwrap();
        let (registered, _) = load_retention_root(&store, name).await.unwrap();
        registered.validate_hybrid().unwrap();
        assert_eq!(registered.checkpoint24, Some(checkpoint24.id));
        assert_eq!(registered.checkpoint32, Some(checkpoint32.id));

        // Registration is the root-CAS boundary; this local order check is not crash evidence.
        for cut in 1_u32..=32 {
            if !(25..=31).contains(&cut) {
                store
                    .delete(&Path::from(format!("{name}/delta/{cut}")))
                    .await
                    .unwrap();
            }
        }
        let reader = open_bounded_hybrid_reader(store, name).await.unwrap();
        for cut in [24, 29, 30, 31, 32] {
            assert_eq!(reader.read_cut(cut).await.unwrap(), cut);
        }
        assert_eq!(
            reader.scan_retained_cuts().await.unwrap(),
            [24, 29, 30, 31, 32]
        );
        assert!(reader.read_cut(28).await.is_err());
        reader.close().await.unwrap();
    }
}
