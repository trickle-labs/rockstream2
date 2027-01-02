//! Compare independently funded invocations with the historical cumulative debit.
use super::*;
use crate::native::{
    db,
    recovery_dispatch::MEMORY,
    supervision::{Settlement, Step, Supervisor},
};
use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as StoreResult, path::Path,
};
use slatedb::{VersionedManifest, admin::Admin};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

#[path = "seven.rs"]
mod seven;

const FORMAT: NativeFormat = NativeFormat::Ms147;
const QUERY: Option<ApplicationQuery> = Some(ApplicationQuery::Semi);
const RETRY: usize = 210_773_846;

fn cold(counters: Counters) -> Outcome<Engine<'static>> {
    let mut engine = make_engine(FORMAT, MS147_RECOVERY_WORK)?;
    engine.counters = counters;
    engine.counters.begin_work();
    engine
        .counters
        .charge_work(lifecycle::activation_work_for_format(false, FORMAT)?)?;
    engine.counters.charge_work(subscription::TURN_WORK)?;
    Ok(engine)
}

async fn open(engine: &mut Engine<'_>, fresh: bool) -> Outcome<Authority> {
    Authority::open(
        Supervisor::explicit(
            0,
            "test",
            crate::native::application_query(&engine.schemas)?,
        )
        .dispatch()?,
        fresh,
        Some(5),
        Some(engine.init_work()?),
        &mut engine.counters,
    )
    .await
}

pub(super) async fn reconcile() -> Outcome<()> {
    for n in [889, 888, 1024] {
        let store = Arc::new(InMemory::new());
        MEMORY
            .scope(store.clone(), low_build_cycles(store, n))
            .await?;
    }
    inherited_worker().await?;
    for (pending, overlap) in [(false, false), (false, true), (true, false)] {
        let store = Arc::new(InMemory::new());
        MEMORY
            .scope(store.clone(), history(store, pending, overlap))
            .await?;
    }
    let store = Arc::new(InMemory::new());
    MEMORY
        .scope(store.clone(), interrupted_twice(store))
        .await?;
    for end in [LowEnd::Complete, LowEnd::Interrupted, LowEnd::Short] {
        let store = Arc::new(InMemory::new());
        MEMORY
            .scope(store.clone(), Box::pin(low_retry(store, end)))
            .await?;
    }
    Box::pin(wal_boundary_agreement()).await?;
    Ok(())
}

// Disposable adversarial views; LIST/HEAD disagreement is outside the provider contract.
#[derive(Debug)]
struct BoundaryFault {
    inner: Arc<InMemory>,
    key: String,
    omit_list: bool,
    prefix_only: bool,
    fail_head: bool,
    advance_manifest: bool,
    advanced: Arc<AtomicBool>,
    puts: Arc<Mutex<Vec<String>>>,
}

impl std::fmt::Display for BoundaryFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WAL-boundary in-memory fault")
    }
}

impl BoundaryFault {
    async fn advance_manifest_revision(&self) -> StoreResult<()> {
        let prefix = Path::from(format!("{MS147_PATH}/manifest"));
        let mut manifests = self
            .inner
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await?;
        manifests.sort_by_key(|meta| meta.location.clone());
        let latest = manifests
            .pop()
            .ok_or_else(|| object_store::Error::Generic {
                store: "WAL-boundary test",
                source: Box::new(std::io::Error::other("missing manifest for revision test")),
            })?;
        let id = latest
            .location
            .filename()
            .and_then(|name| name.strip_suffix(".manifest"))
            .and_then(|name| name.parse::<u64>().ok())
            .ok_or_else(|| object_store::Error::Generic {
                store: "WAL-boundary test",
                source: Box::new(std::io::Error::other("invalid manifest revision")),
            })?;
        let next = id
            .checked_add(1)
            .ok_or_else(|| object_store::Error::Generic {
                store: "WAL-boundary test",
                source: Box::new(std::io::Error::other("manifest revision overflow")),
            })?;
        let bytes = self.inner.get(&latest.location).await?.bytes().await?;
        self.inner
            .put_opts(
                &Path::from(format!("{MS147_PATH}/manifest/{next:020}.manifest")),
                bytes.into(),
                PutOptions::from(object_store::PutMode::Create),
            )
            .await?;
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for BoundaryFault {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.puts.lock().unwrap().push(path.to_string());
        self.inner.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> StoreResult<GetResult> {
        if self.advance_manifest
            && opts.head
            && path.as_ref() == self.key
            && !self.advanced.load(Ordering::SeqCst)
        {
            self.advance_manifest_revision().await?;
            self.advanced.store(true, Ordering::SeqCst);
        }
        if self.fail_head && opts.head && path.as_ref() == self.key {
            return Err(object_store::Error::Generic {
                store: "WAL-boundary test",
                source: Box::new(std::io::Error::other("deliberately missing HEAD evidence")),
            });
        }
        self.inner.get_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        let list = self.inner.list(prefix);
        if !self.omit_list
            || self.prefix_only
                && prefix.is_none_or(|prefix| prefix.as_ref() != format!("{MS147_PATH}/wal"))
        {
            return list;
        }
        let key = self.key.clone();
        list.filter(move |item| {
            std::future::ready(match item {
                Ok(meta) => meta.location.as_ref() != key.as_str(),
                Err(_) => true,
            })
        })
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> StoreResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

async fn wal_boundary_agreement() -> Outcome<()> {
    let store = Arc::new(InMemory::new());
    MEMORY.scope(store.clone(), Box::pin(seed(false))).await?;
    let admin = Admin::builder(MS147_PATH.to_owned(), store.clone()).build();
    let empty = admin
        .read_manifest(None)
        .await?
        .ok_or("missing WAL-boundary test manifest")?;
    let empty_tail = recovery_tail::verify(store.clone(), MS147_PATH, &empty).await?;
    assert_eq!(
        empty_tail.files, 0,
        "test requires an empty healthy WAL suffix"
    );

    let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let authority = MEMORY
        .scope(store.clone(), Box::pin(open(&mut engine, false)))
        .await?;
    assert_eq!(authority.epoch, empty.writer_epoch() + 1);
    authority
        .db
        .close_with_options(slatedb::config::CloseOptions { flush_type: None })
        .await?;

    let before = admin
        .read_manifest(None)
        .await?
        .ok_or("missing interrupted-recovery manifest")?;
    let verified = recovery_tail::verify(store.clone(), MS147_PATH, &before).await?;
    assert!(
        verified.files > 0,
        "ordinary open must leave a zero-byte fence"
    );
    let through = before
        .replay_after_wal_id()
        .checked_add(u64::try_from(verified.files)?)
        .ok_or("test WAL boundary overflow")?;
    let key = format!("{MS147_PATH}/wal/{through:020}.sst");
    assert_eq!(store.head(&Path::from(key.clone())).await?.size, 0);
    let baseline: std::collections::BTreeMap<_, _> = store
        .list(None)
        .map_ok(|meta| (meta.location, meta.size))
        .try_collect()
        .await?;

    for (omit_list, prefix_only, fail_head, name) in [
        (
            true,
            true,
            false,
            "WAL-prefix LIST omits a valid zero-byte fence",
        ),
        (false, false, true, "WAL HEAD evidence is unavailable"),
    ] {
        let fault = Arc::new(BoundaryFault {
            inner: store.clone(),
            key: key.clone(),
            omit_list,
            prefix_only,
            fail_head,
            advance_manifest: false,
            advanced: Arc::new(AtomicBool::new(false)),
            puts: Arc::default(),
        });
        let puts = fault.puts.clone();
        let error = MEMORY
            .scope(
                fault,
                Box::pin(async {
                    let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                    Box::pin(open(&mut engine, false)).await
                }),
            )
            .await
            .err()
            .ok_or(name)?;
        let after = admin
            .read_manifest(None)
            .await?
            .ok_or("missing manifest after WAL-boundary refusal")?;
        eprintln!(
            "WAL boundary negative={name:?} error={error} manifest={} epoch={} -> {} epoch={} puts={:?}",
            before.id(),
            before.writer_epoch(),
            after.id(),
            after.writer_epoch(),
            *puts.lock().unwrap()
        );
        assert!(
            error.to_string().contains("changed WAL end")
                || error.to_string().contains("missing WAL")
                || fail_head,
            "{name}: {error}"
        );
        assert_eq!(
            (after.id(), after.writer_epoch()),
            (before.id(), before.writer_epoch())
        );
        assert_eq!(
            store
                .list(None)
                .map_ok(|meta| (meta.location, meta.size))
                .try_collect::<std::collections::BTreeMap<_, _>>()
                .await?,
            baseline,
            "{name} changed durable objects"
        );
        assert!(
            puts.lock().unwrap().is_empty(),
            "{name} attempted a durable write"
        );
    }

    let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let recovered = MEMORY
        .scope(store.clone(), Box::pin(open(&mut engine, false)))
        .await?;
    assert_eq!(recovered.epoch, before.writer_epoch() + 1);
    recovered
        .db
        .close_with_options(slatedb::config::CloseOptions { flush_type: None })
        .await?;

    let nonempty_store = Arc::new(InMemory::new());
    MEMORY
        .scope(nonempty_store.clone(), Box::pin(seed(false)))
        .await?;
    let nonempty_admin = Admin::builder(MS147_PATH.to_owned(), nonempty_store.clone()).build();
    let seed_manifest = nonempty_admin
        .read_manifest(None)
        .await?
        .ok_or("missing nonempty seed manifest")?;
    seed_overlap(nonempty_store.clone(), &seed_manifest, 7_118).await?;
    let nonempty = nonempty_admin
        .read_manifest(None)
        .await?
        .ok_or("missing nonempty manifest")?;
    let nonempty_tail =
        recovery_tail::verify(nonempty_store.clone(), MS147_PATH, &nonempty).await?;
    assert_eq!(
        nonempty_tail.files, 1,
        "test requires one nonempty replay file"
    );
    assert_eq!(nonempty_tail.epoch, nonempty.writer_epoch());
    let nonempty_through = nonempty
        .replay_after_wal_id()
        .checked_add(u64::try_from(nonempty_tail.files)?)
        .ok_or("test WAL boundary overflow")?;
    let nonempty_key = format!("{MS147_PATH}/wal/{nonempty_through:020}.sst");
    assert!(
        nonempty_store
            .head(&Path::from(nonempty_key.clone()))
            .await?
            .size
            > 0
    );
    let conflicting_id = nonempty_through
        .checked_add(1)
        .ok_or("test WAL boundary overflow")?;
    let conflicting_key = format!("{MS147_PATH}/wal/{conflicting_id:020}.sst");
    let payload = nonempty_store
        .get(&Path::from(nonempty_key.clone()))
        .await?
        .bytes()
        .await?;
    nonempty_store
        .put_opts(
            &Path::from(conflicting_key.clone()),
            payload.clone().into(),
            PutOptions::from(PutMode::Create),
        )
        .await?;
    let nonempty_before = nonempty_store
        .list(None)
        .map_ok(|meta| (meta.location, meta.size))
        .try_collect::<std::collections::BTreeMap<_, _>>()
        .await?;
    let nonempty_fault = Arc::new(BoundaryFault {
        inner: nonempty_store.clone(),
        key: conflicting_key.clone(),
        omit_list: true,
        prefix_only: false,
        fail_head: false,
        advance_manifest: false,
        advanced: Arc::new(AtomicBool::new(false)),
        puts: Arc::default(),
    });
    let nonempty_puts = nonempty_fault.puts.clone();
    let attempt = MEMORY
        .scope(
            nonempty_fault,
            Box::pin(async {
                let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                Box::pin(open(&mut engine, false)).await
            }),
        )
        .await;
    let after = nonempty_admin
        .read_manifest(None)
        .await?
        .ok_or("missing manifest after nonempty WAL refusal")?;
    if let Ok(authority) = attempt {
        eprintln!(
            "WAL boundary nonempty pre-fix opened epoch={} manifest={} -> {} fence_puts={:?}",
            authority.epoch,
            nonempty.id(),
            after.id(),
            *nonempty_puts.lock().unwrap()
        );
        authority
            .db
            .close_with_options(slatedb::config::CloseOptions { flush_type: None })
            .await?;
        return Err("LIST/HEAD WAL-end disagreement reached ordinary writer publication".into());
    }
    let error = match attempt {
        Ok(_) => return Err("unexpected successful WAL-boundary open".into()),
        Err(error) => error,
    };
    eprintln!(
        "WAL boundary nonempty error={error} manifest={} epoch={} -> {} epoch={} puts={:?}",
        nonempty.id(),
        nonempty.writer_epoch(),
        after.id(),
        after.writer_epoch(),
        *nonempty_puts.lock().unwrap()
    );
    assert!(error.to_string().contains("changed WAL end"), "{error}");
    assert_eq!(
        (after.id(), after.writer_epoch()),
        (nonempty.id(), nonempty.writer_epoch())
    );
    assert_eq!(
        nonempty_store
            .list(None)
            .map_ok(|meta| (meta.location, meta.size))
            .try_collect::<std::collections::BTreeMap<_, _>>()
            .await?,
        nonempty_before,
        "WAL-boundary refusal changed durable objects"
    );
    assert!(nonempty_puts.lock().unwrap().is_empty());
    nonempty_store.delete(&Path::from(conflicting_key)).await?;

    let sparse_id = nonempty_through
        .checked_add(129)
        .ok_or("test WAL boundary overflow")?;
    let sparse_key = format!("{MS147_PATH}/wal/{sparse_id:020}.sst");
    nonempty_store
        .put_opts(
            &Path::from(sparse_key.clone()),
            payload.into(),
            PutOptions::from(PutMode::Create),
        )
        .await?;
    let sparse_before = nonempty_store
        .list(None)
        .map_ok(|meta| (meta.location, meta.size))
        .try_collect::<std::collections::BTreeMap<_, _>>()
        .await?;
    let sparse_fault = Arc::new(BoundaryFault {
        inner: nonempty_store.clone(),
        key: sparse_key.clone(),
        omit_list: true,
        prefix_only: true,
        fail_head: false,
        advance_manifest: false,
        advanced: Arc::new(AtomicBool::new(false)),
        puts: Arc::default(),
    });
    let sparse_puts = sparse_fault.puts.clone();
    let sparse_attempt = MEMORY
        .scope(
            sparse_fault,
            Box::pin(async {
                let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                Box::pin(open(&mut engine, false)).await
            }),
        )
        .await;
    let sparse_error = match sparse_attempt {
        Ok(authority) => {
            authority
                .db
                .close_with_options(slatedb::config::CloseOptions { flush_type: None })
                .await?;
            return Err("sparse higher WAL inventory unexpectedly opened".into());
        }
        Err(error) => error,
    };
    let sparse_after = nonempty_admin
        .read_manifest(None)
        .await?
        .ok_or("missing manifest after sparse WAL refusal")?;
    assert_eq!(sparse_error.to_string(), "changed WAL end");
    assert_eq!(
        (sparse_after.id(), sparse_after.writer_epoch()),
        (nonempty.id(), nonempty.writer_epoch())
    );
    assert_eq!(
        nonempty_store
            .list(None)
            .map_ok(|meta| (meta.location, meta.size))
            .try_collect::<std::collections::BTreeMap<_, _>>()
            .await?,
        sparse_before,
        "sparse WAL refusal changed durable objects"
    );
    assert!(sparse_puts.lock().unwrap().is_empty());
    nonempty_store.delete(&Path::from(sparse_key)).await?;

    let stale_fault = Arc::new(BoundaryFault {
        inner: nonempty_store.clone(),
        key: nonempty_key,
        omit_list: false,
        prefix_only: false,
        fail_head: false,
        advance_manifest: true,
        advanced: Arc::new(AtomicBool::new(false)),
        puts: Arc::default(),
    });
    let stale_advanced = stale_fault.advanced.clone();
    let stale_puts = stale_fault.puts.clone();
    let stale_before = nonempty_admin
        .read_manifest(None)
        .await?
        .ok_or("missing stale-basis manifest")?;
    let wal_before = nonempty_store
        .list(Some(&Path::from(format!("{MS147_PATH}/wal"))))
        .map_ok(|meta| (meta.location, meta.size))
        .try_collect::<std::collections::BTreeMap<_, _>>()
        .await?;
    let error = MEMORY
        .scope(
            stale_fault,
            Box::pin(async {
                let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
                Box::pin(open(&mut engine, false)).await
            }),
        )
        .await
        .err()
        .ok_or("changed manifest basis unexpectedly opened")?;
    let stale_after = nonempty_admin
        .read_manifest(None)
        .await?
        .ok_or("missing manifest after stale-basis refusal")?;
    assert_eq!(error.to_string(), "changed recovery manifest");
    assert!(stale_advanced.load(Ordering::SeqCst));
    assert_eq!(stale_after.id(), stale_before.id() + 1);
    assert_eq!(stale_after.writer_epoch(), stale_before.writer_epoch());
    assert_eq!(
        nonempty_store
            .list(Some(&Path::from(format!("{MS147_PATH}/wal"))))
            .map_ok(|meta| (meta.location, meta.size))
            .try_collect::<std::collections::BTreeMap<_, _>>()
            .await?,
        wal_before,
        "stale manifest refusal created a WAL fence"
    );
    assert!(stale_puts.lock().unwrap().is_empty());

    let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let healthy = MEMORY
        .scope(nonempty_store.clone(), Box::pin(open(&mut engine, false)))
        .await?;
    assert_eq!(healthy.epoch, stale_after.writer_epoch() + 1);
    healthy
        .db
        .close_with_options(slatedb::config::CloseOptions { flush_type: None })
        .await?;
    Ok(())
}

enum LowEnd {
    Complete,
    Interrupted,
    Short,
}

// Reach Low through the actual interrupted Normal open and exclusive drain.
async fn low_retry(store: Arc<InMemory>, end: LowEnd) -> Outcome<()> {
    let entry = || cold(Counters::with_work_budget(MS147_RECOVERY_WORK));
    seed(false).await?;
    db::interrupt_ms148_open(&mut entry()?).await?;
    db::drain(
        Supervisor::explicit(0, "test", QUERY).dispatch()?,
        &mut entry()?,
        Some(5),
    )
    .await?;
    let admin = Admin::builder(MS147_PATH.to_owned(), store.clone()).build();
    let mut supervisor =
        Supervisor::authorize(0, "test", ApplicationQuery::Semi, Step::Open, 4_000_000_000)?;
    let mut exact = 0;
    for k in 0..=3 {
        let manifest = admin.read_manifest(None).await?.unwrap();
        let v = recovery_tail::verify(store.clone(), MS147_PATH, &manifest).await?;
        assert_eq!(
            (v.continuation, v.ready_tail),
            (recovery_tail::Continuation::Low, 709)
        );
        assert_eq!(
            (v.seq, v.ownerless_fences, v.epoch, manifest.writer_epoch()),
            (2, k, 3 + k, 3 + k)
        );
        if k == 3 {
            for drain in [false, true] {
                let mut attempt = entry()?;
                let error = if drain {
                    db::drain(
                        Supervisor::explicit(0, "test", QUERY).dispatch()?,
                        &mut attempt,
                        Some(5),
                    )
                    .await
                    .unwrap_err()
                } else {
                    open(&mut attempt, false)
                        .await
                        .err()
                        .ok_or("unexpected Low admission")?
                };
                eprintln!(
                    "Low k={k} drain={drain} error={error} work={}",
                    attempt.counters.work_spent()
                );
                assert_eq!(error.to_string(), "Low retry exhausted");
                assert_eq!(
                    admin.read_manifest(None).await?.unwrap().id(),
                    manifest.id()
                );
                let after = recovery_tail::verify(store.clone(), MS147_PATH, &manifest).await?;
                assert_eq!(
                    (after.seq, after.ownerless_fences, after.epoch),
                    (2, k, 3 + k)
                );
            }
            return Ok(());
        }
        // Additional empty fences change neither the selected tables nor the
        // fetched bytes. Challenge both restore and command allowances.
        let short = k == 2 && matches!(end, LowEnd::Short);
        if short {
            let before = store.list(None).try_collect::<Vec<_>>().await?;
            for limit in [exact - 1, MS147_RECOVERY_WORK - 1] {
                let mut underfunded = cold(Counters::with_work_budget(limit))?;
                let error = open(&mut underfunded, false)
                    .await
                    .err()
                    .ok_or("underfunded Low open spent the last fence")?;
                assert_eq!(error.to_string(), "MS-147 recovery allocation");
                assert_eq!(store.list(None).try_collect::<Vec<_>>().await?, before);
            }
        }
        if k > 0 {
            // The interrupted worker has closed and the fresh inventory still selects Low stock.
            supervisor.settle(Settlement::VerifiedRetry(Step::Open));
        }
        let mut explicit;
        let launch = if k < 2 {
            supervisor.dispatch()?
        } else {
            assert!(supervisor.dispatch().is_err());
            // Even independent automatic funding cannot consume the last legal opportunity.
            let before = store.list(None).try_collect::<Vec<_>>().await?;
            let mut replacement = Supervisor::authorize(
                0,
                "test",
                ApplicationQuery::Semi,
                Step::Open,
                4_000_000_000,
            )?;
            let grant = replacement.dispatch()?;
            let mut probe = entry()?;
            let error = Authority::open(
                grant,
                false,
                Some(5),
                Some(probe.init_work()?),
                &mut probe.counters,
            )
            .await
            .err()
            .ok_or("automatic final attempt")?;
            assert_eq!(error.to_string(), "explicit recovery required");
            assert_eq!(store.list(None).try_collect::<Vec<_>>().await?, before);
            replacement.settle(Settlement::Stop);
            assert!(replacement.dispatch().is_err());
            explicit = Supervisor::explicit(0, "test", QUERY);
            explicit.dispatch()?
        };
        let mut engine = entry()?;
        let a = Authority::open(
            launch,
            false,
            Some(5),
            Some(engine.init_work()?),
            &mut engine.counters,
        )
        .await?;
        assert_eq!(a.epoch, 4 + k);
        let before_restore = engine.counters.work_spent();
        if short {
            // Exercise the old restore-only boundary against this funded snapshot.
            for limit in [exact - 1, exact] {
                let mut replay = cold(Counters::with_work_budget(limit))?;
                replay
                    .counters
                    .charge_work(before_restore - replay.counters.work_spent())?;
                let restored = State::restore_overlap_ms146(&a.db, &mut replay, 5, FORMAT).await;
                if limit < exact {
                    let err = restored.err().ok_or("unexpected short restore")?;
                    assert_eq!(err.to_string(), "restoring filtered");
                    eprintln!("Low short limit={limit} error={err}");
                } else {
                    sales(&restored?, 2);
                    assert_eq!(replay.counters.work_limit(), 0);
                }
            }
        }
        let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
        sales(&s, 2);
        assert_eq!(s.cut, SourceEnd(1));
        let work = engine.counters.work_spent();
        assert!(work + RETRY <= MS147_RECOVERY_WORK);
        eprintln!("Low k={k} through restore={work}");
        if k == 0 {
            exact = work;
        }
        assert_eq!(work, exact);
        if k == 2 && !matches!(end, LowEnd::Interrupted) {
            activate(&a, &mut s, &mut engine, work).await?;
            assert!(a.admit_ms147_ordinary_data()?);
            subscription::barrier(&a).await?;
            change(&a, &mut s, &mut engine, 2, 3).await?;
            // Seven Low rounds less two failed fences, the current fence and owner.
            updates(&a, &mut s, &mut engine, 2..=17).await?;
            assert_eq!(a.ms148_ledger().remaining(), 7050);
            assert_eq!(a.db.snapshot()?.seq(), 20);
            finish(a, store.clone()).await?;
            drop((s, engine));
            let mut engine = entry()?;
            let a = open(&mut engine, false).await?;
            assert_eq!(a.epoch, 7);
            let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
            sales(&s, 19);
            assert_eq!(s.cut, SourceEnd(18));
            let work = engine.counters.work_spent();
            assert!(work + RETRY <= MS147_RECOVERY_WORK);
            activate(&a, &mut s, &mut engine, work).await?;
            // Fresh authorization at Low/392 buys six rounds less the fence and owner.
            updates(&a, &mut s, &mut engine, 18..=33).await?;
            assert_eq!(s.cut, SourceEnd(34));
            return finish(a, store).await;
        }
        a.db.close_with_options(slatedb::config::CloseOptions { flush_type: None })
            .await?;
    }
    unreachable!()
}

async fn updates(
    a: &Authority,
    s: &mut State,
    engine: &mut Engine<'_>,
    range: std::ops::RangeInclusive<i64>,
) -> Outcome<()> {
    for n in range {
        assert!(a.admit_ms147_ordinary_data()?);
        subscription::barrier(a).await?;
        change(a, s, engine, n + 1, n + 2).await?;
    }
    let seq = a.db.snapshot()?.seq();
    let versions = a.ms148_ledger().remaining();
    assert!(a.admit_ms147_ordinary_data()?);
    // The next WAL now comes from headroom above the protected successor.
    subscription::barrier(a).await?;
    assert_eq!(a.db.snapshot()?.seq(), seq);
    assert_eq!(a.ms148_ledger().remaining(), versions);
    a.check()
}

async fn fresh(
    query: ApplicationQuery,
    rows: Vec<Change>,
) -> Outcome<(Authority, State, Engine<'static>)> {
    let mut engine = make_engine(FORMAT, MS147_AGGREGATE_LIMITS.work)?;
    engine.counters.begin_work();
    engine
        .counters
        .charge_work(lifecycle::activation_work_for_format(true, FORMAT)?)?;
    engine.counters.charge_work(subscription::TURN_WORK)?;
    assert_eq!(
        crate::native::application_query(&engine.schemas)?,
        Some(query)
    );
    let a = bounded("Authority::open", open(&mut engine, true)).await?;
    let mut s = State::new_overlap(SOURCE.into(), 5);
    s.init_application(query);
    s.init_delivery("test")?;
    s.init_ms147()?;
    let seed = tx(1, rows);
    let batch = s.apply(&mut engine, &seed)?;
    s.record_activation_work(engine.counters.work_spent())?;
    engine.counters.finish_activation();
    bounded(
        "authority.commit",
        a.commit_with_wal_rows(batch, BatchKind::Owner, s.batch_rows(), s.wal_rows()),
    )
    .await?;
    bounded("authority.activate", a.activate()).await?;
    s.set_owner_sequence(a.db.snapshot()?.seq());
    bounded("startup collection", a.startup_collect()).await?;
    Ok((a, s, engine))
}

async fn seed(pending: bool) -> Outcome<()> {
    let rows = fixture_1024(992, 32).into_iter().map(ins).collect();
    let (a, mut s, mut engine) = fresh(ApplicationQuery::Semi, rows).await?;
    if pending {
        assert_eq!(
            command(&a, &mut s, Control::Build(1, 0, SourceEnd(1))).await?["status"],
            "pending"
        );
        assert!(a.admit_pending(&s).await? && a.admit_ms147_pending_extension(0, 1024)?);
        change(&a, &mut s, &mut engine, 2, 9).await?;
    }
    a.db.close_with_options(slatedb::config::CloseOptions {
        flush_type: Some(FlushType::Wal),
    })
    .await?;
    Ok(())
}

// Two crashes after replay and reconstruction, before the owner commit.
async fn interrupted_twice(store: Arc<InMemory>) -> Outcome<()> {
    seed(false).await?;
    let mut shared = Counters::with_work_budget(MS147_RECOVERY_WORK);
    shared.begin_work();
    for epoch in 2..=3 {
        let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
        let a = open(&mut engine, false).await?;
        let s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
        sales(&s, 2);
        assert_eq!(s.cut, SourceEnd(1));
        assert_eq!(a.epoch, epoch);
        eprintln!(
            "before owner epoch={epoch} spent={}",
            engine.counters.work_spent()
        );
        a.db.close_with_options(slatedb::config::CloseOptions { flush_type: None })
            .await?;
        shared.charge_work(engine.counters.work_spent())?;
    }
    let prior = Admin::builder(MS147_PATH.to_owned(), store.clone())
        .build()
        .read_manifest(None)
        .await?
        .unwrap();
    let v = recovery_tail::verify(store.clone(), MS147_PATH, &prior).await?;
    assert_eq!((v.ownerless_fences, v.seq, v.epoch), (2, 1, 3));
    let spent = shared.work_spent();
    let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let a = open(&mut engine, false).await?;
    let owner = a.db.get(b"owner").await?;
    // Replay the third verification debit on the cumulative ledger, then test
    // the actual restore against that balance on the identical read snapshot.
    let before_restore = engine.counters.work_spent();
    shared.charge_work(before_restore)?;
    let mut short = make_engine(FORMAT, MS147_RECOVERY_WORK)?;
    short.counters = shared;
    let err = State::restore_overlap_ms146(&a.db, &mut short, 5, FORMAT)
        .await
        .err()
        .ok_or("unexpected shared funding")?;
    eprintln!(
        "joint refusal={err} remaining={}",
        short.counters.work_limit()
    );
    assert_eq!(err.to_string(), "W1-G admission: WorkLimit");
    assert_eq!(a.db.snapshot()?.seq(), 1);
    assert_eq!(a.db.get(b"owner").await?, owner);
    let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
    let work = engine.counters.work_spent();
    // Subtract the row debits to isolate both kernel streams and bounded reads.
    let mut scan = a.db.scan(..).await?;
    assert_eq!(scan.next().await?.unwrap().key, b"0head"[..]);
    let mut records = 0;
    while let Some(row) = scan.next().await? {
        let k = row.key.len();
        records += 5 * (k + row.value.len()) + (k + 32) * 121;
    }
    drop(scan);
    assert_eq!(work - before_restore - records, 2 * (197_767_694 + 393_568));
    eprintln!("separate third={work} aggregate={}", spent + work);
    assert_eq!(spent, 2 * work);
    assert!(spent + RETRY <= MS147_RECOVERY_WORK);
    assert!(spent + work > MS147_RECOVERY_WORK);
    sales(&s, 2);
    activate(&a, &mut s, &mut engine, work).await?;
    assert!(a.admit_ms147_ordinary_data()?);
    subscription::barrier(&a).await?;
    change(&a, &mut s, &mut engine, 2, 3).await?;
    delivered_snapshot(&a, &mut s).await?;
    finish(a, store).await
}

async fn delivered_snapshot(a: &Authority, s: &mut State) -> Outcome<()> {
    subscription::request(a, s, "grant 0 1 1").await?;
    let mut reply = subscription::request(a, s, "sub 0 0 1 register").await?;
    let mut rows = Vec::new();
    for kind in ["begin", "rows", "rows", "end"] {
        let token = reply["token"].as_str().ok_or("missing cursor")?;
        reply = subscription::request(a, s, &format!("sub 0 1 0 pull {token}")).await?;
        assert_eq!(reply["kind"], kind);
        assert_eq!(reply["snapshot"], true);
        rows.extend_from_slice(reply["rows"].as_array().unwrap());
    }
    let expected: Vec<_> = (0..16)
        .map(|id| json!([format!("R{id:031}"), 2, if id == 0 { "5" } else { "4" }, 1]))
        .collect();
    assert_eq!(rows, expected);
    let token = reply["token"].as_str().ok_or("missing end cursor")?;
    assert_eq!(
        subscription::request(a, s, &format!("sub 0 1 2 ack {token}")).await?["status"],
        "acked"
    );
    Ok(())
}

// A real interrupted claim and drain reach the three-round Low/200 stage.
async fn low_build_cycles(store: Arc<InMemory>, n: usize) -> Outcome<()> {
    let entry = || cold(Counters::with_work_budget(MS147_RECOVERY_WORK));
    let rows = fixture_1024(n - 32, 32).into_iter().map(ins).collect();
    let (seed, _, _) = fresh(ApplicationQuery::Semi, rows).await?;
    seed.close().await?;
    drop(seed);
    db::interrupt_ms148_open(&mut entry()?).await?;
    db::drain(
        Supervisor::explicit(0, "test", QUERY).dispatch()?,
        &mut entry()?,
        Some(5),
    )
    .await?;
    let admin = Admin::builder(MS147_PATH.to_owned(), store.clone()).build();
    for tail in [709, 392, 328, 264, 200, 136] {
        let m = admin.read_manifest(None).await?.unwrap();
        let v = recovery_tail::verify(store.clone(), MS147_PATH, &m).await?;
        assert_eq!(v.ready_tail, tail);
        let mut engine = entry()?;
        let a = open(&mut engine, false).await?;
        let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;

        let work = engine.counters.work_spent();
        activate(&a, &mut s, &mut engine, work).await?;
        recover(&a, &mut s).await?;
        subscription::barrier(&a).await?;
        if tail == 200 {
            for id in [1, 2] {
                // Allow the previous files to reach the collection age.
                tokio::time::sleep(Duration::from_millis(2350)).await;
                a.collect().await?;

                let r = command(&a, &mut s, Control::Build(id, 0, SourceEnd(1))).await?;
                assert_eq!(r["status"], "pending");
                assert_eq!(count_live_b_keys(&a.db).await?, n);
                assert_eq!(
                    command(&a, &mut s, Control::Cancel(id)).await?["status"],
                    "cancelled"
                );
                assert_eq!(count_live_b_keys(&a.db).await?, 0);
            }
            assert!(a.admit_ms147_ordinary_data()?);
            subscription::barrier(&a).await?;
            change(&a, &mut s, &mut engine, 2, 3).await?;
            a.db.close_with_options(slatedb::config::CloseOptions { flush_type: None })
                .await?;
            continue;
        }
        if tail == 136 {
            assert_eq!(s.cut, SourceEnd(2));
            assert_eq!(s.status()["operation"], 2);
            assert_eq!(s.status()["status"], "cancelled");
            assert_eq!(count_live_b_keys(&a.db).await?, 0);
            sales(&s, 3);
            delivered_snapshot(&a, &mut s).await?;
            assert!(a.admit_ms147_ordinary_data()?);
            subscription::barrier(&a).await?;
            change(&a, &mut s, &mut engine, 3, 4).await?;
        }
        finish(a, store.clone()).await?;
    }
    Ok(())
}

async fn seed_overlap(
    store: Arc<InMemory>,
    before: &VersionedManifest,
    left: usize,
) -> Outcome<()> {
    // Synthetic paired control, like only_an_exact_first_overlap_is_covered.
    let mut base = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let (_, remaining) = recovery_tail::verify_with_versions(
        store.clone(),
        MS147_PATH,
        before,
        Some(&mut base.counters),
    )
    .await?;
    assert_eq!(remaining, left);
    let id = before.replay_after_wal_id();
    let wal = |i: u64| object_store::path::Path::from(format!("{MS147_PATH}/wal/{i:020}.sst"));
    let bytes = store.get(&wal(id)).await?.bytes().await?;
    let size = bytes.len();
    store.put(&wal(id + 1), bytes.into()).await?;
    let mut copy = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let (_, remaining) = recovery_tail::verify_with_versions(
        store.clone(),
        MS147_PATH,
        before,
        Some(&mut copy.counters),
    )
    .await?;
    let delta = copy.counters.work_spent() - base.counters.work_spent();
    eprintln!("overlap WAL={size} extra={delta}");
    assert_eq!(remaining, left);
    // Independent WAL pricing. n=0, 64 result entries, no parent comparison.
    let mut expected = size;
    let mut rows = slatedb::WalReader::new(MS147_PATH, store.clone())
        .get(id + 1)
        .iterator()
        .await?;
    while let Some(row) = rows.next().await? {
        let k = row.key.len();
        let b = row.value.len();
        let index = (k + 8) * 11 + k * 121 + 578;
        expected += index
            + if row.key == b"0head"[..] {
                assert_eq!(row.seq, 1);
                let entry = 33 * 32 + 36 * 48 + 24 * 8 + 22 * 16 + 3;
                let misc = 1185 * 44 * 9 + 64 * 44 * 25 + 32 * 512 + 10000;
                25 * b + 15 * 8192 + 16384 + (160 + 64) * entry + 32768 + misc + 1_454_080
            } else {
                5 * (k + b) + 3 * k
            };
    }
    assert_eq!(delta, expected);
    Ok(())
}

async fn history(store: Arc<InMemory>, pending: bool, overlap: bool) -> Outcome<()> {
    seed(pending).await?;
    let admin = Admin::builder(MS147_PATH.to_owned(), store.clone()).build();
    let before = admin.read_manifest(None).await?.unwrap();
    let left = if pending { 6_089 } else { 7_118 };
    if overlap {
        seed_overlap(store.clone(), &before, left).await?;
    }
    let mut failed = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    db::interrupt_ms148_open(&mut failed).await?;
    let first = failed.counters.work_spent();
    let fixed = lifecycle::activation_work_for_format(false, FORMAT)?
        + subscription::TURN_WORK
        + failed.init_work()?;
    assert_eq!(fixed, 339_269_010);
    let prior = admin.read_manifest(None).await?.unwrap();
    let (v, versions) =
        recovery_tail::verify_with_versions(store.clone(), MS147_PATH, &prior, None).await?;
    eprintln!(
        "prior {pending} {overlap} {first} {versions} {} {} {}",
        v.files, v.seq, v.epoch
    );
    assert_eq!(
        (v.files, v.seq, versions),
        (
            usize::from(pending || overlap),
            if pending { 3 } else { 1 },
            left
        )
    );
    assert_eq!((prior.writer_epoch(), v.epoch), (2, 1));

    let before = store.list(None).try_collect::<Vec<_>>().await?;
    for mut short in [
        cold(failed.counters)?,
        cold(Counters::with_work_budget(MS147_RECOVERY_WORK - 1))?,
    ] {
        let error = db::drain(
            Supervisor::explicit(0, "test", QUERY).dispatch()?,
            &mut short,
            Some(5),
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "MS-147 recovery allocation");
        assert_eq!(store.list(None).try_collect::<Vec<_>>().await?, before);
    }
    let mut supervisor = Supervisor::authorize(
        0,
        "test",
        ApplicationQuery::Semi,
        Step::Drain,
        4_000_000_000,
    )?;
    let launch = supervisor.dispatch()?;
    let mut drain = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    db::drain(launch, &mut drain, Some(5)).await?;
    let second = first + drain.counters.work_spent();
    let post = admin.read_manifest(None).await?.unwrap();
    let mut check = Counters::with_work_budget(MS147_RECOVERY_WORK);
    check.begin_work();
    let (v, after) =
        recovery_tail::verify_with_versions(store.clone(), MS147_PATH, &post, Some(&mut check))
            .await?;
    assert_eq!(after, left);
    let selected = check.work_spent();
    for short in [true, false] {
        let mut probe = Counters::with_work_budget(selected - usize::from(short));
        probe.begin_work();
        let result =
            recovery_tail::verify_with_versions(store.clone(), MS147_PATH, &post, Some(&mut probe))
                .await;
        if short {
            assert_eq!(result.unwrap_err().to_string(), "replacement work limit");
        } else {
            assert_eq!(result?.1, left);
            assert_eq!(probe.work_limit(), 0);
        }
    }
    assert_eq!(admin.read_manifest(None).await?.unwrap().id(), post.id());
    assert_eq!(
        (v.epoch, v.files, v.continuation),
        (3, 0, recovery_tail::Continuation::Low)
    );

    supervisor.settle(Settlement::Drained(v.continuation));
    let launch = supervisor.dispatch()?;
    let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
    let a = Authority::open(
        launch,
        false,
        Some(5),
        Some(engine.init_work()?),
        &mut engine.counters,
    )
    .await?;
    assert!(supervisor.dispatch().is_err());
    let verified = second + engine.counters.work_spent();
    assert_eq!(a.ms148_ledger().remaining(), left);
    let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
    let total = second + engine.counters.work_spent();
    eprintln!(
        "pending={pending} overlap={overlap} first={first} drain={second} verified={verified} total={total}"
    );
    // The initial and final stock invocations retain the inventory.
    // The intervening drain verifies without a heartbeat wait.
    // Every MS-147 nonfresh open prospectively charges inherited::CLASSIFY_WORK.
    let capture = 2560 * 1024;
    let classify = crate::native::db::inherited::CLASSIFY_WORK;
    assert_eq!(verified - second, fixed + selected + capture + classify);
    eprintln!(
        "selected={} drained_restore={} writable_restore={}",
        selected,
        second - 2 * first - selected + capture,
        total - verified
    );
    // The two live images differ only by the one-byte-shorter Low owner (five work units).
    assert_eq!(
        second - 2 * first - selected + capture,
        total - verified + 5
    );
    for work in [first, second - first, total - second] {
        assert!(work > RETRY && work + RETRY <= MS147_RECOVERY_WORK);
    }
    // All three commands together would have invaded the protected floor.
    assert!(MS147_RECOVERY_WORK - total < RETRY);
    assert_eq!(
        engine.counters.work_limit(),
        MS147_RECOVERY_WORK - RETRY - (total - second)
    );
    sales(&s, if pending { 9 } else { 2 });
    activate(&a, &mut s, &mut engine, total - second).await?;
    assert_eq!(s.pending(), pending);
    assert_eq!(s.cut, SourceEnd(if pending { 2 } else { 1 }));
    assert_eq!(
        count_live_b_keys(&a.db).await?,
        if pending { 1024 } else { 0 }
    );
    let objects = store
        .list(None)
        .try_fold(0usize, |n, _| async move { Ok(n + 1) })
        .await?;
    if pending {
        assert_eq!(s.pending_tail_len(), Some(1));
        assert!(!s.expired());
    }
    recover(&a, &mut s).await?;
    eprintln!("objects={objects} recovered={}", s.status());
    if s.pending() {
        assert!(pending && objects <= 134);
        assert!(a.admit_pending(&s).await? && a.admit_ms147_pending_extension(1, 1024)?);
    } else {
        if pending {
            assert_eq!(s.status()["reason"], "capacity");
            assert_eq!(a.ms148_ledger().remaining(), left - 1025);
            assert_eq!(count_live_b_keys(&a.db).await?, 0);
        }
        assert!(a.admit_ms147_ordinary_data()?);
        subscription::barrier(&a).await?;
    }
    change(&a, &mut s, &mut engine, if pending { 9 } else { 2 }, 3).await?;
    finish(a, store).await
}

async fn finish(a: Authority, store: Arc<InMemory>) -> Outcome<()> {
    let last = a.db.snapshot()?.seq();
    bounded("close", a.close()).await?;
    let manifest = Admin::builder(MS147_PATH.to_owned(), store.clone())
        .build()
        .read_manifest(None)
        .await?
        .unwrap();
    let final_cut = recovery_tail::verify(store, MS147_PATH, &manifest).await?;
    assert_eq!(final_cut.seq, last);
    Ok(())
}

async fn activate(
    a: &Authority,
    s: &mut State,
    engine: &mut Engine<'_>,
    work: usize,
) -> Outcome<()> {
    s.check_delivery_time()?;
    // Store only the last command's work, as a real new process would.
    s.record_activation_work(work)?;
    bounded(
        "authority.commit",
        a.commit(WriteBatch::new(), BatchKind::Owner, 0),
    )
    .await?;
    bounded("authority.activate", a.activate()).await?;
    s.set_owner_sequence(a.db.snapshot()?.seq());
    bounded("startup collection", a.startup_collect()).await?;
    assert_eq!(
        engine.counters.work_limit(),
        MS147_RECOVERY_WORK - RETRY - work
    );
    engine.counters.finish_activation();
    engine.counters.set_work_budget(MS147_AGGREGATE_LIMITS.work);
    Ok(())
}

async fn change(
    a: &Authority,
    s: &mut State,
    engine: &mut Engine<'_>,
    old: i64,
    new: i64,
) -> Outcome<()> {
    let left = a.ms148_ledger().remaining();
    let order = |amount| Row::O(10_000, 0, amount);
    let end = s.cut.0.checked_add(1).ok_or("cut overflow")?;
    let batch = s.apply_bound(
        engine,
        &tx(end, vec![upd(order(old), order(new))]),
        SOURCE,
        1,
    )?;
    a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
        .await?;
    assert_eq!(s.cut, SourceEnd(end));
    assert_eq!(a.ms148_ledger().remaining(), left - 4);
    sales(s, new);
    Ok(())
}

fn sales(s: &State, amount: i64) {
    let rows: Vec<_> = (0..16)
        .map(|id| {
            let sum = if id == 0 { amount + 2 } else { 4 };
            json!([format!("R{id:031}"), 2, sum.to_string()])
        })
        .collect();
    assert_eq!(s.read("sales")["rows"], json!(rows));
}

// The old customer-first prefix can overflow before the NULL witness.
pub(super) async fn prefix(subscriber: bool) -> Outcome<()> {
    if subscriber {
        assert_eq!(recovery_tail::ms147_data_rows(), 161);
        assert_eq!(recovery_tail::ms147_pending_rows(1024, None)?, 2217);
        assert_eq!(recovery_tail::ms147_pending_rows(992, Some(1024))?, 1353);
    }
    // Same 65 images, query, turn size and cap. Only the private traversal changes.
    let mut view =
        View::profile_application(Plan::Indexed, ApplicationQuery::NotIn, MS147_SOURCE_ROWS);
    let rows: Vec<_> = std::iter::once(Row::O(100, 0, 2))
        .chain((1..=64).map(|i| Row::C(i, format!("r{i}"))))
        .collect();
    for chunk in rows.chunks(32) {
        view.apply(&chunk.iter().cloned().map(ins).collect::<Vec<_>>())?;
    }
    view.verify(&rows.into_iter().map(|row| (row.key(), row)).collect())?;
    assert!(view.app.as_ref().unwrap().is_empty());
    let mut forward =
        View::profile_application(Plan::Indexed, ApplicationQuery::NotIn, MS147_SOURCE_ROWS);
    let customers: Vec<_> = (1..=64).map(|i| ins(Row::C(i, format!("r{i}")))).collect();
    forward.apply(&customers[..32])?;
    assert_eq!(
        forward.apply(&customers[32..]).unwrap_err().to_string(),
        "missing contribution or full result"
    );
    for customers in [63, 64] {
        for drain in [false, true] {
            let store = Arc::new(InMemory::new());
            MEMORY
                .scope(
                    store.clone(),
                    prefix_history(store, customers, drain, subscriber),
                )
                .await?;
        }
    }
    Ok(())
}

async fn prefix_history(
    store: Arc<InMemory>,
    customers: i64,
    drain: bool,
    subscriber: bool,
) -> Outcome<()> {
    let query = ApplicationQuery::NotIn;
    let customer = |i| ins(Row::C(i, format!("r{i}")));
    let mut cursor = None;
    {
        let rows = (1..=32)
            .map(customer)
            .chain([ins(Row::O(100, 0, 2))])
            .collect();
        let (a, mut s, mut engine) = fresh(query, rows).await?;
        assert_eq!(
            command(&a, &mut s, Control::Build(1, 0, SourceEnd(1))).await?["status"],
            "pending"
        );
        assert_eq!(
            command(&a, &mut s, Control::Verify(1)).await?["status"],
            "verified"
        );
        assert_eq!(
            command(&a, &mut s, Control::Activate(1, SourceEnd(1))).await?["status"],
            "active"
        );
        assert_eq!(s.read("view")["rows"], json!([]));
        assert!(a.admit_ms147_ordinary_data()?);
        subscription::barrier(&a).await?;
        let batch = s.apply_bound(
            &mut engine,
            &tx(2, (33..=customers).map(customer).collect()),
            SOURCE,
            1,
        )?;
        a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
            .await?;
        checkpoint(&a.db).await?;
        if subscriber {
            subscription::request(&a, &mut s, "grant 0 1 1").await?;
            let start = subscription::request(&a, &mut s, "sub 0 0 1 register").await?;
            cursor = Some(deliver(&a, &mut s, start).await?);
        }
        assert_eq!(s.source_rows(), customers as usize + 1);
        assert_eq!(s.read("view")["rows"], json!([]));
        a.close().await?;
    }
    let entry = || cold(Counters::with_work_budget(MS147_RECOVERY_WORK));
    let admin = Admin::builder(MS147_PATH.to_owned(), store.clone()).build();
    if drain {
        db::interrupt_ms148_open(&mut entry()?).await?;
    }
    let manifest = admin.read_manifest(None).await?.unwrap();
    let (v, left) =
        recovery_tail::verify_with_versions(store.clone(), MS147_PATH, &manifest, None).await?;
    assert_eq!(
        (v.seq, v.epoch, v.files),
        (if subscriber { 7 } else { 4 }, 1, 0)
    );
    if subscriber {
        // Each new control replaces the head and can share its predecessor's L0.
        assert!((8053..=8057).contains(&left));
    } else {
        assert_eq!(left, 8120 - customers as usize);
    }
    assert_eq!(manifest.writer_epoch(), 1 + u64::from(drain));
    if drain {
        let mut engine = entry()?;
        let result = db::drain(
            Supervisor::explicit(0, "test", Some(query)).dispatch()?,
            &mut engine,
            Some(5),
        )
        .await;
        let work = engine.counters.work_spent();
        eprintln!("prefix customers={customers} drain left={left} spent={work}");
        assert!(work <= 1_576_650_163);
        result?;
    }
    // On the drain control this is an independently authorized third command.
    let mut engine = entry()?;
    let a = open(&mut engine, false).await?;
    let restored = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await;
    let work = engine.counters.work_spent();
    eprintln!("prefix customers={customers} stock left={left} spent={work}");
    assert!(work <= 1_328_380_527);
    let mut s = restored?;
    assert_eq!(s.cut, SourceEnd(2));
    assert_eq!(s.read("view")["rows"], json!([]));
    activate(&a, &mut s, &mut engine, work).await?;
    if let Some(frame) = cursor {
        let end = frame["token"].as_str().ok_or("missing end receipt")?;
        // A fresh writer starts without grants at both replacement clock values.
        let elapsed = std::time::Duration::from_secs(if drain { 1_000_000_000 } else { 0 });
        let pull = format!("sub 0 1 0 pull {end}");
        let stale = subscription::request_with_clock(&a, &mut s, &pull, || Ok(elapsed)).await?;
        assert_eq!(stale["error"], "RS_CURSOR_EXPIRED");
        let before = s.delivery_revision();
        let ack = format!("sub 0 1 2 ack {end}");
        let replay = subscription::request_with_clock(&a, &mut s, &ack, || Ok(elapsed)).await?;
        assert_eq!(replay, json!({"status":"acked"}));
        assert_eq!(s.delivery_revision(), before);
    }
    assert!(a.admit_ms147_ordinary_data()?);
    subscription::barrier(&a).await?;
    // Remove the NULL witness. On the longer arm the same order now hides C64.
    let changes = (33..=63)
        .map(|i| del(Row::C(i, format!("r{i}"))))
        .chain([if customers == 63 {
            del(Row::O(100, 0, 2))
        } else {
            upd(Row::O(100, 0, 2), Row::O(100, 64, 2))
        }])
        .collect();
    let batch = s.apply_bound(&mut engine, &tx(3, changes), SOURCE, 1)?;
    a.commit_with_wal_rows(batch, BatchKind::Data, s.batch_rows(), s.wal_rows())
        .await?;
    let mut regions: Vec<_> = (1..=32).map(|i| format!("r{i}")).collect();
    regions.sort();
    let expected: Vec<_> = regions.iter().map(|r| json!([[r], 1])).collect();
    assert_eq!(s.read("view")["rows"], json!(expected));
    finish(a, store).await
}

async fn deliver(a: &Authority, s: &mut State, mut frame: Value) -> Outcome<Value> {
    let mut rows = Vec::new();
    for kind in ["begin", "rows", "end"] {
        let cursor = frame["token"].as_str().ok_or("missing view cursor")?;
        frame = subscription::request(a, s, &format!("sub 0 1 0 pull {cursor}")).await?;
        assert_eq!(frame["kind"], kind);
        assert_eq!(frame["snapshot"], true);
        rows.extend_from_slice(frame["rows"].as_array().ok_or("missing view page")?);
    }
    assert!(rows.is_empty());
    let cursor = frame["token"].as_str().ok_or("missing end token")?;
    let ack = subscription::request(a, s, &format!("sub 0 1 2 ack {cursor}")).await?;
    assert_eq!(ack["status"], "acked");
    Ok(frame)
}

// Fork at a real Running revision. A fresh worker cannot claim until the
// strict heartbeat deadline, and the first merge GET then takes 5.2 s.
async fn inherited_worker() -> Outcome<()> {
    use db::compaction_test::CountPuts;
    use std::time::Duration;
    let store = Arc::new(InMemory::new());
    let probe = Arc::new(CountPuts::track(store.clone()));
    let (child, pin) = MEMORY
        .scope(probe.clone(), async {
            let rows = fixture_1024(992, 32).into_iter().map(ins).collect();
            let (a, mut s, mut engine) = fresh(ApplicationQuery::Semi, rows).await?;
            for i in 2..=8 {
                if i == 8 {
                    subscription::request(&a, &mut s, "grant 0 1 1").await?;
                    subscription::request(&a, &mut s, "sub 0 0 1 register").await?;
                    subscription::request(&a, &mut s, "protect 1").await?;
                    probe.arm();
                }
                assert!(a.admit_ms147_ordinary_data()?);
                subscription::barrier(&a).await?;
                change(&a, &mut s, &mut engine, i, i + 1).await?;
                a.flush().await?;
                if i == 4 {
                    bounded("first merge", async {
                        while a.db.manifest().l0().len() >= 4 {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                        Ok(())
                    })
                    .await?;
                }
            }
            let pin = subscription::request(&a, &mut s, "protected 1").await?;
            assert_eq!(pin["status"], "protected");
            bounded("observe running", async {
                while !probe.delayed() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(())
            })
            .await?;
            let cut = Arc::new(store.fork());
            tokio::time::pause();
            bounded("close parent", a.close()).await?;
            Ok::<_, Box<dyn std::error::Error>>((cut, pin))
        })
        .await?;
    let admin = Admin::builder(MS147_PATH, child.clone()).build();
    let prior = admin.read_manifest(None).await?.unwrap();
    assert_eq!((prior.l0().len(), prior.compacted().len()), (4, 1));
    let jobs = admin.read_compactions(None).await?.unwrap();
    let running = jobs
        .recent_compactions()
        .find(|j| j.status() == slatedb::compactor::CompactionStatus::Running)
        .unwrap();
    assert!(running.worker().is_some());
    // Cancellation before expiry and a same-path same-length replacement
    // during the wait both leave the builder and owner untouched.
    let stale = Arc::new(child.fork());
    MEMORY
        .scope(stale.clone(), async {
            let before = stale.list(None).try_collect::<Vec<_>>().await?;
            let mut under = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            assert!(
                tokio::time::timeout(Duration::from_millis(100), open(&mut under, false))
                    .await
                    .is_err()
            );
            assert_eq!(stale.list(None).try_collect::<Vec<_>>().await?, before);
            let mut other = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let replace = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let key = &before[0].location;
                let bytes = stale.get(key).await?.bytes().await?;
                stale.put(key, bytes.into()).await?;
                stale.list(None).try_collect::<Vec<_>>().await
            };
            let (denied, after) = tokio::join!(open(&mut other, false), replace);
            assert_eq!(
                denied.err().unwrap().to_string(),
                "changed recovery inventory"
            );
            assert_eq!(stale.list(None).try_collect::<Vec<_>>().await?, after?);
            Ok::<_, Box<dyn std::error::Error>>(())
        })
        .await?;
    let probe = Arc::new(CountPuts::track(child.clone()));
    MEMORY
        .scope(probe.clone(), async {
            let mut engine = cold(Counters::with_work_budget(MS147_RECOVERY_WORK))?;
            let start = tokio::time::Instant::now();
            let a = bounded("Authority::open", open(&mut engine, false)).await?;
            let opened = start.elapsed();
            let mut s = State::restore_overlap_ms146(&a.db, &mut engine, 5, FORMAT).await?;
            sales(&s, 9);
            let work = engine.counters.work_spent();
            probe.arm();
            let result = bounded(
                "authority.activate",
                activate(&a, &mut s, &mut engine, work),
            )
            .await;
            eprintln!(
                "inherited Running opened={opened:?}, activated={:?} result={result:?}",
                start.elapsed()
            );
            result?;
            assert!(start.elapsed() < Duration::from_secs(20) && probe.delayed());
            assert_eq!(a.epoch, prior.writer_epoch() + 1);
            assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
            assert!(a.admit_ms147_ordinary_data()?);
            subscription::barrier(&a).await?;
            change(&a, &mut s, &mut engine, 9, 10).await?;
            assert_eq!(subscription::request(&a, &mut s, "protected 1").await?, pin);
            finish(a, child).await
        })
        .await?;
    tokio::time::resume();
    Ok(())
}

#[path = "ms148_windows.rs"]
mod windows;
