//! Local W1-G storage-layout diagnostic. Not a layout qualification.

use sha2::{Digest, Sha256};
use slatedb::{
    object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion},
    Db, WriteBatch,
};
use std::{collections::BTreeMap, error::Error, sync::Arc};

use std::io::{self, Write};

#[cfg(test)]
use slatedb::object_store::memory::InMemory;

type Rows = BTreeMap<String, String>;

const PURE_ATTEMPTS: [&str; 4] = ["attempt-1", "attempt-2", "attempt-3", "attempt-4"];

#[derive(Debug)]
struct UnretainedHistoryCut;

impl std::fmt::Display for UnretainedHistoryCut {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output.write_str("invalid or unretained history cut")
    }
}

impl Error for UnretainedHistoryCut {}

fn fixture() -> Result<BTreeMap<u8, Rows>, Box<dyn Error>> {
    let mut cuts = BTreeMap::<u8, Rows>::new();
    for line in include_str!("../../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let parts: Vec<_> = line.split(',').collect();
        let cut = parts[0].parse()?;
        cuts.entry(cut)
            .or_default()
            .insert(parts[1].to_owned(), format!("{},{}", parts[2], parts[3]));
    }
    // W1-G's fourth cut is Q(empty), which has no rows in the fixture.
    cuts.insert(4, Rows::new());
    Ok(cuts)
}

fn transaction_results(input: &str) -> Result<BTreeMap<u8, Rows>, Box<dyn Error>> {
    let mut epochs = BTreeMap::<u8, Vec<&str>>::new();
    for line in input
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
    {
        let epoch = line.split(',').next().ok_or("missing epoch")?.parse()?;
        epochs.entry(epoch).or_default().push(line);
    }
    let mut customers = BTreeMap::new();
    let mut orders = BTreeMap::new();
    let mut cuts = BTreeMap::new();
    for (epoch, lines) in epochs {
        if usize::from(epoch) != cuts.len() || epoch >= 4 {
            return Err("invalid W1-G epoch sequence".into());
        }
        for line in lines {
            let fields: Vec<_> = line.split(',').collect();
            if fields.len() != 6 {
                return Err("invalid W1-G transaction".into());
            }
            let id = fields[3].parse::<i64>()?;
            match (fields[1], fields[2]) {
                ("customer", "1") => {
                    if customers.insert(id, fields[4].to_owned()).is_some() {
                        return Err("duplicate customer".into());
                    }
                }
                ("customer", "-1") => {
                    if customers.remove(&id).as_deref() != Some(fields[4]) {
                        return Err("customer preimage mismatch".into());
                    }
                }
                ("order", "1") => {
                    if orders
                        .insert(id, (fields[4].parse()?, fields[5].parse()?))
                        .is_some()
                    {
                        return Err("duplicate order".into());
                    }
                }
                ("order", "-1") => {
                    if orders.remove(&id) != Some((fields[4].parse()?, fields[5].parse()?)) {
                        return Err("order preimage mismatch".into());
                    }
                }
                _ => return Err("invalid W1-G relation or weight".into()),
            }
        }
        let rows = w1g_oracle::evaluate(&customers, &orders)
            .into_iter()
            .map(|(region, (count, sum))| (region, format!("{count},{sum}")))
            .collect();
        cuts.insert(epoch + 1, rows);
    }
    if cuts.len() != 4 {
        return Err("missing W1-G epoch".into());
    }
    Ok(cuts)
}

async fn stage(db: &Db, attempt: &str, rows: &Rows) -> Result<(), Box<dyn Error>> {
    let mut batch = WriteBatch::new();
    for region in ["North", "South"] {
        batch.put(
            format!("attempt/{attempt}/{region}"),
            rows.get(region).map(String::as_str).unwrap_or("-"),
        );
    }
    db.write(batch).await?.await_durable().await?;
    Ok(())
}

fn root_body(attempts: &[&str]) -> String {
    format!("{}:{}", attempts.len(), attempts.join(","))
}

async fn read_cut(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    cut: usize,
) -> Result<Rows, Box<dyn Error>> {
    let body = store
        .get(&Path::from("pure-history/root"))
        .await?
        .bytes()
        .await?;
    let (upper, attempts) = std::str::from_utf8(&body)?
        .split_once(':')
        .ok_or("invalid history root")?;
    let upper: usize = upper.parse()?;
    if upper == 0 {
        if !attempts.is_empty() {
            return Err("invalid history root".into());
        }
        if cut == 0 {
            return Ok(Rows::new());
        }
        return Err(UnretainedHistoryCut.into());
    }
    let attempts: Vec<_> = attempts.split(',').collect();
    if upper > 4 || attempts.len() != upper {
        return Err("invalid history root".into());
    }
    if cut == 0 || cut > upper {
        return Err(UnretainedHistoryCut.into());
    }
    read_attempt(db, attempts[cut - 1]).await
}

async fn read_attempt(db: &Db, attempt: &str) -> Result<Rows, Box<dyn Error>> {
    let mut rows = Rows::new();
    for region in ["North", "South"] {
        let value = db
            .get(format!("attempt/{attempt}/{region}"))
            .await?
            .ok_or("missing published history row")?;
        if value.as_ref() != b"-" {
            rows.insert(region.to_owned(), std::str::from_utf8(&value)?.to_owned());
        }
    }
    Ok(rows)
}

async fn publish_pure_history(
    store: &dyn ObjectStore,
    attempts: &[&str],
    version: Option<UpdateVersion>,
) -> Result<UpdateVersion, Box<dyn Error>> {
    let mode = version.map_or(PutMode::Create, PutMode::Update);
    Ok(store
        .put_opts(
            &Path::from("pure-history/root"),
            root_body(attempts).into(),
            mode.into(),
        )
        .await?
        .into())
}

#[allow(dead_code)] // Used by the probe binary sharing this fixture.
pub(crate) async fn crash_pure_w1g(
    store: Arc<dyn ObjectStore>,
    after_publication: bool,
) -> Result<(), Box<dyn Error>> {
    crash_pure_w1g_with_ready_hook(store, after_publication, || async { Ok(()) }).await
}

pub(crate) async fn crash_pure_w1g_with_ready_hook<F, Fut>(
    store: Arc<dyn ObjectStore>,
    after_publication: bool,
    before_ready: F,
) -> Result<(), Box<dyn Error>>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = io::Result<()>>,
{
    let generated = transaction_results(include_str!("../../../../fixtures/w1g/transactions.csv"))?;
    if generated != fixture()? {
        return Err("complete generated W1-G rows differ from frozen results".into());
    }
    let db = Db::open("pure-history/index", store.clone()).await?;
    let mut version = None;
    for cut in 1_u8..=3 {
        let selected = &PURE_ATTEMPTS[..usize::from(cut)];
        stage(&db, selected[selected.len() - 1], &generated[&cut]).await?;
        if cut < 3 || after_publication {
            version = Some(publish_pure_history(store.as_ref(), selected, version).await?);
        }
    }
    before_ready().await?;
    println!("READY");
    io::stdout().flush()?;
    std::future::pending::<()>().await;
    Ok(())
}

#[allow(dead_code)] // Used by the probe binary sharing this fixture.
pub(crate) async fn recover_pure_w1g(
    store: Arc<dyn ObjectStore>,
    visible: u8,
    ignore_root: bool,
) -> Result<(), Box<dyn Error>> {
    recover_pure_w1g_observed(store, visible, ignore_root, |_| {}).await
}

pub(crate) async fn recover_pure_w1g_observed(
    store: Arc<dyn ObjectStore>,
    visible: u8,
    ignore_root: bool,
    mut observe: impl FnMut(&'static str),
) -> Result<(), Box<dyn Error>> {
    if !matches!(visible, 2 | 3) {
        return Err("invalid expected pure W1-G crash cut".into());
    }
    let root = store.get(&Path::from("pure-history/root")).await?;
    let mut version = UpdateVersion {
        e_tag: root.meta.e_tag.clone(),
        version: root.meta.version.clone(),
    };
    if root.bytes().await?.as_ref() != root_body(&PURE_ATTEMPTS[..usize::from(visible)]).as_bytes()
    {
        return Err("wrong published W1-G cut after crash".into());
    }
    let expected = fixture()?;
    let db = Db::open("pure-history/index", store.clone()).await?;
    for cut in 1..=visible {
        if read_cut(&db, &store, usize::from(cut)).await? != expected[&cut] {
            return Err("retained W1-G history differs after crash".into());
        }
    }
    let staged = read_attempt(&db, PURE_ATTEMPTS[2]).await?;
    if staged != expected[&3] {
        return Err("durable staged W1-G attempt differs after crash".into());
    }
    let generated = transaction_results(include_str!("../../../../fixtures/w1g/transactions.csv"))?;
    if visible == 2 {
        if ignore_root && staged != expected[&visible] {
            return Err("negative-control: unpublished W1-G history became visible".into());
        }
        if ignore_root {
            return Err("negative-control unexpectedly matched".into());
        }
        match read_cut(&db, &store, 3).await {
            Err(error) if error.is::<UnretainedHistoryCut>() => {}
            Err(error) => return Err(error),
            Ok(_) => return Err("unpublished W1-G cut was not excluded".into()),
        }
        version = publish_pure_history(store.as_ref(), &PURE_ATTEMPTS[..3], Some(version)).await?;
    }
    observe("restore");
    // The cut-3 attempt is already durable in both cases. Recovery stages only cut 4.
    stage(&db, PURE_ATTEMPTS[3], &generated[&4]).await?;
    publish_pure_history(store.as_ref(), &PURE_ATTEMPTS, Some(version)).await?;
    db.close().await?;
    observe("advance");

    let db = Db::open("pure-history/index", store.clone()).await?;
    for cut in 1_u8..=4 {
        if read_cut(&db, &store, usize::from(cut)).await? != expected[&cut] {
            return Err("retained W1-G history differs after writable recovery".into());
        }
    }
    db.close().await?;
    observe("verify");
    println!("PURE-W1G-RECOVERED visible={visible} progressed=4 retained=4");
    Ok(())
}

async fn read_hybrid_cut(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    cut: usize,
) -> Result<Rows, Box<dyn Error>> {
    let body = store.get(&Path::from("hybrid/root")).await?.bytes().await?;
    let fields: Vec<_> = std::str::from_utf8(&body)?.split(':').collect();
    if fields.len() != 3 {
        return Err("invalid hybrid root".into());
    }
    let upper: usize = fields[0].parse()?;
    let _checkpoint = uuid::Uuid::parse_str(fields[1])?;
    let digests: Vec<_> = fields[2].split(',').collect();
    if upper == 0 || upper > 4 || digests.len() != upper || cut == 0 || cut > upper {
        return Err("invalid or unretained hybrid cut".into());
    }
    let mut rows = Rows::new();
    for region in ["North", "South"] {
        if let Some(value) = db.get(region).await? {
            rows.insert(region.to_owned(), std::str::from_utf8(&value)?.to_owned());
        }
    }
    for epoch in 1..=cut {
        let delta = store
            .get(&Path::from(format!("hybrid/delta/{epoch}")))
            .await?
            .bytes()
            .await?;
        if format!("{:x}", Sha256::digest(&delta)) != digests[epoch - 1] {
            return Err("hybrid delta digest mismatch".into());
        }
        let mut seen = BTreeMap::new();
        for line in std::str::from_utf8(&delta)?.lines() {
            let (region, value) = line.split_once('=').ok_or("invalid hybrid delta")?;
            if !["North", "South"].contains(&region) || seen.insert(region, ()).is_some() {
                return Err("invalid or duplicate hybrid region".into());
            }
            if value == "-" {
                rows.remove(region);
            } else {
                rows.insert(region.to_owned(), value.to_owned());
            }
        }
    }
    Ok(rows)
}

#[tokio::test]
async fn initial_empty_cut_is_visible_only_from_the_empty_root() -> Result<(), Box<dyn Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let version = publish_pure_history(store.as_ref(), &[], None).await?;
    let db = Db::open("pure-history/index", store.clone()).await?;

    assert!(read_cut(&db, &store, 0).await?.is_empty());

    let expected = fixture()?;
    stage(&db, PURE_ATTEMPTS[0], &expected[&1]).await?;
    publish_pure_history(
        store.as_ref(),
        &PURE_ATTEMPTS[..1],
        Some(version),
    )
    .await?;
    assert_eq!(read_cut(&db, &store, 1).await?, expected[&1]);
    assert!(read_cut(&db, &store, 0)
        .await
        .unwrap_err()
        .is::<UnretainedHistoryCut>());
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn unpublished_cut_is_distinct_from_root_failures() -> Result<(), Box<dyn Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = Db::open("pure-history/index", store.clone()).await?;
    assert!(!read_cut(&db, &store, 3)
        .await
        .unwrap_err()
        .is::<UnretainedHistoryCut>());

    let path = Path::from("pure-history/root");
    store.put(&path, "2:attempt-1".into()).await?;
    assert!(!read_cut(&db, &store, 3)
        .await
        .unwrap_err()
        .is::<UnretainedHistoryCut>());

    store.put(&path, "0:poison".into()).await?;
    assert!(!read_cut(&db, &store, 0)
        .await
        .unwrap_err()
        .is::<UnretainedHistoryCut>());

    store
        .put(&path, root_body(&PURE_ATTEMPTS[..2]).into())
        .await?;
    assert!(read_cut(&db, &store, 3)
        .await
        .unwrap_err()
        .is::<UnretainedHistoryCut>());
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn pure_history_and_hybrid_match_at_retained_cuts_after_reopen() -> Result<(), Box<dyn Error>>
{
    run(Arc::new(InMemory::new())).await
}

pub(crate) async fn run(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    exercise_layouts(
        include_str!("../../../../fixtures/w1g/transactions.csv"),
        store,
        true,
    )
    .await
}

pub(crate) async fn validate_idle_cut(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    kind: &str,
) -> Result<(), Box<dyn Error>> {
    match kind {
        "pure" => {
            let root = store
                .get(&Path::from("pure-history/root"))
                .await?
                .bytes()
                .await?;
            if root.as_ref() != b"4:attempt-1,attempt-2,attempt-3,attempt-4" {
                return Err("idle pure root mismatch".into());
            }
        }
        "hybrid" => {
            if db.get("_meta/applied_cut").await?.as_deref() != Some(b"3".as_slice()) {
                return Err("idle hybrid applied cut mismatch".into());
            }
            if db.get("_meta/dirty").await?.is_some() {
                return Err("idle hybrid index is dirty".into());
            }
        }
        _ => return Err("invalid layout".into()),
    }
    let mut rows = Rows::new();
    let mut scan = db.scan(..).await?;
    while let Some(entry) = scan.next().await? {
        let key = std::str::from_utf8(&entry.key)?;
        let region = match kind {
            "pure" => match key.strip_prefix("attempt/attempt-3/") {
                Some(region) => region,
                None => continue,
            },
            "hybrid" if key.starts_with("_meta/") => continue,
            "hybrid" => key,
            _ => unreachable!(),
        };
        if entry.value.as_ref() != b"-" {
            rows.insert(
                region.to_owned(),
                std::str::from_utf8(&entry.value)?.to_owned(),
            );
        }
    }
    if rows != fixture()?[&3] {
        return Err("idle cut-3 rows differ from frozen results".into());
    }
    Ok(())
}

pub(crate) async fn prepare_idle(store: Arc<dyn ObjectStore>) -> Result<(), Box<dyn Error>> {
    exercise_layouts(
        include_str!("../../../../fixtures/w1g/transactions.csv"),
        store,
        false,
    )
    .await
}

async fn cold_hybrid_root(
    store: &Arc<dyn ObjectStore>,
) -> Result<(uuid::Uuid, String), Box<dyn Error>> {
    let body = store.get(&Path::from("hybrid/root")).await?.bytes().await?;
    let fields: Vec<_> = std::str::from_utf8(&body)?.split(':').collect();
    if fields.len() != 3 || fields[0] != "4" {
        return Err("invalid cold hybrid root".into());
    }
    let checkpoint = uuid::Uuid::parse_str(fields[1])?;
    let digests: Vec<_> = fields[2].split(',').collect();
    if digests.len() != 4 {
        return Err("invalid cold hybrid root".into());
    }
    Ok((checkpoint, digests[3].to_owned()))
}

pub(crate) async fn validate_cold_cut(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    kind: &str,
) -> Result<u8, Box<dyn Error>> {
    validate_idle_cut(db, store, kind).await?;
    if kind == "hybrid" {
        let (_, expected) = cold_hybrid_root(store).await?;
        let deferred = store
            .get(&Path::from("hybrid/delta/4"))
            .await?
            .bytes()
            .await?;
        if format!("{:x}", Sha256::digest(&deferred)) != expected {
            return Err("deferred cut-4 hybrid delta digest mismatch".into());
        }
        return Ok(1);
    }
    if read_attempt(db, PURE_ATTEMPTS[3]).await? != fixture()?[&4] {
        return Err("materialized pure cut-4 rows differ from frozen results".into());
    }
    Ok(0)
}

pub(crate) async fn cold_open(
    store: &Arc<dyn ObjectStore>,
    kind: &str,
) -> Result<Db, Box<dyn Error>> {
    match kind {
        "pure" => Ok(Db::open("pure-history/index", store.clone()).await?),
        "hybrid" => {
            let (checkpoint, _) = cold_hybrid_root(store).await?;
            let admin =
                slatedb::admin::AdminBuilder::new("hybrid/cold-recovered", store.clone()).build();
            admin
                .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
                    "hybrid/index",
                    checkpoint,
                ))
                .build()
                .await?;
            let db = Db::open("hybrid/cold-recovered", store.clone()).await?;
            if db.get("_meta/applied_cut").await?.is_some()
                || db.get("_meta/dirty").await?.is_some()
                || db.get("North").await?.is_some()
                || db.get("South").await?.is_some()
            {
                return Err("cold checkpoint is not the expected empty cut 0".into());
            }
            Ok(db)
        }
        _ => Err("invalid layout".into()),
    }
}

pub(crate) async fn cold_replay(
    db: &Db,
    store: &Arc<dyn ObjectStore>,
    kind: &str,
) -> Result<(), Box<dyn Error>> {
    match kind {
        "pure" => Ok(()),
        "hybrid" => {
            let rows = read_hybrid_cut(db, store, 3).await?;
            if rows != fixture()?[&3] {
                return Err("cold replay differs from frozen cut 3".into());
            }
            let mut batch = WriteBatch::new();
            for region in ["North", "South"] {
                if let Some(value) = rows.get(region) {
                    batch.put(region, value);
                } else {
                    batch.delete(region);
                }
            }
            batch.put("_meta/applied_cut", "3");
            db.write(batch).await?.await_durable().await?;
            Ok(())
        }
        _ => Err("invalid layout".into()),
    }
}

async fn exercise_layouts(
    transactions: &str,
    store: Arc<dyn ObjectStore>,
    test_controls: bool,
) -> Result<(), Box<dyn Error>> {
    let expected = fixture()?;
    let generated = transaction_results(transactions)?;
    if generated != expected {
        return Err("complete generated W1-G rows differ from frozen results".into());
    }
    let mut db = Db::open("pure-history/index", store.clone()).await?;
    let hybrid = Db::open("hybrid/index", store.clone()).await?;
    let checkpoint = hybrid
        .create_checkpoint(
            slatedb::config::CheckpointScope::All,
            &slatedb::config::CheckpointOptions::default(),
        )
        .await?;
    let hybrid_root = Path::from("hybrid/root");
    let mut hybrid_version: UpdateVersion = store
        .put_opts(
            &hybrid_root,
            format!("0:{}:", checkpoint.id).into(),
            PutMode::Create.into(),
        )
        .await?
        .into();
    let mut digests = Vec::new();
    let mut overlay_bytes = 0usize;
    let mut previous = Rows::new();
    let mut attempts = Vec::new();
    let mut root_version: Option<UpdateVersion> = None;
    let mut stale_version = None;
    let root = Path::from("pure-history/root");
    for cut in 1_u8..=4 {
        if cut == 3 {
            let poison = Rows::from([("South".to_owned(), "999,999".to_owned())]);
            stage(&db, "stale-attempt", &poison).await?;
            let stale_root = root_body(&["attempt-1", "attempt-2", "stale-attempt"]);
            let stale = store
                .put_opts(
                    &root,
                    stale_root.into(),
                    PutMode::Update(stale_version.take().ok_or("missing stale version")?).into(),
                )
                .await;
            assert!(matches!(
                stale,
                Err(slatedb::object_store::Error::Precondition { .. })
            ));
            db.close().await?;
            db = Db::open("pure-history/index", store.clone()).await?;
            assert_eq!(read_cut(&db, &store, 2).await?, expected[&2]);
            assert!(read_cut(&db, &store, 3)
                .await
                .unwrap_err()
                .is::<UnretainedHistoryCut>());
        }
        let attempt = PURE_ATTEMPTS[usize::from(cut - 1)];
        stage(
            &db,
            attempt,
            generated.get(&cut).ok_or("missing generated cut")?,
        )
        .await?;
        if cut == 3 {
            assert!(read_cut(&db, &store, 3)
                .await
                .unwrap_err()
                .is::<UnretainedHistoryCut>());
        }
        attempts.push(attempt);
        root_version =
            Some(publish_pure_history(store.as_ref(), &attempts, root_version.take()).await?);
        if cut == 1 {
            stale_version = root_version.clone();
        }
        let current = generated.get(&cut).ok_or("missing generated cut")?;
        let mut delta = String::new();
        for region in ["North", "South"] {
            if previous.get(region) != current.get(region) {
                delta.push_str(&format!(
                    "{region}={}\n",
                    current.get(region).map(String::as_str).unwrap_or("-")
                ));
            }
        }
        overlay_bytes = overlay_bytes
            .checked_add(delta.len())
            .ok_or("hybrid overlay overflow")?;
        if digests.len() >= 4 || overlay_bytes > 128 {
            return Err("hybrid overlay cap".into());
        }
        store
            .put_opts(
                &Path::from(format!("hybrid/delta/{cut}")),
                delta.clone().into(),
                PutMode::Create.into(),
            )
            .await?;
        digests.push(format!("{:x}", Sha256::digest(delta.as_bytes())));
        hybrid_version = store
            .put_opts(
                &hybrid_root,
                format!("{cut}:{}:{}", checkpoint.id, digests.join(",")).into(),
                PutMode::Update(hybrid_version).into(),
            )
            .await?
            .into();
        previous = current.clone();
        let pure = read_cut(&db, &store, cut.into()).await?;
        let hybrid_rows = read_hybrid_cut(&hybrid, &store, cut.into()).await?;
        assert_eq!(pure, expected[&cut]);
        assert_eq!(hybrid_rows, expected[&cut]);
        assert_eq!(hybrid_rows, pure);
    }
    // Deliberately diverge the live instance from its root-selected checkpoint.
    let mut dirty = WriteBatch::new();
    dirty.put("North", "999,999");
    dirty.put("_meta/dirty", "1");
    hybrid.write(dirty).await?.await_durable().await?;
    db.close().await?;
    hybrid.close().await?;

    let db = Db::open("pure-history/index", store.clone()).await?;
    let mut reopened_write = WriteBatch::new();
    reopened_write.put("diagnostic/reopen-write", "ok");
    db.write(reopened_write).await?.await_durable().await?;
    assert_eq!(
        db.get("diagnostic/reopen-write").await?.as_deref(),
        Some(b"ok".as_slice())
    );
    let hybrid_root_data = store.get(&hybrid_root).await?.bytes().await?;
    let hybrid_root_text = std::str::from_utf8(&hybrid_root_data)?;
    let checkpoint_id = uuid::Uuid::parse_str(
        hybrid_root_text
            .split(':')
            .nth(1)
            .ok_or("missing registered checkpoint")?,
    )?;
    let admin = slatedb::admin::AdminBuilder::new("hybrid/recovered", store.clone()).build();
    admin
        .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
            "hybrid/index",
            checkpoint_id,
        ))
        .build()
        .await?;
    let recovered = Db::open("hybrid/recovered", store.clone()).await?;
    assert!(recovered.get("_meta/applied_cut").await?.is_none());
    assert!(recovered.get("_meta/dirty").await?.is_none());
    assert!(recovered.get("North").await?.is_none());
    assert!(recovered.get("South").await?.is_none());
    if test_controls {
        store
            .put_opts(
                &Path::from("hybrid/delta/5"),
                "South=999,999".into(),
                PutMode::Create.into(),
            )
            .await?;
        assert!(read_hybrid_cut(&recovered, &store, 5).await.is_err());
    }
    for cut in 1_u8..=4 {
        let pure = read_cut(&db, &store, cut.into()).await?;
        let hybrid_rows = read_hybrid_cut(&recovered, &store, cut.into()).await?;
        assert_eq!(pure, expected[&cut]);
        assert_eq!(hybrid_rows, expected[&cut]);
        assert_eq!(hybrid_rows, pure);
    }
    let replay = read_hybrid_cut(&recovered, &store, 3).await?;
    let mut batch = WriteBatch::new();
    for region in ["North", "South"] {
        if let Some(value) = replay.get(region) {
            batch.put(region, value);
        } else {
            batch.delete(region);
        }
    }
    batch.put("_meta/applied_cut", "3");
    recovered.write(batch).await?.await_durable().await?;
    recovered.close().await?;
    let recovered = Db::open("hybrid/recovered", store.clone()).await?;
    assert_eq!(
        recovered.get("_meta/applied_cut").await?.as_deref(),
        Some(b"3".as_slice())
    );
    for region in ["North", "South"] {
        assert_eq!(
            recovered.get(region).await?.as_deref(),
            expected[&3].get(region).map(|v| v.as_bytes())
        );
    }
    recovered.close().await?;
    if test_controls {
        let hybrid = Db::open("hybrid/index", store.clone()).await?;
        store
            .put(&Path::from("hybrid/delta/2"), "South=999,999".into())
            .await?;
        assert!(read_hybrid_cut(&hybrid, &store, 2)
            .await
            .unwrap_err()
            .to_string()
            .contains("digest mismatch"));
        store.delete(&Path::from("hybrid/delta/2")).await?;
        assert!(read_hybrid_cut(&hybrid, &store, 2).await.is_err());
        hybrid.close().await?;
    }
    assert_eq!(
        read_cut(&db, &store, 2)
            .await?
            .get("South")
            .map(String::as_str),
        Some("3,3900")
    );
    assert!(read_cut(&db, &store, 4).await?.is_empty());
    assert!(read_cut(&db, &store, 5).await.is_err());
    if test_controls {
        let mut corrupt = WriteBatch::new();
        corrupt.delete("attempt/attempt-2/South");
        db.write(corrupt).await?.await_durable().await?;
        assert!(read_cut(&db, &store, 2)
            .await
            .unwrap_err()
            .to_string()
            .contains("missing published history row"));
    }
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn unexpected_generated_region_is_rejected_before_staging() -> Result<(), Box<dyn Error>> {
    let original = include_str!("../../../../fixtures/w1g/transactions.csv");
    let anchor = "0,customer,1,2,South,\n";
    if original.matches(anchor).count() != 1 {
        return Err("W1-G extra-region mutation target not found exactly once".into());
    }
    let changed = original.replacen(
        anchor,
        "0,customer,1,2,South,\n0,customer,1,3,East,\n0,order,1,105,3,42\n",
        1,
    );
    let generated = transaction_results(&changed)?;
    assert_eq!(generated[&1].get("East").map(String::as_str), Some("1,42"));
    assert!(exercise_layouts(&changed, Arc::new(InMemory::new()), true)
        .await
        .unwrap_err()
        .to_string()
        .contains("complete generated W1-G rows differ from frozen results"));
    Ok(())
}

#[test]
fn changed_valid_transaction_changes_generated_rows_against_frozen_oracle(
) -> Result<(), Box<dyn Error>> {
    let transactions = include_str!("../../../../fixtures/w1g/transactions.csv");
    if transactions.matches("0,order,1,101,1,1000").count() != 1
        || transactions.matches("2,order,-1,101,1,1000").count() != 1
    {
        return Err("W1-G mutation target not found exactly once".into());
    }
    let changed = transactions
        .replace("0,order,1,101,1,1000", "0,order,1,101,1,1001")
        .replace("2,order,-1,101,1,1000", "2,order,-1,101,1,1001");
    let generated = transaction_results(&changed)?;
    let expected = fixture()?;
    assert_eq!(
        generated[&1].get("North").map(String::as_str),
        Some("2,3001")
    );
    assert_ne!(generated[&1], expected[&1]);
    assert_eq!(generated[&3], expected[&3]);
    Ok(())
}

#[test]
fn invalid_or_incomplete_transactions_are_rejected() {
    let transactions = include_str!("../../../../fixtures/w1g/transactions.csv");
    let bad_preimage = transactions.replacen("2,order,-1,101,1,1000", "2,order,-1,101,1,999", 1);
    assert!(transaction_results(&bad_preimage)
        .unwrap_err()
        .to_string()
        .contains("preimage mismatch"));
    let missing_last_epoch = transactions
        .lines()
        .filter(|line| !line.starts_with("3,"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(transaction_results(&missing_last_epoch)
        .unwrap_err()
        .to_string()
        .contains("missing W1-G epoch"));
}

#[test]
fn azure_mode_is_blocked_before_credentials_are_read() {
    // Cargo supplies the executable for this integration test, not the bin unit-test copy.
    let Some(binary) = option_env!("CARGO_BIN_EXE_g0-2-slate-probe") else {
        return;
    };
    for mode in [
        "layout-compare",
        "layout-prepare",
        "layout-idle",
        "layout-cold",
        "layout-pure-w1g-pre",
        "layout-pure-w1g-post",
        "layout-pure-w1g-pre-recover",
        "layout-pure-w1g-post-recover",
        "layout-pure-w1g-pre-bad",
    ] {
        let result = std::process::Command::new(binary)
            .args([mode, "layout-idle", "pure"])
            .env("ROCKSTREAM_G02_BACKEND", "azure")
            .env_remove("AZURE_STORAGE_ACCOUNT")
            .env_remove("AZURE_STORAGE_ACCESS_KEY")
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr)
            .contains("layout comparison is disabled on Azure until copy completion is safe"));
    }
}

#[tokio::test]
async fn idle_preparation_retains_published_fixture() -> Result<(), Box<dyn Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    prepare_idle(store.clone()).await?;
    let pure = Db::open("pure-history/index", store.clone()).await?;
    validate_idle_cut(&pure, &store, "pure").await?;
    let mut bad = WriteBatch::new();
    bad.put("attempt/attempt-3/East", "999,999");
    pure.write(bad).await?.await_durable().await?;
    assert!(validate_idle_cut(&pure, &store, "pure").await.is_err());
    pure.close().await?;
    assert!(store.get(&Path::from("hybrid/delta/2")).await.is_ok());
    let hybrid = Db::open("hybrid/recovered", store.clone()).await?;
    validate_idle_cut(&hybrid, &store, "hybrid").await?;
    let mut dirty = WriteBatch::new();
    dirty.put("_meta/dirty", "1");
    hybrid.write(dirty).await?.await_durable().await?;
    assert!(validate_idle_cut(&hybrid, &store, "hybrid").await.is_err());
    let mut bad = WriteBatch::new();
    bad.delete("_meta/dirty");
    bad.put("East", "999,999");
    hybrid.write(bad).await?.await_durable().await?;
    assert!(validate_idle_cut(&hybrid, &store, "hybrid").await.is_err());
    hybrid.close().await?;
    Ok(())
}

#[tokio::test]
async fn cold_reopen_checks_frozen_rows_and_rejects_missing_delta() -> Result<(), Box<dyn Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
    prepare_idle(store.clone()).await?;
    for kind in ["pure", "hybrid"] {
        let db = cold_open(&store, kind).await?;
        cold_replay(&db, &store, kind).await?;
        assert_eq!(
            validate_cold_cut(&db, &store, kind).await?,
            u8::from(kind == "hybrid")
        );
        if kind == "hybrid" {
            db.put("East", "999,999").await?.await_durable().await?;
            assert!(validate_cold_cut(&db, &store, kind).await.is_err());
        } else {
            db.delete("attempt/attempt-4/North")
                .await?
                .await_durable()
                .await?;
            validate_idle_cut(&db, &store, kind).await?;
            assert!(validate_cold_cut(&db, &store, kind).await.is_err());
        }
        db.close().await?;
    }
    let deferred: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
    prepare_idle(deferred.clone()).await?;
    let delta_four = Path::from("hybrid/delta/4");
    let original = deferred.get(&delta_four).await?.bytes().await?;
    deferred.delete(&delta_four).await?;
    let db = cold_open(&deferred, "hybrid").await?;
    cold_replay(&db, &deferred, "hybrid").await?;
    validate_idle_cut(&db, &deferred, "hybrid").await?;
    assert!(validate_cold_cut(&db, &deferred, "hybrid").await.is_err());
    deferred.put(&delta_four, "South=invalid".into()).await?;
    assert!(validate_cold_cut(&db, &deferred, "hybrid")
        .await
        .unwrap_err()
        .to_string()
        .contains("cut-4 hybrid delta digest mismatch"));
    deferred.put(&delta_four, original.into()).await?;
    assert_eq!(validate_cold_cut(&db, &deferred, "hybrid").await?, 1);
    assert_eq!(
        db.get("_meta/applied_cut").await?.as_deref(),
        Some(b"3".as_slice())
    );
    db.close().await?;

    let missing: Arc<dyn ObjectStore> = Arc::new(slatedb::object_store::memory::InMemory::new());
    prepare_idle(missing.clone()).await?;
    missing.delete(&Path::from("hybrid/delta/2")).await?;
    let db = cold_open(&missing, "hybrid").await?;
    assert!(cold_replay(&db, &missing, "hybrid").await.is_err());
    db.close().await?;
    Ok(())
}
