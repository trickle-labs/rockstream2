use sha2::{Digest, Sha256};
use slatedb::object_store::{path::Path, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use slatedb::{Db, WriteBatch};
use std::{
    collections::BTreeMap,
    error::Error,
    io::{self, Write},
    sync::Arc,
};

type Groups = BTreeMap<String, (i64, i64)>;
type Orders = BTreeMap<i64, (i64, i64)>;

fn evaluate(customers: &BTreeMap<i64, String>, orders: &Orders) -> Groups {
    let mut rows = BTreeMap::new();
    for (id, region) in customers {
        for (customer, cents) in orders.values() {
            if customer == id {
                let entry = rows.entry(region.clone()).or_insert((0_i64, 0_i64));
                entry.0 = entry.0.checked_add(1).expect("count overflow");
                entry.1 = entry.1.checked_add(*cents).expect("sum overflow");
            }
        }
    }
    rows
}

fn encode(row: Option<&(i64, i64)>) -> String {
    row.map_or_else(|| "-".to_owned(), |(count, sum)| format!("{count},{sum}"))
}

fn root_fields(root: &[u8]) -> Result<(u8, &str, Vec<&str>), Box<dyn Error>> {
    let root = std::str::from_utf8(root)?;
    let parts: Vec<_> = root.split(':').collect();
    if parts.len() != 3 {
        return Err("invalid root".into());
    }
    let cut: u8 = parts[0].parse()?;
    let digests: Vec<_> = parts[2].split(',').collect();
    if !(1..=4).contains(&cut) || digests.len() != usize::from(cut) {
        return Err("invalid delta coverage".into());
    }
    Ok((cut, parts[1], digests))
}

#[derive(Debug)]
struct UnpublishedHybridCut;

impl std::fmt::Display for UnpublishedHybridCut {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output.write_str("requested W1-G cut is outside the published root")
    }
}

impl Error for UnpublishedHybridCut {}

async fn reconstruct(
    store: &Arc<dyn ObjectStore>,
    namespace: &str,
    expected_cut: u8,
) -> Result<Groups, Box<dyn Error>> {
    let root = store
        .get(&Path::from(format!("{namespace}/root")))
        .await?
        .bytes()
        .await?;
    let (cut, _, digests) = root_fields(&root)?;
    if cut != expected_cut {
        return Err("unexpected root cut".into());
    }
    reconstruct_at(store, namespace, cut, &digests).await
}

async fn reconstruct_at(
    store: &Arc<dyn ObjectStore>,
    namespace: &str,
    cut: u8,
    digests: &[&str],
) -> Result<Groups, Box<dyn Error>> {
    if cut == 0 || usize::from(cut) > digests.len() {
        return Err(UnpublishedHybridCut.into());
    }
    let mut rows = Groups::new();
    for epoch_cut in 1..=cut {
        let delta = store
            .get(&Path::from(format!("{namespace}/deltas/{epoch_cut}")))
            .await?
            .bytes()
            .await?;
        if format!("{:x}", Sha256::digest(&delta)) != digests[usize::from(epoch_cut - 1)] {
            return Err("W1-G delta digest mismatch".into());
        }
        let mut seen = BTreeMap::new();
        for line in std::str::from_utf8(&delta)?.lines() {
            let (region, value) = line.split_once('=').ok_or("invalid delta")?;
            if !["North", "South"].contains(&region) || seen.insert(region, ()).is_some() {
                return Err("invalid or duplicate region".into());
            }
            if value == "-" {
                rows.remove(region);
            } else {
                let (count, sum) = value.split_once(',').ok_or("invalid result")?;
                rows.insert(region.to_owned(), (count.parse()?, sum.parse()?));
            }
        }
    }
    Ok(rows)
}

fn golden_cuts() -> Result<BTreeMap<u8, Groups>, Box<dyn Error>> {
    let golden = include_str!("../../../../fixtures/w1g/expected.csv");
    let mut expected = BTreeMap::<u8, Groups>::new();
    for line in golden
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let f: Vec<_> = line.split(',').collect();
        expected
            .entry(f[0].parse()?)
            .or_default()
            .insert(f[1].into(), (f[2].parse()?, f[3].parse()?));
    }
    expected.insert(4, Groups::new());
    Ok(expected)
}

fn input_cuts() -> Result<BTreeMap<u8, Groups>, Box<dyn Error>> {
    let fixture = include_str!("../../../../fixtures/w1g/transactions.csv");
    let mut epochs = BTreeMap::<u8, Vec<&str>>::new();
    for line in fixture
        .lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
    {
        let epoch = line.split(',').next().ok_or("missing epoch")?.parse()?;
        epochs.entry(epoch).or_default().push(line);
    }
    let mut customers = BTreeMap::new();
    let mut orders = Orders::new();
    let mut cuts = BTreeMap::new();
    for (epoch, lines) in epochs {
        for line in lines {
            let f: Vec<_> = line.split(',').collect();
            let weight: i8 = f[2].parse()?;
            let id: i64 = f[3].parse()?;
            match (f[1], weight) {
                ("customer", 1) => assert!(customers.insert(id, f[4].to_owned()).is_none()),
                ("customer", -1) => assert_eq!(customers.remove(&id).as_deref(), Some(f[4])),
                ("order", 1) => {
                    assert!(orders.insert(id, (f[4].parse()?, f[5].parse()?)).is_none())
                }
                ("order", -1) => {
                    assert_eq!(orders.remove(&id), Some((f[4].parse()?, f[5].parse()?)))
                }
                _ => return Err("invalid W1-G transaction".into()),
            }
        }
        let cut = epoch.checked_add(1).ok_or("cut overflow")?;
        let result = evaluate(&customers, &orders);
        assert_eq!(result, w1g_oracle::evaluate(&customers, &orders));
        cuts.insert(cut, result);
    }
    Ok(cuts)
}

fn delta_between(previous: &Groups, current: &Groups) -> String {
    let mut delta = String::new();
    for region in ["North", "South"] {
        if previous.get(region) != current.get(region) {
            let value = encode(current.get(region));
            delta.push_str(&format!("{region}={value}\n"));
        }
    }
    delta
}

pub async fn run(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    crash: &str,
) -> Result<(), Box<dyn Error>> {
    run_with_ready_hook(store, namespace, crash, || async { Ok(()) }).await
}

pub async fn run_with_ready_hook<F, Fut>(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    crash: &str,
    mut before_ready: F,
) -> Result<(), Box<dyn Error>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = io::Result<()>>,
{
    let mut expected = golden_cuts()?;
    let generated = input_cuts()?;
    let index = Db::open(format!("{namespace}/delta-index"), store.clone()).await?;
    let history = Db::open(format!("{namespace}/pure-history"), store.clone()).await?;
    let mut overlay = BTreeMap::<String, String>::new();
    let mut root_version = None;
    let mut snapshots = Vec::new();
    let mut previous = Groups::new();
    let mut checkpoint_id = String::new();
    let mut digests = Vec::new();
    let mut saw_overlay_difference = false;
    let mut delta_payload_bytes = 0usize;
    let mut history_value_bytes = 0usize;
    for (cut, result) in generated {
        assert_eq!(result, expected.remove(&cut).unwrap_or_default());
        let delta = delta_between(&previous, &result);
        let mut batch = WriteBatch::new();
        for region in ["North", "South"] {
            let value = encode(result.get(region));
            if value != encode(previous.get(region)) {
                overlay.insert(region.to_owned(), value.clone());
                if overlay.len() > 2 || overlay.values().map(String::len).sum::<usize>() > 128 {
                    return Err("W1-G overlay cap exceeded".into());
                }
            }
            history_value_bytes = history_value_bytes
                .checked_add(value.len())
                .ok_or("history byte count overflow")?;
            batch.put(format!("cut/{cut}/{region}"), value.as_bytes());
        }
        delta_payload_bytes = delta_payload_bytes
            .checked_add(delta.len())
            .ok_or("delta byte count overflow")?;
        let delta_path = Path::from(format!("{namespace}/deltas/{cut}"));
        store
            .put_opts(&delta_path, delta.clone().into(), PutMode::Create.into())
            .await?;
        assert_eq!(
            store.get(&delta_path).await?.bytes().await?.as_ref(),
            delta.as_bytes()
        );
        digests.push(format!("{:x}", Sha256::digest(delta.as_bytes())));
        if crash == "pre-root" && cut == 3 {
            before_ready().await?;
            println!("READY");
            io::stdout().flush()?;
            std::future::pending::<()>().await;
        }
        let mode = match root_version.take() {
            Some(version) => PutMode::Update(version),
            None => PutMode::Create,
        };
        root_version = Some(
            store
                .put_opts(
                    &Path::from(format!("{namespace}/root")),
                    format!("{cut}:{checkpoint_id}:{}", digests.join(",")).into(),
                    mode.into(),
                )
                .await?
                .into(),
        );
        assert_eq!(reconstruct(&store, namespace, cut).await?, result);
        if crash == "root" && cut == 3 {
            before_ready().await?;
            println!("READY");
            io::stdout().flush()?;
            std::future::pending::<()>().await;
        }
        history.write(batch).await?.await_durable().await?;
        if crash == "mid" && cut == 3 {
            let mut partial = WriteBatch::new();
            partial.put(b"North", encode(result.get("North")).as_bytes());
            partial.put(b"_meta/dirty", b"1");
            index.write(partial).await?.await_durable().await?;
            before_ready().await?;
            println!("READY");
            io::stdout().flush()?;
            std::future::pending::<()>().await;
        }
        for region in ["North", "South"] {
            let base = index.get(region.as_bytes()).await?;
            let base = base.as_deref().unwrap_or(b"-");
            let current = overlay.get(region).map_or(base, |value| value.as_bytes());
            assert_eq!(current, encode(result.get(region)).as_bytes());
            saw_overlay_difference |= base != current;
            let stored = history
                .get(format!("cut/{cut}/{region}"))
                .await?
                .ok_or("missing history")?;
            assert_eq!(stored.as_ref(), encode(result.get(region)).as_bytes());
        }
        snapshots.push(result.clone());
        previous = result.clone();
        if cut == 2 {
            let mut batch = WriteBatch::new();
            for (region, value) in &overlay {
                batch.put(region.as_bytes(), value.as_bytes());
            }
            batch.put(b"_meta/applied_cut", b"2");
            index.write(batch).await?.await_durable().await?;
            let checkpoint = index
                .create_checkpoint(
                    slatedb::config::CheckpointScope::All,
                    &slatedb::config::CheckpointOptions::default(),
                )
                .await?;
            let version = root_version.take().ok_or("missing root version")?;
            checkpoint_id = checkpoint.id.to_string();
            root_version = Some(
                store
                    .put_opts(
                        &Path::from(format!("{namespace}/root")),
                        format!("{cut}:{}:{}", checkpoint.id, digests.join(",")).into(),
                        PutMode::Update(version).into(),
                    )
                    .await?
                    .into(),
            );
            overlay.clear();
            for region in ["North", "South"] {
                assert_eq!(
                    index.get(region.as_bytes()).await?.as_deref(),
                    Some(encode(result.get(region)).as_bytes())
                );
            }
        }
    }
    assert!(expected.is_empty());
    assert_eq!(snapshots.len(), 4);
    assert!(saw_overlay_difference);
    history.close().await?;
    index.close().await?;
    let reopened_history = Db::open(format!("{namespace}/pure-history"), store.clone()).await?;
    let reopened_index = Db::open(format!("{namespace}/delta-index"), store.clone()).await?;
    assert_eq!(reconstruct(&store, namespace, 4).await?, snapshots[3]);
    for region in ["North", "South"] {
        let past = reopened_history
            .get(format!("cut/2/{region}"))
            .await?
            .ok_or("missing retained cut")?;
        assert_eq!(past.as_ref(), encode(snapshots[1].get(region)).as_bytes());
        assert_eq!(
            reopened_index.get(region.as_bytes()).await?.as_deref(),
            Some(encode(snapshots[1].get(region)).as_bytes())
        );
    }
    store
        .put_opts(
            &Path::from(format!("{namespace}/deltas/5")),
            "South=999,999".into(),
            PutMode::Create.into(),
        )
        .await?;
    assert_eq!(reconstruct(&store, namespace, 4).await?, snapshots[3]);
    store
        .put(
            &Path::from(format!("{namespace}/deltas/2")),
            "South=999,999".into(),
        )
        .await?;
    let error = reconstruct(&store, namespace, 4).await.unwrap_err();
    assert!(error.to_string().contains("digest mismatch"));
    store
        .delete(&Path::from(format!("{namespace}/deltas/2")))
        .await?;
    assert!(reconstruct(&store, namespace, 4).await.is_err());
    reopened_index.close().await?;
    reopened_history.close().await?;
    println!("W1G-COMPARED delta_payload_bytes={delta_payload_bytes} history_value_bytes={history_value_bytes}");
    Ok(())
}

async fn validate_checkpoint(index: &Db) -> Result<(), Box<dyn Error>> {
    if index.get(b"_meta/applied_cut").await?.as_deref() != Some(b"2".as_slice()) {
        return Err("invalid checkpoint cut".into());
    }
    if index.get(b"_meta/dirty").await?.is_some() {
        return Err("checkpoint is dirty".into());
    }
    Ok(())
}

pub(crate) enum CrashPoint {
    BeforeCas,
    AfterCas,
    MidApply,
}

async fn publish_recovered_root(
    store: &dyn ObjectStore,
    path: &Path,
    cut: u8,
    checkpoint: uuid::Uuid,
    digests: &[&str],
    version: UpdateVersion,
) -> Result<UpdateVersion, Box<dyn Error>> {
    Ok(store
        .put_opts(
            path,
            format!("{cut}:{checkpoint}:{}", digests.join(",")).into(),
            PutMode::Update(version).into(),
        )
        .await?
        .into())
}

async fn apply_index(
    index: &Db,
    cut: u8,
    previous: &Groups,
    current: &Groups,
) -> Result<(), Box<dyn Error>> {
    let mut batch = WriteBatch::new();
    for region in ["North", "South"] {
        if previous.get(region) != current.get(region) {
            batch.put(region.as_bytes(), encode(current.get(region)).as_bytes());
        }
    }
    batch.put(b"_meta/applied_cut", cut.to_string().as_bytes());
    index.write(batch).await?.await_durable().await?;
    Ok(())
}

async fn verify_index(index: &Db, cut: u8, expected: &Groups) -> Result<(), Box<dyn Error>> {
    if index.get(b"_meta/applied_cut").await?.as_deref() != Some(cut.to_string().as_bytes())
        || index.get(b"_meta/dirty").await?.is_some()
    {
        return Err("recovered W1-G index markers differ".into());
    }
    for region in ["North", "South"] {
        if index.get(region.as_bytes()).await?.as_deref()
            != Some(encode(expected.get(region)).as_bytes())
        {
            return Err("recovered W1-G index rows differ".into());
        }
    }
    Ok(())
}

pub async fn recover(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    reuse_dirty: bool,
) -> Result<(), Box<dyn Error>> {
    recover_at(
        store,
        namespace,
        CrashPoint::MidApply,
        reuse_dirty,
        false,
        |_| {},
    )
    .await
}

pub(crate) async fn recover_hybrid(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    crash: CrashPoint,
) -> Result<(), Box<dyn Error>> {
    recover_hybrid_observed(store, namespace, crash, |_| {}).await
}

pub(crate) async fn recover_hybrid_observed(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    crash: CrashPoint,
    observe: impl FnMut(&'static str),
) -> Result<(), Box<dyn Error>> {
    recover_at(store, namespace, crash, false, true, observe).await
}

async fn recover_at(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    crash: CrashPoint,
    reuse_dirty: bool,
    advance: bool,
    mut observe: impl FnMut(&'static str),
) -> Result<(), Box<dyn Error>> {
    let path = Path::from(format!("{namespace}/root"));
    let root = store.get(&path).await?;
    let mut version = UpdateVersion {
        e_tag: root.meta.e_tag.clone(),
        version: root.meta.version.clone(),
    };
    let root = root.bytes().await?;
    let (visible, checkpoint, mut digests) = root_fields(&root)?;
    let expected_visible = if matches!(crash, CrashPoint::BeforeCas) {
        2
    } else {
        3
    };
    if visible != expected_visible {
        return Err("wrong published hybrid W1-G cut after crash".into());
    }
    let checkpoint = uuid::Uuid::parse_str(checkpoint)?;
    let golden = golden_cuts()?;
    for cut in 1..=visible {
        if reconstruct_at(&store, namespace, cut, &digests).await? != golden[&cut] {
            return Err("retained hybrid W1-G cut differs after crash".into());
        }
    }
    let generated = input_cuts()?;
    if generated != golden {
        return Err("complete generated W1-G rows differ from frozen results".into());
    }
    let staged_digest;
    if visible == 2 {
        match reconstruct_at(&store, namespace, 3, &digests).await {
            Err(error) if error.is::<UnpublishedHybridCut>() => {}
            Err(error) => return Err(error),
            Ok(_) => return Err("unpublished hybrid W1-G cut was not excluded".into()),
        }
        let staged = store
            .get(&Path::from(format!("{namespace}/deltas/3")))
            .await?
            .bytes()
            .await?;
        if staged.as_ref() != delta_between(&generated[&2], &generated[&3]).as_bytes() {
            return Err("unpublished W1-G delta differs from generated input".into());
        }
        staged_digest = format!("{:x}", Sha256::digest(&staged));
        digests.push(&staged_digest);
    }

    let source = format!("{namespace}/delta-index");
    let live = Db::open(source.clone(), store.clone()).await?;
    let dirty_marker = matches!(crash, CrashPoint::MidApply).then_some(b"1".as_slice());
    if live.get(b"_meta/dirty").await?.as_deref() != dirty_marker
        || live.get(b"_meta/applied_cut").await?.as_deref() != Some(b"2".as_slice())
    {
        return Err("live hybrid W1-G index does not match the crash boundary".into());
    }
    live.close().await?;
    let target = if reuse_dirty {
        source.clone()
    } else {
        let target = format!("{namespace}/takeover-index");
        let admin = slatedb::admin::AdminBuilder::new(target.clone(), store.clone()).build();
        admin
            .create_clone_builder_from_source(slatedb::admin::CloneSourceSpec::with_checkpoint(
                source, checkpoint,
            ))
            .build()
            .await?;
        target
    };
    let recovered = Db::open(target.clone(), store.clone()).await?;
    // The dirty-instance negative control exercises the separate row check.
    if !reuse_dirty {
        validate_checkpoint(&recovered).await?;
    }
    let cut_three = reconstruct_at(&store, namespace, 3, &digests).await?;
    let baseline = &golden[&2];
    for region in ["North", "South"] {
        let actual = recovered.get(region.as_bytes()).await?;
        if reuse_dirty
            && region == "North"
            && baseline.get(region) != cut_three.get(region)
            && actual.as_deref() == Some(encode(cut_three.get(region)).as_bytes())
        {
            return Err("negative-control: dirty checkpoint baseline mismatch".into());
        }
        assert_eq!(
            actual.as_deref(),
            Some(encode(baseline.get(region)).as_bytes())
        );
    }
    if visible == 2 {
        version =
            publish_recovered_root(store.as_ref(), &path, 3, checkpoint, &digests, version).await?;
    }
    apply_index(&recovered, 3, baseline, &cut_three).await?;
    verify_index(&recovered, 3, &golden[&3]).await?;
    recovered.close().await?;
    if !advance {
        println!("W1G-RECOVERED");
        return Ok(());
    }

    let recovered = Db::open(target.clone(), store.clone()).await?;
    verify_index(&recovered, 3, &golden[&3]).await?;
    observe("restore");
    let cut_four = &generated[&4];
    let delta = delta_between(&cut_three, cut_four);
    if delta.len() > 128 {
        return Err("W1-G recovery delta exceeds overlay cap".into());
    }
    let digest = format!("{:x}", Sha256::digest(delta.as_bytes()));
    store
        .put_opts(
            &Path::from(format!("{namespace}/deltas/4")),
            delta.into(),
            PutMode::Create.into(),
        )
        .await?;
    digests.push(&digest);
    publish_recovered_root(store.as_ref(), &path, 4, checkpoint, &digests, version).await?;
    apply_index(&recovered, 4, &cut_three, cut_four).await?;
    recovered.close().await?;
    observe("advance");

    let reopened = Db::open(target, store.clone()).await?;
    verify_index(&reopened, 4, &golden[&4]).await?;
    let final_root = store.get(&path).await?.bytes().await?;
    let (final_cut, final_checkpoint, final_digests) = root_fields(&final_root)?;
    if final_cut != 4 || final_checkpoint != checkpoint.to_string() || final_digests != digests {
        return Err("hybrid W1-G publication differs after writable recovery".into());
    }
    for cut in 1..=4 {
        if reconstruct_at(&store, namespace, cut, &final_digests).await? != golden[&cut] {
            return Err("retained hybrid W1-G cut differs after writable recovery".into());
        }
    }
    reopened.close().await?;
    observe("verify");
    println!("HYBRID-W1G-RECOVERED visible={visible} progressed=4 retained=4");
    Ok(())
}

pub async fn recover_history(
    store: Arc<dyn ObjectStore>,
    namespace: &str,
    skip_replay: bool,
) -> Result<(), Box<dyn Error>> {
    let result = reconstruct(&store, namespace, 3).await?;
    let mut golden = Groups::new();
    for line in include_str!("../../../../fixtures/w1g/expected.csv")
        .lines()
        .filter(|l| l.starts_with("3,"))
    {
        let f: Vec<_> = line.split(',').collect();
        golden.insert(f[1].to_owned(), (f[2].parse()?, f[3].parse()?));
    }
    assert_eq!(result, golden);
    let path = format!("{namespace}/pure-history");
    let history = Db::open(path.clone(), store.clone()).await?;
    assert!(history.get(b"cut/3/North").await?.is_none());
    if !skip_replay {
        let mut batch = WriteBatch::new();
        for region in ["North", "South"] {
            batch.put(
                format!("cut/3/{region}"),
                encode(result.get(region)).as_bytes(),
            );
        }
        history.write(batch).await?.await_durable().await?;
    }
    for region in ["North", "South"] {
        let actual = history.get(format!("cut/3/{region}")).await?;
        if skip_replay && region == "North" && actual.is_none() {
            return Err("negative-control: missing history replay".into());
        }
        assert_eq!(
            actual.as_deref(),
            Some(encode(result.get(region)).as_bytes())
        );
    }
    history.close().await?;
    let reopened = Db::open(path, store).await?;
    for region in ["North", "South"] {
        assert_eq!(
            reopened.get(format!("cut/3/{region}")).await?.as_deref(),
            Some(encode(result.get(region)).as_bytes())
        );
    }
    reopened.close().await?;
    println!("HISTORY-RECOVERED");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use slatedb::object_store::memory::InMemory;

    #[tokio::test]
    async fn recovery_rejects_registered_checkpoint_with_wrong_cut() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let namespace = "bad-cut-recovery";
        let index = Db::open(format!("{namespace}/delta-index"), store.clone())
            .await
            .unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"North", b"-");
        batch.put(b"South", b"3,3900");
        batch.put(b"_meta/applied_cut", b"1");
        index
            .write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        let checkpoint = index
            .create_checkpoint(
                slatedb::config::CheckpointScope::All,
                &slatedb::config::CheckpointOptions::default(),
            )
            .await
            .unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"North", b"1,600");
        batch.put(b"_meta/applied_cut", b"2");
        batch.put(b"_meta/dirty", b"1");
        index
            .write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        index.close().await.unwrap();
        let deltas = [
            "North=2,3000\nSouth=1,700\n",
            "North=-\nSouth=3,3900\n",
            "North=1,600\nSouth=1,2500\n",
        ];
        let mut digests = Vec::new();
        for (offset, delta) in deltas.iter().enumerate() {
            store
                .put(
                    &Path::from(format!("{namespace}/deltas/{}", offset + 1)),
                    (*delta).into(),
                )
                .await
                .unwrap();
            digests.push(format!("{:x}", Sha256::digest(delta.as_bytes())));
        }
        store
            .put(
                &Path::from(format!("{namespace}/root")),
                format!("3:{}:{}", checkpoint.id, digests.join(",")).into(),
            )
            .await
            .unwrap();
        let error = recover(store, namespace, false).await.unwrap_err();
        assert_eq!(error.to_string(), "invalid checkpoint cut");
    }

    #[tokio::test]
    async fn checkpoint_rejects_wrong_or_dirty_marker_even_with_correct_rows() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let index = Db::open("checkpoint-validation", store).await.unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"North", b"-");
        batch.put(b"South", b"3,3900");
        index
            .write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        assert_eq!(
            validate_checkpoint(&index).await.unwrap_err().to_string(),
            "invalid checkpoint cut"
        );
        let mut batch = WriteBatch::new();
        batch.put(b"_meta/applied_cut", b"1");
        index
            .write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        assert_eq!(
            validate_checkpoint(&index).await.unwrap_err().to_string(),
            "invalid checkpoint cut"
        );
        let mut batch = WriteBatch::new();
        batch.put(b"_meta/applied_cut", b"2");
        batch.put(b"_meta/dirty", b"1");
        index
            .write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        assert_eq!(
            validate_checkpoint(&index).await.unwrap_err().to_string(),
            "checkpoint is dirty"
        );
        let mut batch = WriteBatch::new();
        batch.delete(b"_meta/dirty");
        index
            .write(batch)
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
        validate_checkpoint(&index).await.unwrap();
        index.close().await.unwrap();
    }
}
