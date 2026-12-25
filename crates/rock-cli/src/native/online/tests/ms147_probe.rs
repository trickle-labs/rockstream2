use super::*;
use futures_util::TryStreamExt;
use object_store::{ObjectStore, path::Path};

const PROBE_PATH: &str = "ms147-gate1/probe";
const SOURCE_ROWS: usize = 1_024;
const SALES_ROWS: usize = 32;
const PAIRED_ROWS: usize = 32;

#[test]
fn ms147_gate1_batch_and_version_counts() {
    let seed = SOURCE_ROWS + SALES_ROWS + PAIRED_ROWS + 3;
    let b_control = SOURCE_ROWS + 1;
    let inline_cancel_calls = SOURCE_ROWS + 32 * 2 + 64 + PAIRED_ROWS + 1;
    let inline_cancel_wal = SOURCE_ROWS + 32 + 64 + PAIRED_ROWS + 1;
    let capture_without_owner = SOURCE_ROWS + SOURCE_ROWS + SALES_ROWS + PAIRED_ROWS + 2;
    let capture_with_owner = capture_without_owner + 1;
    assert_eq!(seed, 1_091);
    assert_eq!(b_control, 1_025);
    assert_eq!(inline_cancel_calls, 1_185);
    assert_eq!(inline_cancel_wal, 1_153);
    assert_eq!(capture_without_owner, 2_114);
    assert_eq!(capture_with_owner, 2_115);
    assert!(capture_with_owner * 2 < 8_192);
    let max_ordinary_versions = 32 + 64 + PAIRED_ROWS + 1;
    let seed_versions = seed - 1;
    let control_cycle = b_control * 2 + 4 * max_ordinary_versions;
    let inline_cycle = b_control + 4 * max_ordinary_versions + inline_cancel_wal;
    let after_two = seed_versions + inline_cycle * 2;
    let after_three = seed_versions + inline_cycle * 3;
    assert!(after_two <= 8_192);
    assert!(after_three > 8_192);
    eprintln!(
        "version_debt_seed={seed_versions} control_cycle={control_cycle} \
         inline_cycle={inline_cycle} \
         after_two={after_two} after_three={after_three}"
    );

    let ascii = "R".repeat(32);
    let escaped = "\u{1}".repeat(32);
    let encoded_bytes = |region: &str| {
        (0..992)
            .map(|id| Row::C(id, region.into()))
            .chain((0..32).map(|id| Row::O(10_000 + id, id, 2)))
            .try_fold(0usize, |total, row| {
                let value = serde_json::to_vec(&row).unwrap();
                total
                    .checked_add(row.key().len() + value.len())
                    .ok_or("probe source bytes")
            })
            .unwrap()
    };
    let ascii_bytes = encoded_bytes(&ascii);
    let escaped_bytes = encoded_bytes(&escaped);
    eprintln!("ascii_source_bytes={ascii_bytes} escaped_source_bytes={escaped_bytes}");
    assert!(ascii_bytes < 112 << 10);
    assert!(escaped_bytes > 112 << 10);
}

async fn flush_bytes(region: String, chunked: bool) -> Outcome<(usize, usize)> {
    let store = Arc::new(InMemory::new());
    let db = Db::builder(PROBE_PATH.to_owned(), store.clone())
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let mut batch = WriteBatch::new();
    batch.put(b"0head", vec![b'h'; 96 << 10]);
    if chunked {
        let mut snapshot = Vec::new();
        for id in 0..992 {
            snapshot.push(b'C');
            snapshot.extend_from_slice(&(id as i64).to_be_bytes());
            snapshot.push(region.len() as u8);
            snapshot.extend_from_slice(region.as_bytes());
        }
        for id in 0..32 {
            snapshot.push(b'O');
            snapshot.extend_from_slice(&(10_000 + id as i64).to_be_bytes());
            snapshot.extend_from_slice(&(id as i64).to_be_bytes());
            snapshot.extend_from_slice(&2i64.to_be_bytes());
        }
        for (index, chunk) in snapshot.chunks(1024).enumerate() {
            let mut key = vec![b'B'];
            key.extend_from_slice(&1u64.to_be_bytes());
            key.extend_from_slice(&(index as u32).to_be_bytes());
            batch.put(key, chunk);
        }
    } else {
        for id in 0..992 {
            let row = Row::C(id as i64, region.clone());
            let key = crate::native::state::lifecycle::snapshot_key(1, row.key());
            batch.put(key, serde_json::to_vec(&row)?);
        }
        for id in 0..32 {
            let row = Row::O(10_000 + id as i64, id as i64, 2);
            let key = crate::native::state::lifecycle::snapshot_key(1, row.key());
            batch.put(key, serde_json::to_vec(&row)?);
        }
    }
    let handle = db.write(batch).await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    handle.await_durable().await?;
    let objects: Vec<_> = store
        .list(Some(&Path::from(PROBE_PATH)))
        .try_collect()
        .await?;
    let mut l0_and_manifest = 0usize;
    let mut all_sst = 0usize;
    for item in objects {
        let location = item.location.as_ref();
        let size = usize::try_from(item.size).map_err(|_| "probe object size")?;
        if location.ends_with(".sst") || location.contains("manifest/") {
            eprintln!("{} size={} chunked={chunked}", item.location, item.size);
            if location.ends_with(".sst") {
                all_sst = all_sst.checked_add(size).ok_or("probe SST object bytes")?;
            }
            if !location.contains("wal/") {
                l0_and_manifest = l0_and_manifest
                    .checked_add(size)
                    .ok_or("probe drain object bytes")?;
            }
        }
    }
    db.close().await?;
    Ok((l0_and_manifest, all_sst))
}

#[tokio::test]
async fn ms147_gate1_slate_sst_bytes() -> Outcome<()> {
    let (per_row_ascii, per_row_ascii_all) = flush_bytes("R".repeat(32), false).await?;
    let (per_row_escaped, per_row_escaped_all) = flush_bytes("\u{1}".repeat(32), false).await?;
    let (chunked_ascii, chunked_ascii_all) = flush_bytes("R".repeat(32), true).await?;
    let (chunked_escaped, chunked_escaped_all) = flush_bytes("\u{1}".repeat(32), true).await?;
    eprintln!(
        "per_row_ascii_drain_bytes={per_row_ascii} all={per_row_ascii_all} \
         per_row_escaped_drain_bytes={per_row_escaped} all={per_row_escaped_all} \
         chunked_ascii_drain_bytes={chunked_ascii} all={chunked_ascii_all} \
         chunked_escaped_drain_bytes={chunked_escaped} all={chunked_escaped_all}"
    );
    assert!(per_row_ascii < 256 << 10);
    assert!(per_row_escaped > 256 << 10);
    assert!(chunked_ascii < 256 << 10);
    assert_eq!(chunked_escaped, chunked_ascii);
    assert!(chunked_escaped < 256 << 10);
    Ok(())
}
