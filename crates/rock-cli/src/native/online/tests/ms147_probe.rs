use super::*;
use futures_util::TryStreamExt;
use object_store::{ObjectStore, path::Path};
use rock_core::{Epoch, Row as EngineRow, Value};
use rock_engine::Limits;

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

#[test]
fn ms147_gate1_native_plan_work() -> Outcome<()> {
    let (plan, schemas) = crate::w1g_profile()?;
    let limits = Limits {
        input_rows: 1_024,
        state_rows: 1_184,
        output_rows: 64,
        bytes: 8 << 20,
        work: 1_500_000_000,
    };
    let mut sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("sales plan: {e:?}"))?;
    let mut filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("filtered plan: {e:?}"))?;
    let region = |id: i64| format!("R{id:031}");
    let customers: Vec<_> = (0..992)
        .map(|id| {
            (
                EngineRow::new(
                    &schemas[0].image,
                    vec![Value::BigInt(id), Value::Text(region(id % 32))],
                )
                .unwrap(),
                1,
            )
        })
        .collect();
    let orders: Vec<_> = (0..32)
        .map(|id| {
            let value = crate::native::state::amount(if id == 3 { -2 } else { 2 })?;
            Ok((
                EngineRow::new(
                    &schemas[1].image,
                    vec![
                        Value::BigInt(10_000 + id),
                        Value::BigInt(id),
                        Value::Decimal(value),
                    ],
                )
                .unwrap(),
                1,
            ))
        })
        .collect::<Outcome<Vec<_>>>()?;
    let filtered_orders = orders
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 3)
        .map(|(_, row)| row.clone())
        .collect::<Vec<_>>();
    let expected = |groups: &[Option<(i64, i64)>]| -> Outcome<Vec<(EngineRow, i64)>> {
        let mut rows = Vec::new();
        for (id, value) in groups.iter().enumerate() {
            if let Some((count, cents)) = value {
                rows.push((
                    EngineRow::new(
                        plan.schema(),
                        vec![
                            Value::Text(region(id as i64)),
                            Value::BigInt(*count),
                            Value::Numeric(
                                rock_core::scaled_numeric::ScaledNumeric::new((*cents).into(), 2)
                                    .unwrap(),
                            ),
                        ],
                    )
                    .unwrap(),
                    1,
                ));
            }
        }
        rows.sort();
        Ok(rows)
    };
    let expected_moved = |groups: &[Option<(i64, i64)>]| -> Outcome<Vec<(EngineRow, i64)>> {
        let mut rows = Vec::new();
        for (id, value) in groups.iter().enumerate() {
            if let Some((count, cents)) = value {
                rows.push((
                    EngineRow::new(
                        plan.schema(),
                        vec![
                            Value::Text(format!("M{id:031}")),
                            Value::BigInt(*count),
                            Value::Numeric(
                                rock_core::scaled_numeric::ScaledNumeric::new((*cents).into(), 2)
                                    .unwrap(),
                            ),
                        ],
                    )
                    .unwrap(),
                    1,
                ));
            }
        }
        rows.sort();
        Ok(rows)
    };
    let expected_sales_seed = expected(
        &(0..32)
            .map(|id| Some((1, if id == 3 { -2 } else { 2 })))
            .collect::<Vec<_>>(),
    )?;
    let expected_filtered_seed = expected(
        &(0..32)
            .map(|id| (id != 3).then_some((1, 2)))
            .collect::<Vec<_>>(),
    )?;
    sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("sales seed: {e:?}"))?;
    filtered
        .apply_bounded_work(Epoch(0), &customers, &filtered_orders, limits.work)
        .map_err(|e| format!("filtered seed: {e:?}"))?;
    let total = sales
        .last_work()
        .checked_add(filtered.last_work())
        .ok_or("native probe work overflow")?;
    eprintln!(
        "native_sales_work={} native_filtered_work={} native_total_work={total} \
         native_output_rows={}",
        sales.last_work(),
        filtered.last_work(),
        sales.output().len()
    );
    assert!(total > 100_000_000);
    assert!(total < 3_000_000_000);
    assert_eq!(sales.output().len(), 32);
    assert_eq!(filtered.output().len(), 31);
    assert_eq!(
        sales
            .current_results()
            .map_err(|e| format!("sales results: {e:?}"))?,
        expected_sales_seed
    );
    assert_eq!(
        filtered
            .current_results()
            .map_err(|e| format!("filtered results: {e:?}"))?,
        expected_filtered_seed
    );

    let mut cold = JoinCountEngine::new(&plan, limits).map_err(|e| format!("cold plan: {e:?}"))?;
    let mut cold_work = 0usize;
    let mut epoch = 0u64;
    for (row, weight) in &customers {
        cold.apply_bounded_work(
            Epoch(epoch),
            &vec![(row.clone(), *weight)],
            &Vec::new(),
            limits.work,
        )
        .map_err(|e| format!("cold customer row {epoch}: {e:?}"))?;
        cold_work = cold_work
            .checked_add(cold.last_work())
            .ok_or("cold work overflow")?;
        epoch += 1;
    }
    for (row, weight) in &orders {
        cold.apply_bounded_work(
            Epoch(epoch),
            &Vec::new(),
            &vec![(row.clone(), *weight)],
            limits.work,
        )
        .map_err(|e| format!("cold order row {epoch}: {e:?}"))?;
        cold_work = cold_work
            .checked_add(cold.last_work())
            .ok_or("cold work overflow")?;
        epoch += 1;
    }
    eprintln!("native_single_kernel_cold_work={cold_work}");
    assert_eq!(
        cold.current_results()
            .map_err(|e| format!("cold results: {e:?}"))?,
        expected_sales_seed
    );
    assert!(cold_work < sales.last_work());

    let updated_orders: Vec<_> = (0..32)
        .map(|id| {
            let value = crate::native::state::amount(4)?;
            Ok((
                EngineRow::new(
                    &schemas[1].image,
                    vec![
                        Value::BigInt(10_000 + id),
                        Value::BigInt(id),
                        Value::Decimal(value),
                    ],
                )
                .unwrap(),
                1,
            ))
        })
        .collect::<Outcome<Vec<_>>>()?;
    let sales_order_updates = orders
        .iter()
        .zip(&updated_orders)
        .flat_map(|((old, _), (new, _))| [(old.clone(), -1), (new.clone(), 1)])
        .collect::<Vec<_>>();
    let filtered_order_updates = orders
        .iter()
        .zip(&updated_orders)
        .enumerate()
        .flat_map(|(index, ((old, _), (new, _)))| {
            let mut changes = Vec::new();
            if index != 3 {
                changes.push((old.clone(), -1));
            }
            changes.push((new.clone(), 1));
            changes
        })
        .collect::<Vec<_>>();
    sales
        .apply_bounded_work(Epoch(1), &Vec::new(), &sales_order_updates, limits.work)
        .map_err(|e| format!("sales update: {e:?}"))?;
    filtered
        .apply_bounded_work(Epoch(1), &Vec::new(), &filtered_order_updates, limits.work)
        .map_err(|e| format!("filtered update: {e:?}"))?;
    let update_work = sales
        .last_work()
        .checked_add(filtered.last_work())
        .ok_or("native update work overflow")?;
    eprintln!(
        "native_order_update_sales_work={} filtered_work={} total={update_work}",
        sales.last_work(),
        filtered.last_work()
    );
    assert!(update_work > 0);
    assert!(update_work < total);
    cold.apply_bounded_work(Epoch(epoch), &Vec::new(), &sales_order_updates, limits.work)
        .map_err(|e| format!("cold update: {e:?}"))?;
    let expected_sales_order_update = expected(&(0..32).map(|_| Some((1, 4))).collect::<Vec<_>>())?;
    let expected_filtered_order_update =
        expected(&(0..32).map(|_| Some((1, 4))).collect::<Vec<_>>())?;
    assert_eq!(
        sales
            .current_results()
            .map_err(|e| format!("sales update results: {e:?}"))?,
        expected_sales_order_update
    );
    assert_eq!(
        filtered
            .current_results()
            .map_err(|e| format!("filtered update results: {e:?}"))?,
        expected_filtered_order_update
    );
    assert_eq!(
        cold.current_results()
            .map_err(|e| format!("cold update results: {e:?}"))?,
        expected_sales_order_update
    );

    let mut moved_sales =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("move sales plan: {e:?}"))?;
    let mut moved_filtered =
        JoinCountEngine::new(&plan, limits).map_err(|e| format!("move filtered plan: {e:?}"))?;
    moved_sales
        .apply_bounded_work(Epoch(0), &customers, &orders, limits.work)
        .map_err(|e| format!("move sales seed: {e:?}"))?;
    moved_filtered
        .apply_bounded_work(Epoch(0), &customers, &filtered_orders, limits.work)
        .map_err(|e| format!("move filtered seed: {e:?}"))?;
    let moved_customers = customers
        .iter()
        .take(32)
        .enumerate()
        .flat_map(|(id, (old, _))| {
            let new = EngineRow::new(
                &schemas[0].image,
                vec![
                    Value::BigInt(id as i64),
                    Value::Text(format!("M{:031}", id)),
                ],
            )
            .unwrap();
            [(old.clone(), -1), (new, 1)]
        })
        .collect::<Vec<_>>();
    moved_sales
        .apply_bounded_work(Epoch(1), &moved_customers, &Vec::new(), limits.work)
        .map_err(|e| format!("sales region move: {e:?}"))?;
    moved_filtered
        .apply_bounded_work(Epoch(1), &moved_customers, &Vec::new(), limits.work)
        .map_err(|e| format!("filtered region move: {e:?}"))?;
    let region_move_work = moved_sales
        .last_work()
        .checked_add(moved_filtered.last_work())
        .ok_or("region move work overflow")?;
    eprintln!(
        "native_region_move_sales_work={} filtered_work={} total={region_move_work}",
        moved_sales.last_work(),
        moved_filtered.last_work()
    );
    let expected_sales_move = expected_moved(
        &(0..32)
            .map(|id| Some((1, if id == 3 { -2 } else { 2 })))
            .collect::<Vec<_>>(),
    )?;
    let expected_filtered_move = expected_moved(
        &(0..32)
            .map(|id| (id != 3).then_some((1, 2)))
            .collect::<Vec<_>>(),
    )?;
    assert_eq!(
        moved_sales
            .current_results()
            .map_err(|e| format!("sales move results: {e:?}"))?,
        expected_sales_move
    );
    assert_eq!(
        moved_filtered
            .current_results()
            .map_err(|e| format!("filtered move results: {e:?}"))?,
        expected_filtered_move
    );
    Ok(())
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
