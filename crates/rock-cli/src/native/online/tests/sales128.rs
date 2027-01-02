//! Gate B verification for the opt-in aggregate-only `sales128` profile (#960).
use super::*;
use crate::native::{
    MS147_LIMITS, MS147_RECOVERY_WORK, NativeFormat, parse_sales128_profile, recovery_tail,
    state::{
        MS147_MAX_ORDERS, SALES128_MAX_ORDERS, Target, lifecycle::preflight,
        seed_receipt_from_rows_with_order_limit,
    },
    subscription,
};
use rock_sql::ApplicationQuery;
use std::collections::BTreeMap;
use std::env::VarError;

const MS147_PATH: &str = "ms147-v1/sales128-test";

fn make_engine(work_budget: usize) -> Outcome<Engine<'static>> {
    static PROFILE: std::sync::OnceLock<(rock_algebra::Plan, [rock_meta::RelationSchema; 2])> =
        std::sync::OnceLock::new();
    let (plan, schemas) = PROFILE.get_or_init(|| crate::w1g_profile().unwrap());
    Ok(Engine {
        sales: JoinCountEngine::new(plan, MS147_LIMITS).map_err(|_| "sales engine")?,
        filtered: Some(JoinCountEngine::new(plan, MS147_LIMITS).map_err(|_| "filtered engine")?),
        schemas: schemas.clone(),
        counters: Counters::with_work_budget(work_budget),
    })
}

fn plain_settings() -> Settings {
    Settings {
        compactor_options: None,
        garbage_collector_options: None,
        flush_interval: None,
        l0_max_ssts: 64,
        l0_max_ssts_per_key: 64,
        ..Default::default()
    }
}

async fn open_mem(path: &str, store: Arc<InMemory>) -> Outcome<Db> {
    Ok(Db::builder(path, store)
        .with_settings(plain_settings())
        .build()
        .await?)
}

fn ins(row: Row) -> Change {
    Change {
        old: None,
        new: Some(row),
        note: None,
    }
}

fn upd(old: Row, new: Row) -> Change {
    Change {
        old: Some(old),
        new: Some(new),
        note: None,
    }
}

fn del(row: Row) -> Change {
    Change {
        old: Some(row),
        new: None,
        note: None,
    }
}

fn tx(lsn: u64, changes: Vec<Change>) -> Tx {
    Tx {
        xid: if lsn == 1 {
            0
        } else {
            u32::try_from(lsn).unwrap()
        },
        lsn: SourceEnd(lsn),
        bytes: changes.len() * 32,
        changes,
    }
}

fn oracle_sales(rows: &[Row]) -> BTreeMap<String, (i64, String)> {
    let mut customers: BTreeMap<i64, String> = BTreeMap::new();
    for row in rows {
        if let Row::C(id, region) = row {
            customers.insert(*id, region.clone());
        }
    }
    let mut groups: BTreeMap<String, (i64, i128)> = BTreeMap::new();
    for row in rows {
        if let Row::O(_, cid, cents) = row
            && let Some(region) = customers.get(cid)
        {
            let entry = groups.entry(region.clone()).or_insert((0, 0));
            entry.0 += 1;
            entry.1 += i128::from(*cents);
        }
    }
    groups
        .into_iter()
        .map(|(r, (n, sum))| (r, (n, sum.to_string())))
        .collect()
}

fn state_sales(state: &State) -> BTreeMap<String, (i64, String)> {
    let val = state.result_for_test("sales");
    let rows = val["rows"].as_array().expect("sales rows array");
    rows.iter()
        .map(|entry| {
            let arr = entry.as_array().expect("sales row tuple");
            (
                arr[0].as_str().unwrap().to_owned(),
                (
                    arr[1].as_i64().unwrap(),
                    arr[2].as_str().unwrap().to_owned(),
                ),
            )
        })
        .collect()
}

fn matched_fixture(orders_per_region: usize) -> Vec<Row> {
    let regions = 8usize;
    let customers_per_region = 4usize;
    let mut rows = Vec::with_capacity(regions * (customers_per_region + orders_per_region));
    for r in 0..regions {
        for c in 0..customers_per_region {
            let cid = (r * customers_per_region + c + 1) as i64;
            rows.push(Row::C(cid, format!("region-{r}")));
        }
    }
    let mut oid = 10_000i64;
    for r in 0..regions {
        for i in 0..orders_per_region {
            let cid = (r * customers_per_region + (i % customers_per_region) + 1) as i64;
            let amt = 100 + (i as i64) * 5;
            rows.push(Row::O(oid, cid, amt));
            oid += 1;
        }
    }
    rows
}

async fn count_paired_keys(db: &Db) -> Outcome<usize> {
    let mut iter = db.scan([b'P'; 1]..=[b'Q'; 1]).await?;
    let mut count = 0usize;
    while let Some(kv) = iter.next().await? {
        if kv.key.first() == Some(&b'P') {
            count += 1;
        }
    }
    Ok(count)
}

#[test]
fn sales128_profile_selector_and_refusals() {
    assert!(
        !parse_sales128_profile(
            Err(VarError::NotPresent),
            NativeFormat::Ms147,
            Target::Sales,
            Some(ApplicationQuery::Semi),
            false,
        )
        .unwrap()
    );
    assert!(
        parse_sales128_profile(
            Ok("1".into()),
            NativeFormat::Ms147,
            Target::Sales,
            Some(ApplicationQuery::Semi),
            false,
        )
        .unwrap()
    );
    for bad in ["0", "true", "2", ""] {
        assert!(
            parse_sales128_profile(
                Ok(bad.into()),
                NativeFormat::Ms147,
                Target::Sales,
                Some(ApplicationQuery::Semi),
                false,
            )
            .is_err()
        );
    }
    assert!(
        parse_sales128_profile(
            Ok("1".into()),
            NativeFormat::Legacy,
            Target::Sales,
            Some(ApplicationQuery::Semi),
            false,
        )
        .is_err()
    );
    assert!(
        parse_sales128_profile(
            Ok("1".into()),
            NativeFormat::Ms146,
            Target::Sales,
            Some(ApplicationQuery::Semi),
            false,
        )
        .is_err()
    );
    for target in [Target::Group, Target::View] {
        assert!(
            parse_sales128_profile(
                Ok("1".into()),
                NativeFormat::Ms147,
                target,
                Some(ApplicationQuery::Semi),
                false,
            )
            .is_err()
        );
    }
    assert!(
        parse_sales128_profile(
            Ok("1".into()),
            NativeFormat::Ms147,
            Target::Sales,
            Some(ApplicationQuery::Semi),
            true,
        )
        .is_err()
    );
    for bad_q in [
        None,
        Some(ApplicationQuery::Anti),
        Some(ApplicationQuery::NotIn),
    ] {
        assert!(
            parse_sales128_profile(
                Ok("1".into()),
                NativeFormat::Ms147,
                Target::Sales,
                bad_q,
                false
            )
            .is_err()
        );
    }
}

#[test]
fn sales128_logical_accounting_and_order_bounds() -> Outcome<()> {
    assert_eq!(MS147_MAX_ORDERS, 32);
    assert_eq!(SALES128_MAX_ORDERS, 128);
    assert_eq!(recovery_tail::ms147_data_rows(), 129);
    assert_eq!(recovery_tail::sales128_data_rows(), 97);
    assert_eq!(recovery_tail::sales128_pending_rows(1_024, None)?, 2_153);
    assert_eq!(recovery_tail::sales128_pending_rows(256, None)?, 617);

    let rows_128 = matched_fixture(16);
    assert_eq!(
        rows_128.iter().filter(|r| matches!(r, Row::O(..))).count(),
        128
    );
    assert!(seed_receipt_from_rows_with_order_limit(&rows_128, SALES128_MAX_ORDERS).is_ok());
    assert!(seed_receipt_from_rows_with_order_limit(&rows_128, MS147_MAX_ORDERS).is_err());

    let mut rows_129 = rows_128;
    rows_129.push(Row::O(20_000, 1, 50));
    assert!(seed_receipt_from_rows_with_order_limit(&rows_129, SALES128_MAX_ORDERS).is_err());

    let rows_33: Vec<Row> = std::iter::once(Row::C(1, "region-0".into()))
        .chain((0..33).map(|i| Row::O(100 + i, 1, 10)))
        .collect();
    assert!(seed_receipt_from_rows_with_order_limit(&rows_33, MS147_MAX_ORDERS).is_err());
    Ok(())
}

#[tokio::test]
async fn sales128_preflight_and_format_isolation() -> Outcome<()> {
    subscription::test_key();
    let rows = matched_fixture(16);
    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(ApplicationQuery::Semi);
    state.init_delivery("sales128-test")?;
    state.init_ms147()?;
    state.init_sales128()?;
    let mut engine = make_engine(4_000_000_000)?;
    let _batch = state.apply(&mut engine, &tx(1, rows.iter().cloned().map(ins).collect()))?;

    let head = state.encode_head()?;
    assert!(preflight::preflight(&head, NativeFormat::Ms147).is_ok());

    let mut json_head: serde_json::Value = serde_json::from_slice(&head)?;
    assert_eq!(json_head[0]["sales128"], serde_json::json!(true));
    assert_eq!(json_head[1][2], serde_json::json!(0));

    // Reject sales128: false.
    let mut bad = json_head.clone();
    bad[0]["sales128"] = serde_json::json!(false);
    assert!(preflight::preflight(&serde_json::to_vec(&bad)?, NativeFormat::Ms147).is_err());

    // Reject sales128: true with non-zero paired count.
    let mut bad_paired = json_head.clone();
    bad_paired[1][2] = serde_json::json!(1);
    assert!(preflight::preflight(&serde_json::to_vec(&bad_paired)?, NativeFormat::Ms147).is_err());

    // Reject sales128: true without ms147: true.
    json_head[0]["ms147"] = serde_json::json!(false);
    assert!(preflight::preflight(&serde_json::to_vec(&json_head)?, NativeFormat::Ms147).is_err());
    Ok(())
}

#[tokio::test]
async fn sales128_oracle_updates_fanout_empty_group_and_refusals() -> Outcome<()> {
    subscription::test_key();
    let mut live_rows = matched_fixture(16);
    assert_eq!(live_rows.len(), 32 + 128);

    let store = Arc::new(InMemory::new());
    let db = open_mem(MS147_PATH, store).await?;

    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(ApplicationQuery::Semi);
    state.init_delivery("sales128-test")?;
    state.init_ms147()?;
    state.init_sales128()?;
    let mut engine = make_engine(4_000_000_000)?;

    // 1. Seed 128 genuinely contributing orders across 8 regions.
    let seed_batch = state.apply(
        &mut engine,
        &tx(1, live_rows.iter().cloned().map(ins).collect()),
    )?;
    append(&db, seed_batch).await?;

    assert_eq!(count_paired_keys(&db).await?, 0);
    assert_eq!(state.counts_for_test(), [160, 8, 0]);
    assert!(state.orders_cut_zero());
    assert_eq!(state_sales(&state), oracle_sales(&live_rows));
    assert_eq!(
        state.result_for_test("orders")["error"],
        serde_json::json!("unsupported command")
    );
    assert_eq!(
        state.result_for_test("orders stale")["error"],
        serde_json::json!("unsupported command")
    );

    // 2. Refusal at 129th order before mutating state.
    {
        let mut engine_129 = make_engine(4_000_000_000)?;
        let mut s129 = State::new_overlap(SOURCE.into(), 5);
        s129.init_application(ApplicationQuery::Semi);
        s129.init_delivery("sales128-test")?;
        s129.init_ms147()?;
        s129.init_sales128()?;
        let mut too_many = live_rows.clone();
        too_many.push(Row::O(20_000, 1, 50));
        assert!(
            s129.apply(
                &mut engine_129,
                &tx(1, too_many.into_iter().map(ins).collect())
            )
            .is_err()
        );
    }

    // 3. Single-order amount change (cut 2).
    let old_o = live_rows
        .iter()
        .find(|r| matches!(r, Row::O(10_000, _, _)))
        .unwrap()
        .clone();
    let new_o = Row::O(10_000, 1, 777);
    let b2 = state.apply_bound(
        &mut engine,
        &tx(2, vec![upd(old_o.clone(), new_o.clone())]),
        SOURCE,
        1,
    )?;
    append(&db, b2).await?;
    *live_rows.iter_mut().find(|r| **r == old_o).unwrap() = new_o.clone();
    assert_eq!(state_sales(&state), oracle_sales(&live_rows));
    assert_eq!(count_paired_keys(&db).await?, 0);

    // 4. Single-order owner move across regions (cut 3).
    let moved_o = Row::O(10_000, 5, 777);
    let b3 = state.apply_bound(
        &mut engine,
        &tx(3, vec![upd(new_o.clone(), moved_o.clone())]),
        SOURCE,
        1,
    )?;
    append(&db, b3).await?;
    *live_rows.iter_mut().find(|r| **r == new_o).unwrap() = moved_o;
    assert_eq!(state_sales(&state), oracle_sales(&live_rows));

    // 5. Real multi-order customer-region move (customer 2 moves region-0 -> region-1).
    let old_c = live_rows
        .iter()
        .find(|r| matches!(r, Row::C(2, _)))
        .unwrap()
        .clone();
    let new_c = Row::C(2, "region-1".into());
    let b4 = state.apply_bound(
        &mut engine,
        &tx(4, vec![upd(old_c.clone(), new_c.clone())]),
        SOURCE,
        1,
    )?;
    append(&db, b4).await?;
    *live_rows.iter_mut().find(|r| **r == old_c).unwrap() = new_c;
    assert_eq!(state_sales(&state), oracle_sales(&live_rows));

    // 6. Attempted 129th order insert at seq 2 is refused (tested on isolated state
    //    because any error in apply_inner is terminal for that in-memory State).
    {
        let mut engine_over = make_engine(4_000_000_000)?;
        let mut s_over = State::new_overlap(SOURCE.into(), 5);
        s_over.init_application(ApplicationQuery::Semi);
        s_over.init_delivery("sales128-test")?;
        s_over.init_ms147()?;
        s_over.init_sales128()?;
        let base_rows = matched_fixture(16);
        let _ = s_over.apply(
            &mut engine_over,
            &tx(1, base_rows.into_iter().map(ins).collect()),
        )?;
        let err = s_over
            .apply_bound(
                &mut engine_over,
                &tx(2, vec![ins(Row::O(20_000, 1, 10))]),
                SOURCE,
                1,
            )
            .unwrap_err();
        assert_eq!(err.to_string(), "MS-147 order capacity");
    }

    // 7. Live-delete all 16 orders in region-7 on the 128-order state so region-7 disappears
    //    (zero false empty groups) and live_order_count decrements from 128 to 112.
    let mut del_changes = Vec::new();
    let mut kept = Vec::new();
    for r in &live_rows {
        if let Row::O(_, cid, _) = r
            && (29..=32).contains(cid)
        {
            del_changes.push(del(r.clone()));
        } else {
            kept.push(r.clone());
        }
    }
    assert_eq!(del_changes.len(), 16);
    let b5 = state.apply_bound(&mut engine, &tx(5, del_changes), SOURCE, 1)?;
    append(&db, b5).await?;
    assert_eq!(state_sales(&state).len(), 7);
    assert!(!state_sales(&state).contains_key("region-7"));
    assert_eq!(state_sales(&state), oracle_sales(&kept));
    assert_eq!(count_paired_keys(&db).await?, 0);

    // 7b. restore_ms146_snapshot refuses 129 orders on sales128.
    let mut rows_129 = matched_fixture(16);
    rows_129.push(Row::O(20_000, 1, 50));
    assert_eq!(
        state
            .restore_ms146_snapshot(rows_129)
            .unwrap_err()
            .to_string(),
        "MS-147 order capacity"
    );

    // 8. State::verify passes with 112 orders (after live region-7 deletion) and empty paired map.
    let mut verify_engine = make_engine(MS147_RECOVERY_WORK)?;
    state.verify_for_test(&mut verify_engine)?;

    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn sales128_matched_32_vs_128_point_update_locality() -> Outcome<()> {
    subscription::test_key();
    let mut report = Vec::new();
    for orders_per_region in [4usize, 16usize] {
        let rows = matched_fixture(orders_per_region);
        let total_orders = orders_per_region * 8;
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("sales128-test")?;
        state.init_ms147()?;
        state.init_sales128()?;
        let mut engine = make_engine(4_000_000_000)?;
        let _ = state.apply(&mut engine, &tx(1, rows.iter().cloned().map(ins).collect()))?;

        let old_o = rows
            .iter()
            .find(|r| matches!(r, Row::O(10_000, _, _)))
            .unwrap()
            .clone();
        let new_o = Row::O(10_000, 1, 999);
        engine.counters = Counters::with_work_budget(4_000_000_000);
        let _ = state.apply_bound(
            &mut engine,
            &tx(2, vec![upd(old_o.clone(), new_o.clone())]),
            SOURCE,
            1,
        )?;
        let mut expected = rows;
        *expected.iter_mut().find(|r| **r == old_o).unwrap() = new_o;
        assert_eq!(state_sales(&state), oracle_sales(&expected));
        assert_eq!(state.wal_rows(), 3, "O + S + 0head only (no b'P')");
        report.push((total_orders, state.batch_rows(), state.wal_rows()));
    }
    assert_eq!(report[0].2, 3);
    assert_eq!(report[1].2, 3);
    assert_eq!(
        report[0].1, report[1].1,
        "matched point update batch_rows must not grow from 32 to 128 orders"
    );
    Ok(())
}

#[tokio::test]
async fn sales128_cold_restore_decode_head_classify_and_next_update() -> Outcome<()> {
    subscription::test_key();
    let mut live_rows = matched_fixture(16);
    let store = Arc::new(InMemory::new());
    let db = open_mem(MS147_PATH, store.clone()).await?;

    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(ApplicationQuery::Semi);
    state.init_delivery("sales128-test")?;
    state.init_ms147()?;
    state.init_sales128()?;
    let mut engine = make_engine(4_000_000_000)?;
    let mut seed_batch = state.apply(
        &mut engine,
        &tx(1, live_rows.iter().cloned().map(ins).collect()),
    )?;
    seed_batch.put(
        b"owner",
        recovery_tail::owner_value(MS147_PATH, 1, recovery_tail::Continuation::Normal, 1080),
    );
    let head_bytes = state.encode_head()?;
    append(&db, seed_batch).await?;
    db.close().await?;

    // 1. decode_head accepts sales128=true and rejects sales128=false.
    let head_entry = slatedb::RowEntry {
        key: b"0head".as_slice().into(),
        value: slatedb::ValueDeletable::Value(head_bytes.into()),
        seq: 1,
        create_ts: Some(1),
        expire_ts: None,
    };
    assert!(recovery_tail::decode_head_for_test(MS147_PATH, &head_entry, true).is_ok());
    assert!(recovery_tail::decode_head_for_test(MS147_PATH, &head_entry, false).is_err());

    // 2. classify rejects a [b'P', ..] WAL record when sales128=true.
    let mut p_key = [b'P'; 9];
    p_key[1..].copy_from_slice(&10_000i64.to_be_bytes());
    let p_entry = slatedb::RowEntry {
        key: p_key.to_vec().into(),
        value: slatedb::ValueDeletable::Value(b"[10,10]".as_slice().into()),
        seq: 1,
        create_ts: Some(1),
        expire_ts: None,
    };
    let bad_batch = if head_entry.key < p_entry.key {
        vec![head_entry.clone(), p_entry]
    } else {
        vec![p_entry, head_entry]
    };
    assert_eq!(
        recovery_tail::classify_for_test(MS147_PATH, &bad_batch, true)
            .expect_err("classify must reject b'P' in sales128")
            .to_string(),
        "unexpected paired record in sales128"
    );

    // 3. Cold object-only restore rejects sales128=false, succeeds with sales128=true.
    let cold_db = open_mem(MS147_PATH, store).await?;
    let mut bad_engine = make_engine(MS147_RECOVERY_WORK)?;
    assert!(
        State::restore_sales128_for_test(&cold_db, &mut bad_engine, false)
            .await
            .is_err()
    );

    let mut restore_engine = make_engine(MS147_RECOVERY_WORK)?;
    let mut recovered =
        State::restore_sales128_for_test(&cold_db, &mut restore_engine, true).await?;
    assert_eq!(recovered.counts_for_test(), [160, 8, 0]);
    assert!(recovered.orders_cut_zero());
    assert_eq!(state_sales(&recovered), oracle_sales(&live_rows));

    // 4. First subsequent update after cold object-only restore.
    let old_o = live_rows
        .iter()
        .find(|r| matches!(r, Row::O(10_000, _, _)))
        .unwrap()
        .clone();
    let new_o = Row::O(10_000, 1, 888);
    let next_batch = recovered.apply_bound(
        &mut restore_engine,
        &tx(2, vec![upd(old_o.clone(), new_o.clone())]),
        SOURCE,
        1,
    )?;
    assert_eq!(recovered.wal_rows(), 3);
    append(&cold_db, next_batch).await?;
    *live_rows.iter_mut().find(|r| **r == old_o).unwrap() = new_o;
    assert_eq!(state_sales(&recovered), oracle_sales(&live_rows));
    assert_eq!(count_paired_keys(&cold_db).await?, 0);

    cold_db.close().await?;
    Ok(())
}

#[tokio::test]
async fn sales128_cold_restore_uses_bounded_same_table_hydration_chunks() -> Outcome<()> {
    subscription::test_key();
    let live_rows = matched_fixture(16);
    let store = Arc::new(InMemory::new());
    let db = open_mem(MS147_PATH, store.clone()).await?;

    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(ApplicationQuery::Semi);
    state.init_delivery("sales128-test")?;
    state.init_ms147()?;
    state.init_sales128()?;
    let mut engine = make_engine(4_000_000_000)?;
    let mut seed_batch = state.apply(
        &mut engine,
        &tx(1, live_rows.iter().cloned().map(ins).collect()),
    )?;
    seed_batch.put(
        b"owner",
        recovery_tail::owner_value(MS147_PATH, 1, recovery_tail::Continuation::Normal, 1080),
    );
    append(&db, seed_batch).await?;
    db.close().await?;

    let cold_db = open_mem(MS147_PATH, store).await?;
    let mut restore_engine = make_engine(MS147_RECOVERY_WORK)?;
    restore_engine
        .counters
        .begin_profile_work(MS147_RECOVERY_WORK);
    let recovered = State::restore_sales128_for_test(&cold_db, &mut restore_engine, true).await?;
    let work_spent = restore_engine.counters.work_spent();
    assert_eq!(state_sales(&recovered), oracle_sales(&live_rows));
    // Baseline 1-row-at-a-time hydration spent 253.7M work on o128_x0;
    // bounded same-table HYDRATION_BATCH=8 chunks spend ~173.5M (<200M).
    assert!(
        work_spent < 200_000_000,
        "expected bounded chunked cold restore work < 200M, got {work_spent}"
    );
    cold_db.close().await?;
    Ok(())
}

fn matched_fixture_with_extra_customers(
    orders_per_region: usize,
    extra_customers: usize,
) -> Vec<Row> {
    let mut rows = matched_fixture(orders_per_region);
    for i in 0..extra_customers {
        let cid = 1_000 + i as i64;
        rows.push(Row::C(cid, format!("unused-{}", i % 8)));
    }
    rows
}

fn phase_record(
    cell: &str,
    phase: &str,
    state: &State,
    engine: &Engine<'_>,
    elapsed_us: u128,
    work_spent: usize,
) -> serde_json::Value {
    let mut j = engine.counters.json();
    j["cell"] = serde_json::json!(cell);
    j["phase"] = serde_json::json!(phase);
    j["batch_rows"] = serde_json::json!(state.batch_rows());
    j["wal_rows"] = serde_json::json!(state.wal_rows());
    j["live_source_bytes"] = serde_json::json!(state.live_source_bytes_for_test());
    j["counts"] = serde_json::json!(state.counts_for_test());
    j["work_spent"] = serde_json::json!(work_spent);
    j["elapsed_us"] = serde_json::json!(elapsed_us);
    j
}

#[tokio::test]
#[ignore = "Gate A deterministic scaling probe (#962)"]
async fn sales128_gate_a_scaling_probe() -> Outcome<()> {
    subscription::test_key();
    let cells = [
        ("o32_x0", 4usize, 0usize),
        ("o64_x0", 8usize, 0usize),
        ("o128_x0", 16usize, 0usize),
        ("o32_x256", 4usize, 256usize),
        ("o128_x256", 16usize, 256usize),
        ("o32_x512", 4usize, 512usize),
        ("o128_x512", 16usize, 512usize),
    ];
    for (cell, orders_per_region, extra_customers) in cells {
        let mut live_rows =
            matched_fixture_with_extra_customers(orders_per_region, extra_customers);
        let store = Arc::new(InMemory::new());
        let db = open_mem(MS147_PATH, store.clone()).await?;

        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(ApplicationQuery::Semi);
        state.init_delivery("sales128-test")?;
        state.init_ms147()?;
        state.init_sales128()?;
        let mut engine = make_engine(4_000_000_000)?;
        engine.counters.begin_profile_work(4_000_000_000);
        let t0 = std::time::Instant::now();
        let mut seed_batch = state.apply(
            &mut engine,
            &tx(1, live_rows.iter().cloned().map(ins).collect()),
        )?;
        seed_batch.put(
            b"owner",
            recovery_tail::owner_value(MS147_PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        let seed_elapsed = t0.elapsed().as_micros();
        let seed_work = engine.counters.work_spent();
        assert_eq!(state_sales(&state), oracle_sales(&live_rows));
        println!(
            "{}",
            phase_record(cell, "seed", &state, &engine, seed_elapsed, seed_work)
        );
        append(&db, seed_batch).await?;

        // u1: single-order amount change (1 order, 1 group)
        let old_o = live_rows
            .iter()
            .find(|r| matches!(r, Row::O(10_000, _, _)))
            .unwrap()
            .clone();
        let new_o = Row::O(10_000, 1, 777);
        engine.counters = Counters::with_work_budget(4_000_000_000);
        engine.counters.begin_profile_work(4_000_000_000);
        let t1 = std::time::Instant::now();
        let b2 = state.apply_bound(
            &mut engine,
            &tx(2, vec![upd(old_o.clone(), new_o.clone())]),
            SOURCE,
            1,
        )?;
        let u1_elapsed = t1.elapsed().as_micros();
        let u1_work = engine.counters.work_spent();
        *live_rows.iter_mut().find(|r| **r == old_o).unwrap() = new_o.clone();
        assert_eq!(state_sales(&state), oracle_sales(&live_rows));
        println!(
            "{}",
            phase_record(cell, "u1_amount", &state, &engine, u1_elapsed, u1_work)
        );
        append(&db, b2).await?;

        // u2: single-order owner move across regions (1 order, 2 groups)
        let moved_o = Row::O(10_000, 5, 777);
        engine.counters = Counters::with_work_budget(4_000_000_000);
        engine.counters.begin_profile_work(4_000_000_000);
        let t2 = std::time::Instant::now();
        let b3 = state.apply_bound(
            &mut engine,
            &tx(3, vec![upd(new_o.clone(), moved_o.clone())]),
            SOURCE,
            1,
        )?;
        let u2_elapsed = t2.elapsed().as_micros();
        let u2_work = engine.counters.work_spent();
        *live_rows.iter_mut().find(|r| **r == new_o).unwrap() = moved_o.clone();
        assert_eq!(state_sales(&state), oracle_sales(&live_rows));
        println!(
            "{}",
            phase_record(cell, "u2_owner", &state, &engine, u2_elapsed, u2_work)
        );
        append(&db, b3).await?;

        // u3: real customer-region fanout (customer 2 moves region-0 -> region-1)
        let old_c = live_rows
            .iter()
            .find(|r| matches!(r, Row::C(2, _)))
            .unwrap()
            .clone();
        let new_c = Row::C(2, "region-1".into());
        engine.counters = Counters::with_work_budget(4_000_000_000);
        engine.counters.begin_profile_work(4_000_000_000);
        let t3 = std::time::Instant::now();
        let b4 = state.apply_bound(
            &mut engine,
            &tx(4, vec![upd(old_c.clone(), new_c.clone())]),
            SOURCE,
            1,
        )?;
        let u3_elapsed = t3.elapsed().as_micros();
        let u3_work = engine.counters.work_spent();
        *live_rows.iter_mut().find(|r| **r == old_c).unwrap() = new_c;
        assert_eq!(state_sales(&state), oracle_sales(&live_rows));
        println!(
            "{}",
            phase_record(cell, "u3_fanout", &state, &engine, u3_elapsed, u3_work)
        );
        append(&db, b4).await?;
        db.close().await?;

        // Cold object-only recovery
        let cold_db = open_mem(MS147_PATH, store).await?;
        let mut restore_engine = make_engine(MS147_RECOVERY_WORK)?;
        restore_engine
            .counters
            .begin_profile_work(MS147_RECOVERY_WORK);
        let t4 = std::time::Instant::now();
        let mut recovered =
            State::restore_sales128_for_test(&cold_db, &mut restore_engine, true).await?;
        let r_elapsed = t4.elapsed().as_micros();
        let r_work = restore_engine.counters.work_spent();
        assert_eq!(state_sales(&recovered), oracle_sales(&live_rows));
        println!(
            "{}",
            phase_record(
                cell,
                "cold_restore",
                &recovered,
                &restore_engine,
                r_elapsed,
                r_work
            )
        );

        // u4: post-recovery first update (single-order amount change)
        let u4_new = Row::O(10_000, 5, 888);
        restore_engine.counters = Counters::with_work_budget(4_000_000_000);
        restore_engine.counters.begin_profile_work(4_000_000_000);
        let t5 = std::time::Instant::now();
        let b5 = recovered.apply_bound(
            &mut restore_engine,
            &tx(5, vec![upd(moved_o.clone(), u4_new.clone())]),
            SOURCE,
            1,
        )?;
        let u4_elapsed = t5.elapsed().as_micros();
        let u4_work = restore_engine.counters.work_spent();
        *live_rows.iter_mut().find(|r| **r == moved_o).unwrap() = u4_new;
        assert_eq!(state_sales(&recovered), oracle_sales(&live_rows));
        println!(
            "{}",
            phase_record(
                cell,
                "u4_post_recovery",
                &recovered,
                &restore_engine,
                u4_elapsed,
                u4_work
            )
        );
        append(&cold_db, b5).await?;
        cold_db.close().await?;
    }
    Ok(())
}

#[test]
fn sales128_version_ledger_and_canonical_bytes_boundaries() -> Outcome<()> {
    use recovery_tail::ProfileVersionLedger;

    // 1. Ordinary data reservation: sales128 = 97 (96 refuses); legacy ms147 = 129 (128 refuses).
    assert_eq!(recovery_tail::MS147_MAX_ORDINARY_DATA_VERSIONS, 129);
    assert_eq!(recovery_tail::SALES128_MAX_ORDINARY_DATA_VERSIONS, 97);
    assert_eq!(recovery_tail::sales128_data_rows(), 97);
    assert!(ProfileVersionLedger::from_verified_profile(97, true)?.admits_ordinary_data());
    assert!(!ProfileVersionLedger::from_verified_profile(96, true)?.admits_ordinary_data());
    assert!(ProfileVersionLedger::from_verified_profile(129, false)?.admits_ordinary_data());
    assert!(!ProfileVersionLedger::from_verified_profile(128, false)?.admits_ordinary_data());

    // 2. Build cycle exact formula: 2*N + 1 + 6*d + 6 (not 2*(N+1) + 5*d + 6).
    let d_ms147 = 129usize;
    let d_other = 161usize;
    let d_s128 = 97usize;
    assert_eq!(
        ProfileVersionLedger::build_cycle_versions(1_024)?,
        2 * 1_024 + 1 + 6 * d_ms147 + 6
    );
    assert_eq!(ProfileVersionLedger::build_cycle_versions(1_024)?, 2_829);
    assert_eq!(
        ProfileVersionLedger::build_cycle_versions_for_data(1_024, d_other)?,
        3_021
    );
    assert_eq!(
        ProfileVersionLedger::build_cycle_versions_for_data(1_024, d_s128)?,
        2_637
    );
    assert_eq!(
        ProfileVersionLedger::build_cycle_versions_for_data(256, d_s128)?,
        1_101
    );
    // Exact / one-under build admission thresholds.
    assert!(ProfileVersionLedger::from_verified_profile(2_637, true)?.admits_build(1_024)?);
    assert!(!ProfileVersionLedger::from_verified_profile(2_636, true)?.admits_build(1_024)?);
    assert!(ProfileVersionLedger::from_verified_profile(2_829, false)?.admits_build(1_024)?);
    assert!(!ProfileVersionLedger::from_verified_profile(2_828, false)?.admits_build(1_024)?);

    // 3. Pending extension exact / one-under for tail = 0..=4; tail = 5 errors.
    for (tail, expected_s128, expected_ms147) in [
        (0usize, 1_612usize, 1_804usize),
        (1, 1_515, 1_675),
        (2, 1_418, 1_546),
        (3, 1_321, 1_417),
        (4, 1_224, 1_288),
    ] {
        assert_eq!(
            ProfileVersionLedger::pending_extension_versions_for_data(tail, 1_024, d_s128)?,
            expected_s128
        );
        assert_eq!(
            ProfileVersionLedger::pending_extension_versions(tail, 1_024)?,
            expected_ms147
        );
        assert!(
            ProfileVersionLedger::from_verified_profile(expected_s128, true)?
                .admits_pending_extension(tail, 1_024)?
        );
        assert!(
            !ProfileVersionLedger::from_verified_profile(expected_s128 - 1, true)?
                .admits_pending_extension(tail, 1_024)?
        );
        assert!(
            ProfileVersionLedger::from_verified_profile(expected_ms147, false)?
                .admits_pending_extension(tail, 1_024)?
        );
        assert!(
            !ProfileVersionLedger::from_verified_profile(expected_ms147 - 1, false)?
                .admits_pending_extension(tail, 1_024)?
        );
    }
    assert!(ProfileVersionLedger::pending_extension_versions_for_data(5, 1_024, d_s128).is_err());

    // 4. Pending rows (with and without existing snapshot) and checked overflow controls.
    assert_eq!(recovery_tail::sales128_pending_rows(1_024, None)?, 2_153);
    assert_eq!(
        recovery_tail::sales128_pending_rows(1_024, Some(1_024))?,
        1_225
    );
    assert_eq!(recovery_tail::sales128_pending_rows(256, None)?, 617);
    assert_eq!(recovery_tail::sales128_pending_rows(256, Some(256))?, 457);
    assert!(ProfileVersionLedger::build_cycle_versions_for_data(usize::MAX, d_s128).is_err());
    assert!(
        ProfileVersionLedger::pending_extension_versions_for_data(4, usize::MAX - d_s128, d_s128)
            .is_err()
    );

    // 5. Canonical JSON + 9-byte key encoded byte lengths for Row::C and Row::O.
    let enc = |row: Row| -> usize { 9 + serde_json::to_vec(&row).unwrap().len() };
    assert_eq!(enc(Row::C(1, "r0".into())), 23);
    assert_eq!(enc(Row::C(1, "a".repeat(32))), 53);
    assert_eq!(enc(Row::C(i64::MIN, "a".repeat(32))), 72);
    assert_eq!(enc(Row::C(i64::MIN, "\"".repeat(32))), 104);
    assert_eq!(enc(Row::C(i64::MIN, "\x01".repeat(32))), 232);
    assert_eq!(enc(Row::O(1, 1, 100)), 24);
    assert_eq!(enc(Row::O(i64::MIN, i64::MIN, 999_999_999_999_999_999)), 77);
    assert_eq!(
        enc(Row::O(i64::MIN, i64::MIN, -999_999_999_999_999_999)),
        78
    );
    assert_eq!(enc(Row::O(i64::MIN, i64::MIN, i64::MAX)), 78);
    assert_eq!(enc(Row::O(i64::MIN, i64::MIN, i64::MIN)), 79);
    // Extreme 896C (32B ASCII, i64::MIN) + 128O (78B) exceeds MS147_SOURCE_BYTES (65,536).
    const {
        assert!(896 * 72 + 128 * 78 > crate::native::state::MS147_SOURCE_BYTES);
    }

    // 6. Real data-row funding: a single sales128 reservation at 97 covers the
    //    worst-case ordinary data WAL (64 source + 32 Sales + 0 P + 1 0head) and
    //    still leaves 6 Acks + next 97 after pending extension.
    let mut after_build = ProfileVersionLedger::from_verified_profile(2_637, true)?;
    after_build.reserve(1_025)?; // b_puts = N + 1
    assert!(after_build.admits_pending_extension(0, 1_024)?);
    for _ in 0..4 {
        assert!(after_build.admits_ordinary_data());
        after_build.reserve(97)?;
    }
    after_build.reserve(1_024 + 97)?; // inline cancellation
    for _ in 0..6 {
        assert!(after_build.admits_control());
        after_build.reserve(1)?;
    }
    assert!(after_build.admits_ordinary_data());
    after_build.reserve(97)?;
    assert_eq!(after_build.remaining(), 0);
    Ok(())
}

#[cfg(all(debug_assertions, feature = "test-publication-gate"))]
#[tokio::test]
async fn sales128_authority_admits_97_refuses_96_and_rejects_mismatch() -> Outcome<()> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let mut a = Authority::ms148_fixture(MS147_PATH, store.clone(), false).await?;
    // Non-sales128 Authority MUST stay conservative (129 admits, 128 refuses).
    a.set_test_version_ledger(129)?;
    assert_eq!(a.ordinary_data_rows(), 129);
    assert!(a.admit_ms147_ordinary_data()?);
    a.set_test_version_ledger(128)?;
    assert!(!a.admit_ms147_ordinary_data()?);

    // Switching to a trusted sales128 Authority enforces 97 / 96 and rejects non-sales128 State.
    let mut s = State::new_overlap(SOURCE.into(), 5);
    s.init_application(ApplicationQuery::Semi);
    s.init_delivery("sales128-test")?;
    s.init_ms147()?;
    let mut s_s128 = State::new_overlap(SOURCE.into(), 5);
    s_s128.init_application(ApplicationQuery::Semi);
    s_s128.init_delivery("sales128-test")?;
    s_s128.init_ms147()?;
    s_s128.init_sales128()?;
    assert!(a.admit_pending(&s_s128).await.is_err());

    a.set_test_sales128(true)?;
    assert_eq!(a.ordinary_data_rows(), 97);
    a.set_test_version_ledger(97)?;
    assert!(a.admit_ms147_ordinary_data()?);
    a.set_test_version_ledger(96)?;
    assert!(!a.admit_ms147_ordinary_data()?);
    assert!(a.admit_pending(&s).await.is_err());
    assert!(a.admit_pending(&s_s128).await.is_ok());
    a.db.close().await?;
    Ok(())
}

#[tokio::test]
async fn sales128_worst_case_32_changes_16_regions_batch_and_wal_bounds() -> Outcome<()> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let db = open_mem(MS147_PATH, store).await?;

    // Seed 16 customers (one per region r0..r15) and 32 orders (2 per region).
    let mut live_rows = Vec::with_capacity(48);
    for r in 0..16i64 {
        live_rows.push(Row::C(r + 1, format!("r{r}")));
    }
    let mut oid = 1_000i64;
    for r in 0..16i64 {
        for _ in 0..2 {
            live_rows.push(Row::O(oid, r + 1, 100));
            oid += 1;
        }
    }

    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(ApplicationQuery::Semi);
    state.init_delivery("sales128-test")?;
    state.init_ms147()?;
    state.init_sales128()?;
    let mut engine = make_engine(4_000_000_000)?;
    let seed_batch = state.apply(
        &mut engine,
        &tx(1, live_rows.iter().cloned().map(ins).collect()),
    )?;
    append(&db, seed_batch).await?;
    assert_eq!(state_sales(&state), oracle_sales(&live_rows));
    assert_eq!(count_paired_keys(&db).await?, 0);

    // Legal 32-change transaction touching all 16 regions simultaneously:
    // update all 32 orders in place (preserving PK) with new amounts.
    let mut changes = Vec::with_capacity(32);
    let mut next_rows = live_rows[..16].to_vec();
    for i in 0..32usize {
        let old = live_rows[16 + i].clone();
        let Row::O(order_id, cid, _) = old else {
            unreachable!("order row")
        };
        let new = Row::O(order_id, cid, 250 + i as i64);
        next_rows.push(new.clone());
        changes.push(upd(old, new));
    }
    let b2 = state.apply_bound(&mut engine, &tx(2, changes), SOURCE, 1)?;
    let batch_rows = state.batch_rows();
    let wal_rows = state.wal_rows();
    println!("sales128_32ch_16reg: batch_rows={batch_rows}, wal_rows={wal_rows}");
    assert!(batch_rows <= recovery_tail::SALES128_MAX_ORDINARY_DATA_VERSIONS);
    assert!(wal_rows <= recovery_tail::SALES128_MAX_ORDINARY_DATA_VERSIONS);
    assert_eq!(state_sales(&state), oracle_sales(&next_rows));
    append(&db, b2).await?;
    assert_eq!(count_paired_keys(&db).await?, 0);
    state.verify_for_test(&mut make_engine(4_000_000_000)?)?;
    db.close().await?;
    Ok(())
}
