use super::*;
use crate::native::{
    Change, Engine, MS110_LIMITS, Pin, Row, SourceEnd, Tx, counters::Counters, recovery_tail,
};
use object_store::memory::InMemory;
use rock_engine::JoinCountEngine;
use slatedb::{
    Db, Settings, WriteBatch,
    config::{FlushOptions, FlushType},
};
use std::sync::Arc;

const SOURCE: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";
const PATH: &str = "ms120-v1/test";

async fn append(db: &Db, batch: WriteBatch) -> Outcome<()> {
    let handle = db.write(batch).await?;
    db.flush().await?;
    handle.await_durable().await?;
    Ok(())
}

#[tokio::test]
async fn lifecycle_wal_and_selected_tables_agree_on_generation_and_continuation() -> Outcome<()> {
    for mode in [None, Some(5)] {
        let store = Arc::new(InMemory::new());
        let db = Db::builder(PATH, store.clone())
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: None,
                ..Default::default()
            })
            .build()
            .await?;
        let (plan, schemas) = crate::w1g_profile()?;
        let make = || Engine {
            sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
            filtered: mode.map(|_| JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
            schemas: schemas.clone(),
            counters: Default::default(),
        };
        let mut engine = make();
        let mut s = match mode {
            Some(n) => State::new_overlap(SOURCE.into(), n),
            None => State::new(SOURCE.into()),
        };
        s.init_lifecycle();
        let seed = Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: vec![Row::C(1, "N".into()), Row::O(1, 1, 2), Row::O(2, 2, -1)]
                .into_iter()
                .map(|r| Change {
                    old: None,
                    new: Some(r),
                    note: None,
                })
                .collect(),
        };
        let mut batch = s.apply(&mut engine, &seed)?;
        batch.put(
            b"owner",
            recovery_tail::owner_value(PATH, 1, recovery_tail::Continuation::Normal, 1080),
        );
        append(&db, batch).await?;
        let mut reader = Pin::None;
        assert_eq!(reader.read(&s, "begin"), json!({"ok":true}));
        s.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        assert!(s.run_step(1, true)?);
        s.select(Control::Activate(1, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        assert_eq!(reader.read(&s, "view"), json!({"error":"absent"}));
        assert_eq!(reader.read(&s, "end"), json!({"ok":true}));
        assert_eq!(reader.read(&s, "view")["rows"], json!({"N":1}));
        s.select(Control::Build(2, 1, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?.0).await?;
        let change = Tx {
            xid: 3,
            lsn: SourceEnd(42),
            bytes: 0,
            changes: vec![Change {
                old: None,
                new: Some(Row::C(2, "S".into())),
                note: None,
            }],
        };
        append(&db, s.apply_bound(&mut engine, &change, SOURCE, 1)?).await?;
        let mut counters = Counters::default();
        counters.begin_work();
        let (v, versions_left) = recovery_tail::verify_profile_versions_left(
            store.clone(),
            PATH,
            &db.manifest(),
            &mut counters,
        )
        .await?;
        assert_eq!(v.files, 6);
        let mut ledger = recovery_tail::ProfileVersionLedger::from_verified(versions_left)?;
        ledger.reserve(129)?;
        ledger.reserve(1)?;
        for tail_len in 0..=4 {
            let reserve = (4 - tail_len) * 129 + 1_153;
            let mut pending = recovery_tail::ProfileVersionLedger::from_verified(versions_left)?;
            assert!(pending.reserve(reserve).is_ok());
        }
        let mut next = make();
        let mut resumed = State::restore_mode(&db, &mut next, mode).await?;
        assert!(resumed.pending());
        assert!(resumed.run_step(1, true)?);
        resumed.select(Control::Activate(2, SourceEnd(42)), 1)?;
        append(&db, resumed.control_batch()?.0).await?;
        assert_eq!(
            resumed.read("view"),
            json!({"generation":2,"plan":"indexed","cut":42,"sequence":2,"rows":{"N":1,"S":1}})
        );
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        recovery_tail::verify(store.clone(), PATH, &db.manifest()).await?;
        let mut hydrated = make();
        let mut live = State::restore_mode(&db, &mut hydrated, mode).await?;
        assert_eq!(live.read("view"), resumed.read("view"));
        live.select(Control::Drop(3, 2, SourceEnd(42)), 1)?;
        let drop_batch = live.control_batch()?.0;
        append(&db, drop_batch.clone()).await?;
        recovery_tail::verify(store.clone(), PATH, &db.manifest()).await?;
        // A retry must return the outcome without appending a second drop.
        append(&db, drop_batch).await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        let duplicate = recovery_tail::verify(store, PATH, &db.manifest()).await;
        eprintln!(
            "duplicate flushed drop verification: {:?}",
            duplicate.as_ref().err()
        );
        db.close().await?;
        assert!(
            duplicate.is_err(),
            "replay accepted a duplicate flushed drop"
        );
    }
    Ok(())
}

async fn pending_build() -> Outcome<(Db, Arc<InMemory>, State)> {
    let store = Arc::new(InMemory::new());
    let db = Db::builder(PATH, store.clone())
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let (plan, schemas) = crate::w1g_profile()?;
    let mut engine = Engine {
        sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
        filtered: None,
        schemas,
        counters: Default::default(),
    };
    let mut state = State::new(SOURCE.into());
    state.init_lifecycle();
    let seed = Tx {
        xid: 0,
        lsn: SourceEnd(1),
        bytes: 0,
        changes: vec![Row::C(1, "N".into()), Row::O(1, 1, 2), Row::O(2, 2, -1)]
            .into_iter()
            .map(|row| Change {
                old: None,
                new: Some(row),
                note: None,
            })
            .collect(),
    };
    let mut batch = state.apply(&mut engine, &seed)?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(PATH, 1, recovery_tail::Continuation::Normal, 1080),
    );
    append(&db, batch).await?;
    state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    Ok((db, store, state))
}

#[tokio::test]
async fn retained_sst_checks_survive_a_later_source_commit() -> Outcome<()> {
    for (extra, changed_start, expected) in [
        (false, false, None),
        (false, true, Some("discontinuous selected head")),
        (true, false, Some("mixed selected control")),
    ] {
        let (db, store, state) = pending_build().await?;
        let mut batch = state.control_batch()?.0;
        if extra {
            let row = Row::O(2, 2, -1);
            batch.put(row.key(), serde_json::to_vec(&row)?);
        }
        append(&db, batch).await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        let (plan, schemas) = crate::w1g_profile()?;
        let mut hot = Engine {
            sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
            filtered: None,
            schemas,
            counters: Default::default(),
        };
        let mut state = State::restore_mode(&db, &mut hot, None).await?;
        for xid in [2, 3] {
            let row = Row::O(1, 1, 2);
            let tx = Tx {
                lsn: SourceEnd(u64::from(xid)),
                xid,
                bytes: 0,
                changes: vec![Change {
                    old: Some(row.clone()),
                    new: Some(row),
                    note: None,
                }],
            };
            append(&db, state.apply_bound(&mut hot, &tx, SOURCE, 1)?).await?;
        }
        assert!(state.run_step(1, true)?);
        state.select(Control::Activate(1, SourceEnd(3)), 1)?;
        let mut value = serde_json::to_value(&state)?;
        if changed_start {
            value["lifecycle"]["last"]["start"] = json!({"sequence":2,"end":2,"xid":2});
        }
        let selected: State = serde_json::from_value(value)?;
        let mut batch = WriteBatch::new();
        batch.put(b"0head", serde_json::to_vec(&(selected, [3usize, 1, 2]))?);
        append(&db, batch).await?;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await?;
        let result = recovery_tail::verify(store, PATH, &db.manifest()).await;
        db.close().await?;
        assert_eq!(result.err().map(|e| e.to_string()).as_deref(), expected);
    }
    Ok(())
}

#[tokio::test]
async fn recovery_rejects_wrong_activation_even_after_drop() -> Outcome<()> {
    let (db, store, mut state) = pending_build().await?;
    append(&db, state.control_batch()?.0).await?;
    assert!(state.run_step(1, true)?);
    state.select(Control::Activate(1, SourceEnd(1)), 1)?;
    let mut value = serde_json::to_value(&state)?;
    value["lifecycle"]["rows"] = json!({"N":999});
    let wrong: State = serde_json::from_value(value)?;
    let mut batch = WriteBatch::new();
    batch.put(b"0head", serde_json::to_vec(&(wrong, [3usize, 1, 2]))?);
    append(&db, batch).await?;
    state.select(Control::Drop(2, 1, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    let result = recovery_tail::verify(store, PATH, &db.manifest()).await;
    db.close().await?;
    assert_eq!(
        result
            .err()
            .ok_or("accepted incorrect activation")?
            .to_string(),
        "view counts differ from reconstruction"
    );
    Ok(())
}

#[tokio::test]
async fn mismatched_pending_snapshot_is_rejected_even_if_activation_rows_match() -> Outcome<()> {
    let (db, store, mut state) = pending_build().await?;
    let mut value = serde_json::to_value(&state)?;
    let snapshot = value["lifecycle"]["last"]["phase"]["pending"]["snapshot"]
        .as_array_mut()
        .ok_or("missing pending snapshot")?;
    let original = serde_json::to_value(Row::O(2, 2, -1))?;
    let entry = snapshot
        .iter_mut()
        .find(|row| **row == original)
        .ok_or("missing unmatched order")?;
    *entry = serde_json::to_value(Row::O(2, 3, -1))?;
    let forged: State = serde_json::from_value(value)?;
    let mut forged_batch = WriteBatch::new();
    forged_batch.put(b"0head", serde_json::to_vec(&(forged, [3usize, 1, 2]))?);
    append(&db, forged_batch).await?;
    assert!(state.run_step(1, true)?);
    state.select(Control::Activate(1, SourceEnd(1)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert_eq!(state.read("view")["rows"], json!({"N": 1}));
    let result = recovery_tail::verify(store, PATH, &db.manifest()).await;
    eprintln!(
        "mismatched snapshot verification: {:?}",
        result.as_ref().err()
    );
    db.close().await?;
    assert!(
        result.is_err(),
        "replay accepted a mismatched unmatched order"
    );
    Ok(())
}

#[tokio::test]
async fn worst_case_control_burst_can_be_verified_and_hydrated_with_one_work_budget() -> Outcome<()>
{
    control_burst(PATH, None).await?;
    control_burst("ms130-v1/test", Some(rock_sql::ApplicationQuery::Left)).await
}

async fn control_burst(path: &str, query: Option<rock_sql::ApplicationQuery>) -> Outcome<()> {
    let store = Arc::new(InMemory::new());
    let db = Db::builder(path, store.clone())
        .with_settings(crate::native::db::writer_settings(true, path))
        .build()
        .await?;
    let (plan, schemas) = crate::w1g_profile()?;
    let make = || Engine {
        sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Default::default(),
    };
    let mut engine = make();
    let mut state = State::new_overlap(SOURCE.into(), 5);
    if let Some(q) = query {
        state.init_application(q);
    } else {
        state.init_lifecycle();
    }
    let mut changes = Vec::new();
    for id in 0..16 {
        let region = format!(
            "{}{}",
            "\u{1}".repeat(31),
            char::from(b'A' + u8::try_from(id)?)
        );
        for row in [Row::C(id, region), Row::O(id, id, 1)] {
            changes.push(Change {
                old: None,
                new: Some(row),
                note: None,
            });
        }
    }
    let seed = Tx {
        xid: 0,
        lsn: SourceEnd(1),
        bytes: 0,
        changes: changes[..8].to_vec(),
    };
    let mut batch = state.apply(&mut engine, &seed)?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(path, 1, recovery_tail::Continuation::Normal, 1080),
    );
    append(&db, batch).await?;
    for (index, chunk) in changes[8..].chunks(8).enumerate() {
        let sequence = u32::try_from(index)? + 2;
        let tx = Tx {
            xid: sequence,
            lsn: SourceEnd(u64::from(sequence)),
            bytes: 0,
            changes: chunk.to_vec(),
        };
        append(&db, state.apply_bound(&mut engine, &tx, SOURCE, 1)?).await?;
    }
    state.select(Control::Build(1, 0, SourceEnd(4)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    assert!(state.run_step(1, true)?);
    state.select(Control::Activate(1, SourceEnd(4)), 1)?;
    append(&db, state.control_batch()?.0).await?;
    for id in 2..=20 {
        tokio::time::timeout(std::time::Duration::from_secs(12), checkpoint(&db)).await??;
        state.select(Control::Build(id, 1, SourceEnd(4)), 1)?;
        append(&db, state.control_batch()?.0).await?;
        state.select(Control::Cancel(id), 1)?;
        append(&db, state.control_batch()?.0).await?;
    }
    let mut recovered_engine = make();
    let init_work = recovered_engine.init_work()?;
    recovered_engine.counters.begin_work();
    recovered_engine
        .counters
        .charge_work(crate::native::state::lifecycle::activation_work(false)?)?;
    recovered_engine.counters.charge_read_work(init_work)?;
    let verification = recovery_tail::verify_with_work(
        store.clone(),
        path,
        &db.manifest(),
        &mut recovered_engine.counters,
    )
    .await;
    eprintln!(
        "burst WAL verification: {:?}, work={}",
        verification.as_ref().err(),
        recovered_engine.counters.work_spent()
    );
    if let Ok(verified) = &verification {
        verified.check_definition(query)?;
        assert!(
            verified
                .check_definition(Some(rock_sql::ApplicationQuery::Anti))
                .is_err()
        );
    }
    let hydration = if verification.is_ok() {
        Some(State::restore_mode(&db, &mut recovered_engine, Some(5)).await)
    } else {
        None
    };
    eprintln!(
        "burst hydration: {:?}, work={}",
        hydration.as_ref().and_then(|r| r.as_ref().err()),
        recovered_engine.counters.work_spent()
    );
    db.close().await?;
    assert!(
        verification.is_ok(),
        "admitted control burst must fit replay budget"
    );
    assert!(
        hydration.is_some_and(|result| result.is_ok()),
        "admitted control burst must hydrate"
    );
    Ok(())
}

mod application;
mod delivery;
mod ms146;
mod ms147;
mod ms147_probe;
mod ms148;
mod sales128;
