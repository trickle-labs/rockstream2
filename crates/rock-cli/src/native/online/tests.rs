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
        append(&db, s.control_batch()?).await?;
        assert!(s.run_step(1, true)?);
        s.select(Control::Activate(1, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?).await?;
        assert_eq!(reader.read(&s, "view"), json!({"error":"absent"}));
        assert_eq!(reader.read(&s, "end"), json!({"ok":true}));
        assert_eq!(reader.read(&s, "view")["rows"], json!({"N":1}));
        s.select(Control::Build(2, 1, SourceEnd(1)), 1)?;
        append(&db, s.control_batch()?).await?;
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
        let v = recovery_tail::verify_with_work(store.clone(), PATH, &db.manifest(), &mut counters)
            .await?;
        assert_eq!(v.files, 6);
        let mut next = make();
        let mut resumed = State::restore_mode(&db, &mut next, mode).await?;
        assert!(resumed.pending());
        assert!(resumed.run_step(1, true)?);
        resumed.select(Control::Activate(2, SourceEnd(42)), 1)?;
        append(&db, resumed.control_batch()?).await?;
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
        let drop_batch = live.control_batch()?;
        append(&db, drop_batch.clone()).await?;
        recovery_tail::verify(store.clone(), PATH, &db.manifest()).await?;
        // A retry must return the outcome without appending a second drop.
        append(&db, drop_batch).await?;
        assert!(
            recovery_tail::verify(store, PATH, &db.manifest())
                .await
                .is_err()
        );
        db.close().await?;
    }
    Ok(())
}
