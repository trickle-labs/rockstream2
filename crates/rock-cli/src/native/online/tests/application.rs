use super::*;
use rock_sql::ApplicationQuery;
use serde_json::{Value, json};
use std::collections::BTreeMap;

const APPLICATION_PATH: &str = "ms130-v1/test";
type Images = BTreeMap<[u8; 9], Row>;

async fn open(store: Arc<InMemory>) -> Outcome<Db> {
    Ok(Db::builder(APPLICATION_PATH, store)
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?)
}

async fn activate(db: &Db, engine: &mut Engine<'_>) -> Outcome<State> {
    let mut state = State::restore_mode(db, engine, Some(5)).await?;
    let mut owner = WriteBatch::new();
    owner.put(
        b"owner",
        recovery_tail::owner_value(
            APPLICATION_PATH,
            db.manifest().writer_epoch(),
            recovery_tail::Continuation::Normal,
            1080,
        ),
    );
    append(db, owner).await?;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    state.set_owner_sequence(db.snapshot()?.seq());
    Ok(state)
}

fn apply_raw(images: &mut Images, tx: &Tx) {
    let mut next = images.clone();
    for change in &tx.changes {
        if let Some(old) = &change.old {
            assert_eq!(next.remove(&old.key()).as_ref(), Some(old));
        }
        if let Some(new) = &change.new {
            assert!(next.insert(new.key(), new.clone()).is_none());
        }
    }
    *images = next;
}

fn assert_application(state: &State, query: ApplicationQuery, images: &Images) -> Outcome<()> {
    let view = state.read("view");
    assert_eq!(view["query"], json!(query.id()));
    assert_eq!(view["types"], json!(query.output_types()));
    assert_eq!(view["scale"], json!(2));
    let actual = serde_json::from_value::<Vec<(Vec<Value>, i64)>>(view["rows"].clone())?;
    assert_eq!(
        crate::native::view::histories::observed(actual),
        crate::native::view::histories::raw_bag(query, images),
        "query {}",
        query.id()
    );
    Ok(())
}

fn tx(xid: u32, changes: Vec<Change>) -> Tx {
    Tx {
        xid,
        lsn: SourceEnd(u64::from(xid)),
        bytes: 0,
        changes,
    }
}

fn insert(row: Row) -> Change {
    Change {
        old: None,
        new: Some(row),
        note: None,
    }
}

fn delete(row: Row) -> Change {
    Change {
        old: Some(row),
        new: None,
        note: None,
    }
}

fn update(old: Row, new: Row) -> Change {
    Change {
        old: Some(old),
        new: Some(new),
        note: None,
    }
}

async fn commit_tx(
    db: &Db,
    state: &mut State,
    engine: &mut Engine<'_>,
    images: &mut Images,
    tx: &Tx,
) -> Outcome<()> {
    append(db, state.apply_bound(engine, tx, SOURCE, 1)?).await?;
    apply_raw(images, tx);
    Ok(())
}

#[tokio::test]
async fn all_application_definitions_survive_online_replacement_and_cold_recovery() -> Outcome<()> {
    use ApplicationQuery::*;

    for query in [Left, NullableLeft, Distinct, Semi, Anti, Grouped, Scalar] {
        let store = Arc::new(InMemory::new());
        let db = open(store.clone()).await?;
        let (plan, schemas) = crate::w1g_profile()?;
        let make_engine = || Engine {
            sales: JoinCountEngine::new(&plan, MS110_LIMITS).unwrap(),
            filtered: Some(JoinCountEngine::new(&plan, MS110_LIMITS).unwrap()),
            schemas: schemas.clone(),
            counters: Default::default(),
        };
        let mut engine = make_engine();
        let initial = vec![
            Row::C(1, "N".into()),
            Row::C(2, "N".into()),
            Row::C(3, "S".into()),
            Row::C(0, "Z".into()),
            Row::O(1, 1, 100),
            Row::O(2, 2, 200),
            Row::O(3, 2, 300),
            Row::O(4, 0, 0),
            Row::O(5, 99, 0),
        ];
        let mut images: Images = initial
            .iter()
            .cloned()
            .map(|row| (row.key(), row))
            .collect();
        let seed = Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: initial.into_iter().map(insert).collect(),
        };
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(query);
        let mut batch = state.apply(&mut engine, &seed)?;
        batch.put(
            b"owner",
            recovery_tail::owner_value(
                APPLICATION_PATH,
                1,
                recovery_tail::Continuation::Normal,
                1080,
            ),
        );
        append(&db, batch).await?;

        state.select(
            Control::Build(1, 0, SourceEnd(1)),
            db.manifest().writer_epoch(),
        )?;
        append(&db, state.control_batch()?.0).await?;
        assert!(state.run_step(db.manifest().writer_epoch(), false)?);
        let catchup = tx(
            2,
            vec![
                update(Row::C(1, "N".into()), Row::C(1, "W".into())),
                update(Row::O(1, 1, 100), Row::O(1, 1, 300)),
            ],
        );
        commit_tx(&db, &mut state, &mut engine, &mut images, &catchup).await?;
        recovery_tail::verify(store.clone(), APPLICATION_PATH, &db.manifest()).await?;
        db.close().await?;

        let db = open(store.clone()).await?;
        let mut engine = make_engine();
        let mut state = activate(&db, &mut engine).await?;
        assert!(state.pending());
        assert_eq!(state.application_query(), Some(query));
        assert!(state.run_step(db.manifest().writer_epoch(), true)?);
        state.select(
            Control::Activate(1, SourceEnd(2)),
            db.manifest().writer_epoch(),
        )?;
        append(&db, state.control_batch()?.0).await?;
        assert_application(&state, query, &images)?;

        // A plausible result at the right cut still has to match the durable images.
        let sizes = [images.len(), 2, 5];
        state.validate_recovered_head(sizes)?;
        let mut wrong = serde_json::to_value(&state)?;
        wrong["lifecycle"]["app"]["rows"][0][1] = json!(31);
        let forged: State = serde_json::from_value(wrong.clone())?;
        assert!(forged.validate_recovered_head(sizes).is_err());
        wrong["lifecycle"]["app"]["query"] = json!(8);
        assert!(serde_json::from_value::<State>(wrong).is_err());

        let before_replace = crate::native::view::histories::raw_bag(query, &images);
        state.select(
            Control::Build(2, 1, SourceEnd(2)),
            db.manifest().writer_epoch(),
        )?;
        append(&db, state.control_batch()?.0).await?;
        assert!(state.run_step(db.manifest().writer_epoch(), false)?);
        let mut lost = serde_json::to_value(&state)?;
        let pending = &mut lost["lifecycle"]["last"]["phase"]["pending"]["snapshot"];
        let row = pending
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|r| **r == json!({"O":[5,99,0]}))
            .unwrap();
        *row = json!({"O":[7,99,0]});
        let forged: State = serde_json::from_value(lost)?;
        assert_eq!(forged.read("view"), state.read("view"));
        assert!(forged.validate_recovered_head(sizes).is_err());
        let replacement = tx(
            3,
            vec![delete(Row::O(3, 2, 300)), insert(Row::O(6, 2, 300))],
        );
        commit_tx(&db, &mut state, &mut engine, &mut images, &replacement).await?;
        assert_eq!(
            before_replace,
            crate::native::view::histories::raw_bag(query, &images)
        );
        recovery_tail::verify(store.clone(), APPLICATION_PATH, &db.manifest()).await?;
        db.close().await?;

        let db = open(store.clone()).await?;
        let mut engine = make_engine();
        let mut state = activate(&db, &mut engine).await?;
        assert!(state.pending());
        assert!(state.run_step(db.manifest().writer_epoch(), true)?);
        state.select(
            Control::Activate(2, SourceEnd(3)),
            db.manifest().writer_epoch(),
        )?;
        append(&db, state.control_batch()?.0).await?;
        assert_application(&state, query, &images)?;
        assert_eq!(state.read("view")["plan"], json!("indexed"));

        // Reopen the selected generation with no surviving State or engine.
        recovery_tail::verify(store.clone(), APPLICATION_PATH, &db.manifest()).await?;
        db.close().await?;
        let db = open(store.clone()).await?;
        let mut engine = make_engine();
        let mut state = activate(&db, &mut engine).await?;
        assert!(!state.pending());
        assert_application(&state, query, &images)?;

        let before_retry = serde_json::to_value(&state)?;
        assert!(state.apply_bound(&mut engine, &catchup, SOURCE, 1).is_err());
        assert_eq!(serde_json::to_value(&state)?, before_retry);
        let duplicate = state.apply_bound(&mut engine, &replacement, SOURCE, 1)?;
        assert_eq!(serde_json::to_value(&state)?, before_retry);
        assert!(duplicate.is_empty());
        recovery_tail::verify(store.clone(), APPLICATION_PATH, &db.manifest()).await?;

        let mut pin = Pin::None;
        assert_eq!(pin.read(&state, "begin"), json!({"ok": true}));
        let pinned_view = pin.read(&state, "view");
        let remove_replaced = tx(4, vec![delete(Row::O(6, 2, 300))]);
        commit_tx(&db, &mut state, &mut engine, &mut images, &remove_replaced).await?;
        assert_application(&state, query, &images)?;
        assert_eq!(pin.read(&state, "view"), pinned_view);
        assert_eq!(pin.read(&state, "end"), json!({"ok": true}));

        for (xid, row) in [(5, Row::O(1, 1, 300)), (6, Row::O(2, 2, 200))] {
            let change = tx(xid, vec![delete(row)]);
            commit_tx(&db, &mut state, &mut engine, &mut images, &change).await?;
            assert_application(&state, query, &images)?;
        }

        state.select(
            Control::Build(3, 2, SourceEnd(6)),
            db.manifest().writer_epoch(),
        )?;
        append(&db, state.control_batch()?.0).await?;
        state.select(Control::Cancel(3), db.manifest().writer_epoch())?;
        append(&db, state.control_batch()?.0).await?;
        assert_application(&state, query, &images)?;
        recovery_tail::verify(store.clone(), APPLICATION_PATH, &db.manifest()).await?;

        let mut protected = Pin::None;
        assert_eq!(protected.read(&state, "begin"), json!({"ok": true}));
        let protected_view = protected.read(&state, "view");
        state.select(
            Control::Drop(4, 2, SourceEnd(6)),
            db.manifest().writer_epoch(),
        )?;
        append(&db, state.control_batch()?.0).await?;
        assert_eq!(state.read("view")["error"], json!("absent"));
        assert_eq!(protected.read(&state, "view"), protected_view);
        assert_eq!(protected.read(&state, "end"), json!({"ok": true}));
        recovery_tail::verify(store.clone(), APPLICATION_PATH, &db.manifest()).await?;
        db.close().await?;
    }
    Ok(())
}
