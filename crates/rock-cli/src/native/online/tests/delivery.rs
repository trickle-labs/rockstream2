use super::*;
use crate::native::{
    DELIVERY_LIMITS, LIMITS, recovery_tail,
    state::lifecycle::{self, Control},
    subscription,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

const DELIVERY_PATH: &str = "ms140-v2/test";

fn update(old: Row, new: Row) -> Change {
    Change {
        old: Some(old),
        new: Some(new),
        note: None,
    }
}

fn escaped_region(prefix: u8, id: usize) -> String {
    let mut region = String::with_capacity(32);
    for _ in 0..31 {
        region.push(char::from(prefix));
    }
    region.push(char::from(b'A' + id as u8));
    region
}

fn seed() -> Tx {
    let mut changes = Vec::with_capacity(32);
    for id in 0..16 {
        changes.push(Change {
            old: None,
            new: Some(Row::C(id, escaped_region(1, id as usize))),
            note: None,
        });
        changes.push(Change {
            old: None,
            new: Some(Row::O(id, id, 100 + id)),
            note: None,
        });
    }
    Tx {
        xid: 0,
        lsn: SourceEnd(1),
        bytes: 0,
        changes,
    }
}

fn move_all(from: u8, to: u8, from_amount: i64, to_amount: i64) -> Vec<Change> {
    let mut changes = Vec::with_capacity(32);
    for id in 0..16 {
        changes.push(update(
            Row::C(id, escaped_region(from, id as usize)),
            Row::C(id, escaped_region(to, id as usize)),
        ));
        changes.push(update(
            Row::O(id, id, from_amount + id),
            Row::O(id, id, to_amount + id),
        ));
    }
    changes
}

fn tx(sequence: u64, changes: Vec<Change>) -> Tx {
    Tx {
        xid: u32::try_from(sequence).unwrap(),
        lsn: SourceEnd(sequence),
        bytes: 0,
        changes,
    }
}

fn row_delta(before: &Value, after: &Value) -> Outcome<BTreeMap<String, i64>> {
    let mut delta = BTreeMap::new();
    for row in before.as_array().ok_or("sales rows are not an array")? {
        *delta.entry(serde_json::to_string(row)?).or_default() -= 1;
    }
    for row in after.as_array().ok_or("sales rows are not an array")? {
        *delta.entry(serde_json::to_string(row)?).or_default() += 1;
    }
    delta.retain(|_, weight| *weight != 0);
    Ok(delta)
}

fn collect_sequences(value: &Value, sequences: &mut BTreeSet<u64>) {
    match value {
        Value::Object(object) => {
            if let Some(sequence) = object.get("delivery_sequence").and_then(Value::as_u64) {
                sequences.insert(sequence);
            }
            for value in object.values() {
                collect_sequences(value, sequences);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_sequences(value, sequences);
            }
        }
        _ => {}
    }
}

fn retained_delivery_sequences(state: &State) -> Outcome<BTreeSet<u64>> {
    let head = serde_json::to_value(state)?;
    let delivery = head.get("delivery").ok_or("missing delivery record")?;
    let mut sequences = BTreeSet::new();
    collect_sequences(delivery, &mut sequences);
    Ok(sequences)
}

async fn checkpoint(db: &Db) -> Outcome<()> {
    tokio::time::timeout(
        std::time::Duration::from_secs(12),
        super::super::checkpoint(db),
    )
    .await??;
    Ok(())
}

async fn flush_fixture(db: &Db) -> Outcome<()> {
    tokio::time::timeout(
        std::time::Duration::from_secs(12),
        db.flush_with_options(slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        }),
    )
    .await??;
    Ok(())
}

pub(super) async fn delivery_control(
    db: &Db,
    state: &mut State,
    cmd: &str,
) -> Outcome<(Value, bool)> {
    let result = state.delivery_request(cmd, subscription::now()?)?;
    if result.1 {
        state.begin_delivery()?;
        super::append(db, state.control_batch()?.0).await?;
        checkpoint(db).await?;
    }
    Ok(result)
}

async fn unflushed_delivery_control(db: &Db, state: &mut State, cmd: &str) -> Outcome<Value> {
    let (result, changed) = state.delivery_request(cmd, subscription::now()?)?;
    if changed {
        state.begin_delivery()?;
        super::append(db, state.control_batch()?.0).await?;
    }
    Ok(result)
}

async fn retained_wal_files(db: &Db, store: Arc<dyn object_store::ObjectStore>) -> Outcome<usize> {
    Ok(recovery_tail::verify(store, DELIVERY_PATH, &db.manifest())
        .await?
        .files)
}

pub(super) async fn lifecycle_control(db: &Db, state: &mut State, cmd: Control) -> Outcome<()> {
    if !state.pending() {
        checkpoint(db).await?;
    }
    state.select(cmd, 1)?;
    super::append(db, state.control_batch()?.0).await
}

#[test]
fn simultaneous_delivery_reservations_fit_the_existing_caps() {
    const MIB: usize = 1 << 20;
    let work = 2 * DELIVERY_LIMITS.work + 8_000_000 + 7_929_856 + subscription::TURN_WORK;
    let bytes = 2 * DELIVERY_LIMITS.bytes + (12 << 20) + (4 << 20);
    let state_rows = 2 * DELIVERY_LIMITS.state_rows + 1024 + 512;
    let output_rows = 2 * DELIVERY_LIMITS.output_rows + 512 + 384;

    assert_eq!(work, 98_929_856);
    assert!(work <= LIMITS.work);
    assert_eq!(bytes, 32 * MIB);
    assert_eq!(bytes, LIMITS.bytes);
    assert_eq!(state_rows, LIMITS.state_rows);
    assert_eq!(output_rows, LIMITS.output_rows);
}

pub(super) fn pull_end(state: &mut State, slot: usize, token: &str) -> Outcome<String> {
    let mut token = token.to_owned();
    for _ in 0..8 {
        let (frame, changed) = state.delivery_request(
            &format!("sub {slot} 1 0 pull {token}"),
            subscription::now()?,
        )?;
        assert!(!changed);
        if frame["kind"] == "end" {
            return Ok(frame["token"]
                .as_str()
                .ok_or("missing end token")?
                .to_owned());
        }
        token = frame["token"]
            .as_str()
            .ok_or("missing delivery frame token")?
            .to_owned();
    }
    Err("delivery frame limit".into())
}

#[tokio::test]
async fn snapshot_ack_grants_input_grace_and_exact_retry_does_not_extend_it() -> Outcome<()> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let db = Db::builder(DELIVERY_PATH, store)
        .with_settings(crate::native::db::writer_settings(true, DELIVERY_PATH))
        .build()
        .await?;
    let (plan, schemas) = crate::w1g_profile()?;
    let mut engine = Engine {
        sales: JoinCountEngine::new(&plan, DELIVERY_LIMITS).map_err(|_| "sales engine")?,
        filtered: Some(
            JoinCountEngine::new(&plan, DELIVERY_LIMITS).map_err(|_| "filtered engine")?,
        ),
        schemas,
        counters: Default::default(),
    };
    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(rock_sql::ApplicationQuery::Left);
    state.init_delivery("test")?;
    let mut initial = state.apply(
        &mut engine,
        &Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: vec![
                Change {
                    old: None,
                    new: Some(Row::C(1, "North".into())),
                    note: None,
                },
                Change {
                    old: None,
                    new: Some(Row::O(1, 1, 42)),
                    note: None,
                },
            ],
        },
    )?;
    initial.put(
        b"owner",
        recovery_tail::owner_value(DELIVERY_PATH, 1, recovery_tail::Continuation::Normal, 1080),
    );
    super::append(&db, initial).await?;

    for slot in 0..=1 {
        assert!(
            delivery_control(&db, &mut state, &format!("grant {slot} 1 1"))
                .await?
                .1
        );
    }
    let (registered, changed) = delivery_control(&db, &mut state, "sub 0 0 1 register").await?;
    assert!(changed);
    let snapshot_end = pull_end(
        &mut state,
        0,
        registered["token"]
            .as_str()
            .ok_or("missing snapshot token")?,
    )?;
    assert!(
        delivery_control(&db, &mut state, "sub 1 0 1 register")
            .await?
            .1
    );

    let a = vec![
        update(Row::C(1, "North".into()), Row::C(1, "West".into())),
        update(Row::O(1, 1, 42), Row::O(1, 1, 100)),
    ];
    let b = vec![
        update(Row::C(1, "West".into()), Row::C(1, "North".into())),
        update(Row::O(1, 1, 100), Row::O(1, 1, 42)),
    ];
    let c = a.clone();
    for (sequence, changes) in [(2, a), (3, b), (4, c)] {
        let batch = state.apply_bound(&mut engine, &tx(sequence, changes), SOURCE, 1)?;
        super::append(&db, batch).await?;
    }
    assert!(state.lag_three(0, subscription::now()?)?);
    assert!(state.lag_three(1, subscription::now()?)?);

    let ack = format!("sub 0 1 2 ack {snapshot_end}");
    let (result, changed) = delivery_control(&db, &mut state, &ack).await?;
    assert_eq!(result["status"], "acked");
    assert!(changed);
    assert!(state.lag_three(0, subscription::now()?)?);
    // The acknowledgement is durable above. Reset the owner-local Turns hint,
    // as after a crash that lost the in-memory pending acknowledgement.
    let mut turns = subscription::Turns::default();
    let first = Instant::now();
    let retry_ack = ack.replacen("sub 0 1 2", "sub 00 01 02", 1);
    let (retry, retry_changed) = delivery_control(&db, &mut state, &retry_ack).await?;
    assert_eq!(retry["status"], "acked");
    assert!(!retry_changed);
    turns.acknowledged(&state, 0, 2, first, subscription::now()?)?;
    assert!(
        !turns.input_allowed(&state, first + Duration::from_secs(1), subscription::now()?)?,
        "a queued D must wait while the responsive reader can pull A"
    );

    let (retry, changed) = delivery_control(&db, &mut state, &ack).await?;
    assert_eq!(retry["status"], "acked");
    assert!(!changed);
    let retry_at = first + Duration::from_millis(1900);
    turns.acknowledged(&state, 0, 2, retry_at, subscription::now()?)?;
    assert!(turns.responding(retry_at));
    assert!(
        !turns.responding(first + Duration::from_secs(2)),
        "an exact retry must not renew the two-second grace"
    );
    let after_grace = first + Duration::from_millis(2100);
    turns.acknowledged(&state, 0, 2, after_grace, subscription::now()?)?;
    assert!(!turns.responding(after_grace));

    let a_end = pull_end(&mut state, 0, &snapshot_end)?;
    let (result, changed) =
        delivery_control(&db, &mut state, &format!("sub 0 1 3 ack {a_end}")).await?;
    assert_eq!(result["status"], "acked");
    assert!(changed);
    turns.acknowledged(
        &state,
        0,
        3,
        first + Duration::from_millis(2150),
        subscription::now()?,
    )?;
    assert!(!state.lag_three(0, subscription::now()?)?);
    assert!(turns.input_allowed(
        &state,
        first + Duration::from_millis(2199),
        subscription::now()?,
    )?);

    let batch = state.apply_bound(
        &mut engine,
        &tx(
            5,
            vec![
                update(Row::C(1, "West".into()), Row::C(1, "North".into())),
                update(Row::O(1, 1, 100), Row::O(1, 1, 42)),
            ],
        ),
        SOURCE,
        1,
    )?;
    super::append(&db, batch).await?;
    assert_eq!(
        state
            .delivery_request("sub 0 1 0 status", subscription::now()?)?
            .0["status"],
        "Tail",
        "the responsive slot keeps advancing"
    );
    assert_eq!(
        state
            .delivery_request("sub 1 1 0 status", subscription::now()?)?
            .0["error"],
        "RS_CURSOR_EXPIRED",
        "the disconnected slot alone expires at the fourth successor"
    );
    Ok(())
}

#[tokio::test]
async fn delivery_bounds_survive_controls_versions_expiry_and_cold_hydration() -> Outcome<()> {
    subscription::test_key();
    let store = Arc::new(InMemory::new());
    let db = Db::builder(DELIVERY_PATH, store.clone())
        .with_settings(crate::native::db::writer_settings(true, DELIVERY_PATH))
        .build()
        .await?;
    let (plan, schemas) = crate::w1g_profile()?;
    let make_engine = || Engine {
        sales: JoinCountEngine::new(&plan, DELIVERY_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, DELIVERY_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: Default::default(),
    };
    let mut engine = make_engine();
    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(rock_sql::ApplicationQuery::Left);
    state.init_delivery("test")?;

    let initial = seed();
    assert_eq!(initial.changes.len(), 32);
    // The two-sided 32-change seed exceeds the per-kernel work limit.
    // Start over with independent complete source commits.
    assert_eq!(
        state
            .apply(&mut engine, &initial)
            .err()
            .unwrap()
            .to_string(),
        "W1-G admission: WorkLimit"
    );
    let mut state = State::new_overlap(SOURCE.into(), 5);
    state.init_application(rock_sql::ApplicationQuery::Left);
    state.init_delivery("test")?;
    let mut engine = make_engine();
    let mut batch = state.apply(
        &mut engine,
        &Tx {
            changes: initial.changes[..8].to_vec(),
            ..initial.clone()
        },
    )?;
    batch.put(
        b"owner",
        recovery_tail::owner_value(DELIVERY_PATH, 1, recovery_tail::Continuation::Normal, 1080),
    );
    super::append(&db, batch).await?;

    for (i, chunk) in initial.changes[8..].chunks(8).enumerate() {
        super::append(
            &db,
            state.apply_bound(
                &mut engine,
                &tx(2 + u64::try_from(i)?, chunk.to_vec()),
                SOURCE,
                1,
            )?,
        )
        .await?;
    }
    checkpoint(&db).await?;
    let baseline = state.read("sales")["rows"].clone();
    assert_eq!(baseline.as_array().map(Vec::len), Some(16));
    assert!(
        baseline
            .as_array()
            .unwrap()
            .iter()
            .all(|row| { row[0].as_str().is_some_and(|region| region.len() == 32) })
    );
    let escaped = serde_json::to_string(&baseline)?;
    assert!(escaped.contains("\\u0001"));
    assert!(serde_json::to_vec(&baseline)?.len() <= 8 << 10);

    // A 33rd live image is rejected before its batch can become durable.
    let rejected = state.apply_bound(
        &mut engine,
        &tx(
            5,
            vec![Change {
                old: None,
                new: Some(Row::C(99, escaped_region(1, 0))),
                note: None,
            }],
        ),
        SOURCE,
        1,
    );
    assert!(rejected.is_err(), "the 33rd current image must be refused");
    let mut engine = make_engine();
    state = State::restore_mode(&db, &mut engine, Some(5)).await?;
    assert_eq!(state.sequence.0, 4);
    assert_eq!(state.read("sales")["rows"], baseline);

    for i in 0..3 {
        assert!(
            delivery_control(&db, &mut state, &format!("grant {i} 1 1"))
                .await?
                .1
        );
    }
    // Pending lifecycle work rejects subscription controls without consuming
    // the request number. The same request succeeds once the build is done.
    lifecycle_control(&db, &mut state, Control::Build(1, 0, SourceEnd(4))).await?;
    assert!(state.pending());
    let pending_head = serde_json::to_value(&state)?;
    let blocked = state.delivery_request("sub 0 0 1 register", subscription::now()?);
    assert!(match blocked {
        Err(error) => error.to_string().contains("pending"),
        Ok((value, changed)) => {
            !changed
                && value
                    .get("error")
                    .or_else(|| value.get("status"))
                    .and_then(Value::as_str)
                    .is_some_and(|status| status.contains("pending"))
        }
    });
    assert_eq!(serde_json::to_value(&state)?, pending_head);
    lifecycle_control(&db, &mut state, Control::Cancel(1)).await?;

    lifecycle_control(&db, &mut state, Control::Build(2, 0, SourceEnd(4))).await?;
    assert!(state.run_step(1, true)?);
    lifecycle_control(&db, &mut state, Control::Activate(2, SourceEnd(4))).await?;

    for slot in 0..=2 {
        let (registered, changed) =
            delivery_control(&db, &mut state, &format!("sub {slot} 0 1 register")).await?;
        assert!(changed);
        assert_eq!(registered["generation"], 1);
    }
    recovery_tail::verify(store.clone(), DELIVERY_PATH, &db.manifest()).await?;
    let before_active_build = serde_json::to_value(&state)?;
    assert!(state.select(Control::Build(3, 1, SourceEnd(4)), 1).is_err());
    assert_eq!(serde_json::to_value(&state)?, before_active_build);

    // Four complete positions S/A/B/C stay distinct even though A and C carry
    // the same signed row changes; A and B update both sides simultaneously.
    let excess = tx(5, move_all(1, 2, 100, 200));
    assert_eq!(
        state
            .apply_bound(&mut engine, &excess, SOURCE, 1)
            .err()
            .unwrap()
            .to_string(),
        "W1-G admission: WorkLimit"
    );
    let mut engine = make_engine();
    state = State::restore_mode(&db, &mut engine, Some(5)).await?;
    assert_eq!(state.sequence.0, 4);
    // A valid build overlaps all slots and a protected copy. Three admitted
    // control batches remain unflushed before build admission.
    let (pin, changed) = delivery_control(&db, &mut state, "protect 1").await?;
    assert!(changed);
    assert_eq!(pin["rows"], baseline);
    flush_fixture(&db).await?;
    assert_eq!(retained_wal_files(&db, store.clone()).await?, 0);
    for slot in 0..=2 {
        let renewed =
            unflushed_delivery_control(&db, &mut state, &format!("sub {slot} 1 2 renew")).await?;
        assert_eq!(renewed["status"], "renewed");
    }
    assert_eq!(retained_wal_files(&db, store.clone()).await?, 3);
    let a = tx(5, excess.changes[..2].to_vec());
    lifecycle_control(&db, &mut state, Control::Build(3, 2, SourceEnd(4))).await?;
    assert_eq!(retained_wal_files(&db, store.clone()).await?, 4);
    let b = tx(6, move_all(2, 1, 200, 100)[..2].to_vec());
    let c = tx(7, a.changes.clone());
    let d = tx(8, move_all(2, 1, 200, 100)[..2].to_vec());
    let mut positions = vec![baseline.clone()];
    for (index, transaction) in [&a, &b, &c].into_iter().enumerate() {
        super::append(
            &db,
            state
                .apply_bound(&mut engine, transaction, SOURCE, 1)
                .map_err(|e| format!("advance: {e}"))?,
        )
        .await?;
        assert!(state.pending());
        assert_eq!(retained_wal_files(&db, store.clone()).await?, 5 + index);
        positions.push(state.read("sales")["rows"].clone());
    }
    let a_from_s = row_delta(&positions[0], &positions[1])?;
    let a_from_b = row_delta(&positions[2], &positions[3])?;
    assert_eq!(a_from_s.len(), 2);
    assert_eq!(a_from_b, a_from_s);
    let b_from_a = row_delta(&positions[1], &positions[2])?;
    assert_eq!(b_from_a.len(), 2);
    assert!(
        a_from_s
            .iter()
            .all(|(row, weight)| { b_from_a.get(row) == Some(&-*weight) })
    );
    assert_eq!(positions[1], positions[3]);
    assert_eq!(
        retained_delivery_sequences(&state)?,
        BTreeSet::from([4, 5, 6, 7]),
        "the retained history must keep all four complete positions"
    );

    // The fourth successor expires all three lagging slots. Settlement and a
    // single selected-table/WAL/hydration ledger still leave a buildable state.
    super::append(&db, state.apply_bound(&mut engine, &d, SOURCE, 1)?).await?;
    assert_eq!(retained_wal_files(&db, store.clone()).await?, 8);
    assert_eq!(state.read("sales")["rows"], baseline);
    assert!(state.run_step(1, true)?);
    lifecycle_control(&db, &mut state, Control::Activate(3, SourceEnd(8))).await?;
    assert_eq!(retained_wal_files(&db, store.clone()).await?, 9);
    // Recover at the ninth unflushed batch, before the next ordinary checkpoint.
    let mut hydrated_engine = make_engine();
    hydrated_engine.counters.begin_work();
    let init_work = hydrated_engine.init_work()?;
    let activation = lifecycle::activation_work(false)?;
    hydrated_engine
        .counters
        .charge_work(subscription::TURN_WORK)?;
    hydrated_engine.counters.charge_work(activation)?;
    hydrated_engine.counters.charge_read_work(init_work)?;
    let verified = recovery_tail::verify_with_work(
        store.clone(),
        DELIVERY_PATH,
        &db.manifest(),
        &mut hydrated_engine.counters,
    )
    .await?;
    verified.check_definition(Some(rock_sql::ApplicationQuery::Left))?;
    assert_eq!(
        verified.files, 9,
        "the crash must retain the exact nine-batch suffix"
    );
    let spent = hydrated_engine.counters.work_spent();
    let restored = State::restore_mode(&db, &mut hydrated_engine, Some(5)).await?;
    assert_eq!(restored.read("sales")["rows"], baseline);
    assert_eq!(restored.sequence.0, 8);
    assert!(hydrated_engine.counters.work_spent() > spent);
    let remaining = LIMITS
        .work
        .checked_sub(hydrated_engine.counters.work_spent())
        .ok_or("delivery hydration exceeded the shared work ledger")?;
    assert!(hydrated_engine.counters.charge_work(remaining + 1).is_err());

    state = restored;
    assert_eq!(
        state.delivery_request("protected 1", subscription::now()?)?,
        (pin, false)
    );
    lifecycle_control(&db, &mut state, Control::Build(4, 3, SourceEnd(8))).await?;
    assert!(state.run_step(1, true)?);
    lifecycle_control(&db, &mut state, Control::Activate(4, SourceEnd(8))).await?;
    assert_eq!(state.read("sales")["rows"], baseline);
    db.close().await?;
    Ok(())
}

mod drain;
