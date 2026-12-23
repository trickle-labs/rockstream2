use super::*;
use crate::w1g_profile;
use serde_json::json;
use slatedb::{Db, object_store::memory::InMemory};
use std::sync::Arc;

#[test]
fn snapshot_capacity_rejects_oversize() {
    assert!(snapshot_fits(&[json!({"rows":[["North", 1]]})]));
    assert!(!snapshot_fits(&[
        json!({"rows":[["x".repeat(MAX_PIN_BYTES)] ]})
    ]));
}

fn transaction(lsn: u64, changes: Vec<Change>) -> Tx {
    Tx {
        xid: (lsn - 1) as u32,
        lsn: SourceEnd(lsn),
        bytes: 0,
        changes,
    }
}

fn insert(row: Row) -> Change {
    Change {
        note: None,
        old: None,
        new: Some(row),
    }
}

fn update(old: Row, new: Row) -> Change {
    Change {
        note: None,
        old: Some(old),
        new: Some(new),
    }
}

fn engine<'a>(plan: &'a rock_algebra::Plan, schemas: [rock_meta::RelationSchema; 2]) -> Engine<'a> {
    Engine {
        sales: JoinCountEngine::new(plan, LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(plan, LIMITS).unwrap()),
        schemas,
        counters: counters::Counters::default(),
    }
}

#[tokio::test]
async fn negative_boundary_freezes_only_r3_across_restart() -> Outcome<()> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("negative-overlap", store.clone()).await?;
    let (plan, schemas) = w1g_profile()?;
    let mut e = engine(&plan, schemas.clone());
    let mut state = State::new_overlap("a:1".into(), 5);
    let seed = transaction(
        1,
        vec![
            insert(Row::C(1, "North".into())),
            insert(Row::O(1, 1, -5000)),
            insert(Row::O(2, 1, -4999)),
            insert(Row::O(3, 9, -1)),
        ],
    );
    db.write(state.apply(&mut e, &seed)?)
        .await?
        .await_durable()
        .await?;
    assert_eq!(state.read("r3")["rows"], json!([["North", "-9999"]]));
    assert_eq!(state.read("r4")["rows"], json!([]));
    let bad = transaction(2, vec![update(Row::O(2, 1, -4999), Row::O(2, 1, -5000))]);
    db.write(state.apply(&mut e, &bad)?)
        .await?
        .await_durable()
        .await?;
    assert_eq!(state.read("r3"), json!({"error": "quarantined"}));
    assert_eq!(state.read("r3 stale")["rows"], json!([["North", "-9999"]]));
    assert_eq!(state.read("sales")["rows"], json!([["North", 2, "-10000"]]));
    let reversal = transaction(
        3,
        vec![
            update(Row::O(2, 1, -5000), Row::O(2, 1, 1)),
            insert(Row::C(9, "West".into())),
        ],
    );
    db.write(state.apply(&mut e, &reversal)?)
        .await?
        .await_durable()
        .await?;
    db.close().await?;
    let db = Db::open("negative-overlap", store).await?;
    let mut wrong = engine(&plan, schemas.clone());
    assert!(State::restore(&db, &mut wrong).await.is_err());
    assert!(State::restore_overlap(&db, &mut wrong, 2).await.is_err());
    let mut cold = engine(&plan, schemas);
    let mut state = State::restore_overlap(&db, &mut cold, 5).await?;
    assert_eq!(state.read("r3 stale")["cut"], json!(1));
    assert_eq!(state.read("r3 stale")["rows"], json!([["North", "-9999"]]));
    assert_eq!(state.read("r4")["rows"], json!([["North", 1]]));
    let next = transaction(
        4,
        vec![
            update(Row::O(3, 9, -1), Row::O(3, 9, 1)),
            Change {
                note: None,
                old: Some(Row::O(1, 1, -5000)),
                new: None,
            },
        ],
    );
    db.write(state.apply(&mut cold, &next)?)
        .await?
        .await_durable()
        .await?;
    assert_eq!(state.read("r4")["rows"], json!([["North", 1], ["West", 1]]));
    assert_eq!(
        state.read("r5")["rows"],
        json!([["North", "1"], ["West", "1"]])
    );
    assert_eq!(state.read("r3 stale")["rows"], json!([["North", "-9999"]]));
    db.close().await?;
    Ok(())
}

#[test]
fn pin_expires_when_r3_newly_quarantines() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut e = engine(&plan, schemas);
    let mut state = State::new_overlap("a:1".into(), 5);
    let seed = transaction(
        1,
        vec![
            insert(Row::C(1, "N".into())),
            insert(Row::O(1, 1, 5000)),
            insert(Row::O(2, 1, 4999)),
        ],
    );
    state.apply(&mut e, &seed)?;
    let mut pin = Pin::None;
    assert_eq!(pin.read(&state, "begin"), json!({"ok": true}));
    let previously_failed = state.r3_failed();
    let overflow = transaction(2, vec![update(Row::O(2, 1, 4999), Row::O(2, 1, 5000))]);
    state.apply(&mut e, &overflow)?;
    pin.expire(!previously_failed && state.r3_failed());
    assert_eq!(pin.read(&state, "r3"), json!({"error": "expired"}));
    assert_eq!(pin.read(&state, "end"), json!({"error": "expired"}));
    assert_eq!(pin.read(&state, "r3"), json!({"error": "quarantined"}));
    assert_eq!(
        pin.read(&state, "sales")["rows"],
        json!([["N", 2, "10000"]])
    );
    Ok(())
}
