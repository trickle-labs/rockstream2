use super::*;
use crate::native::{Change, DELIVERY_LIMITS, Engine, Row, Tx, subscription};
use rock_engine::JoinCountEngine;

const SOURCE: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";

fn seed() -> Outcome<State> {
    Ok(start(&crate::w1g_profile()?.0)?.0)
}

fn start(plan: &crate::Plan) -> Outcome<(State, Engine<'_>)> {
    start_target(plan, Target::Sales)
}

fn start_target(plan: &crate::Plan, target: Target) -> Outcome<(State, Engine<'_>)> {
    start_target_profile(plan, target, false)
}

fn delivery_engine(plan: &crate::Plan) -> Outcome<Engine<'_>> {
    let (_, schemas) = crate::w1g_profile()?;
    Ok(Engine {
        sales: JoinCountEngine::new(plan, DELIVERY_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(plan, DELIVERY_LIMITS).unwrap()),
        schemas,
        counters: Default::default(),
    })
}

fn seed_batch(
    plan: &crate::Plan,
    target: Target,
    ms147: bool,
) -> Outcome<(State, Engine<'_>, slatedb::WriteBatch)> {
    subscription::test_key();
    let mut s = State::new_overlap(SOURCE.into(), 5);
    s.init_application(rock_sql::ApplicationQuery::Left);
    s.init_delivery("test")?;
    s.delivery.as_mut().unwrap().target = target;
    if ms147 {
        s.init_ms147()?;
    }
    let mut engine = delivery_engine(plan)?;
    let batch = s.apply(
        &mut engine,
        &Tx {
            xid: 0,
            lsn: SourceEnd(1),
            bytes: 0,
            changes: [Row::C(1, "North".into()), Row::O(1, 1, 42)]
                .into_iter()
                .map(|row| Change {
                    old: None,
                    new: Some(row),
                    note: None,
                })
                .collect(),
        },
    )?;
    Ok((s, engine, batch))
}

fn start_target_profile(
    plan: &crate::Plan,
    target: Target,
    ms147: bool,
) -> Outcome<(State, Engine<'_>)> {
    let (mut s, engine, _) = seed_batch(plan, target, ms147)?;
    if target != Target::Sales {
        return Ok((s, engine));
    }
    for slot in 0..3 {
        command(
            &mut s,
            &format!("grant {slot} 1 1"),
            subscription::now()?,
            true,
        )?;
    }
    Ok((s, engine))
}

fn command(s: &mut State, cmd: &str, ms: u64, write: bool) -> Outcome<Value> {
    let (v, changed) = s.delivery_request(cmd, ms)?;
    assert_eq!(changed, write, "{v}");
    if changed {
        s.begin_delivery()?;
        s.control_batch()?;
    }
    Ok(v)
}

fn recover(s: &State) -> Outcome<State> {
    let (mut cold, sizes): (State, [usize; 3]) = serde_json::from_slice(&s.encode_head()?)?;
    cold.verify_seal(sizes)?;
    cold.remember_sizes(sizes);
    cold.validate_delivery("test", s.delivery.as_ref().unwrap().target)?;
    cold.validate_lifecycle(sizes)?;
    Ok(cold)
}

#[test]
fn registration_before_first_build_survives_idle_control_gap_and_expiry() -> Outcome<()> {
    let mut s = seed()?;
    let now = subscription::now()?;
    let first = command(&mut s, "sub 0 0 1 register", now, true)?;
    let previous = recover(&s)?;
    assert_eq!(command(&mut s, "sub 0 0 1 register", now, false)?, first);
    for cmd in [
        "sub 1 0 1 register",
        "sub 2 0 1 register",
        "sub 1 1 2 renew",
        "sub 2 1 2 renew",
    ] {
        command(&mut s, cmd, now + 5000, true)?;
    }
    let child = recover(&s)?;
    child.check_selected_parent(&previous, "test", 1)?;
    assert!(child.validate_delivery("another", Target::Sales).is_err());
    for cmd in ["sub 0 1 2 renew", "sub 0 1 0 pull fake"] {
        assert_eq!(
            command(&mut s, cmd, now + 60_000, false)?["error"],
            "RS_CURSOR_EXPIRED"
        );
    }
    assert_eq!(
        command(&mut s, "sub 0 1 2 register", now + 60_000, true)?["generation"],
        2
    );
    let old = format!("sub 0 2 0 pull {}", first["token"].as_str().unwrap());
    assert!(
        command(&mut s, &old, now + 60_000, false)?
            .get("error")
            .is_some()
    );
    assert!(s.delivery_request(&old, now).is_err());
    command(&mut s, "sub 0 2 3 cancel", now + 60_000, true)?;
    command(&mut s, "sub 0 2 4 register", now + 64_999, false)?;
    command(&mut s, "sub 0 2 4 register", now + 65_000, true)?;
    recover(&s)?;
    Ok(())
}

#[test]
fn snapshot_ack_requires_end_and_resolves_lost_reply() -> Outcome<()> {
    let mut s = seed()?;
    let ms = subscription::now()?;
    let start = command(&mut s, "sub 0 0 1 register", ms, true)?;
    let mut token = start["token"].clone();
    for kind in ["begin", "rows", "end"] {
        let f = command(
            &mut s,
            &format!("sub 0 1 0 pull {}", token.as_str().unwrap()),
            ms,
            false,
        )?;
        assert_eq!(f["kind"], kind);
        token = f["token"].clone();
        if kind == "rows" {
            assert_eq!(f["rows"], json!([["North", 1, "42", 1]]));
            assert!(
                command(
                    &mut s,
                    &format!("sub 0 1 2 ack {}", token.as_str().unwrap()),
                    ms,
                    false
                )?
                .get("error")
                .is_some()
            );
        }
    }
    let ack = format!("sub 0 1 2 ack {}", token.as_str().unwrap());
    assert_eq!(command(&mut s, &ack, ms, true)?["status"], "acked");
    let mut cold = recover(&s)?;
    assert_eq!(command(&mut cold, &ack, ms, false)?["status"], "acked");
    assert!(
        command(&mut cold, "sub 0 1 2 ack fake", ms, false)?
            .get("error")
            .is_some()
    );
    let pull = format!("sub 0 1 0 pull {}", token.as_str().unwrap());
    assert_eq!(command(&mut cold, &pull, ms, false)?["status"], "current");
    assert!(!cold.check_release(&pull, ms + 60_000)?);
    Ok(())
}

#[test]
fn expired_status_resolves_lost_renewal_after_recovery() -> Outcome<()> {
    let mut s = seed()?;
    let ms = subscription::now()?;
    let mut frame = command(&mut s, "sub 0 0 1 register", ms, true)?;
    for kind in ["begin", "rows", "end"] {
        let pull = format!("sub 0 1 0 pull {}", frame["token"].as_str().unwrap());
        frame = command(&mut s, &pull, ms, false)?;
        assert_eq!(frame["kind"], kind);
    }
    let cursor = frame["token"].as_str().unwrap();
    command(&mut s, &format!("sub 0 1 2 ack {cursor}"), ms, true)?;
    command(&mut s, "sub 0 1 3 renew", ms + 55_000, true)?;
    let parent = recover(&s)?;
    let renew = "sub 0 1 4 renew";
    command(&mut s, renew, ms + 110_000, true)?;
    let child = recover(&s)?;
    child.check_selected_parent(&parent, "test", 1)?;

    // At hard expiry the last reply has been missing for just ten seconds.
    let at = ms + 120_000;
    let expired = json!({"error":"RS_CURSOR_EXPIRED","sqlstate":"55000","last":1,
                         "earliest":1,"resnapshot":true});
    let pull = format!("sub 0 1 0 pull {cursor}");
    let observe = |mut cold: State, register: &str| -> Outcome<Value> {
        cold.images = s.images.clone();
        cold.sales = s.sales.clone();
        cold.paired = s.paired.clone();
        let before = cold.encode_head()?;
        let status = command(&mut cold, "sub 0 1 0 status", at, false)?;
        assert_eq!(command(&mut cold, renew, at, false)?, expired);
        assert_eq!(command(&mut cold, &pull, at, false)?, expired);
        assert_eq!(cold.encode_head()?, before);
        assert_eq!(command(&mut cold, register, at, true)?["generation"], 2);
        for stale in [pull.as_str(), "sub 0 1 0 status"] {
            assert_eq!(
                command(&mut cold, stale, at, false)?,
                json!({"error":"invalid identity"})
            );
        }
        command(&mut cold, "grant 0 2 0", at, true)?;
        assert_eq!(
            command(&mut cold, "sub 0 2 0 status", at, false)?,
            json!({"error":"denied"})
        );
        Ok(status)
    };
    assert_eq!(
        [
            observe(parent, "sub 0 1 4 register")?,
            observe(child, "sub 0 1 5 register")?,
        ],
        [3, 4].map(|request| {
            let mut status = expired.clone();
            status["generation"] = json!(1);
            status["request"] = json!(request);
            status
        })
    );
    Ok(())
}

// Two histories with identical administrative summaries and different
// successors for slot 0. Request 4 committed on just one of the two slots.
#[tokio::test]
async fn regrant_after_lost_renewal_needs_a_confirmed_predecessor() -> Outcome<()> {
    use crate::native::recovery_tail::{Continuation, owner_value};
    use slatedb::{Db, object_store::memory::InMemory};
    use std::sync::Arc;

    async fn commit(db: &Db, s: &mut State, cmd: &str, ms: u64) -> Outcome<Value> {
        let (reply, changed) = s.delivery_request(cmd, ms)?;
        assert!(changed);
        s.begin_delivery()?;
        let (batch, _) = s.control_batch()?;
        db.write(batch).await?.await_durable().await?;
        Ok(reply)
    }

    let (plan, _) = crate::w1g_profile()?;
    let path = "ms140-v2/test";
    let mut observations = Vec::new();
    for (renewed_slot, expected_next, wrong) in [(0, 5, 4), (1, 4, 5)] {
        let store = Arc::new(InMemory::new());
        let ms = {
            let db = Db::open(path, store.clone()).await?;
            let (mut s, _, mut batch) = seed_batch(&plan, Target::Sales, false)?;
            batch.put(b"owner", owner_value(path, 1, Continuation::Normal, 0));
            db.write(batch).await?.await_durable().await?;
            let ms = subscription::now()?;
            for slot in 0..2 {
                commit(&db, &mut s, &format!("grant {slot} 1 1"), ms).await?;
                let reg = format!("sub {slot} 0 1 register");
                let mut frame = commit(&db, &mut s, &reg, ms).await?;
                for kind in ["begin", "rows", "end"] {
                    let token = frame["token"].as_str().unwrap();
                    let pull = format!("sub {slot} 1 0 pull {token}");
                    frame = command(&mut s, &pull, ms, false)?;
                    assert_eq!(frame["kind"], kind);
                }
                let ack = format!("sub {slot} 1 2 ack {}", frame["token"].as_str().unwrap());
                commit(&db, &mut s, &ack, ms).await?;
            }
            for slot in 0..2 {
                let renew = format!("sub {slot} 1 3 renew");
                commit(&db, &mut s, &renew, ms + 55_000).await?;
            }
            let lost = format!("sub {renewed_slot} 1 4 renew");
            commit(&db, &mut s, &lost, ms + 110_000).await?;
            commit(&db, &mut s, "protect 1", ms + 110_000).await?;
            let status = command(&mut s, "sub 0 1 0 status", ms + 110_000, false)?;
            assert_eq!(status["request"], expected_next - 1);
            for slot in 0..2 {
                let revoke = format!("grant {slot} 2 0");
                commit(&db, &mut s, &revoke, ms + 111_000).await?;
            }
            for cmd in ["sub 0 1 0 status", "sub 0 1 4 renew"] {
                let reply = command(&mut s, cmd, ms + 111_000, false)?;
                assert_eq!(reply, json!({"error":"denied"}));
            }
            for slot in 0..2 {
                let regrant = format!("grant {slot} 3 1");
                commit(&db, &mut s, &regrant, ms + 112_000).await?;
            }
            db.close().await?;
            ms
        };

        // Only the object store survives. Rebuild the engine and all maps.
        let db = Db::open(path, store).await?;
        let mut engine = delivery_engine(&plan)?;
        let mut cold = State::restore_overlap(&db, &mut engine, 5).await?;
        cold.validate_delivery("test", Target::Sales)?;
        let before = cold.encode_head()?;
        let mut reports = Vec::new();
        // At regrant both leases would still be valid by age. At hard
        // expiry neither caller may fall through to the expiry receipt.
        for at in [ms + 112_000, ms + 120_000] {
            let mut report = json!({});
            cold.delivery_stats(&mut report, at)?;
            cold.inspect_protection(&mut report, at)?;
            assert_eq!(report["delivery_live"], 0);
            assert_eq!(report["protection"]["pin_cut"], 1);
            let acks = &report["protection"]["acknowledged"];
            assert_eq!(acks, &json!([null, null, null]));
            reports.push(report);
            for cmd in ["sub 0 1 0 status", "sub 0 1 4 renew"] {
                let reply = command(&mut cold, cmd, at, false)?;
                assert_eq!(reply, json!({"error":"invalid identity"}));
            }
        }
        observations.push(reports);
        let at = ms + 120_000;
        let grant = command(&mut cold, "grant 0 3 1", at, false)?;
        assert_eq!(grant, json!({"status":"granted","revision":3}));

        // Negative control: the other history's successor must never write.
        let other = format!("sub 0 1 {wrong} register");
        let reply = command(&mut cold, &other, at, false)?;
        assert_eq!(reply, json!({"error":"invalid request sequence"}));
        assert_eq!(cold.encode_head()?, before);

        // Positive control only: use the independently known predecessor.
        // An ambiguous client has no such input and must stop before this step.
        let register = format!("sub 0 1 {expected_next} register");
        let result = commit(&db, &mut cold, &register, at).await?;
        assert_eq!(result["generation"], 2);
        assert_eq!(command(&mut cold, &register, at, false)?, result);
        let pull = format!("sub 0 2 0 pull {}", result["token"].as_str().unwrap());
        let begin = command(&mut cold, &pull, at, false)?;
        assert_eq!(begin["kind"], "begin");
        assert_eq!(begin["snapshot"], true);
        db.close().await?;
    }
    assert_eq!(observations[0], observations[1]);
    Ok(())
}

#[test]
fn capacity_cancel_then_ack_keeps_the_responsive_slot_at_lag_three() -> Outcome<()> {
    use crate::native::state::lifecycle::{Control, Reason};

    let (plan, _) = crate::w1g_profile()?;
    let (mut s, mut engine) = start(&plan)?;
    let registered = command(&mut s, "sub 0 0 1 register", subscription::now()?, true)?;
    let mut snapshot_end = registered["token"]
        .as_str()
        .ok_or("missing snapshot token")?
        .to_owned();
    for kind in ["begin", "rows", "end"] {
        let frame = command(
            &mut s,
            &format!("sub 0 1 0 pull {snapshot_end}"),
            subscription::now()?,
            false,
        )?;
        assert_eq!(frame["kind"], kind);
        snapshot_end = frame["token"]
            .as_str()
            .ok_or("missing snapshot frame token")?
            .to_owned();
    }
    command(
        &mut s,
        &format!("sub 0 1 2 ack {snapshot_end}"),
        subscription::now()?,
        true,
    )?;
    command(&mut s, "sub 1 0 1 register", subscription::now()?, true)?;

    s.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
    s.control_batch()?;
    let apply_order = |s: &mut State, engine: &mut Engine<'_>, sequence, old, new| {
        s.apply_bound(
            engine,
            &Tx {
                xid: u32::try_from(sequence - 1)?,
                lsn: SourceEnd(sequence),
                bytes: 0,
                changes: vec![Change {
                    old: Some(Row::O(1, 1, old)),
                    new: Some(Row::O(1, 1, new)),
                    note: None,
                }],
            },
            SOURCE,
            1,
        )
    };
    let mut ready_ack = String::new();
    for sequence in 2..=4 {
        apply_order(
            &mut s,
            &mut engine,
            sequence,
            40 + sequence as i64,
            41 + sequence as i64,
        )?;
        if sequence == 2 {
            let mut token = snapshot_end.clone();
            for kind in ["begin", "rows", "end"] {
                let frame = command(
                    &mut s,
                    &format!("sub 0 1 0 pull {token}"),
                    subscription::now()?,
                    false,
                )?;
                assert_eq!(frame["kind"], kind);
                token = frame["token"]
                    .as_str()
                    .ok_or("missing transaction frame token")?
                    .to_owned();
            }
            ready_ack = token;
            let before = s.encode_head()?;
            assert_eq!(
                command(
                    &mut s,
                    &format!("sub 0 1 3 ack {ready_ack}"),
                    subscription::now()?,
                    false,
                )?["status"],
                "pending"
            );
            assert_eq!(
                s.encode_head()?,
                before,
                "a pending acknowledgement is only a hint"
            );
        }
    }
    assert!(s.lag_three(0, subscription::now()?)?);
    assert!(s.lag_three(1, subscription::now()?)?);
    let last_good = s.read("sales")["rows"].clone();

    // This is the state transition Turns::before_input must order before D.
    s.abort_view(Reason::Capacity)?;
    s.control_batch()?;
    assert_eq!(s.read("sales")["rows"], last_good);
    assert_eq!(
        command(
            &mut s,
            &format!("sub 0 1 3 ack {ready_ack}"),
            subscription::now()?,
            true,
        )?["status"],
        "acked"
    );
    assert!(!s.lag_three(0, subscription::now()?)?);

    apply_order(&mut s, &mut engine, 5, 45, 46)?;
    assert!(s.lag_three(0, subscription::now()?)?);
    assert!(
        s.check_release(&format!("sub 0 1 0 pull {ready_ack}"), subscription::now()?,)?,
        "the acknowledged consumer retains its next pull"
    );
    assert_eq!(
        command(&mut s, "sub 1 1 0 status", subscription::now()?, false)?,
        json!({"error":"RS_CURSOR_EXPIRED","sqlstate":"55000","last":null,
               "earliest":2,"resnapshot":true,"generation":1,"request":1}),
        "the disconnected consumer alone exceeds lag three"
    );
    Ok(())
}

#[test]
fn pin_survives_suffix_collection_then_releases_or_expires() -> Outcome<()> {
    let (plan, _) = crate::w1g_profile()?;
    let (mut s, mut engine) = start(&plan)?;
    let ms = subscription::now()?;
    let parent = recover(&s)?;
    let first = command(&mut s, "protect 1", ms, true)?;
    assert_eq!(
        first,
        json!({"status":"protected","id":1,"cut":1,"rows":[["North",1,"42"]]})
    );
    let previous = recover(&s)?;
    previous.check_selected_parent(&parent, "test", 1)?;
    assert_eq!(command(&mut s, "protect 1", ms, false)?, first);
    assert_eq!(
        command(&mut s, "protect 2", ms, false)?["error"],
        "pin capacity"
    );
    s.apply_bound(
        &mut engine,
        &Tx {
            xid: 1,
            lsn: SourceEnd(2),
            bytes: 0,
            changes: vec![Change {
                old: Some(Row::O(1, 1, 42)),
                new: Some(Row::O(1, 1, 43)),
                note: None,
            }],
        },
        SOURCE,
        1,
    )?;
    let mut cold = recover(&s)?;
    assert!(cold.delivery.as_ref().unwrap().find(Position(1)).is_err());
    let now = subscription::now()?;
    assert_eq!(command(&mut cold, "protected 1", now, false)?, first);
    let mut report = json!({});
    cold.inspect_protection(&mut report, now)?;
    assert_eq!(
        report["protection"],
        json!({"pin_cut":1,"cuts":[2],"acknowledged":[null,null,null]})
    );
    let mut expired = json!({});
    cold.inspect_protection(&mut expired, ms + 120_000)?;
    assert_eq!(expired, json!({}));
    let released = command(&mut s, "release 1", now, true)?;
    assert_eq!(command(&mut s, "release 1", now, false)?, released);
    recover(&s)?.check_selected_parent(&cold, "test", 1)?;
    assert_eq!(
        command(&mut s, "protected 1", now, false)?["error"],
        "RS_SNAPSHOT_EXPIRED"
    );
    assert_eq!(command(&mut s, "protect 2", now, true)?["cut"], 2);
    assert!(s.pin_release_valid(now + 119_999)?);
    assert!(!s.pin_release_valid(now + 120_000)?);
    assert_eq!(
        command(&mut s, "protected 2", now + 120_000, false)?["error"],
        "RS_SNAPSHOT_EXPIRED"
    );
    command(&mut s, "protect 3", now + 120_000, true)?;
    recover(&s)?.check_selected_parent(&cold, "test", 1)?;
    Ok(())
}

#[test]
fn revoking_one_member_between_frames_revokes_only_that_group_cursor() -> Outcome<()> {
    let (plan, _) = crate::w1g_profile()?;
    let (mut state, _) = start_target(&plan, Target::Group)?;
    let ms = subscription::now()?;
    assert!(state.validate_delivery("test", Target::View).is_err());
    for (revision, rights) in [(1, 1), (2, 2)] {
        command(
            &mut state,
            &format!("grant 0 {revision} {rights}"),
            ms,
            true,
        )?;
        assert_eq!(
            command(&mut state, "sub 0 0 1 register", ms, false)?["error"],
            "denied"
        );
    }
    command(&mut state, "grant 0 3 3", ms, true)?;
    command(&mut state, "grant 1 1 3", ms, true)?;
    let reg = command(&mut state, "sub 0 0 1 register", ms, true)?;
    let healthy = command(&mut state, "sub 1 0 1 register", ms, true)?;
    let pull = |s: &mut State, slot: u8, token: &Value| {
        command(
            s,
            &format!("sub {slot} 1 0 pull {}", token.as_str().unwrap()),
            ms,
            false,
        )
    };
    let begin = pull(&mut state, 0, &reg["token"])?;
    let page = pull(&mut state, 0, &begin["token"])?;
    assert_eq!(page["member"], "orders");
    assert_eq!(page["rows"], json!([[1, 1, 42, 1]]));
    let balances = pull(&mut state, 0, &page["token"])?;
    assert_eq!(balances["member"], "balances");
    assert_eq!(balances["rows"], json!([[1, "42", 1]]));
    let before = recover(&state)?;
    command(&mut state, "grant 0 4 1", ms, true)?;
    let mut cold = recover(&state)?;
    cold.check_selected_parent(&before, "test", 1)?;
    assert_eq!(pull(&mut cold, 0, &page["token"])?["error"], "denied");
    assert_eq!(pull(&mut cold, 1, &healthy["token"])?["kind"], "begin");
    command(&mut state, "grant 0 5 3", ms, true)?;
    assert!(pull(&mut state, 0, &page["token"])?.get("error").is_some());
    assert_eq!(
        command(&mut state, "sub 0 1 2 register", ms + 5000, true)?["generation"],
        2
    );
    recover(&state)?.check_selected_parent(&before, "test", 1)?;
    Ok(())
}

#[test]
fn replacement_changes_physical_identity_on_the_next_publication() -> Outcome<()> {
    use crate::native::state::lifecycle::Control::*;
    let (plan, _) = crate::w1g_profile()?;
    let (mut s, mut engine) = start_target(&plan, Target::View)?;
    command(&mut s, "grant 0 1 1", subscription::now()?, true)?;
    for id in [1, 2] {
        s.select(Build(id, id - 1, SourceEnd(1)), 1)?;
        s.control_batch()?;
        assert!(s.run_step(1, true)?);
        s.select(Activate(id, SourceEnd(1)), 1)?;
        s.control_batch()?;
        if id == 1 {
            command(&mut s, "sub 0 0 1 register", subscription::now()?, true)?;
        }
    }
    let parent = recover(&s)?;
    let old = parent.delivery.as_ref().unwrap().head()?.physical;
    assert_eq!(old.0, 1);
    s.apply_bound(
        &mut engine,
        &Tx {
            xid: 1,
            lsn: SourceEnd(2),
            bytes: 0,
            changes: vec![Change {
                old: Some(Row::O(1, 1, 42)),
                new: Some(Row::O(1, 1, 43)),
                note: None,
            }],
        },
        SOURCE,
        1,
    )?;
    let mut next = recover(&s)?;
    next.check_selected_parent(&parent, "test", 1)?;
    let head = next.delivery.as_mut().unwrap().history.last_mut().unwrap();
    assert_eq!(head.physical.0, 2);
    head.physical = old;
    assert!(next.check_selected_parent(&parent, "test", 1).is_err());
    assert!(next.validate_delivery("test", Target::View).is_err());
    command(&mut s, "grant 1 1 1", subscription::now()?, true)?;
    let mut controlled = recover(&s)?;
    controlled
        .delivery
        .as_mut()
        .unwrap()
        .history
        .last_mut()
        .unwrap()
        .physical = old;
    assert!(controlled.validate_delivery("test", Target::View).is_err());
    s.apply_bound(
        &mut engine,
        &Tx {
            xid: 2,
            lsn: SourceEnd(3),
            bytes: 0,
            changes: vec![Change {
                old: Some(Row::O(1, 1, 43)),
                new: Some(Row::O(1, 1, 42)),
                note: None,
            }],
        },
        SOURCE,
        1,
    )?;
    let mut collapsed = recover(&s)?;
    collapsed.check_selected_parent(&parent, "test", 1)?;
    let history = &mut collapsed.delivery.as_mut().unwrap().history;
    assert_eq!(history.len(), 3);
    let new = history[1].physical;
    history[1].physical = old;
    assert!(collapsed.validate_delivery("test", Target::View).is_err());
    let history = &mut collapsed.delivery.as_mut().unwrap().history;
    history[1].physical = new;
    history[0].physical = new;
    let relabeled_snapshot = collapsed.validate_delivery("test", Target::View).is_ok();

    s.select(Build(3, 2, SourceEnd(3)), 1)?;
    s.control_batch()?;
    let mut later = recover(&s)?;
    later.check_selected_parent(&parent, "test", 1)?;
    later.delivery.as_mut().unwrap().history[1].physical = old;
    assert_eq!(
        (
            relabeled_snapshot,
            later.validate_delivery("test", Target::View).is_ok(),
            later.check_selected_parent(&parent, "test", 1).is_ok()
        ),
        (false, false, false)
    );
    // A later switch at the same cut must preserve the first envelope there.
    for id in [3, 4] {
        if id == 4 {
            s.select(Build(4, 3, SourceEnd(3)), 1)?;
            s.control_batch()?;
        }
        assert!(s.run_step(1, true)?);
        s.select(Activate(id, SourceEnd(3)), 1)?;
        s.control_batch()?;
        let published = recover(&s)?;
        published.validate_delivery("test", Target::View)?;
        assert_eq!(published.delivery.as_ref().unwrap().head()?.physical, new);
    }
    Ok(())
}

#[test]
fn view_replacement_keeps_old_frames_and_drop_seals_only_the_old_generation() -> Outcome<()> {
    use crate::native::state::lifecycle::Control::*;
    let (plan, _) = crate::w1g_profile()?;
    let (mut s, _) = start_target(&plan, Target::View)?;
    let select = |s: &mut State, op| -> Outcome<()> {
        let parent = recover(s)?;
        s.select(op, 1)?;
        s.control_batch()?;
        recover(s)?.check_selected_parent(&parent, "test", 1)
    };
    let ask =
        |s: &mut State, cmd: &str, write| command(s, cmd, subscription::now().unwrap(), write);
    ask(&mut s, "grant 0 1 1", true)?;
    assert_eq!(
        ask(&mut s, "sub 0 0 1 register", false)?["error"],
        "inactive"
    );
    let empty = recover(&s)?;
    select(&mut s, Build(1, 0, SourceEnd(1)))?;
    assert!(s.run_step(1, true)?);
    select(&mut s, Activate(1, SourceEnd(1)))?;
    let pin = ask(&mut s, "protect 1", true)?;
    assert_eq!(pin["physical"], 1);
    assert_eq!(pin["logical"], 1);
    assert_eq!(pin["sequence"], 1);
    assert_eq!(pin["xid"], 0);
    assert_eq!(pin["mapping"], 1);
    let initial_pin = recover(&s)?;
    assert!(initial_pin.delivery_follows(&empty, "gap"));
    let reg = ask(&mut s, "sub 0 0 1 register", true)?;
    let start = format!("sub 0 1 0 pull {}", reg["token"].as_str().unwrap());
    let first = ask(&mut s, &start, false)?;
    assert!(first["binding"].as_str().unwrap().starts_with("v1.view.1."));
    assert_eq!(first["kind"], "begin");
    select(&mut s, Build(2, 1, SourceEnd(1)))?;
    assert_eq!(ask(&mut s, &start, false)?, first);
    let page = ask(
        &mut s,
        &format!("sub 0 1 0 pull {}", first["token"].as_str().unwrap()),
        false,
    )?;
    let end = ask(
        &mut s,
        &format!("sub 0 1 0 pull {}", page["token"].as_str().unwrap()),
        false,
    )?;
    assert_eq!(end["kind"], "end");
    let cursor = end["token"].as_str().unwrap();
    let ack = format!("sub 0 1 2 ack {cursor}");
    assert_eq!(ask(&mut s, &ack, false)?["status"], "pending");
    assert!(s.run_step(1, true)?);
    select(&mut s, Activate(2, SourceEnd(1)))?;
    assert_eq!(ask(&mut s, &start, false)?, first);
    select(&mut s, Drop(3, 2, SourceEnd(1)))?;
    assert!(s.awaiting_retirement(subscription::now()?));
    assert_eq!(ask(&mut s, &ack, true)?["status"], "acked");
    assert_eq!(
        ask(&mut s, &format!("sub 0 1 0 pull {cursor}"), false)?["status"],
        "end"
    );
    ask(&mut s, "sub 0 1 3 cancel", true)?;
    select(&mut s, Build(4, 0, SourceEnd(1)))?;
    assert!(s.run_step(1, true)?);
    select(&mut s, Activate(4, SourceEnd(1)))?;
    assert_eq!(ask(&mut recover(&s)?, "protected 1", false)?, pin);
    ask(&mut s, "release 1", true)?;
    ask(&mut s, "protect 2", true)?;
    assert!(recover(&s)?.delivery_follows(&initial_pin, "gap"));
    Ok(())
}

#[test]
fn slot_churn_limit_survives_cold_reuse() -> Outcome<()> {
    let mut s = seed()?;
    let ms = subscription::now()?;
    command(&mut s, "sub 0 0 1 register", ms, true)?;
    command(&mut s, "sub 0 1 2 renew", ms + 500, true)?;
    command(&mut s, "sub 0 1 3 cancel", ms + 501, true)?;
    let mut cold = recover(&s)?;
    // The sealed head carries counts. Hydration supplies the three external maps.
    cold.images = s.images;
    cold.sales = s.sales;
    cold.paired = s.paired;
    let register = "sub 0 1 4 register";
    assert_eq!(
        command(&mut cold, register, ms + 4999, false)?,
        json!({"error":"throttled", "retry_at_ms":ms+5000})
    );
    command(&mut cold, register, ms + 5000, true)?;
    let renew = "sub 0 2 5 renew";
    assert_eq!(
        command(&mut cold, renew, ms + 5499, false)?,
        json!({"error":"throttled", "retry_at_ms":ms+5500})
    );
    command(&mut cold, renew, ms + 5500, true)?;
    Ok(())
}

#[test]
fn additive_mapping_protects_prior_pages_and_pending_build() -> Outcome<()> {
    use crate::native::state::lifecycle::Control::Build;
    let (plan, _) = crate::w1g_profile()?;
    let (mut s, mut engine) = start(&plan)?;
    let ms = subscription::now()?;
    let registered = command(&mut s, "sub 0 0 1 register", ms, true)?;
    let pull = format!("sub 0 1 0 pull {}", registered["token"].as_str().unwrap());
    let first = command(&mut s, &pull, ms, false)?;
    let snapshot = recover(&s)?;
    s.select(Build(1, 0, SourceEnd(1)), 1)?;
    s.control_batch()?;
    let pending = recover(&s)?;
    let tx = |n| Tx {
        xid: 2,
        lsn: SourceEnd(2),
        bytes: 200,
        changes: vec![Change {
            old: Some(Row::O(1, 1, 42)),
            new: Some(Row::O(1, 1, 43)),
            note: Some((None, Some("a".repeat(n)))),
        }],
    };
    s.apply_bound(&mut engine, &tx(32), SOURCE, 2)?;
    let after = recover(&s)?;
    after.check_selected_parent(&pending, "test", 1)?;
    after.check_selected_parent(&snapshot, "test", 1)?;
    assert_eq!(command(&mut s, &pull, subscription::now()?, false)?, first);
    assert_eq!(s.mapping_version(), 2);
    assert!(s.run_step(1, true)?);
    let (mut big, mut engine) = start(&plan)?;
    assert_eq!(
        big.apply_bound(&mut engine, &tx(33), SOURCE, 2)
            .err()
            .unwrap()
            .to_string(),
        "delivery note limit"
    );
    Ok(())
}

#[test]
fn inactive_view_controls_before_first_build() -> Outcome<()> {
    let (plan, _) = crate::w1g_profile()?;
    let (mut state, _) = start_target(&plan, Target::View)?;
    let ms = subscription::now()?;
    command(&mut state, "grant 0 1 1", ms, true)?;
    for operation in ["renew", "cancel", "ack partial"] {
        let cmd = format!("sub 0 0 1 {operation}");
        assert_eq!(command(&mut state, &cmd, ms, false)?["error"], "inactive");
    }
    Ok(())
}

#[test]
fn lifecycle_turns_retire_expired_copies_without_a_source_write() -> Outcome<()> {
    use crate::native::state::lifecycle::{Control::Build, Reason};
    for abort in [false, true] {
        let mut s = seed()?;
        let now = subscription::now()?;
        command(&mut s, "sub 0 0 1 register", now, true)?;
        command(&mut s, "protect 1", now, true)?;
        let build = Build(1, 0, SourceEnd(1));
        if abort {
            s.select(build, 1)?;
            s.control_batch()?;
        }
        // Age the selected protection without sleeping or advancing the shared clock.
        let mut d = serde_json::to_value(s.delivery.as_ref().unwrap())?;
        for field in ["/ms", "/slots/0/created", "/pin/created"] {
            *d.pointer_mut(field).unwrap() = json!(now - 120_000);
        }
        d["slots"][0]["renewed"] = json!(0);
        s.delivery = Some(serde_json::from_value(d)?);
        let parent = recover(&s)?;
        if abort {
            s.abort_view(Reason::Capacity)?;
        } else {
            s.select(build, 1)?;
        }
        s.control_batch()?;
        let next = recover(&s)?;
        next.check_selected_parent(&parent, "test", 1)?;
        let d = next.delivery.as_ref().unwrap();
        assert_eq!(d.slots[0].status, Status::Expired);
        assert!(serde_json::to_value(&d.pin)?["copy"].is_null());
    }
    Ok(())
}

#[test]
fn ms147_delivery_targets_1024_rows_and_three_way_hmac_domain_isolation() -> Outcome<()> {
    subscription::test_key();
    let (plan, schemas) = crate::w1g_profile()?;
    let make_ms147_engine = || Engine {
        sales: JoinCountEngine::new(&plan, crate::native::MS147_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(&plan, crate::native::MS147_LIMITS).unwrap()),
        schemas: schemas.clone(),
        counters: crate::native::counters::Counters::with_work_budget(
            crate::native::MS147_AGGREGATE_LIMITS.work,
        ),
    };
    let rows_1024: Vec<Change> = (0..1_008)
        .map(|id| Change {
            old: None,
            new: Some(Row::C(id, format!("R{:031}", id % 16))),
            note: None,
        })
        .chain((0..16).map(|id| Change {
            old: None,
            new: Some(Row::O(10_000 + id, id, 2)),
            note: None,
        }))
        .collect();

    // 1. Target::Sales, Target::Group (using b'O' order_images range scan), and Target::View
    // all admit 1,024 source rows on MS-147 while preserving bounded position/page output.
    for target in [Target::Sales, Target::Group, Target::View] {
        let mut engine = make_ms147_engine();
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Semi);
        state.delivery = Some(Delivery {
            installation: "test".into(),
            revision: 0,
            ms: 0,
            target,
            query: rock_sql::ApplicationQuery::Semi.id(),
            grants: Default::default(),
            slots: Default::default(),
            pin: Default::default(),
            history: Vec::with_capacity(4),
        });
        state.init_ms147()?;
        state.apply(
            &mut engine,
            &Tx {
                xid: 0,
                lsn: SourceEnd(1),
                bytes: 0,
                changes: rows_1024.clone(),
            },
        )?;
        assert_eq!(state.source_rows(), 1_024);
        if target == Target::View {
            use crate::native::state::lifecycle::Control;
            state.select(Control::Build(1, 0, SourceEnd(1)), 1)?;
            assert!(state.run_step(1, true)?);
            state.select(Control::Activate(1, SourceEnd(1)), 1)?;
        }
        let selected = Output::select(&state, target)?;
        selected.validate(target)?;
        assert!(selected.page(None, 1)?.is_some());
    }

    // Target::Group still enforces its 32-position cap (17 orders + 17 balances = 34 > 32)
    // even though MS-147 allows up to 32 orders at the source layer.
    {
        let mut engine = make_ms147_engine();
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Semi);
        state.delivery = Some(Delivery {
            installation: "test".into(),
            revision: 0,
            ms: 0,
            target: Target::Sales,
            query: rock_sql::ApplicationQuery::Semi.id(),
            grants: Default::default(),
            slots: Default::default(),
            pin: Default::default(),
            history: Vec::with_capacity(4),
        });
        state.init_ms147()?;
        let over_group: Vec<Change> = (0..1_007)
            .map(|id| Change {
                old: None,
                new: Some(Row::C(id, format!("R{:031}", id % 16))),
                note: None,
            })
            .chain((0..17).map(|id| Change {
                old: None,
                new: Some(Row::O(10_000 + id, id, 2)),
                note: None,
            }))
            .collect();
        state.apply(
            &mut engine,
            &Tx {
                xid: 0,
                lsn: SourceEnd(1),
                bytes: 0,
                changes: over_group,
            },
        )?;
        assert!(Output::select(&state, Target::Group).is_err());
    }

    // 2. Delivery Session binding and cursor tokens are 3-way isolated across Legacy / Ms146 / Ms147.
    let mut bindings = Vec::new();
    let mut cursors = Vec::new();
    for format in [
        crate::native::NativeFormat::Legacy,
        crate::native::NativeFormat::Ms146,
        crate::native::NativeFormat::Ms147,
    ] {
        let mut engine = make_ms147_engine();
        let mut state = State::new_overlap(SOURCE.into(), 5);
        state.init_application(rock_sql::ApplicationQuery::Semi);
        state.init_delivery("test")?;
        match format {
            crate::native::NativeFormat::Legacy => {}
            crate::native::NativeFormat::Ms146 => state.init_ms146()?,
            crate::native::NativeFormat::Ms147 => state.init_ms147()?,
        }
        state.apply(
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
                        new: Some(Row::O(1, 1, 50)),
                        note: None,
                    },
                ],
            },
        )?;
        let now = subscription::now()?;
        command(&mut state, "grant 0 1 1", now, true)?;
        let reg = command(&mut state, "sub 0 0 1 register", now, true)?;
        let binding = reg["binding"].as_str().ok_or("missing binding")?.to_owned();
        let token = reg["token"].as_str().ok_or("missing token")?.to_owned();
        let pull = command(&mut state, &format!("sub 0 1 0 pull {token}"), now, false)?;
        assert_eq!(pull["binding"], json!(binding));
        bindings.push(binding);
        cursors.push(token);
    }
    assert_ne!(bindings[0], bindings[1]);
    assert_ne!(bindings[0], bindings[2]);
    assert_ne!(bindings[1], bindings[2]);
    assert_ne!(cursors[0], cursors[1]);
    assert_ne!(cursors[0], cursors[2]);
    assert_ne!(cursors[1], cursors[2]);
    Ok(())
}

impl State {
    // Avoid changing the process-wide delivery selector in parallel tests.
    pub(in crate::native) fn test_view_target(&mut self) {
        self.delivery.as_mut().unwrap().target = Target::View;
    }
}

#[test]
fn cold_pending_resolution_preserves_ack_after_legacy_slot_time() -> Outcome<()> {
    use crate::native::state::lifecycle::{Control::Build, Reason};

    let (plan, _) = crate::w1g_profile()?;
    let (mut s, _) = start_target_profile(&plan, Target::Sales, true)?;
    let ms = subscription::now()?;
    let registration = command(&mut s, "sub 0 0 1 register", ms, true)?;
    let mut token = registration["token"].as_str().unwrap().to_owned();
    for kind in ["begin", "rows", "end"] {
        let result = command(&mut s, &format!("sub 0 1 0 pull {token}"), ms, false)?;
        assert_eq!(result["kind"], kind);
        token = result["token"].as_str().unwrap().to_owned();
    }
    let pin = command(&mut s, "protect 1", ms, true)?;
    s.select(Build(1, 0, SourceEnd(1)), 1)?;
    s.control_batch()?;
    let ack = format!("sub 0 1 2 ack {token}");
    assert_eq!(
        command(&mut s, &ack, subscription::now()?, false)?["status"],
        "pending"
    );

    // Age the sealed pre-loss observation while keeping its slot live at
    // that recorded time. The independent pin still has 55 seconds left.
    let d = s.delivery.as_mut().unwrap();
    d.ms = ms - 65_000;
    d.slots[0].created = ms - 120_000;
    let mut encoded_pin = serde_json::to_value(&d.pin)?;
    encoded_pin["created"] = json!(d.ms);
    d.pin = serde_json::from_value(encoded_pin)?;
    let prior = recover(&s)?;

    // Resume may settle an expired Build before accepting the first retry.
    s.abort_view(Reason::Timeout)?;
    s.control_batch()?;
    let mut cold = recover(&s)?;
    assert!(cold.matches_control(&prior));
    assert_eq!(
        command(&mut cold, "protected 1", subscription::now()?, false)?,
        pin
    );
    let (denied, wrote) = cold.delivery_request_at(
        &format!("sub 0 1 0 pull {token}"),
        subscription::now()?,
        true,
    )?;
    assert!(!wrote);
    assert_eq!(denied["error"], "RS_CURSOR_EXPIRED");
    let (finished, wrote) = cold.delivery_request_at(&ack, subscription::now()?, true)?;
    assert_eq!(finished, json!({"status":"acked"}));
    assert!(wrote);
    assert_eq!(
        cold.delivery_request_at(&ack, subscription::now()?, true)?,
        (finished, false)
    );
    Ok(())
}
