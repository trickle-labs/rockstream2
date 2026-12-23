use super::*;
use crate::native::{Change, DELIVERY_LIMITS, Engine, Row, Tx, subscription};
use rock_engine::JoinCountEngine;

const SOURCE: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";

fn seed() -> Outcome<State> {
    Ok(start(&crate::w1g_profile()?.0)?.0)
}

fn start(plan: &crate::Plan) -> Outcome<(State, Engine<'_>)> {
    subscription::test_key();
    let mut s = State::new_overlap(SOURCE.into(), 5);
    s.init_application(rock_sql::ApplicationQuery::Left);
    s.init_delivery("test")?;
    let (_, schemas) = crate::w1g_profile()?;
    let mut engine = Engine {
        sales: JoinCountEngine::new(plan, DELIVERY_LIMITS).unwrap(),
        filtered: Some(JoinCountEngine::new(plan, DELIVERY_LIMITS).unwrap()),
        schemas,
        counters: Default::default(),
    };
    s.apply(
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
    cold.validate_delivery("test")?;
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
    assert!(child.validate_delivery("another").is_err());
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
