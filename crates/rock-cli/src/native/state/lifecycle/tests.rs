use super::*;
use crate::{native::LIMITS, w1g_profile};
use rock_engine::JoinCountEngine;

const BOOT: &str = "ms110:1:13:1:postgres:2:wfpub:3:4:5:wfslot:1";

fn engine<'a>(
    plan: &'a rock_algebra::Plan,
    schemas: &[rock_meta::RelationSchema; 2],
) -> Engine<'a> {
    Engine {
        sales: JoinCountEngine::new(plan, LIMITS).unwrap(),
        filtered: None,
        schemas: schemas.clone(),
        counters: Default::default(),
    }
}
fn tx(lsn: u64, changes: Vec<Change>) -> Tx {
    Tx {
        xid: if lsn == 1 { 0 } else { (lsn - 1) as u32 },
        lsn: SourceEnd(lsn),
        changes,
        bytes: 0,
    }
}
fn insert(row: Row) -> Change {
    Change {
        old: None,
        new: Some(row),
        note: None,
    }
}
fn seed(engine: &mut Engine<'_>) -> Outcome<State> {
    let mut state = State::new(BOOT.into());
    state.init_lifecycle();
    state.apply(
        engine,
        &tx(
            1,
            vec![insert(Row::C(1, "North".into())), insert(Row::O(7, 1, 50))],
        ),
    )?;
    state.remember_sizes(state.counts());
    Ok(state)
}
fn copied_head(state: &State) -> Outcome<State> {
    let bytes = serde_json::to_vec(&(state, state.counts()))?;
    let (mut copied, _counts): (State, [usize; 3]) = serde_json::from_slice(&bytes)?;
    copied.source.clone_from(&state.source);
    copied.images.clone_from(&state.images);
    copied.sales.clone_from(&state.sales);
    copied.paired.clone_from(&state.paired);
    copied.wal_sizes = state.wal_sizes;
    Ok(copied)
}
fn build(state: &mut State, epoch: u64) -> Outcome<()> {
    let cmd = Control::Build(1, 0, state.cut);
    assert!(matches!(state.decide(cmd, epoch), Decision::Start));
    state.select(cmd, epoch)?;
    state.control_batch()?;
    assert!(matches!(state.decide(cmd, epoch), Decision::Report));
    Ok(())
}

#[test]
fn equal_output_new_cut_invalidates_verified_candidate_until_caught_up() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut engine = engine(&plan, &schemas);
    let mut state = seed(&mut engine)?;
    let prior = copied_head(&state)?;
    build(&mut state, 7)?;
    assert!(state.matches_control(&prior));
    assert!(state.run_step(7, true)?);
    assert_eq!(state.status()["status"], "verified");
    let original = state.read("sales");

    // This changes continuation state but not the view's joined rows.
    let before = copied_head(&state)?;
    state.apply_bound(
        &mut engine,
        &tx(2, vec![insert(Row::O(8, 99, 500))]),
        BOOT,
        1,
    )?;
    state.remember_sizes(state.counts());
    let advanced = state.read("sales");
    assert_eq!(advanced["rows"], original["rows"]);
    assert_ne!(advanced["cut"], original["cut"]);
    assert!(state.matches_extension(&before));
    assert!(matches!(
        state.decide(Control::Activate(1, state.cut), 7),
        Decision::Reject
    ));
    assert!(state.run_step(8, true)?);
    assert!(matches!(
        state.decide(Control::Activate(1, state.cut), 7),
        Decision::Reject
    ));
    let activate = Control::Activate(1, state.cut);
    assert!(matches!(state.decide(activate, 8), Decision::Finish));
    state.select(activate, 8)?;
    assert_eq!(state.view()["rows"], json!({"North": 1}));
    state.restore_view()?;
    assert!(matches!(state.decide(activate, 8), Decision::Report));
    Ok(())
}

#[test]
fn recovery_rejects_build_start_inconsistent_with_source_snapshot() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    build(&mut state, 3)?;
    state.apply_bound(&mut hot, &tx(42, vec![insert(Row::O(8, 99, 25))]), BOOT, 1)?;
    assert!(state.run_step(3, true)?);
    state.select(Control::Activate(1, state.cut), 3)?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    assert!(matches!(
        cold.decide(Control::Build(1, 0, SourceEnd(1)), 4),
        Decision::Report
    ));
    assert!(matches!(
        cold.decide(Control::Build(1, 0, SourceEnd(2)), 4),
        Decision::Reject
    ));
    let intent = cold.lifecycle.as_mut().unwrap().last.as_mut().unwrap();
    intent.start.end = SourceEnd(2);
    assert_eq!(
        cold.validate_recovered_head(cold.counts())
            .unwrap_err()
            .to_string(),
        "invalid lifecycle outcome"
    );
    Ok(())
}

#[test]
fn compacted_terminals_preserve_the_original_build_request() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    build(&mut state, 3)?;
    let pending = copied_head(&state)?;
    state.apply_bound(&mut hot, &tx(42, vec![insert(Row::O(8, 99, 25))]), BOOT, 1)?;
    assert!(state.run_step(3, true)?);
    state.select(Control::Activate(1, state.cut), 3)?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    cold.check_selected_parent(&pending, "test", 3)?;
    let at = cold.boundary();
    cold.lifecycle
        .as_mut()
        .unwrap()
        .last
        .as_mut()
        .unwrap()
        .start = at;
    assert!(cold.validate_recovered_head(cold.counts()).is_err());
    Ok(())
}

#[test]
fn compacted_admission_cannot_replace_a_retained_start_image() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    let origin = copied_head(&state)?;
    build(&mut state, 3)?;
    let change = Change {
        old: Some(Row::C(1, "North".into())),
        new: Some(Row::C(1, "East".into())),
        note: None,
    };
    state.apply_bound(&mut hot, &tx(2, vec![change]), BOOT, 1)?;
    state.apply_bound(&mut hot, &tx(3, vec![insert(Row::O(8, 99, 25))]), BOOT, 1)?;
    let mut cold = copied_head(&state)?;
    cold.check_selected_parent(&origin, "test", 3)?;
    let Some(Intent {
        phase: Phase::Pending(b),
        ..
    }) = cold.lifecycle.as_mut().and_then(|l| l.last.as_mut())
    else {
        panic!("expected pending")
    };
    let snap = b.snapshot.as_mut().unwrap();
    snap[0] = Row::C(1, "West".into());
    b.tail[0].changes[0].old = Some(snap[0].clone());
    cold.validate_recovered_head(cold.counts())?;
    assert!(cold.check_selected_parent(&origin, "test", 3).is_err());
    Ok(())
}

#[test]
fn retained_transactions_prove_the_last_good_group_cut() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    hot.filtered = Some(JoinCountEngine::new(&plan, LIMITS).unwrap());
    let mut state = State::new_overlap(BOOT.into(), 5);
    state.init_lifecycle();
    state.apply(
        &mut hot,
        &tx(
            1,
            vec![insert(Row::C(1, "North".into())), insert(Row::O(7, 1, 50))],
        ),
    )?;
    build(&mut state, 3)?;
    let prior = copied_head(&state)?;
    state.apply_bound(&mut hot, &tx(42, vec![insert(Row::O(8, 99, 25))]), BOOT, 1)?;
    state.apply_bound(
        &mut hot,
        &tx(43, vec![insert(Row::O(9, 1, 10000))]),
        BOOT,
        1,
    )?;
    let mut cold = copied_head(&state)?;
    assert_eq!(cold.failed, Some(SourceEnd(43)));
    assert_eq!(cold.orders_cut, SourceEnd(42));
    cold.validate_recovered_head(cold.counts())?;
    cold.check_selected_parent(&prior, "test", 3)?;
    cold.orders_cut = SourceEnd(2);
    assert!(cold.validate_recovered_head(cold.counts()).is_err());
    cold.orders_cut = SourceEnd(42);
    let overlap = cold.overlap.as_mut().unwrap();
    assert_eq!(overlap.r3_failed, Some(SourceEnd(43)));
    assert_eq!(overlap.r3_cut, SourceEnd(42));
    overlap.r3_cut = SourceEnd(2);
    assert!(cold.validate_recovered_head(cold.counts()).is_err());

    assert!(state.run_step(3, true)?);
    state.select(Control::Activate(1, state.cut), 3)?;
    let mut active = copied_head(&state)?;
    active.validate_recovered_head(active.counts())?;
    active.orders_cut = SourceEnd(2);
    assert!(active.validate_recovered_head(active.counts()).is_err());
    Ok(())
}

#[test]
fn two_frozen_pairs_fit_exactly_the_possible_source_paths() {
    let mut state = State::new_overlap(BOOT.into(), 5);
    let point = |sequence, end| Boundary {
        sequence,
        end: SourceEnd(end),
        xid: 1,
    };
    let pairs: Vec<_> = (1..5)
        .flat_map(|a| (a + 1..=5).map(move |b| [a, b]))
        .collect();
    for left in &pairs {
        state.orders_cut = SourceEnd(left[0]);
        state.failed = Some(SourceEnd(left[1]));
        for right in &pairs {
            let overlap = state.overlap.as_mut().unwrap();
            overlap.r3_cut = SourceEnd(right[0]);
            overlap.r3_failed = Some(SourceEnd(right[1]));
            for steps in 1..=4 {
                let possible = (0..8).any(|mask| {
                    let path: Vec<_> = (1..=5)
                        .filter(|x| *x == 1 || *x == 5 || mask & (1 << (*x - 2)) != 0)
                        .collect();
                    path.len() == steps + 1
                        && [left, right]
                            .iter()
                            .all(|pair| path.windows(2).any(|w| w == *pair))
                });
                assert_eq!(
                    state.group_cuts_fit(point(1, 1), point(1 + steps as u64, 5)),
                    possible,
                    "{left:?} {right:?} {steps}"
                );
            }
        }
    }
}

#[test]
fn retained_prior_and_build_start_bound_the_first_failure() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    for lsn in [40, 42] {
        state.apply_bound(
            &mut hot,
            &tx(lsn, vec![insert(Row::O(lsn as i64, 99, 25))]),
            BOOT,
            1,
        )?;
    }
    let prior = copied_head(&state)?;
    state.apply_bound(
        &mut hot,
        &tx(45, vec![insert(Row::O(9, 99, 10000))]),
        BOOT,
        1,
    )?;
    build(&mut state, 3)?;
    state.apply_bound(&mut hot, &tx(50, vec![insert(Row::O(10, 99, 25))]), BOOT, 1)?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    cold.check_selected_parent(&prior, "test", 3)?;
    assert_eq!(cold.failed, Some(SourceEnd(45)));
    cold.failed = Some(SourceEnd(44));
    cold.validate_recovered_head(cold.counts())?;
    assert!(cold.check_selected_parent(&prior, "test", 3).is_err());
    Ok(())
}

#[test]
fn compacted_control_preserves_the_last_good_group_cut() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    state.apply_bound(&mut hot, &tx(42, vec![insert(Row::O(8, 99, 25))]), BOOT, 1)?;
    let prior = copied_head(&state)?;
    build(&mut state, 3)?;
    state.apply_bound(
        &mut hot,
        &tx(43, vec![insert(Row::O(9, 99, 10000))]),
        BOOT,
        1,
    )?;
    let mut cold = copied_head(&state)?;
    assert_eq!(cold.failed, Some(SourceEnd(43)));
    assert_eq!(cold.orders_cut, SourceEnd(42));
    cold.check_selected_parent(&prior, "test", 3)?;
    cold.orders_cut = SourceEnd(1);
    assert!(cold.check_selected_parent(&prior, "test", 3).is_err());
    Ok(())
}

#[test]
fn compacted_gap_keeps_the_pending_snapshot_and_request() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    build(&mut state, 3)?;
    let pending = copied_head(&state)?;
    for lsn in [42, 43] {
        state.apply_bound(
            &mut hot,
            &tx(lsn, vec![insert(Row::O(lsn as i64, 99, 25))]),
            BOOT,
            1,
        )?;
    }
    let mut next = copied_head(&state)?;
    next.validate_recovered_head(next.counts())?;
    next.check_selected_parent(&pending, "test", 3)?;
    let Some(Intent {
        phase: Phase::Pending(b),
        ..
    }) = next.lifecycle.as_mut().and_then(|l| l.last.as_mut())
    else {
        panic!("expected pending")
    };
    b.started_ms -= 1;
    next.validate_recovered_head(next.counts())?;
    assert!(next.check_selected_parent(&pending, "test", 3).is_err());
    assert!(state.run_step(3, true)?);
    state.select(Control::Activate(1, state.cut), 3)?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    cold.check_selected_parent(&pending, "test", 3)?;
    cold.lifecycle
        .as_mut()
        .unwrap()
        .last
        .as_mut()
        .unwrap()
        .start = Boundary {
        sequence: 2,
        end: SourceEnd(42),
        xid: 41,
    };
    cold.validate_recovered_head(cold.counts())?;
    assert!(cold.check_selected_parent(&pending, "test", 3).is_err());
    Ok(())
}

#[test]
fn recovery_rejects_empty_mutation_before_final_receipt() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    build(&mut state, 3)?;
    let row = Row::C(1, "North".into());
    state.apply_bound(
        &mut hot,
        &tx(
            2,
            vec![Change {
                old: Some(row.clone()),
                new: Some(row),
                note: None,
            }],
        ),
        BOOT,
        1,
    )?;
    state.apply_bound(&mut hot, &tx(3, vec![insert(Row::O(8, 99, 25))]), BOOT, 1)?;
    let mut cold = copied_head(&state)?;
    cold.validate_lifecycle(cold.counts())?;
    let Some(Intent {
        phase: Phase::Pending(b),
        ..
    }) = cold.lifecycle.as_mut().and_then(|l| l.last.as_mut())
    else {
        panic!("expected build")
    };
    b.tail[0].changes[0] = Change {
        old: None,
        new: None,
        note: None,
    };
    assert_eq!(
        cold.validate_lifecycle(cold.counts())
            .unwrap_err()
            .to_string(),
        "empty mutation"
    );
    Ok(())
}

#[test]
fn copied_head_replays_pending_tail_and_rejects_missing_or_duplicate_input() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    build(&mut state, 3)?;
    let delta = tx(2, vec![insert(Row::O(8, 99, 25))]);
    let before_wrong_owner = state.boundary();
    assert!(
        state
            .apply_bound(&mut hot, &delta, "other-source", 1)
            .is_err()
    );
    assert!(state.boundary() == before_wrong_owner);
    state.apply_bound(&mut hot, &delta, BOOT, 1)?;
    let sequence = state.sequence.0;
    let retained = state.status()["retained"].clone();
    assert!(state.apply_bound(&mut hot, &delta, BOOT, 1)?.is_empty());
    assert_eq!(state.sequence.0, sequence);
    assert_eq!(state.status()["retained"], retained);
    let mut cold = copied_head(&state)?;
    cold.restore_view()?;
    assert!(cold.pending());
    assert!(cold.run_step(4, true)?);
    let activate = Control::Activate(1, cold.cut);
    assert!(matches!(cold.decide(activate, 4), Decision::Finish));
    cold.select(activate, 4)?;
    assert_eq!(cold.view()["rows"], json!({"North": 1}));

    let mut missing = copied_head(&state)?;
    if let Some(Intent {
        phase: Phase::Pending(b),
        ..
    }) = missing.lifecycle.as_mut().and_then(|l| l.last.as_mut())
    {
        b.tail.clear();
    }
    assert!(missing.restore_view().is_err());
    let mut duplicate = copied_head(&state)?;
    if let Some(Intent {
        phase: Phase::Pending(b),
        ..
    }) = duplicate.lifecycle.as_mut().and_then(|l| l.last.as_mut())
    {
        let first = &b.tail[0];
        b.tail.push(Delta {
            parent: first.parent,
            next: first.next,
            changes: first.changes.clone(),
        });
    }
    assert!(duplicate.restore_view().is_err());
    Ok(())
}

#[test]
fn tail_four_is_retained_and_fifth_cancels_without_exposing_a_view() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut engine = engine(&plan, &schemas);
    let mut state = seed(&mut engine)?;
    build(&mut state, 1)?;
    for lsn in 2..=5 {
        let prior = copied_head(&state)?;
        state.apply_bound(
            &mut engine,
            &tx(lsn, vec![insert(Row::O(lsn as i64 + 10, 99, 10))]),
            BOOT,
            1,
        )?;
        assert!(state.matches_extension(&prior));
        assert!(state.pending());
        assert_eq!(state.status()["retained"], lsn - 1);
    }
    let prior = copied_head(&state)?;
    state.apply_bound(
        &mut engine,
        &tx(6, vec![insert(Row::O(16, 99, 10))]),
        BOOT,
        1,
    )?;
    assert!(state.matches_extension(&prior));
    assert!(!state.pending());
    assert_eq!(state.status()["status"], "cancelled");
    assert_eq!(state.status()["reason"], "capacity");
    assert_eq!(state.sequence.0, 6);
    assert_eq!(state.read("view"), json!({"error":"absent"}));
    let at = state.boundary();
    // Leave room for a terminal command so the distance guard decides the negative case.
    state.set_owner_sequence(8);
    state.apply_bound(
        &mut engine,
        &tx(7, vec![insert(Row::O(17, 99, 10))]),
        BOOT,
        1,
    )?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    let intent = cold.lifecycle.as_mut().unwrap().last.as_mut().unwrap();
    intent.phase = Phase::Cancelled(at, Reason::Operator);
    assert_eq!(
        cold.validate_recovered_head(cold.counts())
            .unwrap_err()
            .to_string(),
        "invalid lifecycle outcome"
    );
    Ok(())
}

#[test]
fn control_cancellation_cannot_have_consumed_a_fifth_transaction() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    let seed = state.boundary();
    for lsn in 2..=6 {
        state.apply_bound(
            &mut hot,
            &tx(lsn, vec![insert(Row::O(lsn as i64, 99, 10))]),
            BOOT,
            1,
        )?;
        if lsn == 2 {
            build(&mut state, 1)?;
        }
    }
    state.abort_view(Reason::Capacity)?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    cold.lifecycle
        .as_mut()
        .unwrap()
        .last
        .as_mut()
        .unwrap()
        .start = seed;
    assert_eq!(
        cold.validate_recovered_head(cold.counts())
            .unwrap_err()
            .to_string(),
        "invalid lifecycle outcome"
    );
    Ok(())
}

#[test]
fn cancellation_drop_and_recreate_use_terminal_results_and_monotone_generations() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut first = engine(&plan, &schemas);
    let mut cancelled = seed(&mut first)?;
    build(&mut cancelled, 1)?;
    let cancel = Control::Cancel(1);
    assert!(matches!(cancelled.decide(cancel, 1), Decision::Finish));
    cancelled.select(cancel, 1)?;
    assert_eq!(cancelled.status()["status"], "cancelled");
    assert!(matches!(cancelled.decide(cancel, 1), Decision::Report));
    assert_eq!(cancelled.view(), json!({"error":"absent"}));

    let mut second = engine(&plan, &schemas);
    let mut state = seed(&mut second)?;
    build(&mut state, 1)?;
    assert!(state.run_step(1, true)?);
    let activate = Control::Activate(1, state.cut);
    state.select(activate, 1)?;
    assert!(matches!(state.decide(activate, 1), Decision::Report));

    let before_drop = copied_head(&state)?;
    let drop = Control::Drop(2, 1, state.cut);
    assert!(matches!(state.decide(drop, 1), Decision::Finish));
    state.select(drop, 1)?;
    assert!(matches!(state.decide(drop, 1), Decision::Report));
    assert!(state.matches_control(&before_drop));
    assert_eq!(state.status()["status"], "dropped");

    let before_recreate = copied_head(&state)?;
    let recreate = Control::Build(3, 0, state.cut);
    assert!(matches!(state.decide(recreate, 1), Decision::Start));
    state.select(recreate, 1)?;
    assert!(state.matches_control(&before_recreate));
    assert!(state.run_step(1, true)?);
    let selected = Control::Activate(3, state.cut);
    state.select(selected, 1)?;
    assert_eq!(state.view()["generation"], json!(3));
    state.check_selected_parent(&before_recreate, "test", 1)?;
    let l = state.lifecycle.as_mut().unwrap();
    l.last.as_mut().unwrap().id = Operation(1);
    l.before.operation = Operation(1);
    state.validate_recovered_head(state.counts())?;
    assert!(
        state
            .check_selected_parent(&before_recreate, "test", 1)
            .is_err()
    );
    Ok(())
}

#[test]
fn retained_receipt_cannot_reconstruct_a_33_row_parent() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = State::new(BOOT.into());
    state.init_lifecycle();
    state.apply(
        &mut hot,
        &tx(
            1,
            (1..=32).map(|id| insert(Row::C(id, "N".into()))).collect(),
        ),
    )?;
    let row = Row::C(32, "N".into());
    state.apply_bound(
        &mut hot,
        &tx(
            2,
            vec![Change {
                old: Some(row.clone()),
                new: Some(row),
                note: None,
            }],
        ),
        BOOT,
        1,
    )?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    cold.receipt.2 = vec![Change {
        old: Some(Row::C(33, "N".into())),
        new: None,
        note: None,
    }];
    assert_eq!(
        cold.validate_recovered_head(cold.counts())
            .unwrap_err()
            .to_string(),
        "receipt parent"
    );
    Ok(())
}

#[test]
fn compacted_terminal_cannot_reuse_an_earlier_owner_revision() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut hot = engine(&plan, &schemas);
    let mut state = seed(&mut hot)?;
    state.set_owner_sequence(2);
    build(&mut state, 2)?;
    let row = Row::O(7, 1, 50);
    let update = Change {
        old: Some(row.clone()),
        new: Some(row),
        note: None,
    };
    state.apply_bound(&mut hot, &tx(2, vec![update.clone(); 32]), BOOT, 1)?;
    assert!(state.pending());
    let prior = copied_head(&state)?;
    state.apply_bound(&mut hot, &tx(3, vec![update.clone()]), BOOT, 1)?;
    assert_eq!(state.status()["reason"], "capacity");
    let at = state.boundary();
    state.apply_bound(&mut hot, &tx(4, vec![update]), BOOT, 1)?;
    let mut cold = copied_head(&state)?;
    cold.validate_recovered_head(cold.counts())?;
    cold.check_selected_parent(&prior, "test", 2)?;
    cold.lifecycle
        .as_mut()
        .unwrap()
        .last
        .as_mut()
        .unwrap()
        .phase = Phase::Cancelled(at, Reason::Operator);
    cold.validate_recovered_head(cold.counts())?;
    assert!(cold.check_selected_parent(&prior, "test", 2).is_err());
    Ok(())
}

#[test]
fn full_width_receipt_and_snapshot_leave_room_for_terminal_control() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut engine = engine(&plan, &schemas);
    let mut s = State::new(BOOT.into());
    s.init_lifecycle();
    let row = |i, c: &str| Row::C(i64::MIN + i, c.repeat(32));
    s.apply(
        &mut engine,
        &tx(1, (0..32).map(|i| insert(row(i, "\u{1}"))).collect()),
    )?;
    let change = |from, to| {
        (0..32)
            .map(|i| Change {
                old: Some(row(i, from)),
                new: Some(row(i, to)),
                note: None,
            })
            .collect()
    };
    s.apply_bound(&mut engine, &tx(2, change("\u{1}", "\u{2}")), BOOT, 1)?;
    build(&mut s, 1)?;
    s.apply_bound(&mut engine, &tx(3, change("\u{2}", "\u{3}")), BOOT, 1)?;
    assert_eq!(s.status()["reason"], "capacity");
    s.select(Control::Build(2, 0, s.cut), 1)?;
    s.control_batch()?;
    s.abort_view(Reason::Operator)?;
    s.control_batch()?;
    Ok(())
}

#[test]
fn delivery_only_revisions_can_precede_and_repeat_before_first_build() {
    let point = Boundary {
        sequence: 1,
        end: SourceEnd(1),
        xid: 0,
    };
    let seed = Lifecycle {
        revision: 1,
        source_revision: 1,
        ..Default::default()
    };
    let mut first = Lifecycle {
        revision: 2,
        source_revision: 1,
        delivery_revision: Some(1),
        before: seed.parent(),
        ..Default::default()
    };
    assert!(first.legal(point));
    let second = Lifecycle {
        revision: 3,
        source_revision: 1,
        delivery_revision: Some(2),
        before: first.parent(),
        ..Default::default()
    };
    assert!(second.legal(point));
    first.delivery_revision = Some(3);
    assert!(!first.legal(point));
}

#[test]
fn delivery_revision_survives_source_advances() {
    let seed = Lifecycle {
        revision: 1,
        source_revision: 1,
        ..Default::default()
    };
    let registered = Lifecycle {
        revision: 2,
        source_revision: 1,
        delivery_revision: Some(1),
        before: seed.parent(),
        ..Default::default()
    };
    let after_input = Lifecycle {
        revision: 3,
        source_revision: 3,
        delivery_revision: Some(1),
        before: registered.parent(),
        ..Default::default()
    };
    assert!(after_input.legal(Boundary {
        sequence: 2,
        end: SourceEnd(2),
        xid: 1,
    }));
    let acknowledged = Lifecycle {
        revision: 4,
        source_revision: 3,
        delivery_revision: Some(2),
        before: after_input.parent(),
        ..Default::default()
    };
    assert!(acknowledged.legal(Boundary {
        sequence: 2,
        end: SourceEnd(2),
        xid: 1,
    }));
}

#[test]
fn delivery_controls_reserve_lifetime_operations_and_separate_finish() {
    let point = Boundary {
        sequence: 3,
        end: SourceEnd(3),
        xid: 2,
    };
    let intent = || Intent {
        id: Operation(2),
        parent: Some(Selected {
            generation: Generation(1),
            plan: Plan::Scan,
        }),
        start: Boundary {
            sequence: 2,
            end: SourceEnd(2),
            xid: 1,
        },
        phase: Phase::Active(point),
        profile_plan: None,
    };
    let before = Parent {
        revision: 6,
        delivery_revision: Some(1),
        operation: Operation(2),
        active: Some(Selected {
            generation: Generation(2),
            plan: Plan::Indexed,
        }),
        pending: false,
    };
    let at_limit = Lifecycle {
        revision: 8,
        source_revision: 3,
        delivery_revision: Some(2),
        before,
        last: Some(intent()),
        ..Default::default()
    };
    assert!(at_limit.legal(point));

    let over_limit = Lifecycle {
        revision: 7,
        source_revision: 3,
        delivery_revision: Some(2),
        before,
        last: Some(intent()),
        ..Default::default()
    };
    assert!(!over_limit.legal(point));
}

#[test]
fn legacy_lifecycle_serialization_omits_delivery_revision() -> Outcome<()> {
    let bytes = serde_json::to_vec(&Lifecycle::default())?;
    assert!(
        !bytes
            .windows(b"delivery_revision".len())
            .any(|window| window == b"delivery_revision")
    );
    Ok(())
}

#[test]
fn delivery_after_inline_capacity_cancellation_keeps_the_fifth_input() -> Outcome<()> {
    crate::native::subscription::test_key();
    let (plan, schemas) = w1g_profile()?;
    let mut e = engine(&plan, &schemas);
    e.filtered = Some(JoinCountEngine::new(&plan, LIMITS).unwrap());
    let mut s = State::new_overlap(BOOT.into(), 5);
    s.init_application(ApplicationQuery::Left);
    s.init_delivery("test")?;
    s.apply(&mut e, &tx(1, vec![insert(Row::C(1, "North".into()))]))?;
    for slot in 0..2 {
        assert!(
            s.delivery_request(
                &format!("grant {slot} 1 1"),
                crate::native::subscription::now()?
            )?
            .1
        );
        s.begin_delivery()?;
        s.control_batch()?;
    }
    build(&mut s, 1)?;
    for lsn in 2..=6 {
        s.apply_bound(
            &mut e,
            &tx(lsn, vec![insert(Row::O(i64::try_from(lsn)?, 1, 1))]),
            BOOT,
            1,
        )?;
    }
    assert_eq!(s.status()["reason"], "capacity");
    let mut prior = copied_head(&s)?;
    prior.remember_sizes(prior.counts());
    for index in 0..2 {
        let (value, changed) = s.delivery_request(
            &format!("sub {index} 0 1 register"),
            crate::native::subscription::now()?,
        )?;
        assert!(changed);
        assert_eq!(value["status"], "registered");
        s.begin_delivery()?;
        s.control_batch()?;
        let (mut cold, sizes): (State, [usize; 3]) = serde_json::from_slice(&s.encode_head()?)?;
        cold.verify_seal(sizes)?;
        cold.remember_sizes(sizes);
        cold.validate_recovered_head(sizes)?;
        cold.check_selected_parent(&prior, "test", 1)?;
        let Some(Phase::Cancelled(_, reason)) = cold
            .lifecycle
            .as_mut()
            .unwrap()
            .last
            .as_mut()
            .map(|r| &mut r.phase)
        else {
            panic!("missing capacity cancellation")
        };
        assert!(*reason == Reason::InputCapacity);
        *reason = Reason::Capacity;
        assert!(cold.validate_recovered_head(sizes).is_err());
    }
    Ok(())
}

#[test]
fn response_window_blocks_even_noncanonical_catalog_commands() {
    for command in [" build 2 1 3", "drop\t2 1 3", "activate 1 3"] {
        assert!(Control::parse(command).unwrap().needs_idle_delivery());
    }
    for command in ["cancel 2", "status"] {
        assert!(!Control::parse(command).unwrap().needs_idle_delivery());
    }
}

#[test]
fn ms148_build_expires_at_twenty_seconds_or_unknown_time() -> Outcome<()> {
    let (plan, schemas) = w1g_profile()?;
    let mut state = seed(&mut engine(&plan, &schemas))?;
    build(&mut state, 3)?;
    let b = state.lifecycle.as_ref().unwrap().pending().unwrap();
    assert!(!b.expired(Some(b.started_ms + 19_999)));
    assert!(b.expired(Some(b.started_ms + 20_000)));
    assert!(b.expired(None));
    Ok(())
}
