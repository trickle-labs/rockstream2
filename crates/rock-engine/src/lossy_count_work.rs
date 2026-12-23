//! Public complete join-to-COUNT epoch work and allocation controls.
use super::*;
use crate::join::noninjective_work::{left, limits, plan, schemas};
use crate::w1_observe::{Control, Counts, reset, set_control, snapshot};
use rock_algebra::Expr;
use rock_core::{FieldId, Value};
use std::collections::BTreeMap;
#[derive(Clone, Copy, Debug)]
struct Measurement {
    counts: Counts,
    work: usize,
    allocated: u64,
}
fn measure(
    e: &mut JoinCountEngine<'_>,
    epoch: Epoch,
    left: &Vec<(Row, i64)>,
    right: &Vec<(Row, i64)>,
    control: Control,
) -> Measurement {
    set_control(control);
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply(epoch, left, right).unwrap();
    });
    let m = Measurement {
        counts: snapshot(),
        work: e.last_work,
        allocated: alloc.bytes_total,
    };
    set_control(Control::Indexed);
    m
}
fn add(bag: &mut BTreeMap<Row, i64>, delta: &[(Row, i64)]) {
    for (row, n) in delta {
        *bag.entry(row.clone()).or_default() += n;
    }
    bag.retain(|_, n| *n != 0);
}
fn excluded(background: usize, control: Control) -> [Measurement; 2] {
    let (l, r) = schemas();
    let joined = plan(&l, &r);
    let p = Plan::count(
        joined,
        vec![FieldId(4)],
        Some(Expr::Column(FieldId(4))),
        FieldId(9),
        "n".into(),
    )
    .unwrap();
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    for i in 0..background {
        assert!(
            e.apply(
                Epoch(i as u64),
                &vec![(left(&l, 1000 + i as i64, false), 1)],
                &vec![]
            )
            .unwrap()
            .is_empty()
        );
    }
    let target = left(&l, 1, true);
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    assert!(
        e.apply(Epoch(background as u64), &vec![], &vec![(y, 1)])
            .unwrap()
            .is_empty()
    );
    let expected = Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(1)]).unwrap();
    let one = measure(
        &mut e,
        Epoch(background as u64 + 1),
        &vec![(target.clone(), 1)],
        &vec![],
        control,
    );
    add(&mut bag, e.output());
    assert_eq!(bag, BTreeMap::from([(expected, 1)]));
    let two = measure(
        &mut e,
        Epoch(background as u64 + 2),
        &vec![(target, -1)],
        &vec![],
        control,
    );
    add(&mut bag, e.output());
    assert!(bag.is_empty());
    [one, two]
}
#[test]
fn public_join_count_excluded_ladder_and_negative_controls() {
    let base = excluded(1, Control::Indexed);
    for n in [10, 100] {
        for (a, b) in base.iter().zip(excluded(n, Control::Indexed)) {
            assert!(b.work <= crate::join::probe_work_ceiling(a.work, n));
            assert_eq!(a.counts.visits, b.counts.visits);
            assert_eq!(a.counts.probes, b.counts.probes);
            assert_eq!(a.counts.matches, b.counts.matches);
            assert_eq!(a.counts.copied_bytes, b.counts.copied_bytes);
            assert!(b.allocated <= a.allocated + 8192);
        }
    }
    let scan = excluded(100, Control::Scan);
    let copy = excluded(100, Control::Copy);
    for ((a, s), c) in base.iter().zip(scan).zip(copy) {
        assert!(s.counts.visits > a.counts.visits + 50);
        assert!(c.allocated > a.allocated + 8192);
    }
    eprintln!("public lossy COUNT indexed={base:?} scan={scan:?} copy={copy:?}");
}
#[test]
fn true_fanout_increases_join_count_work() {
    let mut visits = Vec::new();
    for n in [1usize, 10, 100] {
        let (l, r) = schemas();
        let p = Plan::count(
            plan(&l, &r),
            vec![FieldId(4)],
            Some(Expr::Column(FieldId(4))),
            FieldId(9),
            "n".into(),
        )
        .unwrap();
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        for i in 0..n {
            assert!(
                e.apply(
                    Epoch(i as u64),
                    &vec![(left(&l, i as i64, true), 1)],
                    &vec![]
                )
                .unwrap()
                .is_empty()
            );
        }
        let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
        let m = measure(
            &mut e,
            Epoch(n as u64),
            &vec![],
            &vec![(y.clone(), 1)],
            Control::Indexed,
        );
        let expected =
            Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(n as i64)]).unwrap();
        assert_eq!(e.output(), &[(expected.clone(), 1)]);
        let d = measure(
            &mut e,
            Epoch(n as u64 + 1),
            &vec![],
            &vec![(y, -1)],
            Control::Indexed,
        );
        assert_eq!(e.output(), &[(expected, -1)]);
        assert_eq!(d.counts.matches, n);
        visits.push(m.counts.matches);
    }
    assert_eq!(visits, [1, 10, 100]);
}
