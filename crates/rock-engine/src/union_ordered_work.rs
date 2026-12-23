//! Public staged UNION-join epochs and synthetic full-state controls.
use super::*;
use crate::w1_observe::{Control, reset, set_control, snapshot};
use rock_algebra::{Expr, Projection};
use rock_core::{Field, FieldId, LogicalType, Schema, Value};
fn fixture() -> (Plan, Schema, Schema) {
    let field = |id| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    };
    let l = Schema::new(vec![field(1), field(2)]).unwrap();
    let r = Schema::new(vec![field(3), field(4)]).unwrap();
    let src = Plan::source(RelationId(1), l.clone());
    let union = Plan::union_all(src.clone(), src).unwrap();
    let join = Plan::inner_join(
        union,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let project = Plan::project(
        join,
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(4)),
            },
        ],
    )
    .unwrap();
    (
        Plan::count(
            project,
            vec![FieldId(11)],
            Some(Expr::Column(FieldId(12))),
            FieldId(20),
            "n".into(),
        )
        .unwrap(),
        l,
        r,
    )
}
fn row(s: &Schema, k: i64, id: i64) -> Row {
    Row::new(s, vec![Value::BigInt(k), Value::BigInt(id)]).unwrap()
}
fn output(p: &Plan, k: i64, n: i64) -> Row {
    Row::new(p.schema(), vec![Value::BigInt(k), Value::BigInt(n)]).unwrap()
}
fn run(background: usize, control: Control) -> [(usize, usize, u64); 3] {
    let (p, l, r) = fixture();
    let limits = Limits {
        input_rows: 8,
        state_rows: 1500,
        output_rows: 8,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    for i in 0..background {
        let a = vec![(row(&l, i as i64, 1), 1)];
        let b = vec![(row(&r, i as i64, 1), 1)];
        e.apply_sources(Epoch(i as u64), &[(RelationId(1), &a), (RelationId(2), &b)])
            .unwrap();
    }
    let a = vec![(row(&l, 1000, 1), 1)];
    let b = vec![(row(&r, 1000, 1), 1)];
    let empty = vec![];
    let more = vec![(row(&r, 1000, 2), 1)];
    let da = vec![(row(&l, 1000, 1), -1)];
    let db = vec![(row(&r, 1000, 1), -1), (row(&r, 1000, 2), -1)];
    let two = output(&p, 1000, 2);
    let four = output(&p, 1000, 4);
    set_control(control);
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply_sources(
            Epoch(background as u64),
            &[(RelationId(1), &a), (RelationId(2), &b)],
        )
        .unwrap();
    });
    let first = (e.last_work, snapshot().visits, alloc.bytes_total);
    assert_eq!(e.output(), &[(two.clone(), 1)]);
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply_sources(
            Epoch(background as u64 + 1),
            &[(RelationId(1), &empty), (RelationId(2), &more)],
        )
        .unwrap();
    });
    let second = (e.last_work, snapshot().visits, alloc.bytes_total);
    assert_eq!(e.output(), &[(two, -1), (four.clone(), 1)]);
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply_sources(
            Epoch(background as u64 + 2),
            &[(RelationId(1), &da), (RelationId(2), &db)],
        )
        .unwrap();
    });
    let third = (e.last_work, snapshot().visits, alloc.bytes_total);
    set_control(Control::Indexed);
    assert_eq!(e.output(), &[(four, -1)]);
    [first, second, third]
}
#[test]
fn fixed_delta_and_full_state_controls() {
    let base = run(1, Control::Indexed);
    for n in [10, 100] {
        let actual = run(n, Control::Indexed);
        eprintln!("indexed {n}: {actual:?}");
        for (a, b) in base.iter().zip(actual) {
            assert!(b.0 <= crate::join::probe_work_ceiling(a.0, n));
            assert_eq!(a.1, b.1);
            assert!(b.2 <= a.2 + 4096);
        }
    }
    let scan = run(100, Control::Scan);
    let copy = run(100, Control::Copy);
    let group_scan = run(100, Control::AggregateScan);
    let group_copy = run(100, Control::AggregateCopy);
    eprintln!(
        "base={base:?} scan={scan:?} copy={copy:?} group_scan={group_scan:?} group_copy={group_copy:?}"
    );
    for ((((a, s), c), gs), gc) in base
        .iter()
        .zip(scan)
        .zip(copy)
        .zip(group_scan)
        .zip(group_copy)
    {
        assert!(s.1 > a.1 + 50);
        assert!(c.2 > a.2 + 4096);
        assert!(gs.1 > a.1 + 50);
        assert!(gc.2 > a.2 + 4096);
    }
}

#[test]
fn true_fanout_increases_work() {
    let (p, l, r) = fixture();
    let limits = Limits {
        input_rows: 8,
        state_rows: 1500,
        output_rows: 8,
        bytes: 10_000_000,
        work: 1_000_000_000,
    };
    let mut measurements = Vec::new();
    for n in [1usize, 10, 100] {
        let mut e = JoinCountEngine::new(&p, limits).unwrap();
        let empty = vec![];
        for i in 0..n {
            let b = vec![(row(&r, 7, i as i64), 1)];
            assert!(
                e.apply_sources(
                    Epoch(i as u64),
                    &[(RelationId(1), &empty), (RelationId(2), &b)]
                )
                .unwrap()
                .is_empty()
            );
        }
        let a = vec![(row(&l, 7, 1), 1)];
        reset();
        let expected = output(&p, 7, 2 * n as i64);
        assert_eq!(
            e.apply_sources(
                Epoch(n as u64),
                &[(RelationId(1), &a), (RelationId(2), &empty)]
            )
            .unwrap(),
            &[(expected.clone(), 1)]
        );
        measurements.push((snapshot().matches, e.last_work));
        let retract = vec![(row(&l, 7, 1), -1)];
        assert_eq!(
            e.apply_sources(
                Epoch(n as u64 + 1),
                &[(RelationId(1), &retract), (RelationId(2), &empty)]
            )
            .unwrap(),
            &[(expected, -1)]
        );
    }
    assert_eq!(
        [measurements[0].0, measurements[1].0, measurements[2].0],
        [2, 20, 200]
    );
    assert!(measurements[0].1 < measurements[1].1 && measurements[1].1 < measurements[2].1);
}
