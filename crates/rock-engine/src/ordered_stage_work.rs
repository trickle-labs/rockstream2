//! Complete ordered-stage COUNT epochs; synthetic scan/copy controls.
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
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::project(
        j,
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
    let p = Plan::filter(
        p,
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    (
        Plan::count(
            p,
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
fn lim() -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 1000,
        output_rows: 8,
        bytes: 10_000_000,
        work: 1_000_000_000,
    }
}
fn row(s: &Schema, k: i64, id: i64) -> Row {
    Row::new(s, vec![Value::BigInt(k), Value::BigInt(id)]).unwrap()
}
fn result(p: &Plan, k: i64, n: i64) -> Row {
    Row::new(p.schema(), vec![Value::BigInt(k), Value::BigInt(n)]).unwrap()
}
fn run(background: usize, control: Control) -> [(usize, usize, u64); 3] {
    let (p, l, r) = fixture();
    let mut e = JoinCountEngine::new(&p, lim()).unwrap();
    for i in 0..background {
        e.apply(
            Epoch(i as u64),
            &vec![(row(&l, i as i64, 1), 1)],
            &vec![(row(&r, i as i64, 1), 1)],
        )
        .unwrap();
    }
    let k = 1000;
    let a = vec![(row(&l, k, 1), 1)];
    let b = vec![(row(&r, k, 1), 1)];
    let one = result(&p, k, 1);
    let two = result(&p, k, 2);
    set_control(control);
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64), &a, &b).unwrap();
    });
    let first = (e.last_work, snapshot().visits, alloc.bytes_total);
    assert_eq!(e.output(), &[(one.clone(), 1)]);
    let update = vec![(row(&r, k, 2), 1)];
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64 + 1), &vec![], &update)
            .unwrap();
    });
    let second = (e.last_work, snapshot().visits, alloc.bytes_total);
    assert_eq!(e.output(), &[(one, -1), (two.clone(), 1)]);
    let remove_l = vec![(row(&l, k, 1), -1)];
    let remove_r = vec![(row(&r, k, 1), -1), (row(&r, k, 2), -1)];
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64 + 2), &remove_l, &remove_r)
            .unwrap();
    });
    let third = (e.last_work, snapshot().visits, alloc.bytes_total);
    set_control(Control::Indexed);
    assert_eq!(e.output(), &[(two, -1)]);
    [first, second, third]
}
#[test]
fn fixed_delta_insert_update_drain_and_negative_controls() {
    const MAX_UNRELATED_ALLOCATION: u64 = 4096;
    let base = run(1, Control::Indexed);
    for n in [10, 100] {
        let observed = run(n, Control::Indexed);
        eprintln!("indexed n={n}: {observed:?}");
        for (a, b) in base.iter().zip(observed) {
            assert!(b.0 <= crate::join::probe_work_ceiling(a.0, n));
            assert_eq!(a.1, b.1);
            assert!(b.2 <= a.2 + MAX_UNRELATED_ALLOCATION);
        }
    }
    let s = run(100, Control::Scan);
    let c = run(100, Control::Copy);
    let gs = run(100, Control::AggregateScan);
    let gc = run(100, Control::AggregateCopy);
    eprintln!(
        "ordered COUNT indexed={base:?} source_scan={s:?} source_copy={c:?} group_scan={gs:?} group_copy={gc:?}"
    );
    for ((((a, s), c), gs), gc) in base.iter().zip(s).zip(c).zip(gs).zip(gc) {
        assert!(s.1 > a.1 + 50);
        assert!(c.2 > a.2 + MAX_UNRELATED_ALLOCATION);
        assert!(gs.1 > a.1 + 50);
        assert!(gc.2 > a.2 + MAX_UNRELATED_ALLOCATION);
    }
}
#[test]
fn true_fanout_increases_work_and_keeps_exact_output() {
    let (p, l, r) = fixture();
    let mut observed = Vec::new();
    for n in [1usize, 10, 100] {
        let mut e = JoinCountEngine::new(&p, lim()).unwrap();
        for i in 0..n {
            assert!(
                e.apply(Epoch(i as u64), &vec![], &vec![(row(&r, 1, i as i64), 1)])
                    .unwrap()
                    .is_empty()
            );
        }
        let key = row(&l, 1, 1);
        reset();
        e.apply(Epoch(n as u64), &vec![(key.clone(), 1)], &vec![])
            .unwrap();
        observed.push((snapshot().matches, e.last_work));
        let expected = result(&p, 1, n as i64);
        assert_eq!(e.output(), &[(expected.clone(), 1)]);
        e.apply(Epoch(n as u64 + 1), &vec![(key, -1)], &vec![])
            .unwrap();
        assert_eq!(e.output(), &[(expected, -1)]);
    }
    assert_eq!([observed[0].0, observed[1].0, observed[2].0], [1, 10, 100]);
    assert!(observed[0].1 < observed[1].1 && observed[1].1 < observed[2].1);
}
