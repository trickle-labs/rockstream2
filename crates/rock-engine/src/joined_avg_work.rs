//! Public joined AVG complete epochs; test-only synthetic scans/copies.
use super::*;
use crate::w1_observe::{Control, reset, set_control, snapshot};
use rock_algebra::Plan;
use rock_core::{
    Field, FieldId, LogicalType, Schema,
    decimal::{Decimal, DecimalType},
};

fn fixture() -> (Plan, Schema, Schema) {
    let f = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    };
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![f(1, LogicalType::BigInt), f(2, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        f(3, LogicalType::BigInt),
        f(4, LogicalType::BigInt),
        f(5, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    (
        Plan::avg_decimal(j, vec![FieldId(2)], FieldId(5), FieldId(6), "avg".into()).unwrap(),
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
fn l(s: &Schema, k: i64) -> Row {
    Row::new(s, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap()
}
fn r(s: &Schema, k: i64, id: i64, v: i128) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(k),
            Value::BigInt(id),
            Value::Decimal(Decimal::new(DecimalType::new(8, 2).unwrap(), v).unwrap()),
        ],
    )
    .unwrap()
}
fn show(e: &JoinAvgEngine<'_>) -> Vec<(String, i64)> {
    e.output()
        .iter()
        .map(|(row, w)| {
            let [Value::BigInt(g), Value::Numeric(v)] = row.values() else {
                panic!("AVG")
            };
            (format!("{g}:{}:{}", v, v.scale()), w)
        })
        .collect()
}
fn run(background: usize, control: Control) -> [(usize, usize, u64); 3] {
    let (p, left, right) = fixture();
    let mut e = JoinAvgEngine::new(&p, lim()).unwrap();
    for i in 0..background {
        e.apply(
            Epoch(i as u64),
            &vec![(l(&left, i as i64), 1)],
            &vec![(r(&right, i as i64, 0, 200), 1)],
        )
        .unwrap();
    }
    let k = 1000;
    let left_add = vec![(l(&left, k), 1)];
    let right_add = vec![(r(&right, k, 0, 200), 1)];
    set_control(control);
    reset();
    let a = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64), &left_add, &right_add)
            .unwrap();
    });
    let first = (e.0.last_work(), snapshot().visits, a.bytes_total);
    assert_eq!(show(&e), vec![("1000:2.0000000000000000:16".into(), 1)]);
    let more = vec![(r(&right, k, 1, 400), 1)];
    reset();
    let a = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64 + 1), &vec![], &more)
            .unwrap();
    });
    let second = (e.0.last_work(), snapshot().visits, a.bytes_total);
    assert_eq!(
        show(&e),
        vec![
            ("1000:2.0000000000000000:16".into(), -1),
            ("1000:3.0000000000000000:16".into(), 1)
        ]
    );
    let remove_l = vec![(l(&left, k), -1)];
    let remove_r = vec![(r(&right, k, 0, 200), -1), (r(&right, k, 1, 400), -1)];
    reset();
    let a = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64 + 2), &remove_l, &remove_r)
            .unwrap();
    });
    let third = (e.0.last_work(), snapshot().visits, a.bytes_total);
    set_control(Control::Indexed);
    assert_eq!(show(&e), vec![("1000:3.0000000000000000:16".into(), -1)]);
    [first, second, third]
}
#[test]
fn fixed_delta_insert_update_and_drain_ignore_unrelated_state() {
    let base = run(1, Control::Indexed);
    for n in [10, 100] {
        for (a, b) in base.iter().zip(run(n, Control::Indexed)) {
            assert!(b.0 <= crate::join::probe_work_ceiling(a.0, n));
            assert_eq!(a.1, b.1);
            assert!(b.2 <= a.2 + 8192);
        }
    }
    let s = run(100, Control::Scan);
    let c = run(100, Control::Copy);
    let gs = run(100, Control::AggregateScan);
    let gc = run(100, Control::AggregateCopy);
    for ((((a, s), c), gs), gc) in base.iter().zip(s).zip(c).zip(gs).zip(gc) {
        assert!(s.1 > a.1 + 50);
        assert!(c.2 > a.2 + 8192);
        assert!(gs.1 > a.1 + 50);
        assert!(gc.2 > a.2 + 8192);
    }
    eprintln!(
        "joined AVG indexed={base:?} source_scan={s:?} source_copy={c:?} group_scan={gs:?} group_copy={gc:?}"
    );
}
#[test]
fn true_fanout_increases_work_and_preserves_avg() {
    let (p, left, right) = fixture();
    let mut observed = Vec::new();
    for n in [1usize, 10, 100] {
        let mut e = JoinAvgEngine::new(&p, lim()).unwrap();
        for i in 0..n {
            assert!(
                e.apply(
                    Epoch(i as u64),
                    &vec![],
                    &vec![(r(&right, 1, i as i64, 200), 1)]
                )
                .unwrap()
                .is_empty()
            );
        }
        let key = l(&left, 1);
        reset();
        e.apply(Epoch(n as u64), &vec![(key.clone(), 1)], &vec![])
            .unwrap();
        observed.push((snapshot().matches, e.0.last_work()));
        assert_eq!(show(&e), vec![("1:2.0000000000000000:16".into(), 1)]);
        e.apply(Epoch(n as u64 + 1), &vec![(key, -1)], &vec![])
            .unwrap();
        assert_eq!(show(&e), vec![("1:2.0000000000000000:16".into(), -1)]);
    }
    assert_eq!([observed[0].0, observed[1].0, observed[2].0], [1, 10, 100]);
    assert!(observed[0].1 < observed[1].1 && observed[1].1 < observed[2].1);
}
