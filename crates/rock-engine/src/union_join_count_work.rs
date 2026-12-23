//! Complete public UNION-join-count epochs and synthetic scan/copy controls.
use super::*;
use crate::w1_observe::{Control, Counts, reset, set_control, snapshot};
use rock_algebra::{Expr, Projection};
use rock_core::{Field, FieldId, LogicalType, Schema, Value};

fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
            field(3, LogicalType::Boolean),
        ])
        .unwrap(),
        Schema::new(vec![
            field(4, LogicalType::BigInt),
            field(5, LogicalType::BigInt),
        ])
        .unwrap(),
    )
}
fn plan(r: &Schema, s: &Schema) -> Plan {
    let projection = |input, out, field| {
        Plan::project(
            input,
            vec![Projection {
                id: FieldId(out),
                name: "k".into(),
                expr: Expr::Column(FieldId(field)),
            }],
        )
        .unwrap()
    };
    let filtered = Plan::filter(
        Plan::source(RelationId(1), r.clone()),
        Expr::Column(FieldId(3)),
    )
    .unwrap();
    let union = Plan::union_all(
        projection(filtered, 11, 1),
        projection(Plan::source(RelationId(2), s.clone()), 21, 4),
    )
    .unwrap();
    let right = projection(Plan::source(RelationId(2), s.clone()), 31, 4);
    let joined = Plan::inner_join(union, right, vec![(FieldId(11), FieldId(31))]).unwrap();
    Plan::count(joined, vec![], None, FieldId(40), "n".into()).unwrap()
}
fn bounds() -> Limits {
    Limits {
        input_rows: 128,
        state_rows: 512,
        output_rows: 128,
        bytes: 100_000_000,
        work: 2_000_000_000,
    }
}
fn rr(s: &Schema, id: i64, pass: bool) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(7), Value::BigInt(id), Value::Boolean(pass)],
    )
    .unwrap()
}
fn sr(s: &Schema, id: i64) -> Row {
    Row::new(s, vec![Value::BigInt(7), Value::BigInt(id)]).unwrap()
}
#[derive(Clone, Copy, Debug)]
struct Measurement {
    counts: Counts,
    work: usize,
    allocated: u64,
}
fn run(background: usize, control: Control) -> [Measurement; 2] {
    let (r, s) = schemas();
    let p = plan(&r, &s);
    let mut engine = JoinCountEngine::new(&p, bounds()).unwrap();
    let empty = vec![];
    for i in 0..background {
        let x = vec![(rr(&r, i as i64, false), 1)];
        assert!(
            engine
                .apply_sources(
                    Epoch(i as u64),
                    &[(RelationId(1), &x), (RelationId(2), &empty)]
                )
                .unwrap()
                .is_empty()
        );
    }
    let sb = vec![(sr(&s, 1), 1)];
    engine
        .apply_sources(
            Epoch(background as u64),
            &[(RelationId(1), &empty), (RelationId(2), &sb)],
        )
        .unwrap();
    let target = rr(&r, 10000, true);
    let one = Row::new(p.schema(), vec![Value::BigInt(1)]).unwrap();
    let two = Row::new(p.schema(), vec![Value::BigInt(2)]).unwrap();
    let mut result = Vec::new();
    for (offset, weight) in [(1, 1), (2, -1)] {
        let batch = vec![(target.clone(), weight)];
        let expected = if weight == 1 {
            vec![(one.clone(), -1), (two.clone(), 1)]
        } else {
            vec![(two.clone(), -1), (one.clone(), 1)]
        };
        set_control(control);
        reset();
        let alloc = allocation_counter::measure(|| {
            engine
                .apply_sources(
                    Epoch(background as u64 + offset),
                    &[(RelationId(1), &batch), (RelationId(2), &empty)],
                )
                .unwrap();
        });
        assert_eq!(engine.output(), expected);
        result.push(Measurement {
            counts: snapshot(),
            work: engine.last_work,
            allocated: alloc.bytes_total,
        });
        set_control(Control::Indexed);
    }
    result.try_into().unwrap()
}
#[test]
fn excluded_role_ladder_and_synthetic_scan_copy_controls() {
    let base = run(1, Control::Indexed);
    for n in [10, 100] {
        for (a, b) in base.iter().zip(run(n, Control::Indexed)) {
            assert!(b.work <= crate::join::probe_work_ceiling(a.work, n));
            assert_eq!(a.counts.visits, b.counts.visits);
            assert_eq!(a.counts.probes, b.counts.probes);
            assert_eq!(a.counts.matches, b.counts.matches);
            assert_eq!(a.counts.copied_bytes, b.counts.copied_bytes);
            assert!(b.allocated <= a.allocated + 8192);
        }
    }
    let scan = run(100, Control::Scan);
    let copy = run(100, Control::Copy);
    for ((a, s), c) in base.iter().zip(scan).zip(copy) {
        assert!(s.counts.visits > a.counts.visits + 50);
        assert!(c.allocated > a.allocated + 8192);
    }
    eprintln!("union join count public indexed={base:?} scan={scan:?} copy={copy:?}");
}

#[test]
fn true_join_fanout_increases_actual_work() {
    let mut measured = Vec::new();
    for n in [1usize, 10, 100] {
        let (r, s) = schemas();
        let p = plan(&r, &s);
        let mut engine = JoinCountEngine::new(&p, bounds()).unwrap();
        let empty = vec![];
        for i in 0..n {
            let batch = vec![(sr(&s, i as i64), 1)];
            engine
                .apply_sources(
                    Epoch(i as u64),
                    &[(RelationId(1), &empty), (RelationId(2), &batch)],
                )
                .unwrap();
        }
        let target_row = rr(&r, 10000, true);
        let target = vec![(target_row.clone(), 1)];
        let old = Row::new(p.schema(), vec![Value::BigInt((n * n) as i64)]).unwrap();
        let new = Row::new(p.schema(), vec![Value::BigInt((n * n + n) as i64)]).unwrap();
        reset();
        assert_eq!(
            engine
                .apply_sources(
                    Epoch(n as u64),
                    &[(RelationId(1), &target), (RelationId(2), &empty)]
                )
                .unwrap(),
            &[(old.clone(), -1), (new.clone(), 1)]
        );
        measured.push((snapshot().matches, engine.last_work));
        let drain = vec![(target_row, -1)];
        assert_eq!(
            engine
                .apply_sources(
                    Epoch(n as u64 + 1),
                    &[(RelationId(1), &drain), (RelationId(2), &empty)]
                )
                .unwrap(),
            &[(new, -1), (old, 1)]
        );
    }
    assert!(measured[0].0 < measured[1].0 && measured[1].0 < measured[2].0);
    assert!(measured[0].1 < measured[1].1 && measured[1].1 < measured[2].1);
    eprintln!("true fanout matches/work: {measured:?}");
}
