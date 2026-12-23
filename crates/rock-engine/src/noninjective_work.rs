//! Complete public-epoch work controls for lossy joined input roles.
use super::*;
use crate::w1_observe::{Control, Counts, reset, set_control, snapshot};
use rock_algebra::Projection;
use rock_core::{Field, LogicalType, Value};
use std::collections::BTreeMap;

fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    }
}
pub(crate) fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
            field(3, LogicalType::Boolean),
        ])
        .unwrap(),
        Schema::new(vec![field(5, LogicalType::BigInt)]).unwrap(),
    )
}
pub(crate) fn plan(l: &Schema, r: &Schema) -> Plan {
    let filtered = Plan::filter(
        Plan::source(RelationId(1), l.clone()),
        Expr::Column(FieldId(3)),
    )
    .unwrap();
    let projected = Plan::project(
        filtered,
        vec![Projection {
            id: FieldId(4),
            name: "k".into(),
            expr: Expr::Column(FieldId(1)),
        }],
    )
    .unwrap();
    Plan::inner_join(
        projected,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(4), FieldId(5))],
    )
    .unwrap()
}
pub(crate) fn left(s: &Schema, id: i64, enabled: bool) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(7), Value::BigInt(id), Value::Boolean(enabled)],
    )
    .unwrap()
}
pub(crate) fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 512,
        output_rows: 32,
        bytes: 20_000_000,
        work: 100_000_000,
    }
}
#[derive(Clone, Copy, Debug)]
struct Measurement {
    counts: Counts,
    work: usize,
    allocated: u64,
}
fn measure(
    e: &mut JoinEngine<'_>,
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
    let p = plan(&l, &r);
    let mut e = JoinEngine::new(&p, limits()).unwrap();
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
    let expected = Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(7)]).unwrap();
    let mut bag = BTreeMap::new();
    let one = measure(
        &mut e,
        Epoch(background as u64 + 1),
        &vec![(target.clone(), 1)],
        &vec![],
        control,
    );
    add(&mut bag, &e.output);
    assert_eq!(bag, BTreeMap::from([(expected, 1)]));
    let two = measure(
        &mut e,
        Epoch(background as u64 + 2),
        &vec![(target, -1)],
        &vec![],
        control,
    );
    add(&mut bag, &e.output);
    assert!(bag.is_empty());
    [one, two]
}
#[test]
fn public_epoch_excluded_ladder_with_scan_and_copy_controls() {
    let baseline = excluded(1, Control::Indexed);
    for n in [10, 100] {
        let next = excluded(n, Control::Indexed);
        for (a, b) in baseline.iter().zip(next) {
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
    for ((a, s), c) in baseline.iter().zip(scan).zip(copy) {
        assert!(s.counts.visits > a.counts.visits + 50);
        assert!(c.allocated > a.allocated + 8192);
    }
    eprintln!("public lossy epoch indexed={baseline:?} scan={scan:?} copy={copy:?}");
}
#[test]
fn actual_fanout_increases_pair_visits() {
    let mut measurements = Vec::new();
    for n in [1usize, 10, 100] {
        let (l, r) = schemas();
        let p = plan(&l, &r);
        let mut e = JoinEngine::new(&p, limits()).unwrap();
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
        let expected = Row::new(p.schema(), vec![Value::BigInt(7), Value::BigInt(7)]).unwrap();
        assert_eq!(e.output, &[(expected.clone(), n as i64)]);
        let drain = measure(
            &mut e,
            Epoch(n as u64 + 1),
            &vec![],
            &vec![(y, -1)],
            Control::Indexed,
        );
        assert_eq!(e.output, &[(expected, -(n as i64))]);
        assert_eq!(drain.counts.matches, n);
        measurements.push(m.counts.matches);
    }
    assert_eq!(measurements, [1, 10, 100]);
}
