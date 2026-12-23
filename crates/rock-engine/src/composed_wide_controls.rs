//! Public composed join wide-fallback resource and locality controls.
use super::*;
use crate::w1_observe::{Control, reset, set_control, snapshot};
use rock_core::{Field, LogicalType};
use std::cell::Cell;

thread_local! { pub(super) static REACHED: Cell<bool> = const { Cell::new(false) }; }
fn schema(id: u64) -> Schema {
    Schema::new(vec![Field {
        id: FieldId(id),
        name: format!("k{id}"),
        data_type: LogicalType::BigInt,
        nullable: false,
    }])
    .unwrap()
}
fn plan() -> (Plan, Schema, Schema) {
    let l = schema(1);
    let r = schema(2);
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(2))],
    )
    .unwrap();
    let p = Plan::filter(
        j,
        Expr::Literal {
            value: Value::Boolean(false),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    (p, l, r)
}
fn row(schema: &Schema, k: i64) -> Row {
    Row::new(schema, vec![Value::BigInt(k)]).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 256,
        state_rows: 1024,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn fallback_limits_reject_before_commit_and_retry() {
    let (p, l, r) = plan();
    let seed = row(&l, 0);
    let a = row(&l, 7);
    let b = row(&r, 7);
    let m = i64::MAX;
    for is_work in [true, false] {
        let high = if is_work { 1_000_000_000 } else { 100_000_000 };
        let trial = |bound| {
            let mut lim = limits();
            if is_work {
                lim.work = bound
            } else {
                lim.bytes = bound
            };
            let Ok(mut e) = JoinEngine::new(&p, lim) else {
                return false;
            };
            if e.apply(Epoch(0), &vec![(seed.clone(), 1)], &vec![])
                .is_err()
            {
                return false;
            }
            e.apply(Epoch(1), &vec![(a.clone(), m)], &vec![(b.clone(), m)])
                .is_ok()
        };
        assert!(trial(high));
        let (mut low, mut hi) = (0, high);
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) { hi = mid } else { low = mid }
        }
        let mut lim = limits();
        if is_work {
            lim.work = low
        } else {
            lim.bytes = low
        };
        let mut e = JoinEngine::new(&p, lim).unwrap();
        e.apply(Epoch(0), &vec![(seed.clone(), 1)], &vec![])
            .unwrap();
        REACHED.with(|v| v.set(false));
        let expected = if is_work {
            Error::WorkLimit
        } else {
            Error::ByteLimit
        };
        assert_eq!(
            e.apply(Epoch(1), &vec![(a.clone(), m)], &vec![(b.clone(), m)]),
            Err(expected)
        );
        assert!(
            REACHED.with(Cell::get),
            "failure did not reach wide fallback"
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(
            e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            e.apply(Epoch(1), &vec![], &vec![(b.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert!(
            e.apply(Epoch(1), &vec![(seed.clone(), -1)], &vec![])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            e.apply(Epoch(2), &vec![(seed.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        eprintln!(
            "fallback {} failure={low} success={hi}",
            if is_work { "work" } else { "bytes" }
        );
    }
}
#[test]
fn fallback_affected_key_work_does_not_scan_unrelated_sources() {
    let (p, l, r) = plan();
    let a = row(&l, 7);
    let b = row(&r, 7);
    let m = i64::MAX;
    let measure = |background, control| {
        let mut e = JoinEngine::new(&p, limits()).unwrap();
        let rows: Vec<_> = (0..background).map(|i| (row(&l, 1000 + i), 1)).collect();
        e.apply(Epoch(0), &rows, &vec![]).unwrap();
        set_control(control);
        reset();
        REACHED.with(|v| v.set(false));
        let allocation = allocation_counter::measure(|| {
            assert!(
                e.apply(Epoch(1), &vec![(a.clone(), m)], &vec![(b.clone(), m)])
                    .unwrap()
                    .is_empty()
            );
        });
        assert!(REACHED.with(Cell::get));
        let count = snapshot();
        set_control(Control::Indexed);
        (
            e.last_work,
            count.visits,
            count.copied_bytes,
            allocation.bytes_total,
        )
    };
    let results: Vec<_> = [1, 10, 100]
        .into_iter()
        .map(|n| measure(n, Control::Indexed))
        .collect();
    eprintln!("wide fallback indexed 1/10/100 {results:?}");
    for (max_rows, actual) in [(10, results[1]), (100, results[2])] {
        assert!(actual.0 <= crate::join::probe_work_ceiling(results[0].0, max_rows));
        assert_eq!(actual.1, results[0].1);
        assert_eq!(actual.2, results[0].2);
        assert!(actual.3 <= results[0].3 + 8192);
    }
    let scan = measure(100, Control::Scan);
    let copy = measure(100, Control::Copy);
    eprintln!("wide fallback synthetic scan {scan:?}, copy {copy:?}");
    assert!(
        scan.1 > results[2].1 + 50,
        "scan control must exceed visit bound"
    );
    assert!(
        copy.3 > results[2].3 + 1000,
        "copy control must exceed allocated-volume bound"
    );
}
