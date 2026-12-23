//! Complete direct joined SUM epoch locality control; synthetic scan/copy mutants.
use super::*;
use crate::w1_observe::{Control, reset, set_control, snapshot};
use rock_core::{
    Field, FieldId, LogicalType, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn types() -> [LogicalType; 4] {
    [
        LogicalType::Decimal(DecimalType::new(8, 2).unwrap()),
        LogicalType::BigInt,
        LogicalType::SmallInt,
        LogicalType::Integer,
    ]
}
fn argument(ty: LogicalType, n: i64) -> Value {
    match ty {
        LogicalType::Decimal(decimal) => {
            Value::Decimal(Decimal::new(decimal, i128::from(n)).unwrap())
        }
        LogicalType::BigInt => Value::BigInt(n),
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(n).unwrap()),
        LogicalType::Integer => Value::Integer(i32::try_from(n).unwrap()),
        _ => unreachable!(),
    }
}
fn sum_value(ty: LogicalType, n: i64) -> Value {
    if matches!(ty, LogicalType::SmallInt | LogicalType::Integer) {
        Value::BigInt(n)
    } else {
        Value::Numeric(
            rock_core::scaled_numeric::ScaledNumeric::new(
                arrow_buffer::i256::from(n),
                if matches!(ty, LogicalType::Decimal(_)) {
                    2
                } else {
                    0
                },
            )
            .unwrap(),
        )
    }
}
fn run(background: usize, control: Control, ty: LogicalType) -> [(usize, usize, u64); 3] {
    let field = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    };
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![field(3, LogicalType::BigInt), field(4, ty)]).unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = if !matches!(ty, LogicalType::Decimal(_)) {
        Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap()
    } else {
        Plan::sum_decimal(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap()
    };
    let limits = Limits {
        input_rows: 8,
        state_rows: 1000,
        output_rows: 8,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let right = |k| Row::new(&r, vec![Value::BigInt(k), argument(ty, 200)]).unwrap();
    for i in 0..background {
        e.apply(
            Epoch(i as u64),
            &vec![(left(i as i64), 1)],
            &vec![(right(i as i64), 1)],
        )
        .unwrap();
    }
    let k = 1000;
    let batch = vec![(left(k), 1)];
    let other = vec![(right(k), 1)];
    set_control(control);
    reset();
    let allocations = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64), &batch, &other).unwrap();
    });
    let counts = snapshot();
    let work = e.last_work;
    let first = (work, counts.visits, allocations.bytes_total);
    let expected = Row::new(p.schema(), vec![Value::BigInt(k), sum_value(ty, 200)]).unwrap();
    assert_eq!(e.output(), &[(expected.clone(), 1)]);
    let expected_updated =
        Row::new(p.schema(), vec![Value::BigInt(k), sum_value(ty, 400)]).unwrap();
    let update = vec![(right(k), 1)];
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64 + 1), &vec![], &update)
            .unwrap();
    });
    let second = (e.last_work, snapshot().visits, alloc.bytes_total);
    assert_eq!(
        e.output(),
        &[(expected.clone(), -1), (expected_updated.clone(), 1)]
    );
    let remove_left = vec![(left(k), -1)];
    let remove_right = vec![(right(k), -2)];
    reset();
    let alloc = allocation_counter::measure(|| {
        e.apply(Epoch(background as u64 + 2), &remove_left, &remove_right)
            .unwrap();
    });
    let third = (e.last_work, snapshot().visits, alloc.bytes_total);
    set_control(Control::Indexed);
    assert_eq!(e.output(), &[(expected_updated, -1)]);
    [first, second, third]
}
#[test]
fn fixed_delta_ignores_unrelated_state_and_detects_scans() {
    for ty in types() {
        let base = run(1, Control::Indexed, ty);
        for n in [10, 100] {
            for (a, observed) in base.iter().zip(run(n, Control::Indexed, ty)) {
                assert!(observed.0 <= crate::join::probe_work_ceiling(a.0, n));
                assert_eq!(a.1, observed.1);
                assert!(observed.2 <= a.2 + 8192);
            }
        }
        let scan = run(100, Control::Scan, ty);
        let copy = run(100, Control::Copy, ty);
        let group_scan = run(100, Control::AggregateScan, ty);
        let group_copy = run(100, Control::AggregateCopy, ty);
        for ((((a, s), c), gs), gc) in base
            .iter()
            .zip(scan)
            .zip(copy)
            .zip(group_scan)
            .zip(group_copy)
        {
            assert!(s.1 > a.1 + 50);
            assert!(c.2 > a.2 + 8192);
            assert!(gs.1 > a.1 + 50);
            assert!(gc.2 > a.2 + 8192);
        }
        eprintln!(
            "joined SUM indexed={base:?} source_scan={scan:?} source_copy={copy:?} group_scan={group_scan:?} group_copy={group_copy:?}"
        );
    }
}

#[test]
fn true_fanout_increases_work_and_preserves_sum() {
    for ty in types() {
        let field = |id, ty| Field {
            id: FieldId(id),
            name: format!("f{id}"),
            data_type: ty,
            nullable: false,
        };
        let l = Schema::new(vec![
            field(1, LogicalType::BigInt),
            field(2, LogicalType::BigInt),
        ])
        .unwrap();
        let r = Schema::new(vec![field(3, LogicalType::BigInt), field(4, ty)]).unwrap();
        let j = Plan::inner_join(
            Plan::source(RelationId(1), l.clone()),
            Plan::source(RelationId(2), r.clone()),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap();
        let p = if !matches!(ty, LogicalType::Decimal(_)) {
            Plan::sum_bigint(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap()
        } else {
            Plan::sum_decimal(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap()
        };
        let limits = Limits {
            input_rows: 8,
            state_rows: 1000,
            output_rows: 8,
            bytes: 4_000_000,
            work: 100_000_000,
        };
        let mut counts = Vec::new();
        for n in [1usize, 10, 100] {
            let mut e = JoinCountEngine::new(&p, limits).unwrap();
            for i in 0..n {
                let row =
                    Row::new(&r, vec![Value::BigInt(1), argument(ty, (i + 1) as i64)]).unwrap();
                assert!(
                    e.apply(Epoch(i as u64), &vec![], &vec![(row, 1)])
                        .unwrap()
                        .is_empty()
                );
            }
            let left = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
            reset();
            e.apply(Epoch(n as u64), &vec![(left.clone(), 1)], &vec![])
                .unwrap();
            let observed = snapshot();
            counts.push((observed.matches, e.last_work));
            let sum = (n * (n + 1) / 2) as i128;
            let expected = Row::new(
                p.schema(),
                vec![Value::BigInt(9), sum_value(ty, i64::try_from(sum).unwrap())],
            )
            .unwrap();
            assert_eq!(e.output(), &[(expected.clone(), 1)]);
            e.apply(Epoch(n as u64 + 1), &vec![(left, -1)], &vec![])
                .unwrap();
            assert_eq!(e.output(), &[(expected, -1)]);
        }
        assert_eq!([counts[0].0, counts[1].0, counts[2].0], [1, 10, 100]);
        assert!(counts[0].1 < counts[1].1 && counts[1].1 < counts[2].1);
    }
}
