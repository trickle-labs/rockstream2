//! Complete direct joined SUM epoch locality control; synthetic scan/copy mutants.
use super::*;
use crate::w1_observe::{Control, reset, set_control, snapshot};
use rock_core::{
    Field, FieldId, LogicalType, Schema, Value,
    decimal::{Decimal, DecimalType},
};

fn run(background: usize, control: Control) -> (usize, usize, u64) {
    let field = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    };
    let decimal = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(decimal)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
    let limits = Limits {
        input_rows: 8,
        state_rows: 1000,
        output_rows: 8,
        bytes: 4_000_000,
        work: 100_000_000,
    };
    let mut e = JoinCountEngine::new(&p, limits).unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let right = |k| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::Decimal(Decimal::new(decimal, 200).unwrap()),
            ],
        )
        .unwrap()
    };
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
    set_control(Control::Indexed);
    let expected = Row::new(
        p.schema(),
        vec![
            Value::BigInt(k),
            Value::Numeric(
                rock_core::scaled_numeric::ScaledNumeric::new(arrow_buffer::i256::from(200), 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    assert_eq!(e.output(), &[(expected, 1)]);
    (work, counts.visits, allocations.bytes_total)
}
#[test]
fn fixed_delta_ignores_unrelated_state_and_detects_scans() {
    let base = run(1, Control::Indexed);
    for n in [10, 100] {
        let observed = run(n, Control::Indexed);
        assert_eq!(base.0, observed.0);
        assert_eq!(base.1, observed.1);
        assert!(observed.2 <= base.2 + 8192);
    }
    let scan = run(100, Control::Scan);
    let copy = run(100, Control::Copy);
    assert!(scan.1 > base.1 + 50);
    assert!(copy.2 > base.2 + 8192);
    eprintln!("joined SUM indexed={base:?} scan={scan:?} copy={copy:?}");
}

#[test]
fn true_fanout_increases_work_and_preserves_sum() {
    let field = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    };
    let decimal = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::Decimal(decimal)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        Plan::source(RelationId(1), l.clone()),
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = Plan::sum_decimal(j, vec![FieldId(2)], FieldId(4), FieldId(5), "s".into()).unwrap();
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
            let row = Row::new(
                &r,
                vec![
                    Value::BigInt(1),
                    Value::Decimal(Decimal::new(decimal, (i + 1) as i128).unwrap()),
                ],
            )
            .unwrap();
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
            vec![
                Value::BigInt(9),
                Value::Numeric(
                    rock_core::scaled_numeric::ScaledNumeric::new(arrow_buffer::i256::from(sum), 2)
                        .unwrap(),
                ),
            ],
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
