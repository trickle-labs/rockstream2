//! Public UNION-role SUM complete epochs, with synthetic full-state controls.
use super::*;
use crate::w1_observe::{Control, reset, set_control, snapshot};
use rock_algebra::Projection;
use rock_core::{
    Field, FieldId, LogicalType, Schema, Value,
    decimal::{Decimal, DecimalType},
    scaled_numeric::ScaledNumeric,
};

fn fixture(repeated: bool) -> (Plan, Schema) {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    };
    let s = Schema::new(vec![
        f(1, LogicalType::BigInt),
        f(2, LogicalType::BigInt),
        f(3, LogicalType::Decimal(d)),
    ])
    .unwrap();
    let r = Plan::source(RelationId(1), s.clone());
    let b = if repeated {
        r.clone()
    } else {
        Plan::source(RelationId(2), s.clone())
    };
    let union = Plan::union_all(r.clone(), b).unwrap();
    let alias = Plan::project(
        r,
        vec![
            Projection {
                id: FieldId(4),
                name: "k".into(),
                expr: rock_algebra::Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(5),
                name: "id".into(),
                expr: rock_algebra::Expr::Column(FieldId(2)),
            },
            Projection {
                id: FieldId(6),
                name: "v".into(),
                expr: rock_algebra::Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    let j = Plan::inner_join(union, alias, vec![(FieldId(1), FieldId(4))]).unwrap();
    (
        Plan::sum_decimal(j, vec![FieldId(1)], FieldId(6), FieldId(7), "sum".into()).unwrap(),
        s,
    )
}
fn row(s: &Schema, k: i64, id: i64, c: i128) -> Row {
    let d = DecimalType::new(8, 2).unwrap();
    Row::new(
        s,
        vec![
            Value::BigInt(k),
            Value::BigInt(id),
            Value::Decimal(Decimal::new(d, c).unwrap()),
        ],
    )
    .unwrap()
}
fn out(p: &Plan, k: i64, c: i128) -> Row {
    Row::new(
        p.schema(),
        vec![
            Value::BigInt(k),
            Value::Numeric(ScaledNumeric::new(c.into(), 2).unwrap()),
        ],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 8,
        state_rows: 3000,
        output_rows: 8,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn apply<'a>(
    e: &'a mut JoinCountEngine<'_>,
    epoch: u64,
    repeated: bool,
    r: &Vec<(Row, i64)>,
    s: &Vec<(Row, i64)>,
) -> Result<&'a [(Row, i64)], Error> {
    if repeated {
        e.apply_sources(Epoch(epoch), &[(RelationId(1), r)])
    } else {
        e.apply_sources(Epoch(epoch), &[(RelationId(1), r), (RelationId(2), s)])
    }
}
fn run(n: usize, repeated: bool, control: Control) -> [(usize, usize, u64); 3] {
    let (p, schema) = fixture(repeated);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    for i in 0..n {
        let r = vec![(row(&schema, i as i64, 1, 100), 1)];
        let s = vec![(row(&schema, i as i64, 2, 200), 1)];
        assert_eq!(
            apply(&mut e, i as u64, repeated, &r, &s).unwrap(),
            &[(out(&p, i as i64, 200), 1)]
        );
    }
    let a = row(&schema, 1000, 1, 100);
    let b = row(&schema, 1000, 2, 200);
    let c = row(&schema, 1000, 3, 300);
    let ar = vec![(a.clone(), 1)];
    let bs = vec![(b.clone(), 1)];
    let cr = vec![(c.clone(), 1)];
    let empty = vec![];
    let dr = vec![(a, -1), (c, -1)];
    let ds = vec![(b, -1)];
    let first = out(&p, 1000, 200);
    let next = out(&p, 1000, if repeated { 1600 } else { 1200 });
    set_control(control);
    reset();
    let x = allocation_counter::measure(|| {
        apply(&mut e, n as u64, repeated, &ar, &bs).unwrap();
    });
    let m1 = (e.last_work, snapshot().visits, x.bytes_total);
    assert_eq!(e.output(), &[(first.clone(), 1)]);
    reset();
    let x = allocation_counter::measure(|| {
        apply(&mut e, n as u64 + 1, repeated, &cr, &empty).unwrap();
    });
    let m2 = (e.last_work, snapshot().visits, x.bytes_total);
    assert_eq!(e.output(), &[(first, -1), (next.clone(), 1)]);
    reset();
    let x = allocation_counter::measure(|| {
        apply(&mut e, n as u64 + 2, repeated, &dr, &ds).unwrap();
    });
    let m3 = (e.last_work, snapshot().visits, x.bytes_total);
    assert_eq!(e.output(), &[(next, -1)]);
    set_control(Control::Indexed);
    [m1, m2, m3]
}
#[test]
fn public_delta_locality_and_synthetic_controls() {
    for repeated in [false, true] {
        let base = run(1, repeated, Control::Indexed);
        // Fixed after the exploratory run: the identical threshold is used for
        // the indexed epochs and each deliberately scanning/copying control.
        let within = |actual: &[(usize, usize, u64); 3], max_rows| {
            base.iter().zip(actual).all(|(b, a)| {
                a.0 <= crate::join::probe_work_ceiling(b.0, max_rows)
                    && a.1 <= b.1 + 50
                    && a.2 <= b.2 + 4096
            })
        };
        for n in [10, 100] {
            let actual = run(n, repeated, Control::Indexed);
            assert!(
                within(&actual, n),
                "indexed {repeated} {n}: {actual:?} base={base:?}"
            );
        }
        for control in [
            Control::Scan,
            Control::Copy,
            Control::AggregateScan,
            Control::AggregateCopy,
        ] {
            let mutant = run(100, repeated, control);
            assert!(
                !within(&mutant, 100),
                "undetected {repeated} {control:?}: {mutant:?} base={base:?}"
            );
        }
    }
}

#[test]
fn matched_fanout_is_charged_and_has_exact_sum() {
    for repeated in [false, true] {
        let mut measurements = Vec::new();
        for n in [1usize, 10, 100] {
            let (p, schema) = fixture(repeated);
            let mut e = JoinCountEngine::new(&p, limits()).unwrap();
            let empty = vec![];
            for i in 0..n {
                let r = vec![(row(&schema, 7, i as i64, 100), 1)];
                apply(&mut e, i as u64, repeated, &r, &empty).unwrap();
            }
            let old_cents = if repeated {
                200 * n as i128 * n as i128
            } else {
                100 * n as i128 * n as i128
            };
            let new_cents = if repeated {
                200 * (n as i128 + 1).pow(2)
            } else {
                100 * n as i128 * (n as i128 + 1)
            };
            let newrow = vec![(row(&schema, 7, 1000, if repeated { 100 } else { 300 }), 1)];
            reset();
            let d = if repeated {
                apply(&mut e, n as u64, true, &newrow, &empty)
                    .unwrap()
                    .to_vec()
            } else {
                apply(&mut e, n as u64, false, &empty, &newrow)
                    .unwrap()
                    .to_vec()
            };
            let observed = snapshot();
            assert_eq!(
                d,
                vec![(out(&p, 7, old_cents), -1), (out(&p, 7, new_cents), 1)]
            );
            measurements.push((observed.matches, e.last_work));
        }
        eprintln!("repeated={repeated} matched fanout {measurements:?}");
        assert!(measurements[0].0 < measurements[1].0 && measurements[1].0 < measurements[2].0);
        assert!(measurements[0].1 < measurements[1].1 && measurements[1].1 < measurements[2].1);
    }
}

#[test]
fn output_limit_keeps_both_physical_sources_and_retries() {
    let (p, schema) = fixture(false);
    let mut bound = limits();
    bound.output_rows = 1;
    let mut e = JoinCountEngine::new(&p, bound).unwrap();
    let a = row(&schema, 7, 1, 100);
    let b = row(&schema, 7, 2, 200);
    let fresh = row(&schema, 8, 3, 300);
    let c = row(&schema, 7, 4, 300);
    let r = vec![(a.clone(), 1)];
    let s = vec![(b.clone(), 1)];
    assert_eq!(
        apply(&mut e, 0, false, &r, &s).unwrap(),
        &[(out(&p, 7, 200), 1)]
    );
    let before = e.output().to_vec();
    let bad_r = vec![(c.clone(), 1)];
    let bad_s = vec![(fresh.clone(), 1)];
    assert_eq!(
        apply(&mut e, 1, false, &bad_r, &bad_s),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), before);
    assert_eq!(
        apply(&mut e, 1, false, &vec![(c, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        apply(&mut e, 1, false, &vec![], &vec![(fresh, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let dr = vec![(a, -1)];
    let ds = vec![(b, -1)];
    assert_eq!(
        apply(&mut e, 1, false, &dr, &ds).unwrap(),
        &[(out(&p, 7, 200), -1)]
    );
}

#[test]
fn calibrated_work_and_bytes_keep_sources_and_retry() {
    let (p, schema) = fixture(false);
    let a = row(&schema, 1, 1, 100);
    let b = row(&schema, 1, 2, 200);
    let seed_r = vec![(a.clone(), 1)];
    let seed_s = vec![(b.clone(), 1)];
    let large_r: Vec<_> = (10..16).map(|k| (row(&schema, k, 1, 100), 1)).collect();
    let large_s: Vec<_> = (10..16).map(|k| (row(&schema, k, 2, 200), 1)).collect();
    for work in [true, false] {
        let trial = |n| {
            let mut lim = limits();
            lim.input_rows = 32;
            if work {
                lim.work = n
            } else {
                lim.bytes = n
            };
            let Ok(mut e) = JoinCountEngine::new(&p, lim) else {
                return false;
            };
            if apply(&mut e, 0, false, &seed_r, &seed_s).is_err() {
                return false;
            }
            apply(&mut e, 1, false, &large_r, &large_s).is_ok()
        };
        let mut hi = if work { 1_000_000_000 } else { 100_000_000 };
        let mut low = 0;
        assert!(trial(hi));
        while low + 1 < hi {
            let mid = low + (hi - low) / 2;
            if trial(mid) { hi = mid } else { low = mid }
        }
        let mut lim = limits();
        lim.input_rows = 32;
        if work {
            lim.work = low
        } else {
            lim.bytes = low
        };
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        assert_eq!(
            apply(&mut e, 0, false, &seed_r, &seed_s).unwrap(),
            &[(out(&p, 1, 200), 1)]
        );
        let before = e.output().to_vec();
        assert_eq!(
            apply(&mut e, 1, false, &large_r, &large_s),
            Err(if work {
                Error::WorkLimit
            } else {
                Error::ByteLimit
            })
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        assert_eq!(
            apply(&mut e, 1, false, &vec![(large_r[0].0.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(
            apply(&mut e, 1, false, &vec![], &vec![(large_s[0].0.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let dr = vec![(a.clone(), -1)];
        let ds = vec![(b.clone(), -1)];
        let delta = apply(&mut e, 1, false, &dr, &ds).unwrap().to_vec();
        assert_eq!(delta, vec![(out(&p, 1, 200), -1)]);
        let mut clean = JoinCountEngine::new(&p, lim).unwrap();
        apply(&mut clean, 0, false, &seed_r, &seed_s).unwrap();
        assert_eq!(apply(&mut clean, 1, false, &dr, &ds).unwrap(), delta);
        eprintln!("work={work} failed={low} success={hi}");
    }
}

// Ordered COUNT and SUM over a repeated UNION role and a distinct right source.
fn ordered_fixture(compact: bool, filtered: bool) -> (Plan, Schema, Schema) {
    use rock_algebra::{AggregateSlot, Expr};
    let d = DecimalType::new(8, 2).unwrap();
    let field = |id, ty| Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: false,
    };
    let mut fields = vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(d)),
    ];
    if filtered {
        fields.push(field(5, LogicalType::BigInt));
    }
    let left = Schema::new(fields).unwrap();
    let right = Schema::new(vec![field(4, LogicalType::BigInt)]).unwrap();
    let source = Plan::source(RelationId(1), left.clone());
    let role = |threshold| {
        let input = Plan::filter(
            source.clone(),
            Expr::Greater(
                Box::new(Expr::Column(FieldId(2))),
                Box::new(Expr::Literal {
                    value: Value::BigInt(threshold),
                    data_type: LogicalType::BigInt,
                }),
            ),
        )
        .unwrap();
        Plan::project(
            input,
            (1..=3)
                .map(|id| Projection {
                    id: FieldId(id),
                    name: format!("f{id}"),
                    expr: Expr::Column(FieldId(id)),
                })
                .collect(),
        )
        .unwrap()
    };
    let union = if filtered {
        Plan::union_all(role(0), role(1)).unwrap()
    } else {
        Plan::union_all(source.clone(), source).unwrap()
    };
    let join = Plan::inner_join(
        union,
        Plan::source(RelationId(2), right.clone()),
        vec![(FieldId(1), FieldId(4))],
    )
    .unwrap();
    let mut slots = vec![
        AggregateSlot::CountExpr {
            expr: Box::new(Expr::Column(FieldId(2))),
            id: FieldId(6),
            name: "c".into(),
        },
        AggregateSlot::SumDecimal {
            field: FieldId(3),
            id: FieldId(7),
            name: "s".into(),
        },
    ];
    if compact {
        slots.insert(
            0,
            AggregateSlot::CountStar {
                id: FieldId(5),
                name: "n".into(),
            },
        );
    }
    let plan = Plan::ordered_aggregates(join, vec![FieldId(1)], slots).unwrap();
    (plan, left, right)
}
fn ordered_output(p: &Plan, k: i64, n: i64, cents: i128) -> Row {
    let mut values = vec![Value::BigInt(k)];
    if p.schema().fields().len() == 4 {
        values.push(Value::BigInt(n));
    }
    values.push(Value::BigInt(n));
    values.push(Value::Numeric(ScaledNumeric::new(cents.into(), 2).unwrap()));
    Row::new(p.schema(), values).unwrap()
}
fn ordered_run(
    n: usize,
    control: Control,
    compact: bool,
    filtered: bool,
) -> [(usize, usize, usize, usize, u64); 3] {
    let (p, l, r) = ordered_fixture(compact, filtered);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty(), "grouped Q(empty) must be empty");
    let right = |key| Row::new(&r, vec![Value::BigInt(key)]).unwrap();
    let left = |key, id, cents| {
        if filtered {
            Row::new(
                &l,
                vec![
                    Value::BigInt(key),
                    Value::BigInt(id),
                    Value::Decimal(Decimal::new(DecimalType::new(8, 2).unwrap(), cents).unwrap()),
                    Value::BigInt(id),
                ],
            )
            .unwrap()
        } else {
            row(&l, key, id, cents)
        }
    };
    let add = |bag: &mut std::collections::BTreeMap<Row, i64>, delta: &[(Row, i64)]| {
        for (row, weight) in delta {
            *bag.entry(row.clone()).or_default() += weight;
        }
        bag.retain(|_, w| *w != 0);
    };
    let mut actual = std::collections::BTreeMap::<Row, i64>::new();
    let mut expected = std::collections::BTreeMap::<Row, i64>::new();
    for key in 0..n {
        let a = vec![(left(key as i64, 1, 100), 1)];
        let b = vec![(right(key as i64), 1)];
        let delta = e
            .apply_sources(
                Epoch(key as u64),
                &[(RelationId(1), &a), (RelationId(2), &b)],
            )
            .unwrap();
        let literal = ordered_output(
            &p,
            key as i64,
            if filtered { 1 } else { 2 },
            if filtered { 100 } else { 200 },
        );
        assert_eq!(delta, &[(literal.clone(), 1)]);
        add(&mut actual, delta);
        expected.insert(literal, 1);
        assert_eq!(actual, expected);
    }
    let a = left(1000, 1, 100);
    let b = left(1000, 2, 200);
    let r0 = right(1000);
    let seed = vec![(a.clone(), 1)];
    let rr = vec![(r0.clone(), 1)];
    let update = vec![(b.clone(), 1)];
    let empty = vec![];
    let drain = vec![(a, -1), (b, -1)];
    let rdrop = vec![(r0, -1)];
    let first = ordered_output(
        &p,
        1000,
        if filtered { 1 } else { 2 },
        if filtered { 100 } else { 200 },
    );
    let second = ordered_output(
        &p,
        1000,
        if filtered { 3 } else { 4 },
        if filtered { 500 } else { 600 },
    );
    let mut measurements = [(0, 0, 0, 0, 0); 3];
    set_control(control);
    for (index, (lc, rc)) in [(&seed, &rr), (&update, &empty), (&drain, &rdrop)]
        .into_iter()
        .enumerate()
    {
        reset();
        let allocation = allocation_counter::measure(|| {
            e.apply_sources(
                Epoch(n as u64 + index as u64),
                &[(RelationId(1), lc), (RelationId(2), rc)],
            )
            .unwrap();
        });
        let counts = snapshot();
        measurements[index] = (
            e.last_work,
            counts.visits,
            counts.probes,
            counts.matches,
            allocation.bytes_total,
        );
        match index {
            0 => assert_eq!(e.output(), &[(first.clone(), 1)]),
            1 => assert_eq!(e.output(), &[(first.clone(), -1), (second.clone(), 1)]),
            _ => assert_eq!(e.output(), &[(second.clone(), -1)]),
        }
        add(&mut actual, e.output());
        match index {
            0 => {
                expected.insert(first.clone(), 1);
            }
            1 => {
                expected.remove(&first);
                expected.insert(second.clone(), 1);
            }
            _ => {
                expected.remove(&second);
            }
        }
        assert_eq!(actual, expected, "complete bag after cut {index}");
    }
    set_control(Control::Indexed);
    measurements
}
#[test]
fn ordered_count_sum_fixed_delta_and_full_state_controls() {
    for (compact, filtered) in [(false, false), (true, false), (false, true), (true, true)] {
        let base = ordered_run(1, Control::Indexed, compact, filtered);
        let within = |actual: &[(usize, usize, usize, usize, u64); 3], max_rows| {
            base.iter().zip(actual).all(|(b, a)| {
                a.0 <= crate::join::probe_work_ceiling(b.0, max_rows)
                    && a.1 <= b.1 + 50
                    && a.2 <= b.2 + 50
                    && a.3 == b.3
                    && a.4 <= b.4 + 4096
            })
        };
        for n in [10, 100] {
            let actual = ordered_run(n, Control::Indexed, compact, filtered);
            eprintln!("ordered compact={compact} filtered={filtered} indexed {n}: {actual:?}");
            assert!(
                within(&actual, n),
                "indexed {compact} {n}: {actual:?} base={base:?}"
            );
        }
        for control in [
            Control::Scan,
            Control::Copy,
            Control::AggregateScan,
            Control::AggregateCopy,
        ] {
            let mutant = ordered_run(100, control, compact, filtered);
            eprintln!("ordered compact={compact} filtered={filtered} {control:?}: {mutant:?}");
            assert!(
                !within(&mutant, 100),
                "undetected {compact} {control:?}: {mutant:?} base={base:?}"
            );
        }
        eprintln!("ordered compact={compact} filtered={filtered} base={base:?}");
    }
}
