//! Independent batch/raw and incremental lossy join COUNT cuts.
use rock_algebra::{EvaluationError, Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn field(id: u64, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable,
    }
}
fn schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            field(1, LogicalType::BigInt, false),
            field(2, LogicalType::BigInt, false),
            field(3, LogicalType::BigInt, true),
        ])
        .unwrap(),
        Schema::new(vec![field(21, LogicalType::BigInt, false)]).unwrap(),
    )
}
fn left(s: &Schema, id: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![
            Value::BigInt(7),
            Value::BigInt(id),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn join(l: &Schema, r: &Schema) -> Plan {
    let role = Plan::project(
        Plan::source(RelationId(1), l.clone()),
        vec![
            Projection {
                id: FieldId(11),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(12),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap();
    Plan::inner_join(
        role,
        Plan::source(RelationId(2), r.clone()),
        vec![(FieldId(11), FieldId(21))],
    )
    .unwrap()
}
fn count(l: &Schema, r: &Schema, grouped: bool, expr: Option<Expr>) -> Plan {
    Plan::count(
        join(l, r),
        if grouped { vec![FieldId(11)] } else { vec![] },
        expr,
        FieldId(30),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn refs() -> ReferenceLimits {
    ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn result(p: &Plan, g: Option<i64>, n: i64) -> Row {
    let mut values = Vec::new();
    if let Some(g) = g {
        values.push(Value::BigInt(g));
    }
    values.push(Value::BigInt(n));
    Row::new(p.schema(), values).unwrap()
}
fn snapshot(
    p: &Plan,
    l: Vec<(Row, i64)>,
    r: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), l), (RelationId(2), r)]),
        refs(),
    )
}
#[test]
fn grouped_and_scalar_raw_preimages_have_independent_complete_cuts() {
    let (l, r) = schemas();
    let a = left(&l, 10, Some(2));
    let b = left(&l, 11, Some(2));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    for grouped in [false, true] {
        let p = count(&l, &r, grouped, Some(Expr::Column(FieldId(12))));
        let group = grouped.then_some(7);
        for (ls, rs, n) in [
            (vec![], vec![], 0),
            (
                vec![(a.clone(), 1), (b.clone(), 1)],
                vec![(y.clone(), 2)],
                4,
            ),
            (vec![(b.clone(), 1)], vec![(y.clone(), 1)], 1),
            (vec![], vec![(y.clone(), 1)], 0),
        ] {
            let expected = if grouped && n == 0 {
                BTreeMap::new()
            } else {
                BTreeMap::from([(result(&p, group, n), 1)])
            };
            assert_eq!(snapshot(&p, ls, rs).unwrap(), expected);
        }
    }
}
#[test]
fn three_max_squared_null_support_is_present_but_count_star_overflows() {
    let (l, r) = schemas();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let ls = (1..=3)
        .map(|id| (left(&l, id, None), i64::MAX))
        .collect::<Vec<_>>();
    let rs = vec![(y, i64::MAX)];
    let expr = count(&l, &r, true, Some(Expr::Column(FieldId(12))));
    let star = count(&l, &r, true, None);
    assert_eq!(
        snapshot(&expr, ls.clone(), rs.clone()).unwrap(),
        BTreeMap::from([(result(&expr, Some(7), 0), 1)])
    );
    assert_eq!(snapshot(&star, ls, rs), Err(EvaluationError::Overflow));
}
#[test]
fn canceled_join_snapshot_masks_phantom_count_argument_but_surviving_row_errors() {
    let (l, r) = schemas();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = count(&l, &r, false, Some(plus));
    let a = left(&l, 10, Some(i64::MAX));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let zero = BTreeMap::from([(result(&p, None, 0), 1)]);
    assert_eq!(snapshot(&p, vec![], vec![(y.clone(), 1)]).unwrap(), zero);
    assert_eq!(snapshot(&p, vec![(a.clone(), 1)], vec![]).unwrap(), zero);
    assert_eq!(
        snapshot(&p, vec![(a, 1)], vec![(y, 1)]),
        Err(EvaluationError::Overflow)
    );
}

#[test]
fn actual_grouped_and_ungrouped_preimage_cuts_with_retry() {
    let (l, r) = schemas();
    let a = left(&l, 10, Some(2));
    let b = left(&l, 11, Some(2));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    for grouped in [false, true] {
        let p = count(&l, &r, grouped, Some(Expr::Column(FieldId(12))));
        let mut e = JoinCountEngine::new(&p, limits()).unwrap();
        let group = grouped.then_some(7);
        let mut bag = BTreeMap::new();
        let mut apply = |delta: &[(Row, i64)]| {
            for (row, n) in delta {
                *bag.entry(row.clone()).or_insert(0) += n;
            }
            bag.retain(|_, n| *n != 0);
        };
        apply(e.output());
        apply(
            e.apply(
                Epoch(0),
                &vec![(a.clone(), 1), (b.clone(), 1)],
                &vec![(y.clone(), 2)],
            )
            .unwrap(),
        );
        apply(
            e.apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(y.clone(), -1)])
                .unwrap(),
        );
        assert_eq!(
            e.apply(Epoch(2), &vec![(a.clone(), -1)], &vec![]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(2));
        apply(e.apply(Epoch(2), &vec![(b.clone(), -1)], &vec![]).unwrap());
        let expected = if grouped {
            BTreeMap::new()
        } else {
            BTreeMap::from([(result(&p, group, 0), 1)])
        };
        assert_eq!(bag, expected);
    }
}

#[test]
fn actual_three_max_squared_null_support_and_count_star_rollback() {
    let (l, r) = schemas();
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    let rows: Vec<_> = (1..=3).map(|i| (left(&l, i, None), i64::MAX)).collect();
    let p = count(&l, &r, true, Some(Expr::Column(FieldId(12))));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), &rows, &vec![(y.clone(), i64::MAX)])
            .unwrap(),
        &[(result(&p, Some(7), 0), 1)]
    );
    assert_eq!(
        snapshot(&p, rows.clone(), vec![(y.clone(), i64::MAX)]).unwrap(),
        BTreeMap::from([(result(&p, Some(7), 0), 1)])
    );
    let removed = rows.iter().map(|(row, n)| (row.clone(), -*n)).collect();
    assert_eq!(
        e.apply(Epoch(1), &removed, &vec![]).unwrap(),
        &[(result(&p, Some(7), 0), -1)]
    );
    let star = count(&l, &r, true, None);
    let mut e = JoinCountEngine::new(&star, limits()).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &rows, &vec![(y.clone(), i64::MAX)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert_eq!(
        e.apply(Epoch(0), &vec![(rows[0].0.clone(), 1)], &vec![(y, 1)])
            .unwrap(),
        &[(result(&star, Some(7), 1), 1)]
    );
}

#[test]
fn actual_phantom_argument_is_skipped_but_surviving_row_errors() {
    let (l, r) = schemas();
    let plus = Expr::Add(
        Box::new(Expr::Column(FieldId(12))),
        Box::new(Expr::Literal {
            value: Value::BigInt(1),
            data_type: LogicalType::BigInt,
        }),
    );
    let p = count(&l, &r, false, Some(plus));
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let a = left(&l, 10, Some(i64::MAX));
    let y = Row::new(&r, vec![Value::BigInt(7)]).unwrap();
    assert_eq!(e.output(), &[(result(&p, None, 0), 1)]);
    assert!(
        e.apply(Epoch(0), &vec![], &vec![(y.clone(), 1)])
            .unwrap()
            .is_empty()
    );
    assert!(
        e.apply(Epoch(1), &vec![(a.clone(), 1)], &vec![(y.clone(), -1)])
            .unwrap()
            .is_empty()
    );
    let before = e.output().to_vec();
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(y.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(e.output(), before);
    let good = left(&l, 11, Some(2));
    assert_eq!(
        e.apply(Epoch(2), &vec![(a, -1), (good, 1)], &vec![(y, 1)])
            .unwrap(),
        &[(result(&p, None, 0), -1), (result(&p, None, 1), 1)]
    );
}
