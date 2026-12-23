use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;

fn schema(id: u64) -> Schema {
    Schema::new(
        [id, id + 1]
            .into_iter()
            .map(|id| Field {
                id: FieldId(id),
                name: format!("f{id}"),
                data_type: LogicalType::BigInt,
                nullable: true,
            })
            .collect(),
    )
    .unwrap()
}
fn row(s: &Schema, key: i64, value: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(key), value.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn plan(grouped: bool, projected: bool) -> Plan {
    let filtered = |relation, id, add| {
        Plan::filter(
            Plan::source(RelationId(relation), schema(id)),
            Expr::Greater(
                Box::new(Expr::Add(
                    Box::new(Expr::Column(FieldId(id + 1))),
                    Box::new(lit(add)),
                )),
                Box::new(lit(0)),
            ),
        )
        .unwrap()
    };
    let join = Plan::inner_join(
        filtered(1, 1, 1),
        filtered(2, 3, 0),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let count = Plan::count(
        join,
        if grouped { vec![FieldId(1)] } else { vec![] },
        None,
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    if projected {
        Plan::project(
            count,
            vec![Projection {
                id: FieldId(6),
                name: "n".into(),
                expr: Expr::Column(FieldId(5)),
            }],
        )
        .unwrap()
    } else {
        count
    }
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 128,
        output_rows: 64,
        bytes: 10_000_000,
        work: 100_000_000,
    }
}
fn apply(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn out(p: &Plan, n: i64) -> Row {
    Row::new(p.schema(), vec![Value::BigInt(n)]).unwrap()
}
#[test]
fn projected_group_collisions_match_raw_bags_and_reference() {
    let p = plan(true, true);
    let (ls, rs) = (schema(1), schema(3));
    let (a, b, excluded, null) = (
        row(&ls, 1, Some(2)),
        row(&ls, 2, Some(2)),
        row(&ls, 1, Some(-2)),
        row(&ls, 1, None),
    );
    let (x, y, no) = (
        row(&rs, 1, Some(3)),
        row(&rs, 2, Some(3)),
        row(&rs, 1, Some(-1)),
    );
    let cuts = [
        (
            vec![
                (a.clone(), 1),
                (b.clone(), 1),
                (excluded.clone(), 1),
                (null.clone(), 1),
            ],
            vec![(x.clone(), 2), (y.clone(), 2), (no.clone(), 1)],
            vec![(out(&p, 2), 2)],
        ),
        (
            vec![(excluded.clone(), -1)],
            vec![(x.clone(), -1), (no.clone(), -1)],
            vec![(out(&p, 1), 1), (out(&p, 2), 1)],
        ),
        (
            vec![(a.clone(), -1), (null, -1)],
            vec![(x, -1)],
            vec![(out(&p, 2), 1)],
        ),
        (vec![(b, -1)], vec![(y, -2)], vec![]),
    ];
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert!(e.output().is_empty());
    let (mut left, mut right, mut observed) = (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
    for (epoch, (lc, rc, expected)) in cuts.into_iter().enumerate() {
        apply(
            &mut observed,
            e.apply(Epoch(epoch as u64), &lc, &rc).unwrap(),
        );
        apply(&mut left, &lc);
        apply(&mut right, &rc);
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let reference = evaluate(
            &p,
            &sources,
            ReferenceLimits {
                rows: 10_000,
                bytes: 10_000_000,
                work: 100_000_000,
            },
        )
        .unwrap();
        assert_eq!(observed, expected.into_iter().collect(), "raw cut {epoch}");
        assert_eq!(observed, reference, "reference cut {epoch}");
    }
    assert_eq!(
        e.apply(Epoch(4), &vec![(excluded, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(4));
    assert!(e.apply(Epoch(4), &vec![], &vec![]).unwrap().is_empty());
}
#[test]
fn ungrouped_empty_and_predicate_error_rollback() {
    let p = plan(false, false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let zero = out(&p, 0);
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    let bad = row(&schema(1), 99, Some(i64::MAX));
    let a = row(&schema(1), 1, Some(1));
    let b = row(&schema(3), 1, Some(1));
    assert_eq!(
        e.apply(Epoch(0), &vec![(bad, 1)], &vec![(b.clone(), 1)]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(e.output(), &[(zero.clone(), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![(b, 1)]).unwrap(),
        &[(zero, -1), (out(&p, 1), 1)]
    );
}
#[test]
fn late_count_overflow_rolls_back_filtered_sources_and_retries() {
    let p = plan(false, false);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    let (a, replacement, b) = (
        row(&schema(1), 1, Some(1)),
        row(&schema(1), 1, Some(2)),
        row(&schema(3), 1, Some(1)),
    );
    let zero = out(&p, 0);
    let max = out(&p, i64::MAX);
    assert_eq!(
        e.apply(
            Epoch(0),
            &vec![(a.clone(), 1)],
            &vec![(b.clone(), i64::MAX)]
        )
        .unwrap(),
        &[(zero.clone(), -1), (max.clone(), 1)]
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(replacement.clone(), 1)], &vec![]),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(e.output(), &[(zero, -1), (max.clone(), 1)]);
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(a, -1), (replacement, 1)],
            &vec![(b, -(i64::MAX - 1))]
        )
        .unwrap(),
        &[(max, -1), (out(&p, 1), 1)]
    );
}
#[test]
fn combined_state_limit_rolls_back_and_retries() {
    let p = plan(true, false);
    let mut bounds = limits();
    bounds.state_rows = 2;
    let mut e = JoinCountEngine::new(&p, bounds).unwrap();
    let (a, b) = (row(&schema(1), 1, Some(1)), row(&schema(3), 1, Some(1)));
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b, 1)]),
        Err(Error::StateLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert!(e.output().is_empty());
    assert!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn cumulative_work_limit_rejects_and_retries() {
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        let p = plan(true, false);
        let rock_algebra::Node::Count { input: join, .. } = p.node() else {
            panic!()
        };
        let mut b = limits();
        let a = vec![(row(&schema(1), 1, Some(1)), 1)];
        let c = vec![(row(&schema(3), 1, Some(1)), 1)];
        // Preserve both controls at their exact shared admission boundary.
        let mut lo = 0;
        let mut hi = b.work;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut probe = b;
            probe.work = mid;
            let direct_ok = rock_engine::JoinEngine::new(join, probe)
                .is_ok_and(|mut e| e.apply(Epoch(0), &a, &c).is_ok());
            let partial_ok = JoinCountEngine::new(&p, probe)
                .is_ok_and(|mut e| e.apply(Epoch(0), &a, &vec![]).is_ok());
            if direct_ok && partial_ok {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        b.work = lo;
        let mut direct = rock_engine::JoinEngine::new(join, b).unwrap();
        assert_eq!(direct.apply(Epoch(0), &a, &c).unwrap().len(), 1);
        let mut e = JoinCountEngine::new(&p, b).unwrap();
        assert_eq!(e.apply(Epoch(0), &a, &c), Err(Error::WorkLimit));
        assert_eq!(e.epoch(), Epoch(0));
        assert!(e.output().is_empty());
        assert!(e.apply(Epoch(0), &a, &vec![]).unwrap().is_empty());
    }
}

#[test]
fn filtered_input_count_column_ignores_null_values() {
    let left = Plan::filter(
        Plan::source(RelationId(1), schema(1)),
        Expr::Greater(Box::new(Expr::Column(FieldId(2))), Box::new(lit(0))),
    )
    .unwrap();
    let right = Plan::filter(
        Plan::source(RelationId(2), schema(3)),
        Expr::Greater(Box::new(Expr::Column(FieldId(3))), Box::new(lit(0))),
    )
    .unwrap();
    let join = Plan::inner_join(left, right, vec![(FieldId(1), FieldId(3))]).unwrap();
    let p = Plan::count(
        join,
        vec![],
        Some(Expr::Column(FieldId(4))),
        FieldId(5),
        "n".into(),
    )
    .unwrap();
    let a = row(&schema(1), 1, Some(1));
    let b = row(&schema(3), 1, Some(5));
    let null = row(&schema(3), 1, None);
    let mut e = JoinCountEngine::new(&p, limits()).unwrap();
    assert_eq!(e.output(), &[(out(&p, 0), 1)]);
    assert_eq!(
        e.apply(Epoch(0), &vec![(a, 2)], &vec![(b, 3), (null, 4)])
            .unwrap(),
        &[(out(&p, 0), -1), (out(&p, 6), 1)]
    );
}
