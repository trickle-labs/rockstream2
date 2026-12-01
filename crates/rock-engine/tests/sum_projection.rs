//! Direct SUM projection with independent raw and reference bags.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, NumericInteger, RelationId, Row, Schema, Value,
};
use rock_engine::{CountEngine, Error, Limits, SumEngine};
use std::collections::BTreeMap;

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "g".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
    ])
    .unwrap()
}
fn row(g: Option<i64>, v: Option<i64>) -> Row {
    Row::new(
        &schema(),
        vec![
            g.map_or(Value::Null, Value::BigInt),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn sum(grouped: bool) -> Plan {
    Plan::sum_bigint(
        Plan::source(RelationId(1), schema()),
        if grouped { vec![FieldId(1)] } else { vec![] },
        FieldId(2),
        FieldId(3),
        "sum".into(),
    )
    .unwrap()
}
fn projection(input: Plan, ids: &[u64]) -> Plan {
    Plan::project(
        input,
        ids.iter()
            .enumerate()
            .map(|(i, id)| Projection {
                id: FieldId(10 + i as u64),
                name: format!("c{i}"),
                expr: Expr::Column(FieldId(*id)),
            })
            .collect(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 32,
        bytes: 2_000_000,
        work: 50_000_000,
    }
}
fn num(v: i64) -> Value {
    Value::Numeric(NumericInteger::from(v).into())
}
fn out(p: &Plan, v: Vec<Value>) -> Row {
    Row::new(p.schema(), v).unwrap()
}
fn accumulate(bag: &mut BTreeMap<Row, i64>, changes: &[(Row, i64)]) {
    for (r, w) in changes {
        *bag.entry(r.clone()).or_default() += w;
    }
    bag.retain(|_, w| *w != 0);
}
fn check(p: &Plan, bag: &BTreeMap<Row, i64>, source: Vec<(Row, i64)>, want: BTreeMap<Row, i64>) {
    assert_eq!(bag, &want);
    assert_eq!(
        evaluate(
            p,
            &Sources::from([(RelationId(1), source)]),
            ReferenceLimits {
                work: 1_000_000,
                rows: 10_000,
                bytes: 5_000_000
            }
        )
        .unwrap(),
        want
    );
}

#[test]
fn ungrouped_repeated_sum_projects_initial_null_and_later_values() {
    let p = projection(sum(false), &[3, 3]);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    accumulate(&mut bag, e.output());
    check(
        &p,
        &bag,
        vec![],
        BTreeMap::from([(out(&p, vec![Value::Null, Value::Null]), 1)]),
    );
    let a = row(Some(1), Some(7));
    accumulate(
        &mut bag,
        e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 2)])
            .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(a.clone(), 2)],
        BTreeMap::from([(out(&p, vec![num(14), num(14)]), 1)]),
    );
    accumulate(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -2)]).unwrap(),
    );
    check(
        &p,
        &bag,
        vec![],
        BTreeMap::from([(out(&p, vec![Value::Null, Value::Null]), 1)]),
    );
}
#[test]
fn grouped_reordered_repeated_keys_preserve_nulls_and_retractions() {
    let p = projection(sum(true), &[3, 1, 3, 1]);
    let mut e = SumEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    assert!(e.output().is_empty());
    let a = row(Some(1), Some(5));
    let n = row(None, None);
    accumulate(
        &mut bag,
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(a.clone(), 2), (n.clone(), 1)],
        )
        .unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(a.clone(), 2), (n.clone(), 1)],
        BTreeMap::from([
            (
                out(
                    &p,
                    vec![num(10), Value::BigInt(1), num(10), Value::BigInt(1)],
                ),
                1,
            ),
            (
                out(&p, vec![Value::Null, Value::Null, Value::Null, Value::Null]),
                1,
            ),
        ]),
    );
    accumulate(
        &mut bag,
        e.apply(Epoch(1), RelationId(1), &vec![(a, -2)]).unwrap(),
    );
    check(
        &p,
        &bag,
        vec![(n, 1)],
        BTreeMap::from([(
            out(&p, vec![Value::Null, Value::Null, Value::Null, Value::Null]),
            1,
        )]),
    );
}
#[test]
fn rejects_key_dropping_computation_filter_and_wrong_engine() {
    let p = Plan::project(sum(false), vec![]).unwrap();
    assert!(matches!(
        SumEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let p = projection(sum(true), &[3]);
    assert!(matches!(
        SumEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let p = projection(sum(true), &[1]);
    assert!(matches!(
        SumEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let p = projection(sum(true), &[1, 3]);
    assert!(matches!(
        CountEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let p = Plan::project(
        sum(false),
        vec![Projection {
            id: FieldId(9),
            name: "x".into(),
            expr: Expr::Literal {
                value: Value::BigInt(1),
                data_type: LogicalType::BigInt,
            },
        }],
    )
    .unwrap();
    assert!(matches!(
        SumEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
    let p = Plan::filter(
        sum(false),
        Expr::Literal {
            value: Value::Boolean(true),
            data_type: LogicalType::Boolean,
        },
    )
    .unwrap();
    assert!(matches!(
        SumEngine::new(&p, limits()),
        Err(Error::UnsupportedPlan)
    ));
}
#[test]
fn projection_byte_budget_rejection_preserves_source_and_allows_retry() {
    let direct = sum(true);
    let p = projection(direct.clone(), &[1, 3, 1, 3, 1, 3, 1, 3, 1, 3, 1, 3, 1, 3]);
    let a = row(Some(1), Some(4));
    let mut found = false;
    for bytes in (2_000..200_000).step_by(256) {
        let mut bound = limits();
        bound.bytes = bytes;
        let (Ok(mut projected), Ok(mut base)) =
            (SumEngine::new(&p, bound), SumEngine::new(&direct, bound))
        else {
            continue;
        };
        if base
            .apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .is_ok()
            && projected.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                == Err(Error::ByteLimit)
        {
            assert_eq!(projected.epoch(), Epoch(0));
            assert!(projected.output().is_empty());
            assert!(
                projected
                    .apply(Epoch(0), RelationId(1), &vec![])
                    .unwrap()
                    .is_empty()
            );
            // If the rejected insertion committed, this retraction would succeed.
            assert_eq!(
                projected.apply(Epoch(1), RelationId(1), &vec![(a.clone(), -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(projected.epoch(), Epoch(1));
            found = true;
            break;
        }
    }
    assert!(found, "expected projection-specific ByteLimit");
}

#[test]
fn projection_work_budget_rejection_preserves_source_and_allows_retry() {
    let direct = sum(true);
    let p = projection(direct.clone(), &[1, 3, 1, 3, 1, 3, 1, 3, 1, 3, 1, 3, 1, 3]);
    let a = row(Some(1), Some(4));
    let mut lo = 0usize;
    let mut hi = limits().work;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let mut bound = limits();
        bound.work = mid;
        let success = SumEngine::new(&p, bound).is_ok_and(|mut e| {
            e.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
                .is_ok()
        });
        if success {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    let mut bound = limits();
    bound.work = lo - 1;
    let mut projected = SumEngine::new(&p, bound).unwrap();
    let mut base = SumEngine::new(&direct, bound).unwrap();
    assert!(
        base.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)])
            .is_ok()
    );
    assert_eq!(
        projected.apply(Epoch(0), RelationId(1), &vec![(a.clone(), 1)]),
        Err(Error::WorkLimit)
    );
    assert_eq!(projected.epoch(), Epoch(0));
    assert!(projected.output().is_empty());
    assert!(
        projected
            .apply(Epoch(0), RelationId(1), &vec![])
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        projected.apply(Epoch(1), RelationId(1), &vec![(a, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(projected.epoch(), Epoch(1));
}
