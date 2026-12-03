//! Typed positional aliases must retain source identity and reference parity.
use rock_algebra::{
    Expr, Plan, Projection, ReferenceLimits, Sources, evaluate_avg_representations,
};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgRow, Error, JoinAvgEngine, Limits};
use std::collections::BTreeMap;

fn field(id: u64, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable: true,
    }
}
fn rename(p: Plan, ids: &[u64]) -> Plan {
    let expressions = p
        .schema()
        .fields()
        .iter()
        .zip(ids)
        .map(|(f, id)| Projection {
            id: FieldId(*id),
            name: format!("alias{id}"),
            expr: Expr::Column(f.id),
        })
        .collect();
    Plan::project(p, expressions).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    }
}
fn collect(b: &mut BTreeMap<AvgRow, i64>, d: rock_engine::AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.try_to_owned().unwrap()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn aliases_keep_weighted_cuts_and_both_source_rollback() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21, 22]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let p =
        Plan::avg_decimal(j, vec![FieldId(11)], FieldId(22), FieldId(30), "avg".into()).unwrap();
    let left = |k, g| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(g)]).unwrap();
    let right = |id, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(1),
                Value::BigInt(id),
                Value::Decimal(Decimal::new(ty, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b, c) = (left(1, 9), right(1, 200), right(2, 600));
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    collect(&mut bag, e.output());
    assert!(bag.is_empty());
    collect(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(a.clone(), i64::MAX)],
            &vec![(b.clone(), i64::MAX), (c.clone(), i64::MAX)],
        )
        .unwrap(),
    );
    let render = |bag: &BTreeMap<AvgRow, i64>| -> Vec<_> {
        bag.iter()
            .map(|(r, w)| match r.values() {
                [Value::BigInt(g), Value::Numeric(n)] => (*g, n.to_string(), n.scale(), *w),
                _ => panic!("grouped AVG"),
            })
            .collect()
    };
    assert_eq!(render(&bag), vec![(9, "4.0000000000000000".into(), 16, 1)]);
    let src = Sources::from([
        (RelationId(1), vec![(a.clone(), i64::MAX)]),
        (
            RelationId(2),
            vec![(b.clone(), i64::MAX), (c.clone(), i64::MAX)],
        ),
    ]);
    let reference = evaluate_avg_representations(
        &p,
        &src,
        ReferenceLimits {
            rows: 1000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
    .unwrap();
    let [Value::BigInt(9), Value::Numeric(n)] = reference.keys().next().unwrap().values() else {
        panic!("reference")
    };
    assert_eq!(n.scale(), 16);
    assert_eq!(n.to_string(), "4.0000000000000000");
    collect(
        &mut bag,
        e.apply(Epoch(1), &vec![], &vec![(b, -i64::MAX)]).unwrap(),
    );
    assert_eq!(render(&bag), vec![(9, "6.0000000000000000".into(), 16, 1)]);
    let prior = e.output();
    let previous: Vec<_> = prior
        .iter()
        .map(|(r, w)| (r.try_to_owned().unwrap(), w))
        .collect();
    let fresh = left(2, 10);
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(fresh.clone(), 1)],
            &vec![(c.clone(), i64::MIN)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.try_to_owned().unwrap(), w))
            .collect::<Vec<_>>(),
        previous
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![(fresh.clone(), -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    let fresh_right = right(3, 900);
    assert_eq!(
        e.apply(
            Epoch(2),
            &vec![(fresh, -1)],
            &vec![(fresh_right.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(2), &vec![], &vec![(fresh_right, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(e.epoch(), Epoch(2));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.try_to_owned().unwrap(), w))
            .collect::<Vec<_>>(),
        previous
    );
    collect(
        &mut bag,
        e.apply(Epoch(2), &vec![], &vec![(c, -i64::MAX)]).unwrap(),
    );
    assert!(bag.is_empty());
}

#[test]
fn alias_input_limit_rejects_then_retry_preserves_source() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![field(1, LogicalType::BigInt)]).unwrap();
    let r = Schema::new(vec![
        field(2, LogicalType::BigInt),
        field(3, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let p = Plan::avg_decimal(j, vec![], FieldId(21), FieldId(30), "avg".into()).unwrap();
    let a = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let b = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::Decimal(Decimal::new(ty, 200).unwrap()),
        ],
    )
    .unwrap();
    let mut lim = limits();
    lim.input_rows = 1;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    assert_eq!(
        e.apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(b.clone(), 1)]),
        Err(Error::InputLimit)
    );
    assert_eq!(e.epoch(), Epoch(0));
    let initial: Vec<_> = e
        .output()
        .iter()
        .map(|(r, w)| (r.try_to_owned().unwrap(), w))
        .collect();
    assert_eq!(initial.len(), 1);
    assert!(matches!(initial[0].0.values(), [Value::Null]));
    assert!(
        e.apply(Epoch(0), &vec![(a, 1)], &vec![])
            .unwrap()
            .is_empty()
    );
    let out = e.apply(Epoch(1), &vec![], &vec![(b, 1)]).unwrap();
    let rows: Vec<_> = out
        .iter()
        .map(|(r, w)| (r.try_to_owned().unwrap(), w))
        .collect();
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .any(|(r, w)| *w == -1 && matches!(r.values(), [Value::Null]))
    );
    assert!(rows.iter().any(|(r,w)|*w == 1 && matches!(r.values(),[Value::Numeric(n)] if n.scale()==16 && n.to_string()=="2.0000000000000000")));
}

#[test]
fn projected_aliases_keep_scale_distinct_equal_values() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21, 22]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let p =
        Plan::avg_decimal(j, vec![FieldId(11)], FieldId(22), FieldId(30), "avg".into()).unwrap();
    let p = Plan::project(
        p,
        vec![Projection {
            id: FieldId(31),
            name: "avg".into(),
            expr: Expr::Column(FieldId(30)),
        }],
    )
    .unwrap();
    let left = |k| Row::new(&l, vec![Value::BigInt(k), Value::BigInt(k)]).unwrap();
    let right = |k, id, v| {
        Row::new(
            &r,
            vec![
                Value::BigInt(k),
                Value::BigInt(id),
                Value::Decimal(Decimal::new(ty, v).unwrap()),
            ],
        )
        .unwrap()
    };
    let mut e = JoinAvgEngine::new(&p, limits()).unwrap();
    let mut bag = BTreeMap::new();
    collect(&mut bag, e.output());
    collect(
        &mut bag,
        e.apply(
            Epoch(0),
            &vec![(left(1), 1), (left(2), 59_971_451)],
            &vec![
                (right(1, 0, 100), 9647),
                (right(1, 1, 200), 2853),
                (right(2, 0, 100), 9647),
                (right(2, 1, 200), 2853),
            ],
        )
        .unwrap(),
    );
    let values: Vec<_> = bag
        .iter()
        .map(|(r, w)| match r.values() {
            [Value::Numeric(n)] => (n.to_string(), n.scale(), *w),
            _ => panic!("AVG"),
        })
        .collect();
    assert_eq!(
        values,
        [
            ("1.2282400000000000".into(), 16, 1),
            ("1.22824000000000000000".into(), 20, 1)
        ]
    );
}

#[test]
fn alias_late_output_limit_preserves_both_sources_and_retries() {
    let ty = DecimalType::new(8, 2).unwrap();
    let l = Schema::new(vec![
        field(1, LogicalType::BigInt),
        field(2, LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(3, LogicalType::BigInt),
        field(4, LogicalType::BigInt),
        field(5, LogicalType::Decimal(ty)),
    ])
    .unwrap();
    let j = Plan::inner_join(
        rename(Plan::source(RelationId(1), l.clone()), &[10, 11]),
        rename(Plan::source(RelationId(2), r.clone()), &[20, 21, 22]),
        vec![(FieldId(10), FieldId(20))],
    )
    .unwrap();
    let p =
        Plan::avg_decimal(j, vec![FieldId(11)], FieldId(22), FieldId(30), "avg".into()).unwrap();
    let left = |key, group| Row::new(&l, vec![Value::BigInt(key), Value::BigInt(group)]).unwrap();
    let right = |id, amount| {
        Row::new(
            &r,
            vec![
                Value::BigInt(1),
                Value::BigInt(id),
                Value::Decimal(Decimal::new(ty, amount).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, fresh, old, new) = (left(1, 9), left(2, 10), right(1, 200), right(2, 400));
    let mut lim = limits();
    lim.output_rows = 1;
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    let initial = e
        .apply(Epoch(0), &vec![(a.clone(), 1)], &vec![(old.clone(), 1)])
        .unwrap();
    assert_eq!(initial.len(), 1);
    let before: Vec<_> = e
        .output()
        .iter()
        .map(|(r, w)| (r.try_to_owned().unwrap(), w))
        .collect();
    assert_eq!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(old.clone(), -1), (new.clone(), 1)]
        ),
        Err(Error::OutputLimit)
    );
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.try_to_owned().unwrap(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    );
    assert_eq!(
        e.apply(Epoch(1), &vec![], &vec![(new, -1)]),
        Err(Error::InvalidMultiplicity)
    );
    let delta = e
        .apply(Epoch(1), &vec![(a.clone(), -1)], &vec![(old.clone(), -1)])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert!(delta.iter().any(|(r,w)| w == -1 && matches!(r.values(), [Value::BigInt(9), Value::Numeric(n)] if n.scale()==16 && n.to_string()=="2.0000000000000000")));
    let delta = e
        .apply(Epoch(2), &vec![(a.clone(), 1)], &vec![(old.clone(), 1)])
        .unwrap();
    assert_eq!(delta.len(), 1);
    assert!(delta.iter().any(|(r,w)| w == 1 && matches!(r.values(), [Value::BigInt(9), Value::Numeric(n)] if n.scale()==16 && n.to_string()=="2.0000000000000000")));
    let delta = e.apply(Epoch(3), &vec![(a, -1)], &vec![(old, -1)]).unwrap();
    assert_eq!(delta.len(), 1);
    assert!(delta.iter().any(|(r,w)| w == -1 && matches!(r.values(), [Value::BigInt(9), Value::Numeric(n)] if n.scale()==16 && n.to_string()=="2.0000000000000000")));
}
