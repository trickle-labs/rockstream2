//! Independent snapshots and complete public UNION -> JOIN -> COUNT epochs.
use rock_algebra::{
    EvaluationError, Expr, Node, Plan, Projection, ReferenceLimits, Sources, evaluate,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;
fn schema(nullable: bool) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(3),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable,
        },
    ])
    .unwrap()
}
fn role(rel: u64, s: &Schema, k: u64, v: u64) -> Plan {
    Plan::project(
        Plan::source(RelationId(rel), s.clone()),
        vec![
            Projection {
                id: FieldId(k),
                name: "k".into(),
                expr: Expr::Column(FieldId(1)),
            },
            Projection {
                id: FieldId(v),
                name: "v".into(),
                expr: Expr::Column(FieldId(3)),
            },
        ],
    )
    .unwrap()
}
fn plan(
    r: &Schema,
    s: &Schema,
    second_r: bool,
    right_r: bool,
    expr: Option<Expr>,
    grouped: bool,
) -> Plan {
    let l = role(1, r, 11, 12);
    let b = if second_r {
        role(1, r, 21, 22)
    } else {
        role(2, s, 21, 22)
    };
    let union = Plan::union_all(l, b).unwrap();
    let right = if right_r {
        role(1, r, 31, 32)
    } else {
        role(2, s, 31, 32)
    };
    let j = Plan::inner_join(union, right, vec![(FieldId(11), FieldId(31))]).unwrap();
    Plan::count(
        j,
        if grouped { vec![FieldId(11)] } else { vec![] },
        expr,
        FieldId(40),
        "n".into(),
    )
    .unwrap()
}
fn snap(
    p: &Plan,
    r: Vec<(Row, i64)>,
    s: Vec<(Row, i64)>,
) -> Result<BTreeMap<Row, i64>, EvaluationError> {
    evaluate(
        p,
        &Sources::from([(RelationId(1), r), (RelationId(2), s)]),
        ReferenceLimits {
            rows: 10000,
            bytes: 100_000_000,
            work: 1_000_000_000,
        },
    )
}
fn bounds() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn join(r: &Schema, s: &Schema, repeated: bool, right_r: bool) -> Plan {
    let p = plan(r, s, repeated, right_r, None, false);
    let Node::Count { input, .. } = p.node() else {
        unreachable!()
    };
    (**input).clone()
}
fn literal(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn post(p: Plan, bad: bool) -> Plan {
    Plan::project(
        p,
        vec![
            Projection {
                id: FieldId(51),
                name: "k".into(),
                expr: Expr::Column(FieldId(11)),
            },
            Projection {
                id: FieldId(52),
                name: "v".into(),
                expr: if bad {
                    Expr::Add(Box::new(Expr::Column(FieldId(12))), Box::new(literal(1)))
                } else {
                    Expr::Column(FieldId(12))
                },
            },
        ],
    )
    .unwrap()
}
fn counted(p: Plan, expr: Option<Expr>) -> Plan {
    Plan::count(p, vec![FieldId(51)], expr, FieldId(60), "n".into()).unwrap()
}
fn accumulate(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += *w;
    }
    b.retain(|_, w| *w != 0);
}
fn mk(s: &Schema, index: usize) -> Row {
    let k = (index / 6 + 1) as i64;
    let v = [None, Some(-1), Some(2)][index % 3];
    Row::new(
        s,
        vec![
            Value::BigInt(k),
            Value::BigInt((index % 6) as i64),
            v.map_or(Value::Null, Value::BigInt),
        ],
    )
    .unwrap()
}
fn generated_plan(r: &Schema, s: &Schema, repeated: bool, filtered: bool) -> Plan {
    let stage = post(join(r, s, repeated, !repeated), false);
    let stage = if filtered {
        Plan::filter(
            stage,
            Expr::Greater(Box::new(Expr::Column(FieldId(52))), Box::new(literal(0))),
        )
        .unwrap()
    } else {
        stage
    };
    counted(stage, Some(Expr::Column(FieldId(52))))
}
fn raw(
    p: &Plan,
    repeated: bool,
    filtered: bool,
    r: &[i64; 12],
    s: &[i64; 12],
) -> BTreeMap<Row, i64> {
    let vals = [None, Some(-1), Some(2)];
    let mut groups = BTreeMap::<i64, (i64, i64)>::new();
    for branch in 0..2 {
        let left = if branch == 0 || repeated { r } else { s };
        let right = if repeated { s } else { r };
        for (i, lw) in left.iter().enumerate() {
            let value = vals[i % 3];
            if filtered && !value.is_some_and(|x| x > 0) {
                continue;
            }
            for (j, rw) in right.iter().enumerate() {
                if i / 6 != j / 6 {
                    continue;
                }
                let weight = lw * rw;
                if weight == 0 {
                    continue;
                }
                let g = groups.entry((i / 6 + 1) as i64).or_default();
                g.0 += weight;
                if value.is_some() {
                    g.1 += weight;
                }
            }
        }
    }
    groups
        .into_iter()
        .map(|(k, (_, n))| {
            (
                Row::new(p.schema(), vec![Value::BigInt(k), Value::BigInt(n)]).unwrap(),
                1,
            )
        })
        .collect()
}
fn next(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed
}
#[test]
fn independent_complete_cut_histories() {
    let (rs, ss) = (schema(true), schema(true));
    let rrows: Vec<_> = (0..12).map(|i| mk(&rs, i)).collect();
    let srows: Vec<_> = (0..12).map(|i| mk(&ss, i)).collect();
    let mut coverage = [false; 5];
    for repeated in [false, true] {
        for filtered in [false, true] {
            for init in [1u64, 7, 1234567] {
                let p = generated_plan(&rs, &ss, repeated, filtered);
                let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
                let (mut r, mut s) = ([0i64; 12], [0i64; 12]);
                let mut actual = BTreeMap::new();
                accumulate(&mut actual, e.output());
                assert!(actual.is_empty());
                let empty = vec![];
                let invalid_r = vec![(rrows[0].clone(), -1)];
                let invalid_s = vec![(srows[0].clone(), -1)];
                assert_eq!(
                    e.apply_sources(
                        Epoch(0),
                        &[(RelationId(1), &invalid_r), (RelationId(2), &empty)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    e.apply_sources(
                        Epoch(0),
                        &[(RelationId(1), &empty), (RelationId(2), &invalid_s)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(0));
                let mut seed = init;
                for epoch in 0..60 {
                    let ri = (next(&mut seed) >> 32) as usize % 12;
                    let si = (next(&mut seed) >> 32) as usize % 12;
                    let dr = if r[ri] == 0 || (next(&mut seed) >> 32) & 1 == 0 {
                        1
                    } else {
                        -1
                    };
                    let ds = if s[si] == 0 || (next(&mut seed) >> 32) & 1 == 0 {
                        1
                    } else {
                        -1
                    };
                    let rb = vec![(rrows[ri].clone(), dr)];
                    let sb = vec![(srows[si].clone(), ds)];
                    let old = actual.clone();
                    accumulate(
                        &mut actual,
                        e.apply_sources(
                            Epoch(epoch),
                            &[(RelationId(1), &rb), (RelationId(2), &sb)],
                        )
                        .unwrap(),
                    );
                    r[ri] += dr;
                    s[si] += ds;
                    coverage[0] |= dr < 0;
                    coverage[1] |= ds < 0;
                    coverage[2] |= actual != old;
                    for k in 0..2 {
                        let offset = k * 6;
                        let right = if repeated { &s } else { &r };
                        coverage[3] |=
                            r[offset] > 0 && right[offset..offset + 6].iter().sum::<i64>() > 0;
                        coverage[4] |= r[offset + 2] > 0
                            && r[offset + 5] > 0
                            && right[offset..offset + 6].iter().sum::<i64>() > 0;
                    }
                    let expected = raw(&p, repeated, filtered, &r, &s);
                    assert_eq!(
                        actual, expected,
                        "repeated={repeated} filtered={filtered} seed={init} epoch={epoch}"
                    );
                    let ref_r = rrows.iter().cloned().zip(r).collect();
                    let ref_s = srows.iter().cloned().zip(s).collect();
                    assert_eq!(snap(&p, ref_r, ref_s), Ok(expected));
                }
            }
        }
    }
    assert_eq!(
        coverage, [true; 5],
        "retract both sources, output change, NULL match and projected collision"
    );
}
#[test]
fn valid_cross_branch_preimage_replacement_cancels() {
    let (rs, ss) = (schema(true), schema(true));
    let p = generated_plan(&rs, &ss, false, false);
    let mut e = JoinCountEngine::new(&p, bounds()).unwrap();
    let a = mk(&rs, 2);
    let ap = mk(&rs, 5);
    let b = mk(&ss, 2);
    let bp = mk(&ss, 5);
    let first = vec![(a.clone(), 1)];
    let second = vec![(b.clone(), 1)];
    let expected = Row::new(p.schema(), vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    assert_eq!(
        e.apply_sources(
            Epoch(0),
            &[(RelationId(1), &first), (RelationId(2), &second)]
        )
        .unwrap(),
        &[(expected, 1)]
    );
    let dr = vec![(a, -1), (ap, 1)];
    let ds = vec![(b, -1), (bp, 1)];
    assert!(
        e.apply_sources(Epoch(1), &[(RelationId(1), &dr), (RelationId(2), &ds)])
            .unwrap()
            .is_empty()
    );
}
