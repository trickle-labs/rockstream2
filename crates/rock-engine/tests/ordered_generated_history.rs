//! Independent finite complete-cut model; BIGINT/NULL histories.
use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;

fn schema(id: u64) -> Schema {
    Schema::new(
        (id..id + 2)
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
fn row(s: &Schema, k: i64, v: Option<i64>) -> Row {
    Row::new(
        s,
        vec![Value::BigInt(k), v.map_or(Value::Null, Value::BigInt)],
    )
    .unwrap()
}
fn col(n: u64) -> Expr {
    Expr::Column(FieldId(n))
}
fn lit(n: i64) -> Expr {
    Expr::Literal {
        value: Value::BigInt(n),
        data_type: LogicalType::BigInt,
    }
}
fn filter(p: Plan, id: u64) -> Plan {
    Plan::filter(p, Expr::Greater(Box::new(col(id)), Box::new(lit(0)))).unwrap()
}
fn project(p: Plan, k: u64, v: u64) -> Plan {
    Plan::project(
        p,
        vec![
            Projection {
                id: FieldId(11),
                name: "key".into(),
                expr: col(k),
            },
            Projection {
                id: FieldId(12),
                name: "value".into(),
                expr: col(v),
            },
        ],
    )
    .unwrap()
}
fn plan(mode: u8, grouped: bool) -> Plan {
    let j = Plan::inner_join(
        Plan::source(RelationId(1), schema(1)),
        Plan::source(RelationId(2), schema(3)),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let p = match mode {
        0 => project(j, 1, 4),
        1 => filter(project(j, 1, 4), 12),
        2 => project(filter(j, 4), 1, 4),
        _ => unreachable!(),
    };
    Plan::count(
        p,
        if grouped { vec![FieldId(11)] } else { vec![] },
        Some(col(12)),
        FieldId(20),
        "n".into(),
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 64,
        state_rows: 512,
        output_rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    }
}
fn output(p: &Plan, k: Option<i64>, n: i64) -> Row {
    let mut v = vec![];
    if let Some(k) = k {
        v.push(Value::BigInt(k));
    }
    v.push(Value::BigInt(n));
    Row::new(p.schema(), v).unwrap()
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn step(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed
}
fn raw(p: &Plan, mode: u8, grouped: bool, l: &[i64; 4], r: &[i64; 6]) -> BTreeMap<Row, i64> {
    let vals = [Some(-1), None, Some(2)];
    let mut groups = BTreeMap::<i64, (i64, i64)>::new();
    for (i, lw) in l.iter().enumerate() {
        for (j, rw) in r.iter().enumerate() {
            if i / 2 != j / 3 {
                continue;
            }
            let value = vals[j % 3];
            if mode != 0 && !value.is_some_and(|v| v > 0) {
                continue;
            }
            let weight = lw * rw;
            if weight == 0 {
                continue;
            }
            let g = groups.entry((i / 2 + 1) as i64).or_default();
            g.0 += weight;
            if value.is_some() {
                g.1 += weight;
            }
        }
    }
    let mut result = BTreeMap::new();
    if grouped {
        for (k, (_, count)) in groups {
            result.insert(output(p, Some(k), count), 1);
        }
    } else {
        result.insert(output(p, None, groups.values().map(|x| x.1).sum()), 1);
    }
    result
}
#[test]
fn deterministic_complete_cut_histories() {
    let (ls, rs) = (schema(1), schema(3));
    let left: Vec<_> = (0..4)
        .map(|i| row(&ls, (i / 2 + 1) as i64, Some((i % 2) as i64)))
        .collect();
    let vs = [Some(-1), None, Some(2)];
    let right: Vec<_> = (0..6)
        .map(|i| row(&rs, (i / 3 + 1) as i64, vs[i % 3]))
        .collect();
    let mut coverage = [false; 5];
    for mode in 0..3 {
        for grouped in [false, true] {
            for initial in [1u64, 7, 1234567] {
                let p = plan(mode, grouped);
                let mut e = JoinCountEngine::new(&p, limits()).unwrap();
                let (mut l, mut r) = ([0i64; 4], [0i64; 6]);
                let mut actual = BTreeMap::new();
                add(&mut actual, e.output());
                assert_eq!(actual, raw(&p, mode, grouped, &l, &r));
                assert_eq!(
                    e.apply(Epoch(0), &vec![(left[0].clone(), -1)], &vec![]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    e.apply(Epoch(0), &vec![], &vec![(right[0].clone(), -1)]),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(0));
                let mut seed = initial;
                for epoch in 0..80 {
                    let li = (step(&mut seed) >> 32) as usize % 4;
                    let ri = (step(&mut seed) >> 32) as usize % 6;
                    let dl = if l[li] == 0 || step(&mut seed).is_multiple_of(2) {
                        1
                    } else {
                        -1
                    };
                    let dr = if r[ri] == 0 || step(&mut seed).is_multiple_of(2) {
                        1
                    } else {
                        -1
                    };
                    let previous = actual.clone();
                    coverage[0] |= dl < 0;
                    coverage[1] |= dr < 0;
                    add(
                        &mut actual,
                        e.apply(
                            Epoch(epoch),
                            &vec![(left[li].clone(), dl)],
                            &vec![(right[ri].clone(), dr)],
                        )
                        .unwrap(),
                    );
                    l[li] += dl;
                    r[ri] += dr;
                    coverage[2] |= actual != previous;
                    coverage[3] |= (l[0] + l[1] > 0 && r[1] > 0) || (l[2] + l[3] > 0 && r[4] > 0);
                    coverage[4] |=
                        (l[0] > 0 && l[1] > 0 && r[2] > 0) || (l[2] > 0 && l[3] > 0 && r[5] > 0);
                    let expected = raw(&p, mode, grouped, &l, &r);
                    assert_eq!(
                        actual, expected,
                        "mode={mode} grouped={grouped} seed={initial} epoch={epoch}"
                    );
                    let sources = Sources::from([
                        (RelationId(1), left.iter().cloned().zip(l).collect()),
                        (RelationId(2), right.iter().cloned().zip(r).collect()),
                    ]);
                    assert_eq!(
                        evaluate(
                            &p,
                            &sources,
                            ReferenceLimits {
                                rows: 10000,
                                bytes: 100_000_000,
                                work: 1_000_000_000
                            }
                        )
                        .unwrap(),
                        expected,
                        "reference mode={mode} grouped={grouped} seed={initial} epoch={epoch}"
                    );
                }
            }
        }
    }
    assert_eq!(
        coverage, [true; 5],
        "must exercise retractions, output change, NULL match, and projection collisions"
    );
    let unfiltered = plan(0, true);
    let filtered = plan(1, true);
    let l = [1, 0, 0, 0];
    let r = [1, 1, 1, 0, 0, 0];
    assert_eq!(
        raw(&unfiltered, 0, true, &l, &r),
        BTreeMap::from([(output(&unfiltered, Some(1), 2), 1)])
    );
    assert_eq!(
        raw(&filtered, 1, true, &l, &r),
        BTreeMap::from([(output(&filtered, Some(1), 1), 1)])
    );
}
