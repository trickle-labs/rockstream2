use rock_algebra::{Expr, Plan, Projection, ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinCountEngine, Limits};
use std::collections::BTreeMap;

type Bag = BTreeMap<String, i64>;
fn f(id: u64, ty: LogicalType, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: format!("f{id}"),
        data_type: ty,
        nullable,
    }
}
fn render(row: &Row) -> String {
    row.values()
        .iter()
        .map(|v| match v {
            Value::BigInt(x) => x.to_string(),
            Value::Null => "NULL".into(),
            Value::Numeric(x) => {
                assert_eq!(x.scale(), 0);
                x.to_string()
            }
            _ => panic!("unexpected result"),
        })
        .collect::<Vec<_>>()
        .join(":")
}
fn collect(b: &mut Bag, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(render(r)).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn rng(s: &mut u64) -> u64 {
    *s = s
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *s >> 32
}
#[test]
fn independent_seeded_grouped_and_collapsed_histories() {
    let ty = DecimalType::new(8, 0).unwrap();
    let ls = Schema::new(vec![
        f(1, LogicalType::BigInt, true),
        f(2, LogicalType::BigInt, true),
    ])
    .unwrap();
    let rs = Schema::new(vec![
        f(3, LogicalType::BigInt, true),
        f(4, LogicalType::BigInt, false),
        f(5, LogicalType::Decimal(ty), true),
    ])
    .unwrap();
    let left_raw = [
        (Some(1), Some(1)),
        (Some(1), Some(2)),
        (Some(2), None),
        (None, Some(3)),
    ];
    let right_raw = [
        (Some(1), Some(2i128)),
        (Some(1), Some(-2)),
        (Some(1), None),
        (Some(2), Some(0)),
        (None, Some(7)),
    ];
    let left_rows: Vec<Row> = left_raw
        .iter()
        .map(|(k, g)| {
            Row::new(
                &ls,
                vec![
                    k.map_or(Value::Null, Value::BigInt),
                    g.map_or(Value::Null, Value::BigInt),
                ],
            )
            .unwrap()
        })
        .collect();
    let right_rows: Vec<Row> = right_raw
        .iter()
        .enumerate()
        .map(|(i, (k, v))| {
            Row::new(
                &rs,
                vec![
                    k.map_or(Value::Null, Value::BigInt),
                    Value::BigInt(i as i64),
                    v.map_or(Value::Null, |n| {
                        Value::Decimal(Decimal::new(ty, n).unwrap())
                    }),
                ],
            )
            .unwrap()
        })
        .collect();
    let join = Plan::inner_join(
        Plan::source(RelationId(1), ls.clone()),
        Plan::source(RelationId(2), rs.clone()),
        vec![(FieldId(1), FieldId(3))],
    )
    .unwrap();
    let grouped =
        Plan::sum_decimal(join, vec![FieldId(2)], FieldId(5), FieldId(6), "s".into()).unwrap();
    let projected = Plan::project(
        grouped.clone(),
        vec![Projection {
            id: FieldId(9),
            name: "s".into(),
            expr: Expr::Column(FieldId(6)),
        }],
    )
    .unwrap();
    let lim = Limits {
        input_rows: 64,
        state_rows: 256,
        output_rows: 64,
        bytes: 100_000_000,
        work: 2_000_000_000,
    };
    let mut engines = [
        JoinCountEngine::new(&grouped, lim).unwrap(),
        JoinCountEngine::new(&projected, lim).unwrap(),
    ];
    let mut seen = [Bag::new(), Bag::new()];
    for i in 0..2 {
        collect(&mut seen[i], engines[i].output());
        assert!(seen[i].is_empty());
    }
    let mut previous_l = [0i64; 4];
    let mut previous_r = [0i64; 5];
    let mut seed = 0x5cf9_ecaf_2026u64;
    let mut collisions = false;
    let mut nulls = false;
    let mut negative = false;
    for epoch in 0..48u64 {
        let mut nl = [0i64; 4];
        let mut nr = [0i64; 5];
        for n in &mut nl {
            *n = (rng(&mut seed) % 3) as i64;
        }
        for n in &mut nr {
            *n = (rng(&mut seed) % 3) as i64;
        }
        let dl: Vec<_> = left_rows
            .iter()
            .enumerate()
            .filter(|(i, _)| nl[*i] != previous_l[*i])
            .map(|(i, r)| (r.clone(), nl[i] - previous_l[i]))
            .collect();
        let dr: Vec<_> = right_rows
            .iter()
            .enumerate()
            .filter(|(i, _)| nr[*i] != previous_r[*i])
            .map(|(i, r)| (r.clone(), nr[i] - previous_r[i]))
            .collect();
        let mut groups: BTreeMap<Option<i64>, (i128, i128)> = BTreeMap::new();
        for (i, (lk, g)) in left_raw.iter().enumerate() {
            for (j, (rk, v)) in right_raw.iter().enumerate() {
                if lk.is_some() && lk == rk {
                    let mass = i128::from(nl[i]) * i128::from(nr[j]);
                    if mass > 0 {
                        let p = groups.entry(*g).or_default();
                        if let Some(x) = v {
                            p.0 += mass;
                            p.1 += mass * x;
                        }
                    }
                }
            }
        }
        let mut raw = [Bag::new(), Bag::new()];
        for (g, (n, sum)) in groups {
            let value = if n == 0 {
                nulls = true;
                "NULL".to_string()
            } else {
                if sum < 0 {
                    negative = true;
                }
                sum.to_string()
            };
            let group = g.map_or("NULL".to_string(), |x| x.to_string());
            *raw[0].entry(format!("{group}:{value}")).or_default() += 1;
            *raw[1].entry(value).or_default() += 1;
        }
        collisions |= raw[1].values().any(|n| *n > 1);
        for i in 0..2 {
            let before = engines[i].output().to_vec();
            let bad = Row::new(
                &rs,
                vec![Value::BigInt(99), Value::BigInt(999), Value::Null],
            )
            .unwrap();
            assert_eq!(
                engines[i].apply(Epoch(epoch), &dl, &vec![(bad, -1)]),
                Err(Error::InvalidMultiplicity)
            );
            assert_eq!(engines[i].epoch(), Epoch(epoch));
            assert_eq!(engines[i].output(), before);
            collect(
                &mut seen[i],
                engines[i].apply(Epoch(epoch), &dl, &dr).unwrap(),
            );
            assert_eq!(
                seen[i], raw[i],
                "raw mismatch seed 0x5cf9ecaf2026 epoch {epoch} mode {i}"
            );
            let sources = Sources::from([
                (
                    RelationId(1),
                    left_rows
                        .iter()
                        .enumerate()
                        .filter(|(j, _)| nl[*j] > 0)
                        .map(|(j, r)| (r.clone(), nl[j]))
                        .collect(),
                ),
                (
                    RelationId(2),
                    right_rows
                        .iter()
                        .enumerate()
                        .filter(|(j, _)| nr[*j] > 0)
                        .map(|(j, r)| (r.clone(), nr[j]))
                        .collect(),
                ),
            ]);
            let reference = evaluate(
                if i == 0 { &grouped } else { &projected },
                &sources,
                ReferenceLimits {
                    work: 100_000_000,
                    rows: 10000,
                    bytes: 100_000_000,
                },
            )
            .unwrap();
            let mut converted = Bag::new();
            for (r, w) in reference {
                *converted.entry(render(&r)).or_default() += w;
            }
            assert_eq!(converted, raw[i], "reference mismatch epoch {epoch}");
        }
        previous_l = nl;
        previous_r = nr;
    }
    assert!(
        collisions && nulls && negative,
        "coverage collision={collisions} null={nulls} negative={negative}"
    );
}

// Python integer oracle: (2**63-1)**2 * 99_999_999 has 153 bits.
#[test]
fn independent_wide_signed_replacements_and_null_retry() {
    let ty = DecimalType::new(8, 0).unwrap();
    let ls = Schema::new(vec![
        f(1, LogicalType::BigInt, false),
        f(2, LogicalType::BigInt, false),
    ])
    .unwrap();
    let rs = Schema::new(vec![
        f(3, LogicalType::BigInt, false),
        f(4, LogicalType::Decimal(ty), true),
    ])
    .unwrap();
    let plan = Plan::sum_decimal(
        Plan::inner_join(
            Plan::source(RelationId(1), ls.clone()),
            Plan::source(RelationId(2), rs.clone()),
            vec![(FieldId(1), FieldId(3))],
        )
        .unwrap(),
        vec![FieldId(2)],
        FieldId(4),
        FieldId(6),
        "s".into(),
    )
    .unwrap();
    let l = Row::new(&ls, vec![Value::BigInt(1), Value::BigInt(9)]).unwrap();
    let r = |v: Option<i128>| {
        Row::new(
            &rs,
            vec![
                Value::BigInt(1),
                v.map_or(Value::Null, |x| {
                    Value::Decimal(Decimal::new(ty, x).unwrap())
                }),
            ],
        )
        .unwrap()
    };
    let (pos, neg, null) = (r(Some(99_999_999)), r(Some(-99_999_999)), r(None));
    let m = i64::MAX;
    let mut e = JoinCountEngine::new(
        &plan,
        Limits {
            input_rows: 64,
            state_rows: 256,
            output_rows: 64,
            bytes: 100_000_000,
            work: 2_000_000_000,
        },
    )
    .unwrap();
    let mut bag = Bag::new();
    collect(&mut bag, e.output());
    assert!(bag.is_empty());
    let expected = [
        "9:8507059087952869854505074931026342340667498751",
        "9:-8507059087952869854505074931026342340667498751",
        "9:0",
        "9:NULL",
    ];
    let batches = [
        vec![(pos.clone(), m)],
        vec![(pos.clone(), -m), (neg.clone(), m)],
        vec![(pos.clone(), m)],
        vec![(pos, -m), (neg, -m), (null.clone(), m)],
    ];
    let snapshots = [
        vec![(r(Some(99_999_999)), m)],
        vec![(r(Some(-99_999_999)), m)],
        vec![(r(Some(99_999_999)), m), (r(Some(-99_999_999)), m)],
        vec![(null, m)],
    ];
    for epoch in 0..4 {
        let ld = if epoch == 0 {
            vec![(l.clone(), m)]
        } else {
            vec![]
        };
        let before = e.output().to_vec();
        assert_eq!(
            e.apply(Epoch(epoch as u64), &vec![], &vec![(r(Some(3)), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.output(), before);
        assert_eq!(e.epoch(), Epoch(epoch as u64));
        collect(
            &mut bag,
            e.apply(Epoch(epoch as u64), &ld, &batches[epoch]).unwrap(),
        );
        let raw = Bag::from([(expected[epoch].to_string(), 1)]);
        assert_eq!(bag, raw);
        let reference = evaluate(
            &plan,
            &Sources::from([
                (RelationId(1), vec![(l.clone(), m)]),
                (RelationId(2), snapshots[epoch].clone()),
            ]),
            ReferenceLimits {
                work: 100_000_000,
                rows: 10000,
                bytes: 100_000_000,
            },
        )
        .unwrap();
        let mut got = Bag::new();
        for (row, w) in reference {
            *got.entry(render(&row)).or_default() += w;
        }
        assert_eq!(got, raw);
    }
}
