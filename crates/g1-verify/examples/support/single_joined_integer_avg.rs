use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
pub const SQL: [&str; 3] = [
    "SELECT l.region,AVG(r.v) AS value FROM l JOIN r ON l.k=r.k WHERE l.flag+1>0 GROUP BY l.region",
    "SELECT l.region,AVG(r.other) AS value FROM l JOIN r ON l.k=r.k WHERE l.flag+1>0 GROUP BY l.region",
    "SELECT l.region,AVG(r.v) AS value FROM l JOIN r ON l.alt=r.k WHERE l.flag+1>0 GROUP BY l.region",
];
pub const SCALAR: &str = "SELECT AVG(r.v) AS value FROM l JOIN r ON l.k=r.k WHERE l.flag+1>0";
fn field(id: u64, name: &str, nullable: bool) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable,
    }
}
fn render(v: &[Value], w: i64) -> String {
    assert_eq!(w, 1);
    let (region, value) = match v {
        [Value::BigInt(region), v] => (Some(region), v),
        [v] => (None, v),
        _ => panic!(),
    };
    let value = match value {
        Value::Null => "NULL:NA".into(),
        Value::Numeric(v) => format!("{v}:{}", v.scale()),
        _ => panic!(),
    };
    match region {
        Some(region) => format!("{region}:{value}"),
        None => value,
    }
}
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
fn update(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w;
    }
    b.retain(|_, w| *w != 0);
}
pub fn cuts() -> Vec<String> {
    let l = Schema::new(vec![
        field(1, "id", false),
        field(2, "k", true),
        field(3, "alt", true),
        field(4, "region", true),
        field(5, "flag", true),
    ])
    .unwrap();
    let r = Schema::new(vec![
        field(6, "id", false),
        field(7, "k", true),
        field(8, "v", true),
        field(9, "other", true),
    ])
    .unwrap();
    let relations = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plans: Vec<_> = SQL
        .iter()
        .chain([&SCALAR])
        .map(|q| bind_join(q, &relations).unwrap())
        .collect();
    let limits = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 200_000_000,
        work: 2_000_000_000,
    };
    let left = |region, flag| {
        Row::new(
            &l,
            vec![
                Value::BigInt(1),
                Value::BigInt(1),
                Value::BigInt(99),
                Value::BigInt(region),
                Value::BigInt(flag),
            ],
        )
        .unwrap()
    };
    let right = |id, k, v: Option<i64>, other| {
        Row::new(
            &r,
            vec![
                Value::BigInt(id),
                Value::BigInt(k),
                v.map_or(Value::Null, Value::BigInt),
                Value::BigInt(other),
            ],
        )
        .unwrap()
    };
    let (l10, l20, l30, bad) = (left(10, 1), left(20, 1), left(30, 2), left(30, i64::MAX));
    let (n, decoy, v3, v3b, v5, v7) = (
        right(10, 1, None, 7),
        right(90, 99, Some(100), 42),
        right(11, 1, Some(3), 9),
        right(12, 1, Some(3), 9),
        right(11, 1, Some(5), 9),
        right(11, 1, Some(7), 9),
    );
    let epochs = [
        (
            vec![(l10.clone(), 1)],
            vec![(n.clone(), 1), (decoy.clone(), 1)],
        ),
        (vec![], vec![(v3.clone(), 1), (v3b.clone(), 1)]),
        (
            vec![(l10, -1), (l20.clone(), 1)],
            vec![(v3, -1), (v5.clone(), 1)],
        ),
        (vec![], vec![]),
        (
            vec![(l20.clone(), -1), (l30.clone(), 1)],
            vec![(v5.clone(), -1), (v7.clone(), 1)],
        ),
        (
            vec![(l30, -1)],
            vec![(n, -1), (decoy, -1), (v3b, -1), (v7.clone(), -1)],
        ),
    ];
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, limits).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<AvgRow, i64>::new(); plans.len()];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let (mut lb, mut rb) = (BTreeMap::<Row, i64>::new(), BTreeMap::<Row, i64>::new());
    let mut output = Vec::new();
    let scalar_expected = [
        "NULL:NA",
        "NULL:NA",
        "3.0000000000000000:16",
        "4.0000000000000000:16",
        "4.0000000000000000:16",
        "5.0000000000000000:16",
        "NULL:NA",
    ];
    for cut in 0..=epochs.len() {
        if cut > 0 {
            let (dl, dr) = &epochs[cut - 1];
            if cut == 4 {
                let before = engines[0]
                    .output()
                    .iter()
                    .map(|(r, w)| (r.to_owned(), w))
                    .collect::<Vec<_>>();
                assert_eq!(
                    engines[0]
                        .apply(
                            Epoch(3),
                            &vec![(l20.clone(), -1), (bad.clone(), 1)],
                            &vec![(v5.clone(), -1), (v7.clone(), 1)]
                        )
                        .err(),
                    Some(Error::Overflow)
                );
                assert_eq!(engines[0].epoch(), Epoch(3));
                assert_eq!(
                    engines[0]
                        .output()
                        .iter()
                        .map(|(r, w)| (r.to_owned(), w))
                        .collect::<Vec<_>>(),
                    before
                );
                assert_eq!(
                    engines[0]
                        .apply(Epoch(3), &vec![(bad.clone(), -1)], &vec![])
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                assert_eq!(
                    engines[0]
                        .apply(Epoch(3), &vec![], &vec![(v7.clone(), -1)])
                        .err(),
                    Some(Error::InvalidMultiplicity)
                );
                output.push("error|Overflow".into());
            }
            if cut != 4 {
                let epoch = if cut > 4 { cut - 2 } else { cut - 1 };
                for (i, e) in engines.iter_mut().enumerate() {
                    add(&mut bags[i], e.apply(Epoch(epoch as u64), dl, dr).unwrap());
                }
                update(&mut lb, dl);
                update(&mut rb, dr);
            }
        }
        let src = Sources::from([
            (
                RelationId(1),
                lb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                rb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let mut parts = Vec::new();
        for (i, p) in plans.iter().enumerate() {
            let actual = bags[i]
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>();
            let reference = evaluate_avg_representations(p, &src, refs)
                .unwrap()
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>();
            assert_eq!(actual, reference, "cut {cut} plan {i}");
            if i == 3 {
                assert_eq!(actual, [scalar_expected[cut]]);
            } else {
                parts.push(actual.join(","));
            }
        }
        output.push(format!("{cut}|{}", parts.join("|")));
    }
    output
}
#[cfg(test)]
mod tests {
    #[test]
    fn independent_raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|||",
                "1|10:NULL:NA|10:7.0000000000000000:16|10:100.0000000000000000:16",
                "2|10:3.0000000000000000:16|10:8.3333333333333333:16|10:100.0000000000000000:16",
                "3|20:4.0000000000000000:16|20:8.3333333333333333:16|20:100.0000000000000000:16",
                "error|Overflow",
                "4|20:4.0000000000000000:16|20:8.3333333333333333:16|20:100.0000000000000000:16",
                "5|30:5.0000000000000000:16|30:8.3333333333333333:16|30:100.0000000000000000:16",
                "6|||"
            ]
        );
    }
}
