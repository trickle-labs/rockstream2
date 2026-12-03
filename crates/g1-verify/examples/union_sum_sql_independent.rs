//! Independent original SQL over UNION role DECIMAL SUM; currently fenced.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 7] = [
    "SELECT u.k, SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.k=t.k GROUP BY u.k",
    "SELECT SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.k=t.k",
    "SELECT u.k, SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM r) u JOIN r t ON u.k=t.k GROUP BY u.k",
    "SELECT SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM r) u JOIN r t ON u.k=t.k",
    "SELECT u.k, SUM(t.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.id=t.id GROUP BY u.k",
    "SELECT u.k, SUM(u.amount) AS total FROM (SELECT k,id,amount FROM r UNION ALL SELECT k,id,amount FROM s) u JOIN r t ON u.k=t.k GROUP BY u.k",
    "SELECT a.k, SUM(t.amount) AS total FROM r a JOIN r t ON a.k=t.k GROUP BY a.k",
];
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, name: &str, ty| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    };
    let schema = Schema::new(vec![
        f(1, "k", LogicalType::BigInt),
        f(2, "id", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "r",
            id: RelationId(1),
            schema: &schema,
        },
        Relation {
            name: "s",
            id: RelationId(2),
            schema: &schema,
        },
    ];
    let plans: Vec<_> = SQL[..6]
        .iter()
        .map(|sql| bind_join(sql, &rel).expect("binder must admit UNION-role DECIMAL SUM"))
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 256,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, lim).unwrap())
        .collect();
    let row = |k, id, v: Option<i128>| {
        Row::new(
            &schema,
            vec![
                Value::BigInt(k),
                Value::BigInt(id),
                v.map_or(Value::Null, |x| Value::Decimal(Decimal::new(d, x).unwrap())),
            ],
        )
        .unwrap()
    };
    let (a, b, n, c, x, y, z) = (
        row(1, 1, Some(100)),
        row(1, 2, Some(-100)),
        row(2, 3, None),
        row(1, 6, None),
        row(1, 4, Some(500)),
        row(2, 5, Some(100)),
        row(1, 7, Some(-500)),
    );
    let epochs = [
        (
            vec![(a.clone(), 2), (b.clone(), 1), (n.clone(), 1)],
            vec![(x.clone(), 1), (y.clone(), 1)],
        ),
        (
            vec![(a.clone(), -1), (c.clone(), 1)],
            vec![(x, -1), (z.clone(), 1)],
        ),
        (vec![(b, -1)], vec![]),
        (vec![(a, -1)], vec![]),
        (vec![(c, -1), (n, -1)], vec![(z, -1), (y, -1)]),
    ];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (r, w) in d {
            *b.entry(r.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| {
                assert_eq!(*w, 1);
                let v = |x: &Value| match x {
                    Value::Null => "NULL".into(),
                    Value::Numeric(n) => {
                        assert_eq!(n.scale(), 2);
                        n.to_string()
                    }
                    _ => panic!("sum"),
                };
                match r.values() {
                    [Value::BigInt(k), x] => format!("{k}:{}", v(x)),
                    [x] => v(x),
                    _ => panic!("output"),
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    }
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 6];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let ref_limits = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut rb = BTreeMap::new();
    let mut sb = BTreeMap::new();
    let empty = Sources::from([(RelationId(1), vec![]), (RelationId(2), vec![])]);
    for (i, p) in plans.iter().enumerate() {
        assert_eq!(bags[i], evaluate(p, &empty, ref_limits).unwrap());
    }
    let mut out = vec![format!(
        "0|{}|{}|{}|{}",
        render(&bags[0]),
        render(&bags[1]),
        render(&bags[2]),
        render(&bags[3])
    )];
    for (i, (dr, ds)) in epochs.iter().enumerate() {
        add(&mut rb, dr);
        add(&mut sb, ds);
        for (idx, e) in engines.iter_mut().enumerate() {
            if i == 1 && idx != 2 && idx != 3 {
                let before = e.output().to_vec();
                let bad_r = vec![(epochs[1].0[1].0.clone(), 1)];
                let bad_s = vec![(epochs[0].1[0].0.clone(), -2)];
                assert_eq!(
                    e.apply_sources(
                        Epoch(1),
                        &[(RelationId(1), &bad_r), (RelationId(2), &bad_s)]
                    ),
                    Err(Error::InvalidMultiplicity)
                );
                assert_eq!(e.epoch(), Epoch(1));
                assert_eq!(e.output(), before);
            }
            let delta = if idx == 2 || idx == 3 {
                e.apply_sources(Epoch(i as u64), &[(RelationId(1), dr)])
                    .unwrap()
            } else {
                e.apply_sources(Epoch(i as u64), &[(RelationId(1), dr), (RelationId(2), ds)])
                    .unwrap()
            };
            add(&mut bags[idx], delta);
            let src = Sources::from([
                (
                    RelationId(1),
                    rb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                ),
                (
                    RelationId(2),
                    sb.iter().map(|(r, w)| (r.clone(), *w)).collect(),
                ),
            ]);
            assert_eq!(bags[idx], evaluate(&plans[idx], &src, ref_limits).unwrap());
        }
        out.push(format!(
            "{}|{}|{}|{}|{}",
            i + 1,
            render(&bags[0]),
            render(&bags[1]),
            render(&bags[2]),
            render(&bags[3])
        ));
        if i == 0 {
            out.push(format!("wrong|{}|{}", render(&bags[4]), render(&bags[5])));
        }
    }
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for s in SQL {
            println!("{s}");
        }
    } else {
        for line in cuts() {
            println!("{line}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn independent_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0||NULL||NULL",
                "1|1:4.00,2:NULL|4.00|1:6.00,2:NULL|6.00",
                "wrong|1:3.00,2:NULL|1:18.00,2:1.00",
                "2|1:0.00,2:NULL|0.00|1:0.00,2:NULL|0.00",
                "3|1:3.00,2:NULL|3.00|1:4.00,2:NULL|4.00",
                "4|1:NULL,2:NULL|NULL|1:NULL,2:NULL|NULL",
                "5||NULL||NULL"
            ]
        );
    }
}
