//! Original SQL integer SUM slots, actual deltas, literal cuts and independent reference.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{CountEngine, JoinCountEngine, Limits};
use rock_sql::{Relation, bind, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 4] = [
    "SELECT COUNT(*) AS n, SUM(s) AS a, SUM(i) AS b, SUM(v) AS c FROM t WHERE enabled",
    "SELECT COUNT(*) AS n, SUM(i) AS a, SUM(i) AS b, SUM(v) AS c FROM t WHERE enabled",
    "SELECT COUNT(*) AS n, SUM(a.s) AS a, SUM(a.i) AS b, SUM(a.v) AS c FROM t a JOIN r b ON a.k=b.k",
    "SELECT COUNT(*) AS n, SUM(a.i) AS a, SUM(a.i) AS b, SUM(a.v) AS c FROM t a JOIN r b ON a.k=b.k",
];
fn field(id: u64, name: &str, ty: LogicalType) -> Field {
    Field {
        id: FieldId(id),
        name: name.into(),
        data_type: ty,
        nullable: true,
    }
}
fn cuts() -> Vec<String> {
    let t = Schema::new(vec![
        field(1, "k", LogicalType::BigInt),
        field(2, "s", LogicalType::SmallInt),
        field(3, "i", LogicalType::Integer),
        field(4, "v", LogicalType::BigInt),
        field(5, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![field(1, "k", LogicalType::BigInt)]).unwrap();
    let direct: Vec<_> = SQL[..2]
        .iter()
        .map(|q| bind(q, "t", RelationId(1), t.clone()).unwrap())
        .collect();
    let relations = [
        Relation {
            name: "t",
            id: RelationId(1),
            schema: &t,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let joined: Vec<_> = SQL[2..]
        .iter()
        .map(|q| bind_join(q, &relations).unwrap())
        .collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 128,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let mut ds: Vec<_> = direct
        .iter()
        .map(|p| CountEngine::new(p, lim).unwrap())
        .collect();
    let mut js: Vec<_> = joined
        .iter()
        .map(|p| JoinCountEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 4];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (r, w) in d {
            *b.entry(r.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| {
                let [Value::BigInt(n), a, b, c] = r.values() else {
                    panic!()
                };
                let val = |v: &Value| match v {
                    Value::Null => "NULL".into(),
                    Value::BigInt(n) => n.to_string(),
                    Value::Numeric(n) => {
                        assert_eq!(n.scale(), 0);
                        n.to_string()
                    }
                    _ => panic!(),
                };
                format!("{n},{},{},{}:{w}", val(a), val(b), val(c))
            })
            .collect::<Vec<_>>()
            .join(";")
    }
    for (i, e) in ds.iter().enumerate() {
        add(&mut bags[i], e.output());
    }
    for (i, e) in js.iter().enumerate() {
        add(&mut bags[i + 2], e.output());
    }
    let row = |s, i, v, enabled| Row::new(&t, vec![Value::BigInt(1), s, i, v, enabled]).unwrap();
    let a = row(
        Value::SmallInt(2),
        Value::Integer(7),
        Value::BigInt(-5),
        Value::Boolean(true),
    );
    let b = row(
        Value::Null,
        Value::Integer(-7),
        Value::Null,
        Value::Boolean(true),
    );
    let c = row(
        Value::SmallInt(4),
        Value::Integer(8),
        Value::BigInt(3),
        Value::Boolean(false),
    );
    let d = row(
        Value::SmallInt(9),
        Value::Integer(1),
        Value::BigInt(2),
        Value::Null,
    );
    let right = Row::new(&r, vec![Value::BigInt(1)]).unwrap();
    let changes = [
        (
            vec![
                (a.clone(), 2),
                (b.clone(), 1),
                (c.clone(), 1),
                (d.clone(), 1),
            ],
            vec![(right.clone(), 1)],
        ),
        (vec![(a.clone(), -1), (c.clone(), -1)], vec![]),
        (vec![(a, -1), (b, -1), (d, -1)], vec![(right, -1)]),
    ];
    let mut left = BTreeMap::<Row, i64>::new();
    let mut rhs = BTreeMap::<Row, i64>::new();
    let mut out = Vec::new();
    for cut in 0..=3 {
        if cut > 0 {
            let (lc, rc) = &changes[cut - 1];
            for (row, w) in lc {
                *left.entry(row.clone()).or_default() += w;
            }
            left.retain(|_, w| *w != 0);
            for (row, w) in rc {
                *rhs.entry(row.clone()).or_default() += w;
            }
            rhs.retain(|_, w| *w != 0);
            for (i, e) in ds.iter_mut().enumerate() {
                add(
                    &mut bags[i],
                    e.apply(Epoch((cut - 1) as u64), RelationId(1), lc).unwrap(),
                );
            }
            for (i, e) in js.iter_mut().enumerate() {
                add(
                    &mut bags[i + 2],
                    e.apply(Epoch((cut - 1) as u64), lc, rc).unwrap(),
                );
            }
        }
        let sources = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                rhs.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        for (i, p) in direct.iter().chain(joined.iter()).enumerate() {
            assert_eq!(evaluate(p, &sources, refs).unwrap(), bags[i]);
        }
        out.push(format!(
            "{cut}|{}",
            bags.iter().map(render).collect::<Vec<_>>().join("|")
        ));
    }
    out
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}")
        }
    } else {
        for c in cuts() {
            println!("{c}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn literal_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1",
                "1|3,4,7,-10:1|3,7,7,-10:1|5,17,16,-5:1|5,16,16,-5:1",
                "2|2,2,0,-5:1|2,0,0,-5:1|3,11,1,-3:1|3,1,1,-3:1",
                "3|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1|0,NULL,NULL,NULL:1"
            ]
        );
    }
}
