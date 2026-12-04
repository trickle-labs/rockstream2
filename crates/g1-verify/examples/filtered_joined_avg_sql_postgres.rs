//! Original joined ordered AVG SQL complete cuts and negative controls.
#[path = "support/single_joined_integer_avg.rs"]
mod single_joined_integer_avg;
use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 3] = [
    "SELECT COUNT(l.x) AS n, AVG(r.y) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.x>0",
    "SELECT COUNT(l.x) AS n, AVG(r.z) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.x>0",
    "SELECT COUNT(l.x) AS n, AVG(r.y) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.alt WHERE l.x>0",
];
fn render(v: &[Value], w: i64) -> String {
    let [Value::BigInt(n), a, s] = v else {
        panic!()
    };
    let text = |v: &Value| match v {
        Value::Null => "NULL".into(),
        Value::Numeric(n) => n.to_string(),
        _ => panic!(),
    };
    format!("{n},{},{}:{w}", text(a), text(s))
}
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "alt", LogicalType::BigInt),
        f(3, "y", LogicalType::Decimal(d)),
        f(4, "z", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let plans: Vec<_> = SQL.iter().map(|q| bind_join(q, &rel).unwrap()).collect();
    let lim = Limits {
        input_rows: 32,
        state_rows: 128,
        output_rows: 32,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let a = Row::new(&l, vec![Value::BigInt(1), Value::Null]).unwrap();
    let b = Row::new(&l, vec![Value::BigInt(1), Value::BigInt(7)]).unwrap();
    let c = Row::new(
        &r,
        vec![
            Value::BigInt(1),
            Value::BigInt(9),
            Value::Decimal(Decimal::new(d, 2).unwrap()),
            Value::Decimal(Decimal::new(d, 4).unwrap()),
        ],
    )
    .unwrap();
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinAvgEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<AvgRow, i64>::new(); 3];
    fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
        for (r, w) in d.iter() {
            *b.entry(r.to_owned()).or_default() += w
        }
        b.retain(|_, w| *w != 0);
    }
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output())
    }
    let mut left = BTreeMap::<Row, i64>::new();
    let mut right = BTreeMap::<Row, i64>::new();
    let mut output = Vec::new();
    let epochs = [
        (vec![(a.clone(), 2), (b.clone(), 1)], vec![(c.clone(), 2)]),
        (vec![(a.clone(), -1)], vec![(c.clone(), -1)]),
        (vec![(a, -1), (b, -1)], vec![(c, -1)]),
    ];
    for cut in 0..4 {
        if cut > 0 {
            let (dl, dr) = &epochs[cut - 1];
            for (r, w) in dl {
                *left.entry(r.clone()).or_default() += w
            }
            for (r, w) in dr {
                *right.entry(r.clone()).or_default() += w
            }
            left.retain(|_, w| *w != 0);
            right.retain(|_, w| *w != 0);
            for (j, e) in engines.iter_mut().enumerate() {
                add(
                    &mut bags[j],
                    e.apply(Epoch((cut - 1) as u64), dl, dr).unwrap(),
                );
            }
        }
        let src = Sources::from([
            (
                RelationId(1),
                left.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                right.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ]);
        let mut parts = Vec::new();
        for (j, p) in plans.iter().enumerate() {
            let actual = bags[j]
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>()
                .join(";");
            let reference = evaluate_avg_representations(p, &src, refs).unwrap();
            let expected = reference
                .iter()
                .map(|(r, w)| render(r.values(), *w))
                .collect::<Vec<_>>()
                .join(";");
            assert_eq!(actual, expected);
            parts.push(actual);
        }
        output.push(format!("{cut}|{}", parts.join("|")));
    }
    output
}
fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--single-scalar-sql") {
        println!("{}", single_joined_integer_avg::SCALAR);
    } else if args.iter().any(|arg| arg == "--single-sql") {
        for sql in single_joined_integer_avg::SQL {
            println!("{sql}");
        }
    } else if args.iter().any(|arg| arg == "--single") {
        for row in single_joined_integer_avg::cuts() {
            println!("{row}");
        }
    } else if args.iter().any(|arg| arg == "--sql") {
        for q in SQL {
            println!("{q}")
        }
    } else {
        for r in cuts() {
            println!("{r}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw() {
        assert_eq!(
            super::cuts(),
            [
                "0|0,NULL,NULL:1|0,NULL,NULL:1|0,NULL,NULL:1",
                "1|2,2.0000000000000000,8:1|2,4.0000000000000000,8:1|0,NULL,NULL:1",
                "2|1,2.0000000000000000,4:1|1,4.0000000000000000,4:1|0,NULL,NULL:1",
                "3|0,NULL,NULL:1|0,NULL,NULL:1|0,NULL,NULL:1"
            ]
        );
    }
}
