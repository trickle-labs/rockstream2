//! Original joined COUNT(expression) SQL and independent raw cuts.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT COUNT(o.score+1) AS n, COUNT(*) AS c, SUM(o.amount) AS s FROM l JOIN o ON l.id=o.id WHERE l.enabled",
    "SELECT COUNT(o.amount) AS n, COUNT(*) AS c, SUM(o.amount) AS s FROM l JOIN o ON l.id=o.id WHERE l.enabled",
];
fn render(v: &[Value], w: i64) -> String {
    let [Value::BigInt(n), Value::BigInt(c), s] = v else {
        panic!()
    };
    let s = match s {
        Value::Null => "NULL".into(),
        Value::Numeric(v) => v.to_string(),
        _ => panic!(),
    };
    format!("{n},{c},{s}:{w}")
}
fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
    for (r, w) in d {
        *b.entry(r.clone()).or_default() += w
    }
    b.retain(|_, w| *w != 0);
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
        f(2, "enabled", LogicalType::Boolean),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "score", LogicalType::BigInt),
        f(3, "amount", LogicalType::Decimal(d)),
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "o",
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
    let left = |id, en| Row::new(&l, vec![Value::BigInt(id), en]).unwrap();
    let right = |id, score, amount| {
        Row::new(
            &r,
            vec![
                Value::BigInt(id),
                score,
                Value::Decimal(Decimal::new(d, amount).unwrap()),
            ],
        )
        .unwrap()
    };
    let yes = left(1, Value::Boolean(true));
    let no = left(2, Value::Boolean(false));
    let unknown = left(2, Value::Null);
    let fresh = left(3, Value::Boolean(true));
    let a = right(1, Value::BigInt(1), 2);
    let b = right(1, Value::Null, 3);
    let masked = right(2, Value::BigInt(5), 5);
    let extra = right(3, Value::BigInt(0), 1);
    let epochs = [
        (
            vec![(yes.clone(), 1), (no.clone(), 1), (unknown.clone(), 1)],
            vec![(a.clone(), 1), (b.clone(), 1), (masked.clone(), 1)],
        ),
        (vec![(fresh.clone(), 1)], vec![(b, -1), (extra.clone(), 1)]),
        (
            vec![(yes, -1), (no, -1), (unknown, -1), (fresh, -1)],
            vec![(a, -1), (masked, -1), (extra, -1)],
        ),
    ];
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 2];
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let mut left = BTreeMap::<Row, i64>::new();
    let mut right = BTreeMap::<Row, i64>::new();
    let mut output = Vec::new();
    for cut in 0..4 {
        if cut > 0 {
            let (dl, dr) = &epochs[cut - 1];
            add(&mut left, dl);
            add(&mut right, dr);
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
            let reference = evaluate(p, &src, refs).unwrap();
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
    if std::env::args().nth(1).as_deref() == Some("--sql") {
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
                "0|0,0,NULL:1|0,0,NULL:1",
                "1|1,2,5:1|2,2,5:1",
                "2|2,2,3:1|2,2,3:1",
                "3|0,0,NULL:1|0,0,NULL:1"
            ]
        );
    }
}
