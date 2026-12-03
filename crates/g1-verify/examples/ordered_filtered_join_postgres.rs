//! Original SQL joined filtered-slot snapshots and independent literal cuts.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
const SQL: [&str; 2] = [
    "SELECT COUNT(*) AS n, COUNT(r.y) AS c, SUM(r.y) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag+1>r.threshold",
    "SELECT COUNT(*) AS n, COUNT(r.y) AS c, SUM(r.y) AS s FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag>r.threshold",
];
fn cuts() -> Vec<String> {
    let d = DecimalType::new(8, 2).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "flag", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "threshold", LogicalType::BigInt),
        f(3, "y", LogicalType::Decimal(d)),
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
    let left = |flag| Row::new(&l, vec![Value::BigInt(1), flag]).unwrap();
    let right = |y| Row::new(&r, vec![Value::BigInt(1), Value::BigInt(1), y]).unwrap();
    let yes = left(Value::BigInt(1));
    let no = left(Value::BigInt(0));
    let null = left(Value::Null);
    let value = right(Value::Decimal(Decimal::new(d, 300).unwrap()));
    let missing = right(Value::Null);
    let mut engines: Vec<_> = plans
        .iter()
        .map(|p| JoinCountEngine::new(p, lim).unwrap())
        .collect();
    let mut bags = vec![BTreeMap::<Row, i64>::new(); 2];
    fn add(b: &mut BTreeMap<Row, i64>, d: &[(Row, i64)]) {
        for (r, w) in d {
            *b.entry(r.clone()).or_default() += w;
        }
        b.retain(|_, w| *w != 0);
    }
    fn render(b: &BTreeMap<Row, i64>) -> String {
        b.iter()
            .map(|(r, w)| match r.values() {
                [Value::BigInt(n), Value::BigInt(c), v] => {
                    let s = match v {
                        Value::Null => "NULL".into(),
                        Value::Numeric(x) => {
                            assert_eq!(x.scale(), 2);
                            assert_eq!(x.display_scale(), 2);
                            x.to_string()
                        }
                        _ => panic!("SUM"),
                    };
                    format!("{n},{c},{s}:{w}")
                }
                _ => panic!("row"),
            })
            .collect::<Vec<_>>()
            .join(";")
    }
    for (e, b) in engines.iter().zip(&mut bags) {
        add(b, e.output());
    }
    let mut lefts = BTreeMap::new();
    let mut rights = BTreeMap::new();
    let snapshot = |l: &BTreeMap<Row, i64>, r: &BTreeMap<Row, i64>| {
        Sources::from([
            (
                RelationId(1),
                l.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
            (
                RelationId(2),
                r.iter().map(|(r, w)| (r.clone(), *w)).collect(),
            ),
        ])
    };
    for (p, b) in plans.iter().zip(&bags) {
        assert_eq!(evaluate(p, &snapshot(&lefts, &rights), refs).unwrap(), *b);
    }
    let mut result = vec![format!(
        "0|{}",
        bags.iter().map(render).collect::<Vec<_>>().join("|")
    )];
    let epochs = [
        (
            vec![(yes.clone(), 1), (no.clone(), 1), (null.clone(), 1)],
            vec![(value.clone(), 1), (missing.clone(), 1)],
        ),
        (vec![], vec![(value, -1)]),
        (vec![(yes, -1), (no, -1), (null, -1)], vec![(missing, -1)]),
    ];
    for (i, (dl, dr)) in epochs.iter().enumerate() {
        add(&mut lefts, dl);
        add(&mut rights, dr);
        for (j, e) in engines.iter_mut().enumerate() {
            add(&mut bags[j], e.apply(Epoch(i as u64), dl, dr).unwrap());
            assert_eq!(
                evaluate(&plans[j], &snapshot(&lefts, &rights), refs).unwrap(),
                bags[j]
            );
        }
        result.push(format!(
            "{}|{}",
            i + 1,
            bags.iter().map(render).collect::<Vec<_>>().join("|")
        ));
    }
    result
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        for q in SQL {
            println!("{q}")
        }
    } else {
        for x in cuts() {
            println!("{x}")
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn raw_cuts() {
        assert_eq!(
            super::cuts(),
            [
                "0|0,0,NULL:1|0,0,NULL:1",
                "1|2,1,3.00:1|0,0,NULL:1",
                "2|1,0,NULL:1|0,0,NULL:1",
                "3|0,0,NULL:1|0,0,NULL:1"
            ]
        );
    }
}
