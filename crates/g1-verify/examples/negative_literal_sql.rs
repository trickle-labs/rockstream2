//! Original signed-literal SQL through the incremental engine.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Engine, Error, Limits};
use rock_sql::bind;
use std::collections::BTreeMap;
const SQL: &str = "SELECT v + (-5) FROM items WHERE v > -(2147483648)";
fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "other".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(v: Option<i64>, other: i64) -> Row {
    Row::new(
        &schema(),
        vec![v.map_or(Value::Null, Value::BigInt), Value::BigInt(other)],
    )
    .unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 32,
        state_rows: 64,
        output_rows: 32,
        bytes: 1_000_000,
        work: 5_000_000,
    }
}
fn transcript() -> Vec<String> {
    let plan = bind(SQL, "items", RelationId(1), schema()).unwrap();
    let mut engine = Engine::new(&plan, limits()).unwrap();
    let a = row(Some(-2), 7);
    let b = row(Some(6), 7);
    let c = row(Some(3), 9);
    let n = row(None, 7);
    let bound = row(Some(-2_147_483_648), 7);
    let epochs = [
        vec![
            (a.clone(), 2),
            (b.clone(), 1),
            (n.clone(), 1),
            (bound.clone(), 1),
        ],
        vec![(a.clone(), -1), (c.clone(), 1)],
        vec![(a, -1), (b, -1), (c, -1), (n, -1), (bound, -1)],
    ];
    let mut input = BTreeMap::<Row, i64>::new();
    let mut output = BTreeMap::<Row, i64>::new();
    let mut cuts = vec!["0|".to_string()];
    for (epoch, changes) in epochs.into_iter().enumerate() {
        for (row, weight) in engine
            .apply(Epoch(epoch as u64), RelationId(1), &changes)
            .unwrap()
        {
            *output.entry(row.clone()).or_default() += weight;
        }
        output.retain(|_, w| *w != 0);
        for (row, weight) in changes {
            *input.entry(row).or_default() += weight;
        }
        input.retain(|_, w| *w != 0);
        let sources = Sources::from([(
            RelationId(1),
            input.iter().map(|(r, w)| (r.clone(), *w)).collect(),
        )]);
        assert_eq!(
            output,
            evaluate(
                &plan,
                &sources,
                ReferenceLimits {
                    rows: 1000,
                    bytes: 1_000_000,
                    work: 5_000_000
                }
            )
            .unwrap()
        );
        let bag = output
            .iter()
            .map(|(row, weight)| match row.values() {
                [Value::BigInt(v)] => format!("{v}:{weight}"),
                _ => panic!("unexpected output"),
            })
            .collect::<Vec<_>>()
            .join(",");
        cuts.push(format!("{}|{bag}", epoch + 1));
    }
    assert_eq!(cuts, ["0|", "1|-7:2,1:1", "2|-7:1,-2:1,1:1", "3|"]);
    let failing = bind(
        "SELECT v + (-5) FROM items",
        "items",
        RelationId(1),
        schema(),
    )
    .unwrap();
    let mut e = Engine::new(&failing, limits()).unwrap();
    assert_eq!(
        e.apply(
            Epoch(0),
            RelationId(1),
            &vec![(row(Some(i64::MIN + 4), 0), 1)]
        ),
        Err(Error::Overflow)
    );
    assert_eq!(e.epoch(), Epoch(0));
    assert_eq!(
        e.apply(Epoch(0), RelationId(1), &vec![(row(Some(6), 0), 1)])
            .unwrap()[0]
            .0
            .values(),
        &[Value::BigInt(1)]
    );
    cuts
}
fn main() {
    if std::env::args().nth(1).as_deref() == Some("--sql") {
        println!("{SQL}");
    } else {
        for cut in transcript() {
            println!("{cut}");
        }
    }
}
#[cfg(test)]
mod tests {
    #[test]
    fn cuts_and_atomic_underflow() {
        super::transcript();
    }
}
