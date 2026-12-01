//! Binding-only original SQL comparison; incremental join execution is not used.
use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_sql::{Relation, bind_join};

fn schema() -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "id".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "value".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, id: Option<i64>, value: i64) -> Row {
    Row::new(
        s,
        vec![id.map_or(Value::Null, Value::BigInt), Value::BigInt(value)],
    )
    .unwrap()
}
fn main() {
    let s = schema();
    let relations = [
        Relation {
            name: "lefts",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "rights",
            id: RelationId(2),
            schema: &s,
        },
    ];
    let plan = bind_join(
        "SELECT l.value, r.value FROM lefts l JOIN rights r ON l.id = r.id",
        &relations,
    )
    .unwrap();
    let sources = Sources::from([
        (
            RelationId(1),
            vec![(row(&s, Some(5), 11), 2), (row(&s, None, 77), 1)],
        ),
        (
            RelationId(2),
            vec![(row(&s, Some(5), 29), 3), (row(&s, None, 88), 1)],
        ),
    ]);
    let result = evaluate(
        &plan,
        &sources,
        ReferenceLimits {
            work: 1_000_000,
            rows: 10_000,
            bytes: 1_000_000,
        },
    )
    .unwrap();
    for (row, count) in result {
        let [Value::BigInt(a), Value::BigInt(b)] = row.values() else {
            panic!("unexpected output")
        };
        println!("{a}:{b}:{count}");
    }
}
