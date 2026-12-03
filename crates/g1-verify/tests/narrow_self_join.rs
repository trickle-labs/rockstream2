use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{Error, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

#[test]
fn narrow_self_join_uses_one_batch_and_retries() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let schema = Schema::new(vec![
            Field {
                id: FieldId(1),
                name: "k".into(),
                data_type: ty,
                nullable: true,
            },
            Field {
                id: FieldId(2),
                name: "v".into(),
                data_type: ty,
                nullable: true,
            },
        ])
        .unwrap();
        let rel = [Relation {
            name: "t",
            id: RelationId(1),
            schema: &schema,
        }];
        let p = bind_join(
            "SELECT a.k, COUNT(b.v) FROM t a JOIN t b ON a.k = b.k GROUP BY a.k",
            &rel,
        )
        .unwrap();
        let lim = Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 16,
            bytes: 10_000_000,
            work: 100_000_000,
        };
        let mut e = JoinCountEngine::new(&p, lim).unwrap();
        let key = match ty {
            LogicalType::SmallInt => Value::SmallInt(i16::MIN),
            LogicalType::Integer => Value::Integer(i32::MIN),
            _ => unreachable!(),
        };
        let r = Row::new(&schema, vec![key.clone(), key.clone()]).unwrap();
        let null = Row::new(&schema, vec![Value::Null, key.clone()]).unwrap();
        assert!(e.output().is_empty());
        let d = e
            .apply_self(Epoch(0), &vec![(r.clone(), 2), (null.clone(), 1)])
            .unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].1, 1);
        assert_eq!(d[0].0.values(), &[key.clone(), Value::BigInt(4)]);
        let before = e.output().to_vec();
        assert_eq!(
            e.apply_self(Epoch(1), &vec![(r.clone(), -3)]),
            Err(Error::InvalidMultiplicity)
        );
        assert_eq!(e.epoch(), Epoch(1));
        assert_eq!(e.output(), before);
        let d = e.apply_self(Epoch(1), &vec![(r.clone(), -1)]).unwrap();
        assert_eq!(d.len(), 2);
        assert!(
            d.iter()
                .any(|(row, w)| *w == -1 && row.values() == [key.clone(), Value::BigInt(4)])
        );
        assert!(
            d.iter()
                .any(|(row, w)| *w == 1 && row.values() == [key.clone(), Value::BigInt(1)])
        );
        let d = e.apply_self(Epoch(2), &vec![(r, -1), (null, -1)]).unwrap();
        assert_eq!(d.len(), 1);
        assert_eq!(d[0].1, -1);
        assert_eq!(d[0].0.values(), &[key, Value::BigInt(1)]);
    }
}
