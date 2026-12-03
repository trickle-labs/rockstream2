use rock_algebra::{
    EvaluationError, ReferenceLimits, Sources, evaluate, evaluate_avg_representations,
};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{AvgEngine, Error, Limits, SumEngine};
use rock_sql::bind;
fn schema(ty: LogicalType) -> Schema {
    Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "v".into(),
            data_type: ty,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "tag".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
    ])
    .unwrap()
}
fn row(s: &Schema, ty: LogicalType, v: i64, tag: i64) -> Row {
    let v = match ty {
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(v).unwrap()),
        LogicalType::Integer => Value::Integer(i32::try_from(v).unwrap()),
        _ => unreachable!(),
    };
    Row::new(s, vec![v, Value::BigInt(tag)]).unwrap()
}
fn limits() -> Limits {
    Limits {
        input_rows: 16,
        state_rows: 128,
        output_rows: 16,
        bytes: 10_000_000,
        work: 1_000_000_000,
    }
}
#[test]
fn narrow_sum_overflows_but_avg_succeeds_and_retry_is_atomic() {
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let s = schema(ty);
        let sum = bind("SELECT SUM(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let avg = bind("SELECT AVG(v) FROM t", "t", RelationId(1), s.clone()).unwrap();
        let a = row(&s, ty, 1, 1);
        let b = row(&s, ty, 1, 2);
        let m = i64::MAX;
        let mut se = SumEngine::new(&sum, limits()).unwrap();
        let mut ae = AvgEngine::new(&avg, limits()).unwrap();
        assert_eq!(se.output()[0].0.values(), &[Value::Null]);
        assert_eq!(
            ae.output().iter().next().unwrap().0.values(),
            &[Value::Null]
        );
        se.apply(Epoch(0), RelationId(1), &vec![(a.clone(), m)])
            .unwrap();
        ae.apply(Epoch(0), RelationId(1), &vec![(a.clone(), m)])
            .unwrap();
        let before = se.output().to_vec();
        assert_eq!(
            se.apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)]),
            Err(Error::Overflow)
        );
        assert_eq!(se.epoch(), Epoch(1));
        assert_eq!(se.output(), before);
        assert_eq!(
            se.apply(Epoch(1), RelationId(1), &vec![(b.clone(), -1)]),
            Err(Error::InvalidMultiplicity)
        );
        let avg_delta = ae
            .apply(Epoch(1), RelationId(1), &vec![(b.clone(), 1)])
            .unwrap();
        assert!(avg_delta.is_empty());
        assert!(
            se.apply(
                Epoch(1),
                RelationId(1),
                &vec![(a.clone(), -1), (b.clone(), 1)]
            )
            .unwrap()
            .is_empty()
        );
        let sources = Sources::from([(RelationId(1), vec![(a.clone(), m), (b.clone(), 1)])]);
        let lim = ReferenceLimits {
            rows: 1000,
            bytes: 10_000_000,
            work: 1_000_000_000,
        };
        assert_eq!(
            evaluate(&sum, &sources, lim),
            Err(EvaluationError::Overflow)
        );
        let reference = evaluate_avg_representations(&avg, &sources, lim).unwrap();
        assert_eq!(reference.len(), 1);
        let (r, w) = reference.iter().next().unwrap();
        assert_eq!(*w, 1);
        let [Value::Numeric(n)] = r.values() else {
            panic!("AVG")
        };
        assert_eq!(n.to_string(), "1.00000000000000000000");
        assert_eq!(n.scale(), 20);
    }
}
