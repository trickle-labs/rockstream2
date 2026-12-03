use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};

#[test]
fn narrow_group_with_decimal_sum_and_paired_count() {
    let dec = DecimalType::new(8, 2).unwrap();
    for ty in [LogicalType::SmallInt, LogicalType::Integer] {
        let field = |id, name: &str, data_type| Field {
            id: FieldId(id),
            name: name.into(),
            data_type,
            nullable: true,
        };
        let left = Schema::new(vec![field(1, "k", ty)]).unwrap();
        let right = Schema::new(vec![
            field(1, "k", ty),
            field(2, "v", LogicalType::Decimal(dec)),
        ])
        .unwrap();
        let relations = [
            Relation {
                name: "l",
                id: RelationId(1),
                schema: &left,
            },
            Relation {
                name: "r",
                id: RelationId(2),
                schema: &right,
            },
        ];
        let narrow = match ty {
            LogicalType::SmallInt => Value::SmallInt(1),
            LogicalType::Integer => Value::Integer(1),
            _ => unreachable!(),
        };
        let l = Row::new(&left, vec![narrow.clone()]).unwrap();
        let r = Row::new(
            &right,
            vec![
                narrow.clone(),
                Value::Decimal(Decimal::new(dec, 125).unwrap()),
            ],
        )
        .unwrap();
        let lim = Limits {
            input_rows: 16,
            state_rows: 64,
            output_rows: 16,
            bytes: 10_000_000,
            work: 1_000_000_000,
        };
        for sql in [
            "SELECT a.k, SUM(b.v) FROM l a JOIN r b ON a.k = b.k GROUP BY a.k",
            "SELECT a.k, COUNT(*), SUM(b.v) FROM l a JOIN r b ON a.k = b.k GROUP BY a.k",
        ] {
            let p = bind_join(sql, &relations).unwrap();
            let mut e = JoinCountEngine::new(&p, lim).unwrap();
            assert!(e.output().is_empty());
            let delta = e
                .apply(Epoch(0), &vec![(l.clone(), 2)], &vec![(r.clone(), 1)])
                .unwrap();
            assert_eq!(delta.len(), 1);
            assert_eq!(delta[0].1, 1);
            let values = delta[0].0.values();
            assert_eq!(values[0], narrow);
            let numeric = values
                .iter()
                .find_map(|v| {
                    if let Value::Numeric(v) = v {
                        Some(v)
                    } else {
                        None
                    }
                })
                .unwrap();
            assert_eq!(numeric.to_string(), "2.50");
            assert_eq!(numeric.scale(), 2);
            if sql.contains("COUNT") {
                assert!(values.contains(&Value::BigInt(2)));
            }
            let delta = e.apply(Epoch(1), &vec![(l.clone(), -2)], &vec![]).unwrap();
            assert_eq!(delta.len(), 1);
            assert_eq!(delta[0].1, -1);
        }
    }
}

#[test]
fn computed_self_join_remains_fenced() {
    let schema = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::SmallInt,
            nullable: true,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::SmallInt,
            nullable: true,
        },
    ])
    .unwrap();
    let relations = [Relation {
        name: "t",
        id: RelationId(1),
        schema: &schema,
    }];
    assert!(
        bind_join(
            "SELECT COUNT(*) FROM t a JOIN t b ON (a.k = a.v) = (b.k = b.v)",
            &relations,
        )
        .is_err()
    );
}
