use rock_algebra::{ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
fn add(b: &mut BTreeMap<AvgRow, i64>, d: AvgChanges<'_>) {
    for (r, w) in d.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0);
}
#[test]
fn filtered_join_avg_sql_matches_raw_and_retries() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "flag", LogicalType::BigInt),
        f(3, "x", LogicalType::BigInt),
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
    let q = "SELECT COUNT(l.x), AVG(r.y) FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag+1>r.threshold";
    let p = bind_join(q, &rel).unwrap();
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
    let left = |id, flag, x| Row::new(&l, vec![Value::BigInt(id), flag, x]).unwrap();
    let right = |id, y| Row::new(&r, vec![Value::BigInt(id), Value::BigInt(1), y]).unwrap();
    let dec = |v| Value::Decimal(Decimal::new(d, v).unwrap());
    let yes = left(1, Value::BigInt(1), Value::BigInt(7));
    let no = left(1, Value::BigInt(0), Value::BigInt(8));
    let null = left(1, Value::Null, Value::Null);
    let bad = left(9, Value::BigInt(i64::MAX), Value::Null);
    let fresh = left(7, Value::BigInt(1), Value::Null);
    let present = right(1, dec(2));
    let missing = right(1, Value::Null);
    let pending = right(9, Value::Null);
    let ls = vec![
        (yes.clone(), 1),
        (no.clone(), 1),
        (null.clone(), 1),
        (bad.clone(), 1),
    ];
    let rs = vec![(present.clone(), 1), (missing.clone(), 1)];
    let src = |a, b| Sources::from([(RelationId(1), a), (RelationId(2), b)]);
    let mut e = JoinAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, e.output());
    assert!(matches!(
        bag.first_key_value().unwrap().0.values(),
        [Value::BigInt(0), Value::Null]
    ));
    assert_eq!(
        evaluate_avg_representations(&p, &src(vec![], vec![]), refs)
            .unwrap()
            .len(),
        1
    );
    let delta = e.apply(Epoch(0), &ls, &rs).unwrap();
    assert_eq!(delta.len(), 2);
    assert!(delta.iter().any(|(r,w)|w==1&&matches!(r.values(),[Value::BigInt(2),Value::Numeric(v)] if v.to_string()=="2.0000000000000000")));
    add(&mut bag, delta);
    let reference = evaluate_avg_representations(&p, &src(ls.clone(), rs.clone()), refs).unwrap();
    assert!(
        matches!(reference.first_key_value().unwrap().0.values(),[Value::BigInt(2),Value::Numeric(v)] if v.to_string()=="2.0000000000000000")
    );
    let wrong=bind_join("SELECT COUNT(l.x), AVG(r.y) FROM lefts l JOIN rights r ON l.id=r.id WHERE l.flag>r.threshold",&rel).unwrap();
    let mut we = JoinAvgEngine::new(&wrong, lim).unwrap();
    assert!(we.apply(Epoch(0), &ls, &rs).unwrap().is_empty());
    let before = e
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(matches!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), -1)],
            &vec![(pending.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(matches!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(right(8, Value::Null), -1), (pending.clone(), 1)]
        ),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(matches!(
        e.apply(
            Epoch(1),
            &vec![(fresh.clone(), 1)],
            &vec![(pending.clone(), 1)]
        ),
        Err(Error::Overflow)
    ));
    assert_eq!(e.epoch(), Epoch(1));
    assert_eq!(
        e.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    assert!(matches!(
        e.apply(Epoch(1), &vec![(fresh, -1)], &vec![]),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(matches!(
        e.apply(Epoch(1), &vec![], &vec![(pending.clone(), -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    let delta = e
        .apply(
            Epoch(1),
            &vec![(bad, -1)],
            &vec![(pending.clone(), 1), (present, -1)],
        )
        .unwrap();
    assert!(
        delta
            .iter()
            .any(|(r, w)| w == 1 && matches!(r.values(), [Value::BigInt(1), Value::Null]))
    );
    add(&mut bag, delta);
    let refbag = evaluate_avg_representations(
        &p,
        &src(
            vec![(yes.clone(), 1), (no.clone(), 1), (null.clone(), 1)],
            vec![(missing.clone(), 1), (pending.clone(), 1)],
        ),
        refs,
    )
    .unwrap();
    assert!(matches!(
        refbag.first_key_value().unwrap().0.values(),
        [Value::BigInt(1), Value::Null]
    ));
    add(
        &mut bag,
        e.apply(
            Epoch(2),
            &vec![(yes, -1), (no, -1), (null, -1)],
            &vec![(missing, -1), (pending, -1)],
        )
        .unwrap(),
    );
    assert!(matches!(
        bag.first_key_value().unwrap().0.values(),
        [Value::BigInt(0), Value::Null]
    ));
}
#[test]
fn filtered_join_avg_sql_projected_scale_collision() {
    let d = DecimalType::new(8, 0).unwrap();
    let f = |id, name: &str, t| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: t,
        nullable: true,
    };
    let l = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "g", LogicalType::BigInt),
        f(3, "x", LogicalType::BigInt),
    ])
    .unwrap();
    let r = Schema::new(vec![
        f(1, "id", LogicalType::BigInt),
        f(2, "y", LogicalType::Decimal(d)),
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
    let p=bind_join("SELECT COUNT(l.x), AVG(r.y) FROM lefts l JOIN rights r ON l.id=r.id WHERE l.g+1>r.id GROUP BY l.g",&rel).unwrap();
    let lim = Limits {
        input_rows: 16,
        state_rows: 64,
        output_rows: 16,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let refs = ReferenceLimits {
        rows: 1000,
        bytes: 100_000_000,
        work: 1_000_000_000,
    };
    let left = |n| Row::new(&l, vec![Value::BigInt(n), Value::BigInt(n), Value::Null]).unwrap();
    let right = |n, y| {
        Row::new(
            &r,
            vec![
                Value::BigInt(n),
                Value::Decimal(Decimal::new(d, y).unwrap()),
            ],
        )
        .unwrap()
    };
    let (a, b) = (left(1), left(2));
    let rs = vec![
        (right(1, 1), 9999),
        (right(1, 2), 1),
        (right(2, 1), 9999),
        (right(2, 2), 1),
    ];
    let k = 99_999_999i64;
    let mut eng = JoinAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    let ls = vec![(a.clone(), 1), (b.clone(), k)];
    add(&mut bag, eng.apply(Epoch(0), &ls, &rs).unwrap());
    let render = |bag: &BTreeMap<AvgRow, i64>| {
        bag.iter()
            .map(|(r, w)| {
                let [Value::BigInt(0), Value::Numeric(v)] = r.values() else {
                    panic!()
                };
                (v.to_string(), *w)
            })
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(
        render(&bag),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1)
        ])
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), ls), (RelationId(2), rs.clone())]),
        refs,
    )
    .unwrap();
    assert_eq!(reference.len(), 2);
    let delta = eng
        .apply(Epoch(1), &vec![(a.clone(), k - 1)], &vec![])
        .unwrap();
    assert_eq!(
        delta
            .iter()
            .map(|(r, w)| {
                let Value::Numeric(v) = &r.values()[1] else {
                    panic!()
                };
                (w, v.scale())
            })
            .collect::<Vec<_>>(),
        vec![(1, 16), (-1, 20)]
    );
    add(&mut bag, delta);
    assert_eq!(
        render(&bag),
        BTreeMap::from([("1.0001000000000000".into(), 2)])
    );
    let reference = evaluate_avg_representations(
        &p,
        &Sources::from([(RelationId(1), vec![(a, k), (b, k)]), (RelationId(2), rs)]),
        refs,
    )
    .unwrap();
    assert_eq!(reference.len(), 1);
    assert_eq!(*reference.first_key_value().unwrap().1, 2);
}
