use rock_algebra::{Node, ReferenceLimits, Sources, evaluate_avg_representations};
use rock_core::{
    Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value,
    decimal::{Decimal, DecimalType},
};
use rock_engine::{AvgChanges, AvgRow, Error, JoinAvgEngine, JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
use std::collections::BTreeMap;
fn add(b: &mut BTreeMap<AvgRow, i64>, c: AvgChanges<'_>) {
    for (r, w) in c.iter() {
        *b.entry(r.to_owned()).or_default() += w
    }
    b.retain(|_, w| *w != 0)
}
#[test]
fn joined_sql_slots_preserve_scale_and_retry() {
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
        f(3, "z", LogicalType::Decimal(d)),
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
    let q = "SELECT COUNT(l.x) AS n, AVG(r.y) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.id GROUP BY l.g";
    let p = bind_join(q, &rel).unwrap();
    assert_eq!(
        p.schema()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        ["n", "a", "s"]
    );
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
    assert!(matches!(
        JoinCountEngine::new(&p, lim),
        Err(Error::UnsupportedPlan)
    ));
    let left = |g| Row::new(&l, vec![Value::BigInt(g), Value::BigInt(g), Value::Null]).unwrap();
    let right = |g, y| {
        Row::new(
            &r,
            vec![
                Value::BigInt(g),
                Value::Decimal(Decimal::new(d, y).unwrap()),
                Value::Null,
            ],
        )
        .unwrap()
    };
    let (a, b) = (left(1), left(2));
    let (c, e, f, h) = (right(1, 1), right(1, 2), right(2, 1), right(2, 2));
    let unseen_l = left(8);
    let unseen_r = right(8, 1);
    let extra = right(9, 1);
    let k = 99_999_999i64;
    let ls = vec![(a.clone(), 1), (b.clone(), k)];
    let rs = vec![
        (c.clone(), 9999),
        (e.clone(), 1),
        (f.clone(), 9999),
        (h.clone(), 1),
    ];
    let mut eng = JoinAvgEngine::new(&p, lim).unwrap();
    let mut bag = BTreeMap::new();
    add(&mut bag, eng.output());
    assert!(bag.is_empty());
    let snapshot = |left, right| Sources::from([(RelationId(1), left), (RelationId(2), right)]);
    let check = |bag: &BTreeMap<AvgRow, i64>, src: Sources, expected: BTreeMap<String, i64>| {
        let render = |v: &[Value]| {
            let [Value::BigInt(0), Value::Numeric(n), Value::Null] = v else {
                panic!()
            };
            n.to_string()
        };
        let raw = bag
            .iter()
            .map(|(r, w)| (render(r.values()), *w))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(raw, expected);
        let refbag = evaluate_avg_representations(&p, &src, refs).unwrap();
        let reference = refbag
            .iter()
            .map(|(r, w)| (render(r.values()), *w))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(reference, raw);
    };
    add(&mut bag, eng.apply(Epoch(0), &ls, &rs).unwrap());
    check(
        &bag,
        snapshot(ls.clone(), rs.clone()),
        BTreeMap::from([
            ("1.00010000000000000000".into(), 1),
            ("1.0001000000000000".into(), 1),
        ]),
    );
    let before = eng
        .output()
        .iter()
        .map(|(r, w)| (r.to_owned(), w))
        .collect::<Vec<_>>();
    assert!(matches!(
        eng.apply(Epoch(1), &vec![(unseen_l, -1)], &vec![(extra.clone(), 1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert!(matches!(
        eng.apply(Epoch(1), &vec![(a.clone(), k - 1)], &vec![(unseen_r, -1)]),
        Err(Error::InvalidMultiplicity)
    ));
    assert_eq!(eng.epoch(), Epoch(1));
    assert_eq!(
        eng.output()
            .iter()
            .map(|(r, w)| (r.to_owned(), w))
            .collect::<Vec<_>>(),
        before
    );
    let delta = eng
        .apply(
            Epoch(1),
            &vec![(a.clone(), k - 1)],
            &vec![(extra.clone(), 1)],
        )
        .unwrap();
    assert_eq!(
        delta
            .iter()
            .map(|(r, w)| {
                let Value::Numeric(n) = &r.values()[1] else {
                    panic!()
                };
                (w, n.scale())
            })
            .collect::<Vec<_>>(),
        vec![(1, 16), (-1, 20)]
    );
    add(&mut bag, delta);
    let now_l = vec![(a.clone(), k), (b.clone(), k)];
    let mut now_r = rs.clone();
    now_r.push((extra.clone(), 1));
    check(
        &bag,
        snapshot(now_l, now_r),
        BTreeMap::from([("1.0001000000000000".into(), 2)]),
    );
    let wrong=bind_join("SELECT COUNT(l.x) AS n, AVG(r.z) AS a, SUM(r.z) AS s FROM lefts l JOIN rights r ON l.id=r.id GROUP BY l.g",&rel).unwrap();
    let mut we = JoinAvgEngine::new(&wrong, lim).unwrap();
    assert!(
        we.apply(Epoch(0), &ls, &rs)
            .unwrap()
            .iter()
            .all(|(r, _)| matches!(r.values(), [Value::BigInt(0), Value::Null, Value::Null]))
    );
    add(
        &mut bag,
        eng.apply(
            Epoch(2),
            &vec![(a, -k), (b, -k)],
            &vec![(c, -9999), (e, -1), (f, -9999), (h, -1), (extra, -1)],
        )
        .unwrap(),
    );
    assert!(bag.is_empty());
    let global = bind_join(
        "SELECT COUNT(l.x), AVG(r.y), SUM(r.z) FROM lefts l JOIN rights r ON l.id=r.id",
        &rel,
    )
    .unwrap();
    let ge = JoinAvgEngine::new(&global, lim).unwrap();
    assert!(matches!(
        ge.output().iter().next().unwrap().0.values(),
        [Value::BigInt(0), Value::Null, Value::Null]
    ));
    assert_eq!(
        evaluate_avg_representations(&global, &snapshot(vec![], vec![]), refs)
            .unwrap()
            .len(),
        1
    );
    let formerly_fenced = bind_join(
        "SELECT COUNT(l.x), AVG(r.y) FROM lefts l JOIN rights r ON l.id=r.id WHERE l.g>0",
        &rel,
    )
    .unwrap();
    let mut filtered = JoinAvgEngine::new(&formerly_fenced, lim).unwrap();
    let delta = filtered
        .apply(
            Epoch(0),
            &vec![(ls[0].0.clone(), 1)],
            &vec![(rs[0].0.clone(), 1)],
        )
        .unwrap();
    assert!(delta.iter().any(|(r,w)| w == 1 && matches!(r.values(), [Value::BigInt(0),Value::Numeric(v)] if v.to_string() == "1.00000000000000000000")));
    let w1 = bind_join(
        "SELECT COUNT(*), SUM(r.z) FROM lefts l JOIN rights r ON l.id=r.id",
        &rel,
    )
    .unwrap();
    assert!(
        matches!(w1.node(),Node::Project{input,..} if matches!(input.node(),Node::CountSumDecimal{..}))
    );
    for q in [
        "SELECT COUNT(l.x), AVG(r.y) FROM lefts l JOIN rights r ON l.id+1=r.id",
        "SELECT COUNT(l.x), AVG(r.y+1) FROM lefts l JOIN rights r ON l.id=r.id",
        "SELECT COUNT(l.x), AVG(DISTINCT r.y) FROM lefts l JOIN rights r ON l.id=r.id",
        "SELECT COUNT(a.x), AVG(b.x) FROM lefts a JOIN lefts b ON a.id=b.id",
    ] {
        assert!(bind_join(q, &rel).is_err(), "{q}");
    }
}
