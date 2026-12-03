use rock_algebra::{ReferenceLimits, Sources, evaluate};
use rock_core::{Epoch, Field, FieldId, LogicalType, RelationId, Row, Schema, Value};
use rock_engine::{JoinCountEngine, Limits};
use rock_sql::{Relation, bind_join};
#[test]
fn column_budget_baseline() {
    let f = |id, name: &str| Field {
        id: FieldId(id),
        name: name.into(),
        data_type: LogicalType::BigInt,
        nullable: false,
    };
    let l = Schema::new(vec![f(1, "k")]).unwrap();
    let r = Schema::new(vec![f(1, "k"), f(2, "v")]).unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &l,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &r,
        },
    ];
    let p = bind_join("SELECT SUM(r.v) FROM l JOIN r ON l.k=r.k", &rel).unwrap();
    println!("unsupported boolean sum={:?}", bind_join("SELECT SUM(r.v>0) FROM l JOIN r ON l.k=r.k", &rel).err());
    let lr = Row::new(&l, vec![Value::BigInt(1)]).unwrap();
    let rr = Row::new(&r, vec![Value::BigInt(1), Value::BigInt(2)]).unwrap();
    let runtime = |bytes, work| {
        let lim = Limits {
            input_rows: 32,
            state_rows: 128,
            output_rows: 32,
            bytes,
            work,
        };
        JoinCountEngine::new(&p, lim)
            .and_then(|mut e| {
                e.apply(Epoch(0), &vec![(lr.clone(), 1)], &vec![(rr.clone(), 1)])
                    .map(|_| ())
            })
            .is_ok()
    };
    let oracle = |bytes, work| {
        evaluate(
            &p,
            &Sources::from([
                (RelationId(1), vec![(lr.clone(), 1)]),
                (RelationId(2), vec![(rr.clone(), 1)]),
            ]),
            ReferenceLimits {
                rows: 128,
                bytes,
                work,
            },
        )
        .is_ok()
    };
    fn min(mut ok: impl FnMut(usize) -> bool) -> usize {
        let (mut lo, mut hi) = (0, 100_000_000);
        assert!(ok(hi));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if ok(mid) { hi = mid } else { lo = mid + 1 }
        }
        lo
    }
    println!(
        "runtime work={} bytes={} reference work={} bytes={}",
        min(|w| runtime(100_000_000, w)),
        min(|b| runtime(b, 100_000_000)),
        min(|w| oracle(100_000_000, w)),
        min(|b| oracle(b, 100_000_000))
    );
}
