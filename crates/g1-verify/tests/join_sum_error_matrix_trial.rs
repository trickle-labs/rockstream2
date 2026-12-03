use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::{Relation, bind, bind_join};
fn status<T, E: std::fmt::Debug>(value: Result<T, E>) -> String {
    match value {
        Ok(_) => "Ok".into(),
        Err(e) => format!("{e:?}"),
    }
}
#[test]
fn sql_error_matrix() {
    let s = Schema::new(vec![
        Field {
            id: FieldId(1),
            name: "k".into(),
            data_type: LogicalType::BigInt,
            nullable: false,
        },
        Field {
            id: FieldId(2),
            name: "v".into(),
            data_type: LogicalType::BigInt,
            nullable: true,
        },
        Field {
            id: FieldId(3),
            name: "flag".into(),
            data_type: LogicalType::Boolean,
            nullable: true,
        },
    ])
    .unwrap();
    let rel = [
        Relation {
            name: "l",
            id: RelationId(1),
            schema: &s,
        },
        Relation {
            name: "r",
            id: RelationId(2),
            schema: &s,
        },
    ];
    for q in [
        "SELECT SUM(r.v>0) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.flag) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.flag+1) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.v + r.flag) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.missing+1) FROM l JOIN r ON l.k=r.k",
        "SELECT missing, SUM(r.v>0) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        "SELECT SUM(r.v>0), missing FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        "SELECT SUM(r.v+1), missing FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        "SELECT missing, SUM(r.v+1) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
        "SELECT SUM(r.v+1) AS total FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(DISTINCT r.v+1) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.v+1) FILTER (WHERE r.v>0) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.v+1), missing FROM l JOIN l r ON l.k=r.k GROUP BY l.k",
        "SELECT SUM(r.v+1), missing FROM l JOIN r ON l.k=r.k WHERE l.k>0 GROUP BY l.k",
        "SELECT SUM(r.v+1), missing FROM l JOIN r ON l.k+1=r.k GROUP BY l.k",
        "SELECT SUM(u.v+1), missing FROM (SELECT k,v,flag FROM l UNION ALL SELECT k,v,flag FROM l) u JOIN r ON u.k=r.k GROUP BY u.k",
        "SELECT SUM(r.v+1) FROM l JOIN l r ON l.k=r.k",
        "SELECT SUM(r.v+1) FROM l JOIN r ON l.k=r.k WHERE l.k>0",
        "SELECT SUM(r.v+1) FROM l JOIN r ON l.k+1=r.k",
        "SELECT COUNT(*), SUM(r.v) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.v+1), COUNT(*) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(r.v) FROM l JOIN r ON l.k=r.k",
        "SELECT SUM(flag+1) FROM l",
        "SELECT SUM(v>0) FROM l",
        "SELECT SUM(v+1) FROM l",
    ] {
        let result = if q.ends_with(" FROM l") {
            status(bind(q, "l", RelationId(1), s.clone()))
        } else {
            status(bind_join(q, &rel))
        };
        println!("{q} => {result}");
    }
}
