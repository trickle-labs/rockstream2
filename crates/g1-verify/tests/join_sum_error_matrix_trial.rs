use rock_core::{Field, FieldId, LogicalType, RelationId, Schema};
use rock_sql::{BindError, Relation, bind, bind_join};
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
    let unsupported = || Err(BindError::Unsupported);
    let missing = || Err(BindError::UnknownField("missing".into()));
    let cases = [
        ("SELECT SUM(r.v>0) FROM l JOIN r ON l.k=r.k", unsupported()),
        ("SELECT SUM(r.flag) FROM l JOIN r ON l.k=r.k", unsupported()),
        (
            "SELECT SUM(r.flag+1) FROM l JOIN r ON l.k=r.k",
            unsupported(),
        ),
        (
            "SELECT SUM(r.v+r.flag) FROM l JOIN r ON l.k=r.k",
            unsupported(),
        ),
        (
            "SELECT SUM(r.missing+1) FROM l JOIN r ON l.k=r.k",
            missing(),
        ),
        (
            "SELECT missing, SUM(r.v>0) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v>0), missing FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            unsupported(),
        ),
        (
            "SELECT SUM(r.v+1), missing FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT missing, SUM(r.v+1) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v+1) AS total FROM l JOIN r ON l.k=r.k",
            Ok(()),
        ),
        (
            "SELECT SUM(DISTINCT r.v+1) FROM l JOIN r ON l.k=r.k",
            unsupported(),
        ),
        (
            "SELECT SUM(DISTINCT r.v+1), missing FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            unsupported(),
        ),
        (
            "SELECT missing, SUM(DISTINCT r.v+1) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v+1) FILTER (WHERE r.v>0) FROM l JOIN r ON l.k=r.k",
            unsupported(),
        ),
        (
            "SELECT SUM(r.v+1) FILTER (WHERE r.v>0), missing FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            unsupported(),
        ),
        (
            "SELECT missing, SUM(r.v+1) FILTER (WHERE r.v>0) FROM l JOIN r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v+1), missing FROM l JOIN l r ON l.k=r.k GROUP BY l.k",
            unsupported(),
        ),
        (
            "SELECT missing, SUM(r.v+1) FROM l JOIN l r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v+1), missing FROM l JOIN r ON l.k=r.k WHERE l.k>0 GROUP BY l.k",
            unsupported(),
        ),
        (
            "SELECT missing, SUM(r.v+1) FROM l JOIN r ON l.k=r.k WHERE l.k>0 GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v+1), missing FROM l JOIN r ON (l.v>0)=r.flag GROUP BY l.k",
            unsupported(),
        ),
        (
            "SELECT missing, SUM(r.v+1) FROM l JOIN r ON (l.v>0)=r.flag GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT SUM(u.v+1), missing FROM (SELECT k,v,flag FROM l UNION ALL SELECT k,v,flag FROM l) u JOIN r ON u.k=r.k GROUP BY u.k",
            unsupported(),
        ),
        (
            "SELECT missing, SUM(u.v+1) FROM (SELECT k,v,flag FROM l UNION ALL SELECT k,v,flag FROM l) u JOIN r ON u.k=r.k GROUP BY u.k",
            missing(),
        ),
        (
            "SELECT SUM(r.v+1) FROM l JOIN l r ON l.k=r.k",
            unsupported(),
        ),
        (
            "SELECT SUM(r.v+1) FROM l JOIN r ON l.k=r.k WHERE l.k>0",
            unsupported(),
        ),
        (
            "SELECT SUM(r.v+1) FROM l JOIN r ON (l.v>0)=r.flag",
            unsupported(),
        ),
        ("SELECT COUNT(*), SUM(r.v) FROM l JOIN r ON l.k=r.k", Ok(())),
        (
            "SELECT SUM(r.v+1), COUNT(*) FROM l JOIN r ON l.k=r.k",
            unsupported(),
        ),
        ("SELECT SUM(r.v) FROM l JOIN r ON l.k=r.k", Ok(())),
        (
            "SELECT SUM(r.v), missing FROM l JOIN l r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        (
            "SELECT missing, SUM(r.v) FROM l JOIN l r ON l.k=r.k GROUP BY l.k",
            missing(),
        ),
        ("SELECT SUM(flag+1) FROM l", unsupported()),
        (
            "SELECT SUM(v>0) FROM l",
            Err(BindError::InvalidPlan(
                rock_algebra::PlanError::WrongExpressionType,
            )),
        ),
        ("SELECT SUM(v+1) FROM l", Ok(())),
    ];
    for (q, expected) in cases {
        let result = if q.ends_with(" FROM l") {
            bind(q, "l", RelationId(1), s.clone()).map(|_| ())
        } else {
            bind_join(q, &rel).map(|_| ())
        };
        assert_eq!(result, expected, "{q}");
    }
}
