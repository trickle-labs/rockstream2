WITH RECURSIVE
edges(src, dst) AS (VALUES
    (1::bigint, 2::bigint), (1::bigint, 2::bigint),
    (1::bigint, 3::bigint), (2::bigint, 4::bigint), (3::bigint, 4::bigint)
),
walk(n) AS (
    VALUES (1::bigint), (1::bigint)
    UNION ALL
    SELECT e.dst FROM edges e JOIN walk w ON e.src = w.n
)
SELECT n, count(*) AS multiplicity
FROM walk GROUP BY n ORDER BY n;
