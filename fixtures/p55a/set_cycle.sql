WITH RECURSIVE
edges(src, dst) AS (VALUES
    (1::bigint, 2::bigint), (2::bigint, 3::bigint), (3::bigint, 2::bigint)
),
walk(n) AS (
    VALUES (1::bigint)
    UNION
    SELECT e.dst FROM edges e JOIN walk w ON e.src = w.n
)
SELECT n FROM walk ORDER BY n;
