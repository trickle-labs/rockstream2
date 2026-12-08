WITH RECURSIVE walk(n) AS (
    VALUES (1::bigint)
    UNION
    SELECT e.dst FROM (SELECT NULL::bigint AS src, NULL::bigint AS dst WHERE false) e
    JOIN walk w ON e.src = w.n
)
SELECT n FROM walk ORDER BY n;
