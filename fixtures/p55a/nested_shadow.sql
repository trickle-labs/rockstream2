WITH RECURSIVE walk(n) AS (
    VALUES (1::bigint)
    UNION ALL SELECT w.n + 1 FROM walk w WHERE w.n < 2
)
SELECT w.n,
       (SELECT max(n) FROM walk) AS outer_max,
       (WITH walk(n) AS (VALUES (99::bigint)) SELECT max(n) FROM walk) AS inner_max
FROM walk w ORDER BY w.n;
