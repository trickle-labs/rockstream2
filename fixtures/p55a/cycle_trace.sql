CREATE TEMP TABLE cycle_edges(src bigint, dst bigint);
WITH RECURSIVE walk(n) AS (
    VALUES (1::bigint)
    UNION
    SELECT e.dst FROM cycle_edges e JOIN walk w ON e.src = w.n
)
SELECT 'empty', COALESCE(string_agg(n::text, ',' ORDER BY n), ''),
       COALESCE(min(pg_typeof(n)::text), 'bigint') FROM walk;
INSERT INTO cycle_edges VALUES (1,2), (2,3), (3,2);
WITH RECURSIVE walk(n) AS (
    VALUES (1::bigint)
    UNION
    SELECT e.dst FROM cycle_edges e JOIN walk w ON e.src = w.n
)
SELECT 'bridge-present', COALESCE(string_agg(n::text, ',' ORDER BY n), ''),
       COALESCE(min(pg_typeof(n)::text), 'bigint') FROM walk;
DELETE FROM cycle_edges WHERE src=1 AND dst=2;
WITH RECURSIVE walk(n) AS (
    VALUES (1::bigint)
    UNION
    SELECT e.dst FROM cycle_edges e JOIN walk w ON e.src = w.n
)
SELECT 'bridge-deleted', COALESCE(string_agg(n::text, ',' ORDER BY n), ''),
       COALESCE(min(pg_typeof(n)::text), 'bigint') FROM walk;
