-- What the planner does after the rewrite, and what outlives it: a function's query put in
-- place of the call, and a plan cached for a later caller.

LOAD 'supatype_mask';

CREATE ROLE mask_caller;
CREATE ROLE service_role;

CREATE TABLE wages (id int PRIMARY KEY, title text, salary int, owner text);
INSERT INTO wages VALUES (1, 'alice wage', 100, 'alice'), (2, 'bob wage', 200, 'bob');

CREATE FUNCTION can_read_wages__salary(wages wages) RETURNS boolean
  LANGUAGE sql STABLE AS $$
    SELECT owner = current_setting('mask.uid', true) FROM (SELECT ($1).*) AS wages;
  $$;
SECURITY LABEL FOR supatype ON COLUMN wages.salary
  IS 'MASK READ public.can_read_wages__salary';
GRANT SELECT, INSERT, UPDATE ON wages TO mask_caller, service_role;

-- Every shape the planner replaces with its own query.
CREATE FUNCTION all_wages() RETURNS SETOF wages
  LANGUAGE sql STABLE AS 'SELECT * FROM wages';
CREATE FUNCTION wages_from(first int) RETURNS TABLE (wage_id int, pay int)
  LANGUAGE sql STABLE AS 'SELECT id, salary FROM wages WHERE id >= first';
CREATE FUNCTION wages_atomic() RETURNS SETOF wages
  LANGUAGE sql STABLE BEGIN ATOMIC SELECT * FROM wages; END;
CREATE FUNCTION wages_nested() RETURNS SETOF int
  LANGUAGE sql STABLE AS 'SELECT pay FROM wages_from(1) UNION ALL SELECT salary FROM all_wages()';
CREATE FUNCTION wages_total() RETURNS TABLE (total bigint)
  LANGUAGE sql STABLE AS 'SELECT sum(salary) FROM wages';
-- And ones it does not, which run as statements of their own.
CREATE FUNCTION wages_volatile() RETURNS SETOF wages
  LANGUAGE sql VOLATILE AS 'SELECT * FROM wages';
CREATE FUNCTION wages_plpgsql() RETURNS SETOF wages
  LANGUAGE plpgsql STABLE AS 'BEGIN RETURN QUERY SELECT * FROM wages; END';

SET ROLE mask_caller;
SET mask.uid = 'alice';
SELECT id, salary FROM all_wages() ORDER BY id;
SELECT * FROM wages_from(1) ORDER BY 1;
SELECT id, salary FROM wages_atomic() ORDER BY id;
SELECT * FROM wages_nested() ORDER BY 1;
SELECT id, salary FROM wages_volatile() ORDER BY id;
SELECT id, salary FROM wages_plpgsql() ORDER BY id;

-- The row itself, a filter, a lateral call, and calls below the top level.
SELECT w FROM all_wages() AS w ORDER BY w.id;
SELECT to_jsonb(w) FROM all_wages() AS w ORDER BY w.id;
SELECT id FROM all_wages() WHERE salary > 100;
SELECT w.id, f.pay FROM wages AS w, LATERAL wages_from(w.id) AS f ORDER BY 1, 2;
SELECT f.pay FROM wages AS w, LATERAL wages_from(w.salary) AS f ORDER BY 1;
WITH c AS MATERIALIZED (SELECT salary FROM all_wages()) SELECT * FROM c ORDER BY 1;
SELECT (SELECT max(id) FROM all_wages() WHERE salary = 200) AS found;
SELECT * FROM all_wages() WITH ORDINALITY ORDER BY id;
SELECT id, pay, total FROM wages LEFT JOIN wages_from(2) ON wage_id = id, (SELECT 1 AS total) AS t ORDER BY id;

-- A total taken where the column is read is refused, as it is without the function. One
-- taken over what the function returns sees masked rows, as over any subquery.
SELECT * FROM wages_total();
SELECT sum(salary) FROM all_wages();

-- Written from one.
BEGIN;
INSERT INTO wages (id, title) SELECT id + 10, 'copy of ' || coalesce(salary::text, 'nothing') FROM all_wages();
SELECT id, title FROM wages WHERE id > 10 ORDER BY id;
ROLLBACK;

-- The caller who may read the other row sees it.
SET mask.uid = 'bob';
SELECT id, salary FROM all_wages() ORDER BY id;

-- An exempt role reads through a function what it reads without one.
SET ROLE service_role;
SELECT id, salary FROM all_wages() ORDER BY id;
RESET ROLE;

-- A cached plan is rebuilt when the function in it changes.
SET ROLE mask_caller;
SET mask.uid = 'alice';
SET plan_cache_mode = force_generic_plan;
PREPARE through_function(int) AS SELECT * FROM wages_from($1) ORDER BY 1;
EXECUTE through_function(1);
RESET ROLE;
CREATE OR REPLACE FUNCTION wages_from(first int) RETURNS TABLE (wage_id int, pay int)
  LANGUAGE sql STABLE AS 'SELECT id, salary FROM wages WHERE id > first';
SET ROLE mask_caller;
EXECUTE through_function(1);
DEALLOCATE through_function;

-- A plan cached for a role the mask lets through must not serve one it does not, nor the
-- other way round. No row security here, so nothing else makes the plan depend on the role.
SET ROLE service_role;
PREPARE by_id(int) AS SELECT id, salary FROM wages WHERE id = $1;
PREPARE by_function AS SELECT id, salary FROM all_wages() ORDER BY id;
EXECUTE by_id(2);
EXECUTE by_function;
SET ROLE mask_caller;
EXECUTE by_id(2);
EXECUTE by_function;
SET ROLE service_role;
EXECUTE by_id(2);
EXECUTE by_function;

-- Nor one cached while masking was off, or while another role was exempt.
RESET ROLE;
ALTER SYSTEM SET supatype_mask.enabled = off;
SELECT pg_reload_conf(), pg_sleep(0.5) \g /dev/null
SHOW supatype_mask.enabled;
SET ROLE mask_caller;
EXECUTE by_id(2);
RESET ROLE;
ALTER SYSTEM RESET supatype_mask.enabled;
ALTER SYSTEM SET supatype_mask.exempt_roles = 'mask_caller';
SELECT pg_reload_conf(), pg_sleep(0.5) \g /dev/null
SHOW supatype_mask.exempt_roles;
SET ROLE mask_caller;
EXECUTE by_id(2);
RESET ROLE;
ALTER SYSTEM RESET supatype_mask.exempt_roles;
SELECT pg_reload_conf(), pg_sleep(0.5) \g /dev/null
SHOW supatype_mask.exempt_roles;
SET ROLE mask_caller;
EXECUTE by_id(2);
RESET ROLE;
DEALLOCATE ALL;
RESET plan_cache_mode;

-- The same for row-level security on a table with no masked column. The policy is inside the
-- function, so the planner cannot see that the plan depends on the role.
CREATE TABLE memos (id int, body text);
INSERT INTO memos VALUES (1, 'public'), (2, 'private');
ALTER TABLE memos ENABLE ROW LEVEL SECURITY;
CREATE POLICY everyone ON memos USING (id = 1);
CREATE POLICY service ON memos TO service_role USING (true);
GRANT SELECT ON memos TO mask_caller, service_role;
CREATE FUNCTION all_memos() RETURNS SETOF memos
  LANGUAGE sql STABLE AS 'SELECT * FROM memos';
SET plan_cache_mode = force_generic_plan;
SET ROLE service_role;
PREPARE memos_by_function AS SELECT * FROM all_memos() ORDER BY id;
EXECUTE memos_by_function;
SET ROLE mask_caller;
EXECUTE memos_by_function;
RESET ROLE;
DEALLOCATE memos_by_function;

-- A call the planner refuses to replace at first, and would once the subquery beside it is
-- pulled up and the argument folds to a constant.
SET ROLE service_role;
PREPARE late AS SELECT l.* FROM (SELECT true AS x) AS s,
  LATERAL (SELECT * FROM wages_from(CASE WHEN s.x THEN 1 ELSE random()::int END)) AS l;
EXECUTE late;
SET ROLE mask_caller;
EXECUTE late;
SELECT l.* FROM (SELECT 1 AS x) AS s,
  LATERAL (SELECT * FROM wages_from(CASE WHEN s.x = 1 THEN 1 ELSE (SELECT 5) END)) AS l;
RESET ROLE;
DEALLOCATE late;
RESET plan_cache_mode;

-- A function that calls itself, and stops in a branch the planner folds away.
CREATE FUNCTION count_down(n int) RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT 1';
CREATE OR REPLACE FUNCTION count_down(n int) RETURNS SETOF int LANGUAGE sql STABLE AS
  'SELECT CASE WHEN n > 0 THEN n + (SELECT * FROM count_down(n - 1)) ELSE 0 END';
SELECT * FROM count_down(3);

-- One that never stops is the same error it is without the extension.
CREATE FUNCTION endless() RETURNS SETOF int LANGUAGE sql STABLE AS 'SELECT 1';
CREATE OR REPLACE FUNCTION endless() RETURNS SETOF int
  LANGUAGE sql STABLE AS 'SELECT * FROM endless()';
\set VERBOSITY sqlstate
SELECT * FROM endless();
\set VERBOSITY default

-- COPY of a table leaves out the tables that inherit from it, masked or not.
CREATE TABLE bonus_wages () INHERITS (wages);
INSERT INTO bonus_wages VALUES (3, 'inherited', 300, 'alice');
SET ROLE mask_caller;
COPY wages (id, salary) TO STDOUT;
RESET ROLE;
DROP TABLE bonus_wages;

DROP TABLE wages CASCADE;
DROP TABLE memos CASCADE;
DROP FUNCTION wages_from, wages_nested, wages_total, count_down, endless;
DROP ROLE mask_caller, service_role;
