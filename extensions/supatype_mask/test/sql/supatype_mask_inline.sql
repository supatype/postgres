-- A predicate that reads another table, read into the query from its companion
-- (`_supatype.mask_inline_<hash>`) instead of being called per row.
--
-- Two things are asserted throughout: that the expression was used, which only the plan
-- shows, and that the answer is the predicate's own. The predicate is given a high COST, so
-- that three rows are enough for the companion to be the cheaper plan.

LOAD 'supatype_mask';
CREATE ROLE mask_app;
CREATE ROLE mask_other;
CREATE SCHEMA _supatype;
GRANT USAGE ON SCHEMA _supatype TO mask_app;

CREATE TABLE teams (id int PRIMARY KEY, lead text);
CREATE TABLE staff (id int PRIMARY KEY, team_id int, pay int);
INSERT INTO teams VALUES (1, 'alice'), (2, 'bob');
INSERT INTO staff VALUES (1, 1, 100), (2, 2, 200), (3, NULL, 300);
-- Row-level security on the table the rule reads: a lead sees only their own teams.
ALTER TABLE teams ENABLE ROW LEVEL SECURITY;
CREATE POLICY mine ON teams TO mask_app USING (lead = current_setting('mask.uid', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON teams, staff TO mask_app;
ANALYZE teams, staff;

CREATE FUNCTION can_read_staff__pay(staff staff) RETURNS boolean
  LANGUAGE sql STABLE COST 1000000 AS $$
    SELECT EXISTS (SELECT 1 FROM public.teams WHERE teams.id = staff.team_id)
      FROM (SELECT ($1).*) AS staff;
  $$;
CREATE FUNCTION _supatype.rule_set_teams() RETURNS SETOF int
  LANGUAGE sql STABLE SET search_path = '' AS $$ SELECT teams.id FROM public.teams $$;
SECURITY LABEL FOR supatype ON COLUMN staff.pay IS 'MASK READ public.can_read_staff__pay';

-- The name the engine gives the companion of a predicate.
CREATE FUNCTION companion_of(predicate regprocedure) RETURNS text LANGUAGE sql AS $$
  SELECT 'mask_inline_' || left(encode(sha256(convert_to(prosrc, 'UTF8')), 'hex'), 32)
    FROM pg_proc WHERE oid = predicate;
$$;
CREATE PROCEDURE make_companion(options text, body text) LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('CREATE OR REPLACE FUNCTION _supatype.%I(staff public.staff) RETURNS boolean LANGUAGE sql %s AS %L',
                 companion_of('can_read_staff__pay(staff)'), options, body);
END $$;
CREATE PROCEDURE drop_companion() LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE format('DROP FUNCTION IF EXISTS _supatype.%I(public.staff)', companion_of('can_read_staff__pay(staff)'));
END $$;
-- How the plan of a query decides the mask.
CREATE FUNCTION how(query text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; plan text := '';
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (VERBOSE, COSTS OFF) ' || query LOOP plan := plan || line; END LOOP;
  RETURN concat_ws(' and ',
    CASE WHEN plan LIKE '%hashed SubPlan%' THEN 'inlined' END,
    CASE WHEN plan LIKE '%can_read_staff__pay%' THEN 'called' END);
END $$;
GRANT EXECUTE ON PROCEDURE make_companion(text, text), drop_companion() TO PUBLIC;

\set good 'SELECT COALESCE(staff.team_id IN (SELECT _supatype.rule_set_teams()), false)'

SET ROLE mask_app;
SET mask.uid = 'alice';
SELECT how('SELECT pay FROM staff') AS without_companion;
SELECT * FROM staff ORDER BY id;
RESET ROLE;

CALL make_companion('STABLE', :'good');
SET ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS with_companion;
-- The same rows as above, the NULL team included.
SELECT * FROM staff ORDER BY id;
SET mask.uid = 'bob';
SELECT * FROM staff ORDER BY id;
SET mask.uid = 'nobody';
SELECT * FROM staff ORDER BY id;

-- ============================================================================
-- Every place a reference can stand
-- ============================================================================
SET mask.uid = 'alice';
SELECT id FROM staff WHERE pay > 50 ORDER BY id;
SELECT id FROM staff ORDER BY pay NULLS LAST, id;
SELECT to_jsonb(s) FROM staff s ORDER BY id;
SELECT t.id, s.pay FROM teams t RIGHT JOIN staff s ON s.team_id = t.id ORDER BY s.id;
SELECT v.id, s.id AS staff, s.pay FROM (VALUES (1), (2), (9)) v(id) LEFT JOIN staff s ON s.id = v.id ORDER BY 1;
SELECT v.id, to_jsonb(s) FROM (VALUES (1), (2), (9)) v(id) LEFT JOIN staff s ON s.id = v.id ORDER BY 1;
SELECT a.id, b.id, pay FROM staff a FULL JOIN (SELECT id, pay FROM staff) b USING (pay) ORDER BY 1, 2;
SELECT s.id, (SELECT max(x) FROM (SELECT s.pay AS x) q) FROM staff s ORDER BY 1;
SELECT s.id, (SELECT q.p FROM (SELECT (SELECT s.pay) AS p) q) FROM staff s ORDER BY 1;
SELECT s.id, l.p FROM staff s, LATERAL (SELECT s.pay + 1 AS p) l ORDER BY 1;
SELECT s.id, v.p FROM staff s, LATERAL (VALUES (s.pay)) v(p) ORDER BY 1;
SELECT s.id, g FROM staff s, LATERAL generate_series(s.pay, s.pay + 1) g ORDER BY 1, 2;
WITH c AS (SELECT id, pay FROM staff) SELECT * FROM c ORDER BY id;
SELECT id, pay FROM staff UNION SELECT 0, 0 ORDER BY 1;
SELECT DISTINCT pay FROM staff ORDER BY 1;
SELECT id, rank() OVER (ORDER BY pay) FROM staff ORDER BY 1;

-- Grouped above the masked read, in a query the planner pulls up.
SELECT p, count(*) FROM (SELECT pay AS p FROM staff) q GROUP BY GROUPING SETS ((p), ()) ORDER BY 1, 2;

-- An aggregate is refused for an unreadable row, and right for readable ones.
SELECT sum(pay) FROM staff;
SELECT sum(pay) FROM staff WHERE id = 1;

-- A grouped query calls the predicate, because the planner has to match the copies.
SELECT how('SELECT pay FROM staff GROUP BY pay') AS grouped;
SELECT pay, count(*) FROM staff GROUP BY pay ORDER BY 1;
SELECT pay + 1 AS p, count(*) FROM staff GROUP BY pay + 1 HAVING pay + 1 > 0;
SELECT pay, count(*) FROM staff GROUP BY ROLLUP (pay) ORDER BY 1, 2;
SELECT team_id, (SELECT max(s.pay) FROM staff s WHERE s.team_id = g.team_id) FROM staff g WHERE team_id = 1 GROUP BY team_id;

-- ============================================================================
-- Writes
-- ============================================================================
BEGIN;
UPDATE staff SET pay = NULL WHERE id = 2 RETURNING id, pay;
UPDATE staff SET pay = 101 WHERE id = 1 RETURNING id, pay;
INSERT INTO staff VALUES (1, 1, 102) ON CONFLICT (id) DO UPDATE SET pay = excluded.pay RETURNING pay;
DELETE FROM staff WHERE id = 2 RETURNING pay;
ROLLBACK;
BEGIN;
UPDATE staff SET pay = NULL WHERE id = 2;
RESET ROLE;
SELECT pay AS kept FROM staff WHERE id = 2;
ROLLBACK;

-- ============================================================================
-- One cached plan, two callers, and a rule that changes under it
-- ============================================================================
SET plan_cache_mode = force_generic_plan;
SET ROLE mask_app;
SET mask.uid = 'alice';
PREPARE pays AS SELECT id, pay FROM staff ORDER BY id;
EXECUTE pays;
SET mask.uid = 'bob';
EXECUTE pays;
RESET ROLE;
-- Editing the predicate alone leaves its companion behind, unused.
BEGIN;
CREATE OR REPLACE FUNCTION can_read_staff__pay(staff staff) RETURNS boolean
  LANGUAGE sql STABLE COST 1000000 AS $$ SELECT false FROM (SELECT ($1).*) AS staff $$;
SET ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS after_an_edit;
EXECUTE pays;
RESET ROLE;
ROLLBACK;
-- Editing the companion alone changes the answer, so a plan built from it has to follow.
BEGIN;
SET ROLE mask_app;
EXECUTE pays;
RESET ROLE;
CALL make_companion('STABLE', 'SELECT staff.team_id IN (SELECT _supatype.rule_set_teams()) AND false');
SET ROLE mask_app;
EXECUTE pays;
RESET ROLE;
ROLLBACK;
DEALLOCATE pays;
RESET plan_cache_mode;

-- ============================================================================
-- A companion that may not be used is not, and the answer is still right
-- ============================================================================
CREATE PROCEDURE refused(what text, options text, body text) LANGUAGE plpgsql AS $$
DECLARE decided text; rows text;
BEGIN
  CALL drop_companion();
  CALL make_companion(options, body);
  SET LOCAL ROLE mask_app;
  PERFORM set_config('mask.uid', 'alice', true);
  decided := how('SELECT pay FROM staff');
  rows := array_to_string(ARRAY(SELECT pay FROM staff ORDER BY id), ' ', '-');
  RESET ROLE;
  RAISE NOTICE '%: %, %', what, decided, rows;
END $$;
CALL refused('usable', 'STABLE', :'good');
CALL refused('security definer', 'STABLE SECURITY DEFINER', :'good');
CALL refused('own setting', 'STABLE SET search_path = ''''', :'good');
CALL refused('immutable', 'IMMUTABLE', :'good');
CALL refused('volatile', 'VOLATILE', :'good');
CALL refused('reads a relation', 'STABLE', 'SELECT staff.team_id IN (SELECT teams.id FROM public.teams)');
CALL refused('volatile function', 'STABLE', 'SELECT staff.team_id IN (SELECT _supatype.rule_set_teams()) OR random() < 2');
CALL refused('from clause', 'STABLE', 'SELECT s.team_id IN (SELECT _supatype.rule_set_teams()) FROM (SELECT ($1).*) s');
CALL refused('two statements', 'STABLE', 'SELECT true; SELECT staff.team_id IN (SELECT _supatype.rule_set_teams())');

CALL drop_companion();
CALL make_companion('STABLE', :'good');
SELECT format('ALTER FUNCTION _supatype.%I(staff) OWNER TO mask_other', companion_of('can_read_staff__pay(staff)')) \gexec
SET ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS another_owner;
RESET ROLE;
CALL drop_companion();
CALL make_companion('STABLE', :'good');
SELECT format('REVOKE EXECUTE ON FUNCTION _supatype.%I(staff) FROM PUBLIC', companion_of('can_read_staff__pay(staff)')) \gexec
SET ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS no_execute;
SELECT * FROM staff ORDER BY id;
RESET ROLE;
CALL drop_companion();
CALL make_companion('STABLE', :'good');
REVOKE USAGE ON SCHEMA _supatype FROM mask_app;
SET ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS no_usage;
SELECT * FROM staff ORDER BY id;
RESET ROLE;
GRANT USAGE ON SCHEMA _supatype TO mask_app;

-- ============================================================================
-- A predicate that an expression could not stand in for is called
-- ============================================================================
CREATE FUNCTION how_with(change text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE decided text;
BEGIN
  EXECUTE 'ALTER FUNCTION can_read_staff__pay(staff) ' || change;
  SET LOCAL ROLE mask_app;
  decided := how('SELECT pay FROM staff');
  RESET ROLE;
  RETURN decided;
END $$;
-- The mark reached the helper too, so a helper without it would be asked under other policies.
SELECT how_with('SET supatype.in_rule = ''on''') AS marked_and_the_helper_not;
ALTER FUNCTION _supatype.rule_set_teams() SET supatype.in_rule = 'on';
SELECT how_with('SET supatype.in_rule = ''on''') AS marked_as_a_rule;
SELECT how_with('SET search_path = ''public''') AS with_another_setting;
SELECT how_with('RESET ALL') AS with_none;
SELECT how_with('SECURITY DEFINER') AS security_definer;
SELECT how_with('SECURITY INVOKER') AS security_invoker;
REVOKE EXECUTE ON FUNCTION can_read_staff__pay(staff) FROM PUBLIC;
SET ROLE mask_app;
SELECT pay FROM staff;
RESET ROLE;
GRANT EXECUTE ON FUNCTION can_read_staff__pay(staff) TO PUBLIC;

-- ============================================================================
-- The cheaper of the two is used
-- ============================================================================
ALTER FUNCTION can_read_staff__pay(staff) COST 100;
INSERT INTO staff SELECT n, n % 2 + 1, n FROM generate_series(4, 20000) AS n;
ANALYZE staff;
SET ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS all_rows;
SELECT how('SELECT pay FROM staff WHERE id = 1') AS one_row;
SELECT how('SELECT pay FROM staff ORDER BY id LIMIT 20') AS a_page;
SELECT count(*), sum(pay) FROM (SELECT pay FROM staff OFFSET 0) AS s WHERE pay IS NOT NULL;
RESET ROLE;
-- A helper that reads a great many rows is dearer than the calls it saves. The planner
-- cannot see into it, so this is weighed from the size of the table it reads.
BEGIN;
INSERT INTO teams SELECT n, 'carol' FROM generate_series(3, 200000) AS n;
ANALYZE teams;
SET LOCAL ROLE mask_app;
SELECT how('SELECT pay FROM staff') AS from_a_large_table;
ROLLBACK;
-- A table never analyzed is judged by the size of its file, so a small lookup table is read once.
CREATE FUNCTION from_fresh() RETURNS text LANGUAGE plpgsql AS $$
DECLARE decided text;
BEGIN
  SET LOCAL ROLE mask_app;
  decided := how('SELECT pay FROM staff');
  RESET ROLE;
  RETURN decided;
END $$;
BEGIN;
CREATE TABLE fresh (id int);
INSERT INTO fresh SELECT generate_series(1, 20);
CREATE OR REPLACE FUNCTION _supatype.rule_set_teams() RETURNS SETOF int
  LANGUAGE sql STABLE SET search_path = '' AS $$ SELECT fresh.id FROM public.fresh $$;
SELECT from_fresh() AS from_a_small_table_never_analyzed;
INSERT INTO fresh SELECT generate_series(21, 200000);
SELECT reltuples FROM pg_class WHERE oid = 'fresh'::regclass;
SELECT from_fresh() AS from_a_large_table_never_analyzed;
-- Counted while it was small, and grown since.
TRUNCATE fresh;
INSERT INTO fresh SELECT generate_series(1, 2000);
ANALYZE fresh;
INSERT INTO fresh SELECT generate_series(2001, 200000);
SELECT from_fresh() AS from_a_table_grown_since;
-- Nothing is known of a view.
DROP TABLE fresh;
CREATE VIEW fresh AS SELECT 1 AS id;
SELECT from_fresh() AS from_a_view;
-- A helper of its owner's rights may read a schema its caller may not use. Its price cannot be
-- found then, and the statement goes on with calls.
CREATE SCHEMA hidden;
CREATE TABLE hidden.fresh (id int);
CREATE OR REPLACE FUNCTION _supatype.rule_set_teams() RETURNS SETOF int
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS $$ SELECT fresh.id FROM hidden.fresh $$;
SELECT from_fresh() AS from_a_schema_out_of_reach;
ROLLBACK;

DROP TABLE staff, teams CASCADE;
DROP PROCEDURE make_companion(text, text), drop_companion(), refused(text, text, text);
DROP FUNCTION companion_of(regprocedure), how(text), how_with(text), from_fresh();
DROP SCHEMA _supatype CASCADE;
DROP ROLE mask_app, mask_other;
