-- What only Postgres 18 has. Older servers stop here and match the short expected file,
-- because the syntax below does not parse on them.
SELECT current_setting('server_version_num')::int < 180000 AS before_18 \gset
\if :before_18
\quit
\endif

LOAD 'supatype_mask';

CREATE ROLE mask_returning;

CREATE TABLE pay (id int PRIMARY KEY, title text, salary int, owner text);
INSERT INTO pay VALUES (1, 'alice pay', 100, 'alice'), (2, 'bob pay', 200, 'bob');

CREATE FUNCTION can_read_pay__salary(pay pay) RETURNS boolean
  LANGUAGE sql STABLE AS $$
    SELECT owner = current_setting('mask.uid', true) FROM (SELECT ($1).*) AS pay;
  $$;
SECURITY LABEL FOR supatype ON COLUMN pay.salary IS 'MASK READ public.can_read_pay__salary';

GRANT SELECT, INSERT, UPDATE, DELETE ON pay TO mask_returning;
SET ROLE mask_returning;
SET mask.uid = 'alice';

-- RETURNING OLD and NEW: each side is masked by its own version of the row. Neither version
-- here is alice's, so neither shows.
BEGIN;
UPDATE pay SET title = 'x' WHERE id = 2 RETURNING old.salary AS old, new.salary AS new;
ROLLBACK;

-- The row changes hands: alice may read the version she owns and not the other one.
BEGIN;
UPDATE pay SET owner = 'alice' WHERE id = 2 RETURNING old.salary AS old, new.salary AS new;
ROLLBACK;
BEGIN;
UPDATE pay SET owner = 'bob' WHERE id = 1 RETURNING old.salary AS old, new.salary AS new;
ROLLBACK;

-- A whole row is the version it names, masked the same way.
BEGIN;
UPDATE pay SET title = 'x', owner = 'alice' WHERE id = 2 RETURNING old, new;
ROLLBACK;
BEGIN;
UPDATE pay SET title = 'x', owner = 'alice' WHERE id = 2
  RETURNING to_jsonb(old) AS old, to_jsonb(new) AS new;
ROLLBACK;

-- A version that does not exist is a NULL row, not a row of NULLs.
BEGIN;
INSERT INTO pay (id, title, owner) VALUES (3, 'y', 'alice')
  RETURNING old.salary AS old, to_jsonb(old) IS NULL AS no_old, new;
DELETE FROM pay WHERE id = 1 RETURNING old, new.salary AS new, to_jsonb(new) IS NULL AS no_new;
ROLLBACK;

-- An upsert that updates has both.
BEGIN;
INSERT INTO pay (id, title, owner) VALUES (2, 'z', 'alice')
  ON CONFLICT (id) DO UPDATE SET owner = 'alice'
  RETURNING old.salary AS old, new.salary AS new;
ROLLBACK;

-- A window total over a grouping set counts the key as the set has it: NULL in the rollup
-- row. Postgres 17 hands the window the ungrouped value there and answers 200.
SELECT salary, sum(salary) OVER () FROM pay WHERE id = 1 GROUP BY ROLLUP (salary) ORDER BY 1;
SELECT salary, sum(salary) OVER () FROM pay GROUP BY ROLLUP (salary) ORDER BY 1;

RESET ROLE;
DROP TABLE pay CASCADE;
DROP ROLE mask_returning;
