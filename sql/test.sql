-- Tests of sql/install.sql. Run on a scratch database after install.sql:
--   psql -v ON_ERROR_STOP=1 -f sql/install.sql -f sql/test.sql
-- Every check raises on failure.

\set ON_ERROR_STOP 1

DO $$
BEGIN
    -- Token vectors pinned in pressagio_core::token::tests::shared_vectors_with_sql.
    ASSERT pressagio.token_all() = '6e26f1e3f8fc0caa', 'ALL';
    ASSERT pressagio.token_table(1) = '85328d97b8f778eb', 'TABLE';
    ASSERT pressagio.token_pk(1, '42') = 'af97504240a5d73a', 'PK int';
    ASSERT pressagio.token_pk(1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11') = '6c63691c57f4ec85', 'PK uuid';
    ASSERT pressagio.token_col(1, 'tenant_id', '7') = 'fe82debb4a6da3b2', 'COL';
    ASSERT pressagio.token_col(1, 'name', 'ação') = 'e8ece9b0c7c988f3', 'COL utf8';
    -- Dyadic range tokens, pinned in pressagio_core::token::tests::range_token_vectors.
    ASSERT left(pressagio.range_tokens(7, 'amount', -5), 32) = '4233eaaed86691e654a81b919412e2ea',
        'RANGE levels 0-1';
    ASSERT right(pressagio.range_tokens(7, 'amount', -5), 16) = '280907fd5ee62b23', 'RANGE level 15';
    ASSERT left(pressagio.range_tokens(7, 'amount', 9223372036854775807), 16) = 'c422673d345973a8',
        'RANGE max';
    ASSERT right(pressagio.range_tokens(7, 'amount', -9223372036854775808), 16) = '814f1a1dfa4816c5',
        'RANGE min';
    ASSERT pressagio.token_pk(1, 'true') = 'af62c4ea1d242037', 'PK bool';
END $$;

-- DDL outside the Gate is refused.
DO $$
BEGIN
    BEGIN
        CREATE TABLE pressagio_test_unmarked (a int);
        RAISE EXCEPTION 'unmarked DDL was accepted';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;

-- Setup runs with the Gate's mark, as migrations through the Gate would.
SET pressagio.gate = 'setup';
SET pressagio.armed = 'on';
DROP TABLE IF EXISTS pressagio_test_accounts;
CREATE TABLE pressagio_test_accounts (id bigint PRIMARY KEY, tenant_id int NOT NULL, balance numeric);
SELECT pressagio.track('pressagio_test_accounts', columns => '{tenant_id}') IS NOT NULL AS tracked;
RESET pressagio.gate;
RESET pressagio.armed;

-- Writes outside the Gate are refused.
DO $$
BEGIN
    BEGIN
        INSERT INTO pressagio_test_accounts VALUES (1, 7, 0);
        RAISE EXCEPTION 'unmarked write was accepted';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;

-- With the mark but not armed by the Gate (a statement it classified as a pure read) the write
-- is refused as well.
BEGIN;
SET LOCAL pressagio.gate = 'test';
DO $$
BEGIN
    BEGIN
        INSERT INTO pressagio_test_accounts VALUES (1, 7, 0);
        RAISE EXCEPTION 'unarmed write was accepted';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
END $$;
ROLLBACK;

-- With the mark: the footprint holds exactly the expected tokens (old ∪ new versions).
BEGIN;
SET LOCAL pressagio.gate = 'test';
SET LOCAL pressagio.armed = 'on';
INSERT INTO pressagio_test_accounts VALUES (42, 7, 10);
UPDATE pressagio_test_accounts SET tenant_id = 8 WHERE id = 42;
DO $$
DECLARE
    fp   text := current_setting('pressagio.fp', true);
    r    integer := (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_accounts'::regclass);
    want text[] := ARRAY[pressagio.token_table(r), pressagio.token_pk(r, '42'),
                         pressagio.token_col(r, 'tenant_id', '7'), pressagio.token_col(r, 'tenant_id', '8')];
    got  text[];
    x    text;
BEGIN
    ASSERT length(fp) % 16 = 0, 'fixed width';
    SELECT array_agg(DISTINCT substr(fp, i, 16)) INTO got FROM generate_series(1, length(fp), 16) i;
    FOREACH x IN ARRAY want LOOP
        ASSERT x = ANY(got), 'missing token ' || x;
    END LOOP;
    ASSERT array_length(got, 1) = 4, 'unexpected tokens: ' || array_to_string(got, ',');
END $$;
-- An UPDATE that changes neither the key nor a tracked column appends its tokens once.
SELECT set_config('pressagio.fp', '', true) IS NOT NULL AS cleared;
UPDATE pressagio_test_accounts SET balance = balance + 1 WHERE id = 42;
DO $$
DECLARE
    r integer := (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_accounts'::regclass);
BEGIN
    ASSERT current_setting('pressagio.fp') = pressagio.token_table(r) || pressagio.token_pk(r, '42')
                                             || pressagio.token_col(r, 'tenant_id', '8'),
        'unchanged key and columns: ' || current_setting('pressagio.fp');
END $$;
-- The token helpers run several times per written row and must stay inlinable: no SET clause
-- (it forbids inlining), not IMMUTABLE (their body is STABLE).
DO $$ BEGIN
    ASSERT NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace = 'pressagio'::regnamespace
                       AND proname LIKE 'token%' AND (proconfig IS NOT NULL OR provolatile = 'i')),
        'token helpers must have no SET clause and must not be IMMUTABLE';
END $$;
-- Savepoint rollback also rolls back the footprint appended inside it. Checked before the bulk
-- statements below: past the cap the trigger no longer runs, and the footprint would not grow.
SET LOCAL pressagio_test.fp_len = '0';
SELECT set_config('pressagio_test.fp_len', length(current_setting('pressagio.fp'))::text, true) IS NOT NULL AS saved;
SAVEPOINT s1;
DELETE FROM pressagio_test_accounts WHERE id = 42;
DO $$ BEGIN
    ASSERT length(current_setting('pressagio.fp')) > current_setting('pressagio_test.fp_len')::int,
        'footprint grows inside the savepoint';
END $$;
ROLLBACK TO SAVEPOINT s1;
DO $$ BEGIN ASSERT length(current_setting('pressagio.fp')) = current_setting('pressagio_test.fp_len')::int, 'savepoint'; END $$;
-- Counts the 16-character tokens of the footprint equal to `x`.
CREATE FUNCTION pg_temp.fp_count(x text) RETURNS bigint LANGUAGE sql AS $$
    SELECT count(*) FROM generate_series(1, length(current_setting('pressagio.fp')), 16) i
    WHERE substr(current_setting('pressagio.fp'), i, 16) = x
$$;
-- Bulk: past 64 rows the trigger coarsens the footprint to TABLE(R) plus ALL: rows past the cap
-- cannot be named, so a fine-grained read token would otherwise not intersect the footprint and
-- the entry would be served stale. The rows of one statement are all queued before its trigger
-- calls run, so the WHEN clause does not stop the rest of that statement: the trigger returns
-- on the marker, and the coarse tokens are appended once. 201 rows give 64 fine rows (one
-- TABLE(R) each) and one coarse TABLE(R) plus ALL; a per-row append would give 138 ALL.
DO $$
DECLARE
    r integer := (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_accounts'::regclass);
BEGIN
    PERFORM set_config('pressagio.fp', '', true);
    PERFORM set_config('pressagio.n_' || r, '', true);
END $$;
-- A bulk statement rolled back to a savepoint takes its marker and its coarse tokens with it.
SAVEPOINT bulk;
INSERT INTO pressagio_test_accounts SELECT g, 1, 0 FROM generate_series(1000, 1200) g;
DO $$ BEGIN ASSERT pg_temp.fp_count(pressagio.token_all()) = 1, 'ALL inside the savepoint'; END $$;
ROLLBACK TO SAVEPOINT bulk;
DO $$ BEGIN
    ASSERT coalesce(current_setting('pressagio.full_' ||
        (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_accounts'::regclass), true), '') = '',
        'full marker rolled back';
    ASSERT current_setting('pressagio.fp') = '', 'coarse footprint rolled back';
END $$;
INSERT INTO pressagio_test_accounts SELECT g, 1, 0 FROM generate_series(1000, 1200) g;
DO $$
DECLARE
    r integer := (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_accounts'::regclass);
BEGIN
    ASSERT current_setting('pressagio.full_' || r, true) = '1', 'full marker';
    ASSERT pg_temp.fp_count(pressagio.token_all()) = 1,
        'ALL once past the cap: ' || pg_temp.fp_count(pressagio.token_all());
    ASSERT pg_temp.fp_count(pressagio.token_table(r)) = 65,
        '64 fine rows and one coarse TABLE(R): ' || pg_temp.fp_count(pressagio.token_table(r));
    PERFORM set_config('pressagio_test.fp_len', length(current_setting('pressagio.fp'))::text, true);
END $$;
-- A later statement on the same table is skipped by the WHEN clause.
UPDATE pressagio_test_accounts SET balance = 1 WHERE id BETWEEN 1000 AND 1100;
DO $$ BEGIN
    ASSERT length(current_setting('pressagio.fp')) = current_setting('pressagio_test.fp_len')::int,
        'later statement past the cap';
END $$;
-- TRUNCATE appends TABLE(R) and ALL; DDL appends ALL. The footprint is cleared before each, as
-- the bulk insert above already put ALL in it.
SELECT set_config('pressagio.fp', '', true) IS NOT NULL AS cleared;
TRUNCATE pressagio_test_accounts;
DO $$
DECLARE
    r integer := (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_accounts'::regclass);
BEGIN
    ASSERT current_setting('pressagio.fp') = pressagio.token_table(r) || pressagio.token_all(),
        'TRUNCATE: ' || current_setting('pressagio.fp');
END $$;
SELECT set_config('pressagio.fp', '', true) IS NOT NULL AS cleared;
ALTER TABLE pressagio_test_accounts ADD COLUMN note text;
DO $$ BEGIN
    ASSERT position(pressagio.token_all() IN current_setting('pressagio.fp')) > 0, 'ALL after DDL';
END $$;
ROLLBACK;

-- The footprint is transaction-local.
DO $$ BEGIN ASSERT coalesce(current_setting('pressagio.fp', true), '') = '', 'leaked'; END $$;

-- Partitions: the row trigger is cloned and ENABLE ALWAYS; a new partition gets the
-- TRUNCATE trigger from the event trigger.
SET pressagio.gate = 'setup';
SET pressagio.armed = 'on';
DROP TABLE IF EXISTS pressagio_test_events;
CREATE TABLE pressagio_test_events (id int, tenant_id int, PRIMARY KEY (tenant_id, id)) PARTITION BY LIST (tenant_id);
CREATE TABLE pressagio_test_events_1 PARTITION OF pressagio_test_events FOR VALUES IN (1);
SELECT pressagio.track('pressagio_test_events', columns => '{tenant_id}');
RESET pressagio.gate;
RESET pressagio.armed;
BEGIN;
SET LOCAL pressagio.gate = 'test';
SET LOCAL pressagio.armed = 'on';
CREATE TABLE pressagio_test_events_2 PARTITION OF pressagio_test_events FOR VALUES IN (2);
DO $$ BEGIN
    ASSERT (SELECT count(*) FROM pg_trigger WHERE tgrelid = 'pressagio_test_events_2'::regclass
            AND tgname IN ('pressagio_capture', 'pressagio_truncate') AND tgenabled = 'A') = 2,
           'new partition armed';
END $$;
INSERT INTO pressagio_test_events VALUES (1, 2);
DO $$ BEGIN
    ASSERT position(pressagio.token_col((SELECT id FROM pressagio.tracked
                    WHERE root = 'pressagio_test_events'::regclass), 'tenant_id', '2')
                    IN current_setting('pressagio.fp')) > 0, 'partition row tokens';
END $$;
COMMIT;

-- Refusals.
SET pressagio.gate = 'setup';
SET pressagio.armed = 'on';
DO $$
BEGIN
    BEGIN
        CREATE TABLE pressagio_test_nopk (a int);
        PERFORM pressagio.track('pressagio_test_nopk');
        RAISE EXCEPTION 'table without PK was tracked';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE 'pressagio.track:%' THEN RAISE; END IF;
    END;
END $$;

-- Dropping a column keeps the table tracked; dropping a tracked column untracks the column,
-- dropping the PK column demotes the table to TABLE tokens; dropping the table untracks it.
BEGIN;
SET LOCAL pressagio.gate = 'setup';
SET LOCAL pressagio.armed = 'on';
DROP TABLE IF EXISTS pressagio_test_cols;
CREATE TABLE pressagio_test_cols (id int PRIMARY KEY, tenant_id int, note text);
SELECT pressagio.track('pressagio_test_cols', '{tenant_id}');
ALTER TABLE pressagio_test_cols DROP COLUMN note;
DO $$ BEGIN
    ASSERT (SELECT columns = '{tenant_id}' AND pk_fine FROM pressagio.tracked
            WHERE root = 'pressagio_test_cols'::regclass), 'untracked column drop';
END $$;
ALTER TABLE pressagio_test_cols DROP COLUMN tenant_id;
DO $$ BEGIN
    ASSERT (SELECT columns = '{}' AND pk_fine FROM pressagio.tracked
            WHERE root = 'pressagio_test_cols'::regclass), 'tracked column drop';
END $$;
ALTER TABLE pressagio_test_cols DROP COLUMN id;
DO $$ BEGIN
    ASSERT (SELECT NOT pk_fine FROM pressagio.tracked
            WHERE root = 'pressagio_test_cols'::regclass), 'PK column drop';
END $$;
DROP TABLE pressagio_test_cols;
DO $$ BEGIN
    ASSERT NOT EXISTS (SELECT FROM pressagio.tracked t JOIN pg_class c ON c.oid = t.root
                       WHERE c.relname = 'pressagio_test_cols'), 'table drop';
END $$;
COMMIT;

-- The seal runs deferred constraint triggers before it reads the footprint: rows they write
-- are in it.
BEGIN;
SET LOCAL pressagio.gate = 'setup';
SET LOCAL pressagio.armed = 'on';
CREATE TABLE pressagio_test_seal (id int PRIMARY KEY);
SELECT pressagio.track('pressagio_test_seal') IS NOT NULL AS tracked;
CREATE FUNCTION pg_temp.seal_probe() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO pressagio_test_seal VALUES (NEW.id + 1000);
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER seal_probe AFTER INSERT ON pressagio_test_seal
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.id < 1000)
    EXECUTE FUNCTION pg_temp.seal_probe();
SELECT set_config('pressagio.fp', '', true) IS NOT NULL AS cleared;
INSERT INTO pressagio_test_seal VALUES (7);
DO $$
DECLARE
    r  integer := (SELECT id FROM pressagio.tracked WHERE root = 'pressagio_test_seal'::regclass);
    s  record;
BEGIN
    ASSERT position(pressagio.token_pk(r, '1007') IN current_setting('pressagio.fp')) = 0,
        'deferred trigger ran early';
    SELECT * INTO s FROM pressagio.seal();
    ASSERT position(pressagio.token_pk(r, '1007') IN s.fp) > 0, 'seal: deferred write missing';
    ASSERT s.xid IS NOT NULL, 'seal: no transaction id';
END $$;
ROLLBACK;

RESET pressagio.gate;
RESET pressagio.armed;
SELECT 'pressagio sql tests: OK' AS result;
