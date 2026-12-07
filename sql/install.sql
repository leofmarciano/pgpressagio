-- Pressagio database installation.
--
-- Installs schema `pressagio`:
--   * pressagio.tracked     tracked tables (root id, columns with fine tokens, class)
--   * pressagio.epoch       the current epoch and the Sequencer's lease
--   * pressagio.lane_epoch  the current epoch of every lane of a quorum of announcers
--   * pressagio.lane_config, pressagio.lane_membership, pressagio.announcer
--                           the configurations of lanes and the current one
--   * pressagio.token()     token derivation, byte-identical to pressagio_core::token
--   * pressagio.capture()   row trigger (ENABLE ALWAYS) that appends tokens to `pressagio.fp`
--   * pressagio.capture_truncate()  TRUNCATE trigger: appends TABLE(R) and ALL
--   * pressagio.on_ddl()    event trigger: appends ALL; re-arms triggers on new partitions
--   * pressagio.track()     start tracking a table
--
-- Footprint format: `pressagio.fp` (transaction-local GUC) is a concatenation of 16-hex-digit
-- tokens, appended with coalesce(...) || ..., never reset by the triggers. The Gate reads it when
-- it seals a COMMIT and blocks client SET/RESET of `pressagio.*`.
--
-- Requires PostgreSQL 16+. Run as a superuser (event triggers need it). Idempotent.

BEGIN;

-- Our own DDL must not be refused by (a previous installation of) the DDL event trigger.
DO $$ BEGIN PERFORM set_config('pressagio.installing', 'on', true); END $$;

CREATE SCHEMA IF NOT EXISTS pressagio;

CREATE TABLE IF NOT EXISTS pressagio.tracked (
    id          integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    root        regclass NOT NULL UNIQUE,
    pk_column   name,          -- NULL when the primary key has several columns (TABLE only)
    pk_fine     boolean NOT NULL,
    columns     name[] NOT NULL DEFAULT '{}',   -- tracked columns (COL tokens)
    lead_class  integer NOT NULL DEFAULT 0
);
ALTER TABLE pressagio.tracked ADD COLUMN IF NOT EXISTS ranges name[] NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS pressagio.epoch (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    current   bigint NOT NULL
);
INSERT INTO pressagio.epoch (current) VALUES (1) ON CONFLICT DO NOTHING;
-- The current Sequencer renews its lease with `WHERE current = <its epoch>`; a deposed
-- Sequencer's renewal affects no row.
ALTER TABLE pressagio.epoch ADD COLUMN IF NOT EXISTS lease_renewals bigint NOT NULL DEFAULT 0;
-- Quorum of announcers: every lane has its own epochs, lease and session locks (an announcer
-- that comes back in its lane fences only that lane's sessions).
CREATE TABLE IF NOT EXISTS pressagio.lane_epoch (
    lane           integer PRIMARY KEY CHECK (lane >= 0 AND lane < 16),
    current        bigint NOT NULL DEFAULT 1,
    lease_renewals bigint NOT NULL DEFAULT 0
);
INSERT INTO pressagio.lane_epoch (lane) SELECT g FROM generate_series(0, 2) g ON CONFLICT DO NOTHING;
-- Membership change (joint quorum): the configurations of lanes ever used (history,
-- `version` grows by one at every change), where to reach the lanes added later, and the
-- current membership: the newest configuration `V` and the phase of the change to it
-- (`stable`: Gates release against `V`; `joint`/`cfg`: against `V−1` and `V`). `seq` grows at
-- every phase change: a Gate session holds the session lock of the `seq` its view comes from
-- (namespace "PRMB"), and the coordinator (`pressagio announcers replace`) fences older ones.
-- Default: configuration 1 = lanes 0, 1, 2 (`pressagio announcers init N` for another size).
CREATE TABLE IF NOT EXISTS pressagio.lane_config (
    version  bigint PRIMARY KEY CHECK (version >= 1),
    members  integer[] NOT NULL
);
CREATE TABLE IF NOT EXISTS pressagio.lane_membership (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    seq       bigint NOT NULL,
    version   bigint NOT NULL REFERENCES pressagio.lane_config (version),
    phase     text NOT NULL CHECK (phase IN ('stable', 'joint', 'cfg'))
);
CREATE TABLE IF NOT EXISTS pressagio.announcer (
    lane   integer PRIMARY KEY CHECK (lane >= 0 AND lane < 16),
    addrs  text NOT NULL
);
INSERT INTO pressagio.lane_config (version, members) VALUES (1, '{0,1,2}') ON CONFLICT DO NOTHING;
INSERT INTO pressagio.lane_membership (seq, version, phase) VALUES (1, 1, 'stable')
    ON CONFLICT DO NOTHING;

-- Token helpers. They run several times per written row, so they are built to be inlined by
-- the planner into the trigger's expressions: plain SQL, every name schema-qualified (so they
-- need no `SET search_path`, which would forbid inlining and cost a configuration save and
-- restore per call), and STABLE (`convert_to` is STABLE; an IMMUTABLE function with a STABLE
-- body is never inlined). They are left out of the `search_path` pinning at the end of this
-- file for that reason; keep every name in their bodies qualified.

-- 8 bytes of SHA-256, as 16 lowercase hex digits.
CREATE OR REPLACE FUNCTION pressagio.token(preimage text) RETURNS text
LANGUAGE sql STABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.encode(
        pg_catalog.substr(pg_catalog.sha256(pg_catalog.convert_to(preimage, 'UTF8')), 1, 8), 'hex')
$$;

CREATE OR REPLACE FUNCTION pressagio.token_all() RETURNS text
LANGUAGE sql STABLE PARALLEL SAFE AS $$ SELECT pressagio.token('pressagio:ALL') $$;

CREATE OR REPLACE FUNCTION pressagio.token_table(root integer) RETURNS text
LANGUAGE sql STABLE STRICT PARALLEL SAFE AS $$
    SELECT pressagio.token('pressagio:T:' OPERATOR(pg_catalog.||) root::pg_catalog.text)
$$;

CREATE OR REPLACE FUNCTION pressagio.token_pk(root integer, canonical text) RETURNS text
LANGUAGE sql STABLE STRICT PARALLEL SAFE AS $$
    SELECT pressagio.token('pressagio:P:' OPERATOR(pg_catalog.||) root::pg_catalog.text
                           OPERATOR(pg_catalog.||) ':' OPERATOR(pg_catalog.||) canonical)
$$;

CREATE OR REPLACE FUNCTION pressagio.token_col(root integer, col text, canonical text) RETURNS text
LANGUAGE sql STABLE STRICT PARALLEL SAFE AS $$
    SELECT pressagio.token('pressagio:C:' OPERATOR(pg_catalog.||) root::pg_catalog.text
                           OPERATOR(pg_catalog.||) ':'
                           OPERATOR(pg_catalog.||) pg_catalog.octet_length(col)::pg_catalog.text
                           OPERATOR(pg_catalog.||) ':' OPERATOR(pg_catalog.||) col
                           OPERATOR(pg_catalog.||) ':' OPERATOR(pg_catalog.||) canonical)
$$;

-- Types with fine-grained tokens. jsonb's text form of these types is exactly the
-- canonical form of pressagio_core::token: 64-bit decimal, lowercase hyphenated uuid,
-- true/false, raw text.
CREATE OR REPLACE FUNCTION pressagio.fine_type(t regtype) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT t IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype, 'uuid'::regtype,
                 'bool'::regtype, 'text'::regtype, 'varchar'::regtype)
$$;

-- Append tokens to the transaction footprint. Refuses sessions without the Gate's mark (every
-- write to a tracked table must pass through the Gate), and writes the Gate did not arm: the
-- Gate sets `pressagio.armed` (transaction-local, or for the duration of a coarse-path group)
-- only around statements it will seal or that are covered with a released ALL omen. A
-- statement it classified as a pure read that writes anyway (a view or an operator calling a
-- writing function, a function shadowing a builtin through search_path) is refused here
-- instead of committing without an omen: classification errors fail closed.
CREATE OR REPLACE FUNCTION pressagio.append_footprint(tokens text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    IF coalesce(current_setting('pressagio.gate', true), '') = '' THEN
        RAISE EXCEPTION 'pressagio: write to a tracked table outside the Gate'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF coalesce(current_setting('pressagio.armed', true), '') <> 'on' THEN
        RAISE EXCEPTION 'pressagio: write to a tracked table in a statement the Gate classified as read-only'
            USING ERRCODE = 'insufficient_privilege',
                  HINT = 'A view, operator or function shadowing a builtin writes data; call it in a statement the Gate classifies as a write.';
    END IF;
    PERFORM set_config('pressagio.fp',
                       coalesce(current_setting('pressagio.fp', true), '') || tokens, true);
END
$$;

-- Row trigger. TG_ARGV[0] = root id (the same id on every partition).
-- After 64 rows of the same root in one transaction it records TABLE(R) and ALL once and sets
-- pressagio.full_<id>: the rows past the cap cannot be named, and ALL is what invalidates
-- entries pinned by PK or column value. The trigger's WHEN clause reads the marker, but
-- PostgreSQL evaluates the WHEN of an AFTER row trigger when the row is queued, before any
-- of the statement's trigger calls run: the clause skips the rows of later statements only.
-- The rows of the same statement still call the function, which returns at once on the
-- marker, so a bulk statement costs a constant amount per row past the cap and its footprint
-- stays bounded.
-- It runs on every written row, so it is one PL/pgSQL body: the token helpers are inlined
-- into its expressions, and the checks of `append_footprint` are repeated here instead of
-- called. An UPDATE that leaves the key and the tracked columns unchanged produces the same
-- tokens for both row versions; they are appended once.
CREATE OR REPLACE FUNCTION pressagio.capture() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    rid      integer := TG_ARGV[0]::integer;
    t        pressagio.tracked;
    n        integer;
    versions jsonb[] := '{}';
    r        jsonb;
    one      text;
    prev     text;
    toks     text := '';
    c        name;
    v        text;
BEGIN
    IF coalesce(current_setting('pressagio.gate', true), '') = '' THEN
        RAISE EXCEPTION 'pressagio: write to a tracked table outside the Gate'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF coalesce(current_setting('pressagio.armed', true), '') <> 'on' THEN
        RAISE EXCEPTION 'pressagio: write to a tracked table in a statement the Gate classified as read-only'
            USING ERRCODE = 'insufficient_privilege',
                  HINT = 'A view, operator or function shadowing a builtin writes data; call it in a statement the Gate classifies as a write.';
    END IF;
    -- A row of a statement that already passed the cap, queued before the marker was set (see
    -- the WHEN clause above). The marker and the coarse tokens are set together, in the same
    -- (sub)transaction, so the footprint already holds TABLE(R) and ALL.
    IF current_setting('pressagio.full_' || rid, true) = '1' THEN
        RETURN NULL;
    END IF;
    SELECT * INTO t FROM pressagio.tracked WHERE id = rid;
    IF NOT FOUND THEN
        -- Tracking was removed but the trigger survived: fail closed.
        toks := pressagio.token_all();
    ELSE
        n := coalesce(nullif(current_setting('pressagio.n_' || rid, true), '')::integer, 0) + 1;
        PERFORM set_config('pressagio.n_' || rid, n::text, true);
        IF n > 64 THEN
            -- Rows past the cap cannot be named, so this footprint is coarse. `TABLE(R)` alone is
            -- not enough: a read pinned by primary key or column value carries `PK(R,v)` or
            -- `COL(R,c,v)`, and `pressagio_sql::cacheable::table_tokens` *replaces* `TABLE(R)`
            -- with it, so `{TABLE(R)}` does not intersect that entry's token set and the entry
            -- would be served stale (docs/SPEC.md §4 "Footprint correctness"). Coarsen all the
            -- way to `ALL`, which serve-rule condition 3 checks for every entry, exactly as the
            -- fail-closed branch above does. Appended once: the marker stops the rows after it.
            toks := pressagio.token_table(rid) || pressagio.token_all();
            PERFORM set_config('pressagio.full_' || rid, '1', true);
        ELSE
            IF TG_OP <> 'INSERT' THEN
                versions := array_append(versions, to_jsonb(OLD));
            END IF;
            IF TG_OP <> 'DELETE' THEN
                versions := array_append(versions, to_jsonb(NEW));
            END IF;
            FOREACH r IN ARRAY versions LOOP
                one := pressagio.token_table(rid);
                IF t.pk_fine THEN
                    v := r ->> t.pk_column;
                    IF v IS NOT NULL THEN
                        one := one || pressagio.token_pk(rid, v);
                    END IF;
                END IF;
                FOREACH c IN ARRAY t.columns LOOP
                    v := r ->> c;
                    IF v IS NOT NULL THEN
                        one := one || pressagio.token_col(rid, c, v);
                    END IF;
                END LOOP;
                FOREACH c IN ARRAY t.ranges LOOP
                    v := r ->> c;
                    IF v IS NOT NULL THEN
                        one := one || pressagio.range_tokens(rid, c, v::bigint);
                    END IF;
                END LOOP;
                IF one IS DISTINCT FROM prev THEN
                    toks := toks || one;
                END IF;
                prev := one;
            END LOOP;
        END IF;
    END IF;
    PERFORM set_config('pressagio.fp', coalesce(current_setting('pressagio.fp', true), '') || toks, true);
    RETURN NULL;
END
$$;
-- Replaced by the body of `capture` (older installations).
DROP FUNCTION IF EXISTS pressagio.row_tokens(pressagio.tracked, jsonb);

CREATE OR REPLACE FUNCTION pressagio.capture_truncate() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- A cached entry pinned by primary key or column value carries `PK(R,v)` or `COL(R,c,v)`
    -- instead of `TABLE(R)`, so `TABLE(R)` alone does not invalidate it. Emit `ALL` as well:
    -- every serve decision checks `ALL`, so no fine-grained entry survives a truncate.
    PERFORM pressagio.append_footprint(pressagio.token_table(TG_ARGV[0]::integer) || pressagio.token_all());
    RETURN NULL;
END
$$;

-- (Re)install the triggers of root `t` on relation `rel` (the root or one partition).
CREATE OR REPLACE FUNCTION pressagio.arm(t pressagio.tracked, rel regclass) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    is_partitioned boolean;
BEGIN
    SELECT c.relkind = 'p' INTO is_partitioned FROM pg_class c WHERE c.oid = rel;
    IF rel = t.root THEN
        EXECUTE format('DROP TRIGGER IF EXISTS pressagio_capture ON %s', rel);
        -- Row triggers on a partitioned root are cloned to every partition by PostgreSQL.
        EXECUTE format(
            'CREATE TRIGGER pressagio_capture AFTER INSERT OR UPDATE OR DELETE ON %s '
            'FOR EACH ROW WHEN (coalesce(current_setting(%L, true), %L) <> %L) '
            'EXECUTE FUNCTION pressagio.capture(%s)',
            rel, 'pressagio.full_' || t.id, '', '1', t.id);
    END IF;
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid = rel AND tgname = 'pressagio_capture') THEN
        EXECUTE format('ALTER TABLE %s ENABLE ALWAYS TRIGGER pressagio_capture', rel);
    END IF;
    EXECUTE format('DROP TRIGGER IF EXISTS pressagio_truncate ON %s', rel);
    EXECUTE format(
        'CREATE TRIGGER pressagio_truncate AFTER TRUNCATE ON %s '
        'FOR EACH STATEMENT EXECUTE FUNCTION pressagio.capture_truncate(%s)', rel, t.id);
    EXECUTE format('ALTER TABLE %s ENABLE ALWAYS TRIGGER pressagio_truncate', rel);
END
$$;

-- Range columns: base-16 dyadic prefixes of the order-preserving unsigned image of an
-- integer, `u = v + 2^63`; level `l` covers the block `div(u, 16^l)` (levels 0..15; level 16
-- would be the whole table, which TABLE(R) already covers).
CREATE OR REPLACE FUNCTION pressagio.token_range(root integer, col text, level integer, prefix numeric)
RETURNS text
LANGUAGE sql STABLE STRICT PARALLEL SAFE AS $$
    SELECT pressagio.token('pressagio:R:' OPERATOR(pg_catalog.||) root::pg_catalog.text
                           OPERATOR(pg_catalog.||) ':'
                           OPERATOR(pg_catalog.||) pg_catalog.octet_length(col)::pg_catalog.text
                           OPERATOR(pg_catalog.||) ':' OPERATOR(pg_catalog.||) col
                           OPERATOR(pg_catalog.||) ':' OPERATOR(pg_catalog.||) level::pg_catalog.text
                           OPERATOR(pg_catalog.||) ':' OPERATOR(pg_catalog.||) prefix::pg_catalog.text)
$$;

CREATE OR REPLACE FUNCTION pressagio.range_tokens(root integer, col text, v bigint) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
DECLARE
    u   numeric := v::numeric + 9223372036854775808;
    out text := '';
BEGIN
    FOR l IN 0..15 LOOP
        out := out || pressagio.token_range(root, col, l, div(u, (1::bigint << (4 * l))::numeric));
    END LOOP;
    RETURN out;
END
$$;

-- Start tracking `tbl`. `columns` get COL tokens (fine types only); `ranges` (integer
-- columns) get dyadic range tokens.
-- SECURITY DEFINER (it writes pressagio.tracked, which no other role may change); callable by
-- the owner of the table (or a member of the owning role) and by superusers.
DROP FUNCTION IF EXISTS pressagio.track(regclass, name[], integer);
CREATE OR REPLACE FUNCTION pressagio.track(tbl regclass, columns name[] DEFAULT '{}',
                                           lead_class integer DEFAULT 0,
                                           ranges name[] DEFAULT '{}')
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
    pk_cols name[];
    pk_type regtype;
    c       name;
    ctype   regtype;
    t       pressagio.tracked;
    part    regclass;
BEGIN
    IF NOT pg_has_role(session_user, (SELECT relowner FROM pg_class WHERE oid = tbl), 'USAGE') THEN
        RAISE EXCEPTION 'pressagio.track: % is not owned by %', tbl, session_user
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    PERFORM set_config('pressagio.installing', 'on', true);
    IF EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhparent
               WHERE i.inhrelid = tbl AND p.relkind <> 'p') OR
       EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_class p ON p.oid = i.inhparent
               WHERE i.inhparent = tbl AND p.relkind <> 'p') THEN
        RAISE EXCEPTION 'pressagio.track: % uses table inheritance', tbl;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = tbl) THEN
        RAISE EXCEPTION 'pressagio.track: % is a partition; track its root', tbl;
    END IF;
    IF (SELECT relrowsecurity FROM pg_class WHERE oid = tbl) THEN
        RAISE EXCEPTION 'pressagio.track: % has row-level security', tbl;
    END IF;
    SELECT array_agg(a.attname ORDER BY k.ord) INTO pk_cols
    FROM pg_index ix
    CROSS JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord)
    JOIN pg_attribute a ON a.attrelid = ix.indrelid AND a.attnum = k.attnum
    WHERE ix.indrelid = tbl AND ix.indisprimary;
    IF pk_cols IS NULL THEN
        RAISE EXCEPTION 'pressagio.track: % has no primary key', tbl;
    END IF;
    IF array_length(pk_cols, 1) = 1 THEN
        SELECT a.atttypid::regtype INTO pk_type FROM pg_attribute a
        WHERE a.attrelid = tbl AND a.attname = pk_cols[1];
    END IF;
    FOREACH c IN ARRAY columns LOOP
        SELECT a.atttypid::regtype INTO ctype FROM pg_attribute a
        WHERE a.attrelid = tbl AND a.attname = c AND NOT a.attisdropped AND a.attnum > 0;
        IF ctype IS NULL THEN
            RAISE EXCEPTION 'pressagio.track: column % not found in %', c, tbl;
        END IF;
        IF NOT pressagio.fine_type(ctype) THEN
            RAISE EXCEPTION 'pressagio.track: column %.% has type %, which has no fine tokens',
                tbl, c, ctype;
        END IF;
    END LOOP;
    FOREACH c IN ARRAY ranges LOOP
        SELECT a.atttypid::regtype INTO ctype FROM pg_attribute a
        WHERE a.attrelid = tbl AND a.attname = c AND NOT a.attisdropped AND a.attnum > 0;
        IF ctype IS NULL THEN
            RAISE EXCEPTION 'pressagio.track: column % not found in %', c, tbl;
        END IF;
        IF ctype NOT IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype) THEN
            RAISE EXCEPTION 'pressagio.track: range column %.% has type %; only integers have range tokens',
                tbl, c, ctype;
        END IF;
    END LOOP;
    -- Re-tracking with other columns changes which tokens writes emit: every Edge must drop
    -- what it derived from the old set (ALL; the Gate then bumps the catalog under the DDL rule). Like any
    -- other DDL this only works through the Gate.
    IF EXISTS (SELECT 1 FROM pressagio.tracked tr WHERE tr.root = tbl
               AND (tr.columns IS DISTINCT FROM track.columns
                    OR tr.ranges IS DISTINCT FROM track.ranges
                    OR tr.lead_class IS DISTINCT FROM track.lead_class)) THEN
        PERFORM pressagio.append_footprint(pressagio.token_all());
    END IF;
    INSERT INTO pressagio.tracked AS tr (root, pk_column, pk_fine, columns, lead_class, ranges)
    VALUES (tbl, CASE WHEN array_length(pk_cols, 1) = 1 THEN pk_cols[1] END,
            coalesce(pk_type IS NOT NULL AND pressagio.fine_type(pk_type), false),
            columns, lead_class, ranges)
    ON CONFLICT (root) DO UPDATE
        SET columns = excluded.columns, lead_class = excluded.lead_class,
            ranges = excluded.ranges
    RETURNING * INTO t;
    -- pg_partition_tree() returns nothing for a plain table, hence the UNION.
    FOR part IN SELECT tbl UNION SELECT relid FROM pg_partition_tree(tbl) LOOP
        PERFORM pressagio.arm(t, part);
    END LOOP;
    PERFORM set_config('pressagio.installing', '', true);
    RETURN t.id;
END
$$;

-- Every DDL adds ALL to the footprint and re-arms triggers on new partitions.
-- DDL outside the Gate is refused like any other unmarked write: an Edge could never
-- learn about it. Migrations therefore run through the Gate (or with the mark set by an
-- operator who accepts that every Edge is then reset by the ALL token of that transaction).
CREATE OR REPLACE FUNCTION pressagio.on_ddl() RETURNS event_trigger
LANGUAGE plpgsql AS $$
DECLARE
    cmd record;
    t   pressagio.tracked;
BEGIN
    IF coalesce(current_setting('pressagio.installing', true), '') = 'on' THEN
        RETURN;
    END IF;
    PERFORM pressagio.append_footprint(pressagio.token_all());
    FOR cmd IN SELECT * FROM pg_event_trigger_ddl_commands()
               WHERE classid = 'pg_class'::regclass::oid AND command_tag IN ('CREATE TABLE', 'ALTER TABLE')
    LOOP
        SELECT tr.* INTO t FROM pressagio.tracked tr
        WHERE tr.root = pg_partition_root(cmd.objid);
        IF FOUND AND cmd.objid::regclass <> t.root THEN
            PERFORM set_config('pressagio.installing', 'on', true);
            PERFORM pressagio.arm(t, cmd.objid::regclass);
            PERFORM set_config('pressagio.installing', '', true);
        END IF;
    END LOOP;
END
$$;

DROP EVENT TRIGGER IF EXISTS pressagio_ddl;
CREATE EVENT TRIGGER pressagio_ddl ON ddl_command_end EXECUTE FUNCTION pressagio.on_ddl();
ALTER EVENT TRIGGER pressagio_ddl ENABLE ALWAYS;

-- Dropping a tracked root removes its tracking row (the DDL itself already appended ALL).
-- Dropping a column of a tracked root (objsubid <> 0) keeps the table tracked; the column
-- leaves the tracked set, and dropping the PK column demotes the table to TABLE tokens.
-- SECURITY DEFINER: dropping a tracked table is done by its owner, who may not write
-- pressagio.tracked directly.
CREATE OR REPLACE FUNCTION pressagio.on_drop() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
    d record;
BEGIN
    FOR d IN SELECT * FROM pg_event_trigger_dropped_objects()
             WHERE classid = 'pg_class'::regclass::oid LOOP
        IF d.objsubid = 0 THEN
            DELETE FROM pressagio.tracked WHERE root::oid = d.objid;
        ELSE
            UPDATE pressagio.tracked
            SET columns = array_remove(columns, d.address_names[3]::name),
                pk_fine = pk_fine AND pk_column IS DISTINCT FROM d.address_names[3]::name
            WHERE root::oid = d.objid;
        END IF;
    END LOOP;
END
$$;

DROP EVENT TRIGGER IF EXISTS pressagio_drop;
CREATE EVENT TRIGGER pressagio_drop ON sql_drop EXECUTE FUNCTION pressagio.on_drop();
ALTER EVENT TRIGGER pressagio_drop ENABLE ALWAYS;

-- True iff `e` is the current epoch (checked by the Gate when it opens a session).
CREATE OR REPLACE FUNCTION pressagio.check_epoch(e bigint) RETURNS boolean
LANGUAGE sql STABLE AS $$ SELECT current = e FROM pressagio.epoch $$;

-- The seal, run by the Gate right before it registers a commit: deferred constraint triggers
-- run now (they may write, and their rows belong in the footprint), then the footprint and the
-- transaction id are read. One statement, so the Gate pays one execution for it. The user's
-- deferred triggers run inside it and must see the caller's search_path, as they would at
-- COMMIT: it is left out of the search_path pinning below, and every name in it is qualified.
CREATE OR REPLACE FUNCTION pressagio.seal(OUT fp pg_catalog.text, OUT xid pg_catalog.text)
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    SET CONSTRAINTS ALL IMMEDIATE;
    fp := coalesce(pg_catalog.current_setting('pressagio.fp', true), '');
    xid := pg_catalog.pg_current_xact_id_if_assigned()::pg_catalog.text;
END
$$;

-- Name resolution inside Pressagio functions must not depend on the caller: triggers run on
-- every write and DDL, and a user object (an operator, a function, a temp table) earlier in
-- the caller's search_path would otherwise be executed by them.
DO $$
DECLARE
    f regprocedure;
BEGIN
    FOR f IN SELECT p.oid::regprocedure FROM pg_proc p
             WHERE p.pronamespace = 'pressagio'::regnamespace
               -- The inlined token helpers and the seal qualify every name instead (see their
               -- definitions).
               AND p.proname NOT IN ('token', 'token_all', 'token_table', 'token_pk', 'token_col',
                                     'token_range', 'seal') LOOP
        EXECUTE format('ALTER FUNCTION %s SET search_path = pg_catalog, pressagio, pg_temp', f);
    END LOOP;
END
$$;

-- Non-superusers (applications, migrations through the Gate) need to read Pressagio's tables
-- from the triggers that run as them; nobody but the installing role may change them.
GRANT USAGE ON SCHEMA pressagio TO PUBLIC;
REVOKE ALL ON pressagio.tracked, pressagio.epoch, pressagio.lane_epoch, pressagio.lane_config,
    pressagio.lane_membership, pressagio.announcer FROM PUBLIC;
GRANT SELECT ON pressagio.tracked, pressagio.epoch, pressagio.lane_epoch, pressagio.lane_config,
    pressagio.lane_membership, pressagio.announcer TO PUBLIC;

COMMIT;
