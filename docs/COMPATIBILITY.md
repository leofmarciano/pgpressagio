# Compatibility: what differs through the Gate and the Edge

This document lists which clients and features work through the Gate and the Edge, what a client
sees differently from a direct PostgreSQL connection, and how that was tested. A client should
see the same results and the same failures through the Gate or the Edge as directly. Every
difference below is deliberate and names the rule in [`SPEC.md`](SPEC.md) that causes it;
anything else that differs is a bug.

## Deliberate differences

| # | What the client sees | Through | Rule |
|---|---|---|---|
| 1 | A startup parameter that names or contains `pressagio` (in any case, ignoring backslashes) fails with `FATAL 42501 pressagio: clients may not set pressagio.* settings`. | Gate, Edge | Session setup: the session mark comes from the Gate ([protecting pressagio.* settings from SET clauses](DESIGN-DECISIONS.md#protecting-pressagio-settings-from-set-clauses)). |
| 2 | `SET`/`RESET` of `pressagio.*` anywhere in a statement (including `CREATE FUNCTION … SET`, `ALTER ROLE/DATABASE … SET`, `ALTER SYSTEM`), and `set_config` whose name is `pressagio.*` (as a literal or a bound parameter), fail with `ERROR 42501`. | Gate, Edge | Session setup and mandatory passage ([protecting pressagio.* settings from SET clauses](DESIGN-DECISIONS.md#protecting-pressagio-settings-from-set-clauses)). |
| 3 | `set_config` whose name is neither a literal nor a bare parameter (for example `set_config(name_col, …)` or `set_config('a' \|\| x, …)`) fails with `ERROR 42501 pressagio: set_config with a non-literal name`. Parameterized names (`set_config($1, $2, …)`, as psycopg uses) work: the Gate checks the bound value. | Gate, Edge | Fails closed on difference 2: the Gate cannot see the name. |
| 4 | Prepared statement, portal and cursor names that start with `__prs_` fail with `ERROR 42501 … are reserved`. | Gate, Edge | The proxies' own statements use `__prs_o*` (Gate) and `__prs_e_*` (Edge). The Edge's are created, run and closed in a single flight. The Gate prepares the seven statements it runs around writes once per session (`__prs_o_begin`, `__prs_o_arm`, `__prs_o_seal`, `__prs_o_footprint`, `__prs_o_commit`, `__prs_o_arm_session`, `__prs_o_disarm`), so they are listed in `pg_prepared_statements`; after `DISCARD` or `DEALLOCATE ALL` it prepares them again. A function or trigger that runs `DEALLOCATE ALL` inside a write drops them where the Gate cannot see it: that write is rolled back with `ERROR 40001` and can be retried, and the session prepares them again. |
| 5 | In a pipeline that holds an autocommit write without `Sync`, a later transaction-control or coarse statement before the `Sync` fails with `ERROR 0A000`, and the pipeline is rolled back at its `Sync`. | Gate, Edge | Autocommit writes ([autocommit writes in a pipeline without Sync](DESIGN-DECISIONS.md#autocommit-writes-in-a-pipeline-without-sync)): the Gate wraps the write in its own transaction, and a client `COMMIT`/`ROLLBACK` would end it without a seal. |
| 6 | Writes to tracked tables, and DDL, on a connection that bypasses the Gate fail in the trigger (`pressagio: write to a tracked table outside the Gate`). | direct connections to a database with `install.sql` | Mandatory passage ([arm check: a write misclassified as a read](DESIGN-DECISIONS.md#arm-check-a-write-misclassified-as-a-read)): an unarmed write could commit without an omen. Connect through the Gate, or untrack the table. |
| 7 | An autocommit write costs two round trips to PostgreSQL plus up to `Lτ` (`BEGIN`+arm+statement+seal, then `COMMIT` after `RELEASE`). An explicit `COMMIT` costs one extra round trip plus up to `Lτ`. | Gate, Edge | Seal, empty footprint, registered commit, autocommit writes, registration and release rules; budget derived in [write budget when the Gate is not next to PostgreSQL](DESIGN-DECISIONS.md#write-budget-when-the-gate-is-not-next-to-postgresql). The Edge adds no write wait of its own. |
| 8 | Inside `BEGIN` (READ COMMITTED) served by the Edge, `now()`/`transaction_timestamp()` is the instant of the first statement forwarded to PostgreSQL, not the instant of `BEGIN`. | Edge | Lazy `BEGIN`, a deviation stated in `SPEC.md`. |
| 9 | `SHOW ALL`/`pg_settings` list the placeholder settings `pressagio.gate` (session mark) and `pressagio.armed` (set and cleared by the Gate around writes). | Gate, Edge | Session setup and mandatory passage ([arm check: a write misclassified as a read](DESIGN-DECISIONS.md#arm-check-a-write-misclassified-as-a-read)). |
| 10 | When the Gate loses a control connection, or finds itself deposed (the epoch moved on), it exits (codes 4 and 3) and every session through it drops. A supervisor restarts it, and it takes a new epoch. | Gate, Edge | Epoch fence and sequencer lease: without the control connection the Gate cannot fence, renew its lease or check backends. Tests that terminate every other backend (`pg_terminate_backend` over `pg_stat_activity`) also kill the Gate's control connections. |
| 11 | Replication connections (`replication=true\|database`) are relayed byte for byte, with no session setup and no session mark. Logical replication sessions therefore cannot write tracked tables or run DDL (the triggers refuse unmarked writes, difference 6). | Gate, Edge | Session setup cannot run on a walsender (the extended protocol is not available there). |
| 12 | Responses to a pipeline segment that the client paused in the middle of (no `Sync`/`Flush` within `PAUSE`) can arrive earlier than they would directly, because the proxy adds its own `Flush`. The protocol allows this, and every driver tested accepts it. | Gate, Edge | The proxy waits for the responses of a forwarded segment before planning the next group (autocommit writes, difference 5), and PostgreSQL holds extended-protocol output until `Sync`/`Flush`. Without the `Flush`, the proxy and the server would wait on each other. |
| 13 | `CancelRequest` goes through the proxy to the backend, and the reply (socket close) is passed back only once the server has processed it. | Gate, Edge | No difference in outcome. Listed because pgjdbc waits for the close. |
| 14 | `SELECT pressagio_draft()`, `pressagio_barrier()`, `pressagio_commit()`, `pressagio_seal()` (simple or unnamed extended, no parameters) and `SELECT pressagio_open($1)` (one text parameter) are answered by the Edge with one text row and never reach PostgreSQL. A leading `/* prs_sid=<id> */ ` comment (`[A-Za-z0-9_-]{1,64}`) is removed before the statement is keyed or cached; it still goes to PostgreSQL on forwarded statements. | Edge | Drafts, certifier and backpack rules. Through the Gate (or directly) these functions do not exist. |
| 15 | In draft mode, a statement the Edge must forward while drafts fail verification gets `ERROR 40001 pressagio: draft verification failed; statement not executed` and is not sent; draft mode ends. | Edge | Drafts rule, automatic barrier ([what a draft verifies](DESIGN-DECISIONS.md#what-a-draft-verifies)). |
| 16 | A statement the client prepared in a group answered from the cache is created on the server later, under the catalog of that moment: parameter types the client left unspecified (`0`) are inferred then, not when it was prepared. A DDL in between that changes the type of a column compared with a parameter can make an execution succeed (or fail differently) where PostgreSQL would fail it. The `0A000` error of a changed result type carries PostgreSQL 18's source line, and a statement that no longer analyzes, when described, gets the error without the `ParameterDescription` PostgreSQL sends first. | Edge | Statements are created on the server only when a miss needs them ([result type of a statement the Edge re-creates](DESIGN-DECISIONS.md#result-type-of-a-statement-the-edge-re-creates)). |

Not a difference: the Edge serves only reads it can prove current (no-stale-read guarantee). A
read the Edge cannot cache is forwarded unchanged: non-allow-listed functions (fail closed),
untracked tables, views, RLS, partitions, and anything outside the cacheable query class. The
result is then exactly the database's.

## What the Edge caches (the cacheable query class)

A `SELECT` is cacheable when every rule below holds. Anything else is forwarded unchanged.

- It reads tracked tables only, joined by inner joins. Outer joins, subqueries, `DISTINCT`,
  `HAVING` and window functions are refused.
- Aggregates are limited to `count(*)` and `count`/`sum`/`min`/`max`/`avg` of a single column.
- The query plan (`ANALYZE` through the Gate) uses only the allowed nodes: scans, joins, `Hash`,
  `Materialize`, `Memoize`, `Aggregate`, `Group`, bitmap nodes and `Sort`/`Limit`.
- `search_path` names `pg_catalog` only in first position.
- Tokens `T(q)` (footprint correctness) are computed per table, first match wins:
  1. primary-key values (`=` or `IN`, at most 64);
  2. otherwise the tracked column with the smallest value set;
  3. otherwise a dyadic range cover of an integer column declared in `pressagio.track(...,
     ranges => '{col}')` (at most 64 tokens, at the lowest level that fits);
  4. otherwise `TABLE(R)`.
- Join equalities between columns of the same type family carry value sets from one table to
  the other.
- Filters that add no tokens (`OR`, `NOT`, `<>`, `NOT IN`, `IS NULL`) must still have
  canonical values. Date and time literals must be absolute: `now`, `today` and the like are
  refused.
- Result columns have types whose text form depends only on reported parameters: `bool`,
  integers, `numeric`, `text`, `varchar`, `character(n)`, `uuid`, `date`, `timestamp`, `timestamptz`,
  `json`, `jsonb`; `float4`, `float8` and `bytea` only in binary format.
- Literal values work like parameters: with the simple query protocol (`psql`, sysbench
  `--db-ps-mode=disable`), statements that differ only in their constants share one `ANALYZE` (their
  literal shape) and each literal statement is its own cache entry
  ([design decision](DESIGN-DECISIONS.md#literal-statements-share-the-analysis-of-their-shape)).

Three mutations (`crates/pressagio-model/tests/mutations.rs`,
`pressagio_sql::footprint_check`) each break one token rule (cover without its upper bound, `IN`
keeping only its first value, join without propagation). For each one the randomized footprint
check finds a relevant row that emits no token of `T(q)`.

## Protocol behaviors the proxies must handle

Each row is a driver behavior that a naive proxy gets wrong, what the proxies do, and the check
that covers it. The repro scripts are in the driver-suite workspace described below (`repro/`).

| Driver behavior | What the proxies do | Check |
|---|---|---|
| After an `ErrorResponse` the server skips everything up to `Sync`. | No responses are expected for messages sent after an error in the segment (Gate `seg_error`, Edge `skipping`). | psycopg `test_pipeline_aborted`, `pipe_abort.py`. |
| A pipeline segment cut by a client pause; large pipelined groups (psycopg `test_concurrency_async.py::test_type_error_shadow`: 50 000 pipelined `INSERT`s, cancelled half-way). | `Group::push_segment_to` appends a `Flush` (difference 12); `flush_reading` reads the upstream while it writes; `MsgWriter::flush` is cancel safe (`write_all_buf`). | `execmany.py <port> drivers 50000 0.05` and `type_error_shadow.py` finish through the Gate and the Edge as they do directly. |
| The server sends `FATAL` and closes (`SELECT pg_terminate_backend(pg_backend_pid())`). | Both proxies flush the client buffer when a session ends, so the client sees `57P01`. | node-postgres `connection-pool/error-tests.js`; `psql -c 'SELECT pg_terminate_backend(pg_backend_pid())'` on ports 55432, 6543 and 6432 prints the same `FATAL` on each. |
| pgjdbc with autocommit off sends `BEGIN` in the same flight as the first query. | The Gate splits a leading `BEGIN` off the rest of the group (`begin_split` counter) instead of taking the coarse path; the Edge answers that `BEGIN` locally (lazy `BEGIN`) when the rest is a cacheable read. | BenchBase TATP, Twitter and YCSB through the Edge ([`BENCH.md`](BENCH.md)). |
| pgjdbc past `prepareThreshold` describes a named statement only at its first execution (`Parse`/`Bind`/`Describe`/`Execute`), then sends `Bind`/`Execute` alone, with binary formats. | The Edge keeps the statement's row description, from the server or from the entry that answered the first execution (valid under that entry's catalog only), so later misses fill ([design decision](DESIGN-DECISIONS.md#row-description-of-a-statement-described-from-the-cache)). | `named_statement_described_once_fills_and_hits` (`crates/pressagio-edge/tests/named_statements.rs`). |
| A DDL changes the type (or name) of a column a prepared statement selects. PostgreSQL then fails every `Bind` and statement `Describe` of it with `ERROR 0A000 cached plan must not change result type` (routine `RevalidateCachedQuery`, on which pgjdbc re-prepares and retries), until it is closed or the type changes back. | A statement the client prepared on a hit is re-created and described before its first trip to the server and compared with the row type the client holds; if it changed, the client gets PostgreSQL's error and the session the state PostgreSQL leaves (failed transaction included). A hit on a statement whose row type differs from the entry's is not served ([design decision](DESIGN-DECISIONS.md#result-type-of-a-statement-the-edge-re-creates)). | `statement_prepared_before_a_result_type_change_fails_as_on_postgres` (`crates/pressagio-edge/tests/named_statements.rs`); pgjdbc with `prepareThreshold` 5, 1 and -1 retries and reads the new type, as directly. |
| pgjdbc with autocommit off sends `BEGIN` with the next execution; if that execution fails, PostgreSQL fails the transaction and pgjdbc does not retry. | A read the Edge sends to the server inside a lazy `BEGIN` runs outside any transaction there; when it fails, the Edge opens the real transaction and fails it, so the client gets `ReadyForQuery` `E` as directly ([design decision](DESIGN-DECISIONS.md#an-error-inside-a-lazy-begin)). | `statement_prepared_before_a_result_type_change_fails_as_on_postgres`; pgjdbc 42.7.4 with autocommit off: `0A000`, then `25P02`, as directly. |
| pgjdbc with `prepareThreshold=-1` sends a lone `Sync` before each execution. | With nothing of the session on the server and no real transaction, the Edge answers it with `ReadyForQuery` itself (status `I`, or `T` inside a lazy `BEGIN`); otherwise it goes to the server ([design decision](DESIGN-DECISIONS.md#lone-sync-answered-by-the-edge)). | `lone_sync_is_answered_without_the_server_when_nothing_is_pending` (`crates/pressagio-edge/tests/named_statements.rs`); pgjdbc `prepareThreshold=-1`: one round trip per execution saved. |
| Copy-in in the extended protocol: the server ignores the group's `Sync` during copy-in, then discards messages until the client's next `Sync`. | `pressagio_proxy::copy_in`: after `CopyDone`/`CopyFail` of an extended group that ended with `Sync`, the client's messages up to and including its next `Sync` go upstream too. | Unit test `copy_in_forwards_the_sync_of_an_extended_group`; `copy_extended.py <port> <db> fail\|data` gives `12nGEZ` with 0 rows and `12nGCZ` with 3 rows directly, through the Gate and through the Edge; pgjdbc `CopyTest.statementCopyIn`. |
| Statements that cannot share an implicit transaction block (`COMMIT PREPARED`, `CALL` of a procedure that commits, `VACUUM`, `SET TRANSACTION ISOLATION LEVEL` after `BEGIN`). | The Gate's hidden arm and disarm statements get their own `Sync` unless a client pipeline segment is open. | `extended_stmts.py <port> <db> <sql>...` gives the same tags directly, through the Gate and through the Edge; pgjdbc `ProcedureTransactionTest`, `XADataSourceTest`, `DatabaseMetaDataTransactionIsolationTest`. |
| Functions called from a read. | Only an allow-list of read-only builtins (`crates/pressagio-sql/src/read_functions.txt`) keeps a statement a read; anything else is a write or is not cacheable (fail closed). | `pressagio-sql` unit tests (`crates/pressagio-sql/src/lib.rs`). |
| psycopg sends `set_config($1, $2, false)`. | Bare parameter names are checked against the bound value (difference 3). | psycopg `test_set_transaction_param_reset[*]`. |
| Access to the `pressagio` schema. | `REVOKE ALL` on `pressagio.tracked`/`epoch`, `SELECT` to `PUBLIC`; `track` and table-drop handling are `SECURITY DEFINER`, limited to the table owner or a superuser. | No automated test; the grants are in `sql/install.sql`. |

## Driver suites (direct vs Gate vs Edge)

Setup: PostgreSQL 17 (`pressagio-postgres`, port 55433), one Gate (6553), one Edge (6442) in
front of it. The Gate runs under a supervisor that restarts it when it exits (difference 10).
Direct runs use the database `drivers_direct` (no `install.sql`); proxied runs use `drivers`.
The scripts that drive the suites and their raw output are not part of the repository.

| suite | direct | Gate | Edge |
|---|---|---|---|
| psycopg 3 (`pytest tests`, 6 118 collected, 309 skipped, 37 xfailed) | 13 failed, 5 759 passed | 15 failed, 5 757 passed | 15 failed, 5 757 passed |
| node-postgres (`packages/pg`, 105 test files) | 2 files fail | 3 files fail | 4 files fail |
| pgjdbc (`:postgresql:test`, 9 992 tests, 88 skipped) | 9 failed | 7 failed | 7 failed |

Every failure through a proxy that does not also fail directly:

| test | through | why | check |
|---|---|---|---|
| psycopg `test_concurrency.py::test_break_attempts`, `::test_ctrl_c`, `::test_ctrl_c_handler`, `test_concurrency_async.py::test_ctrl_c` | Gate, Edge | Timing bounds (`< 1 s`, `< 2.5 s`, `1 < t < 2`) on cancel/Ctrl-C paths, missed under the load of the full suite. Cancellation itself works (`repro/cancel.py`: 0.5 s directly and through the Gate). | Run alone: 4 passed through the Gate, 4 passed through the Edge. |
| node-postgres `connection-pool/error-tests.js` | Gate, Edge | Its test "errors emitted on checked-out clients" terminates every backend with `state = 'idle'`, including the Gate's control connections: the Gate exits (difference 10), and the next test runs while it restarts. | The 57P01 test alone (`repro/queued_57p01.js`): `first: 57P01 queued: Connection terminated unexpectedly`, identical directly, through the Gate and through the Edge. |
| node-postgres `connection-pool/idle-timeout-tests.js` | Edge | Runs during the Gate restart caused by the previous file. | Run alone: passes through the Gate and the Edge. |
| pgjdbc `XADataSourceTest.closeBeforeCommit` | Gate | `The connection attempt failed.` in `setUp`, once. | Class run alone: 40 of 40 pass through the Gate and through the Edge. |
| pgjdbc `LogicalReplicationTest.replicationRestartFromLastFeedbackPositionParallelTransaction` | Edge | Replication is relayed byte for byte (difference 11). A different replication test failed in each proxied full run (also `PhysicalReplicationTest.restartPhysicalReplicationWithoutRepeatMessage` once through the Gate), never in direct runs. | `LogicalReplicationTest` + `PhysicalReplicationTest` alone: 3 of 3 runs pass through the Gate; `LogicalReplicationTest` passes through the Edge; 3 of 3 pass directly. Flaky under the full suite's load; cause not identified. |

Direct-only failures (they pass through the proxies): psycopg
`test_notify.py::test_notify_timeout` and `test_waiting.py::test_wait_timeout[wait_poll]`
(timing), pgjdbc `StatementTest.longQueryTimeout`, `setQueryTimeoutOnPrepared` and
`DatabaseMetaDataTest.getSchemas_whenRandomCatalog_expectNoRows`. Failures common to all three
setups (not investigated): node `client/ssl-tests.js` and `gh-issues/2085-tests.js`; pgjdbc
`PasswordUtilTest.mD5`, `AuthenticationPluginTest.authPluginMD5`, `RequireAuthTest`,
`PEMKeyManagerTest`, two `DatabaseMetaDataTest.catalogs` cases; psycopg tests such as
`test_waiting.py::test_remote_closed` ("the proxy didn't start").
