# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a minor
version may change interfaces, the wire encoding of the stream and `sql/install.sql`.

## [Unreleased]

## [0.2.0] - 2026-12-07

Fixes three ways a committed write could leave a cached read stale, and lowers the cost of
writes through the Gate. Upgrading is recommended for every deployment.

### Upgrading

- Re-run `sql/install.sql` on the database (it is idempotent) **before** upgrading the Gates and
  the Sequencer. The 0.2.0 Gate needs the new `pressagio.seal()` function, and refuses a
  session's setup with the server's error when the database still has the 0.1.0 objects.
  Re-running it is also what closes the two stale-read paths of the capture trigger listed
  under Fixed.
- The Gate now prepares its own statements once per session. They are listed in
  `pg_prepared_statements` as `__prs_o_*`, and a client's `DISCARD` or `DEALLOCATE ALL` makes the
  Gate prepare them again ([compatibility difference 4](docs/COMPATIBILITY.md)). A function or
  trigger that runs `DEALLOCATE ALL` inside a write rolls that write back with `ERROR 40001`.
- The stream encoding is unchanged: Edges can be upgraded before or after the Gates.

### Fixed

- **Stale read after a large write** (#16, #17): past 64 rows of one table in a transaction, the
  capture trigger recorded only `TABLE(R)`. A cached read pinned by primary key or column value
  carries `PK(R, v)` or `COL(R, c, v)` instead, so the rows past the cap did not invalidate it.
  The coarse footprint now includes `ALL`.
- **Stale read after a `TRUNCATE` run by a function or trigger** (#16, #17): same mechanism. A
  `TRUNCATE` sent by the client was not affected.
- **Stale read through a re-spelled startup parameter** (#16, #17): the Gate refused startup
  parameters naming `pressagio` case-sensitively. `-c PRESSAGIO.full_<id>=1` or
  `-c pr\essagio.full_<id>=1` switched the capture trigger off for the session. The check now
  ignores case and backslashes, as PostgreSQL does.
- **Bulk statements were quadratic in their row count** (#18): the trigger's `WHEN` clause is
  evaluated when a row is queued, so every row of the statement that crossed the 64-row cap
  still ran the trigger and appended the coarse tokens again. The trigger now returns at once
  past the cap. Measured locally, one `UPDATE` of 100,000 rows takes 257 ms with a
  2,080-character footprint (149 ms on an untracked table), where 0.1.0 took 54 s.

### Changed

Write path through the Gate. Measured locally on PostgreSQL 18; the managed-database results of
0.1.0 have not been re-measured with this release.

- **Cheaper capture trigger** (#7): the token helpers are inlined by the planner, and the trigger
  is one PL/pgSQL body. 30 → 15 µs and 55 → 30 µs per written row; tokens are unchanged.
- **Prepared Gate statements** (#9): the statements the Gate runs around each write are prepared
  once per session, and the seal is one statement, `pressagio.seal()`. A wrapped single-row
  `UPDATE` in PostgreSQL went from 1.18–1.26 ms to 0.86–0.98 ms.
- **Quorum registration** (#10): with a quorum of announcers, the Gate waits for a quorum of
  lanes instead of every lane. With one of three announcers paused 1 s every 4 s, write p99
  went from 972 ms to 500 ms and 5.5 ms in two runs, with no dropped operations.
- **Predicted footprint** (#12): for a prepared autocommit write whose key is a bound parameter,
  the Gate registers the predicted footprint while the statement runs, and then registers only
  what the prediction missed. At 1,000 ops/s and 20 % writes, release wait went from
  628–629 µs to 236–243 µs and write p50 from 1.39–1.47 ms to 1.09–1.10 ms.
  `PRESSAGIO_PREDICT=off` disables it; it is off with the tripwire.
- **First-touch footprint in the write's flight** (#13): inside an open transaction, the
  footprint of the first write is read in the same flight as the write. Transaction latency went
  from 3.11 ms to 2.86 ms with pgbench.
- **Edge time bound** (#11): the Edge uses the tightest of its recent pings instead of the
  latest, so one late ping no longer loosens read targets and write leads.
- **Tick length** (#11): settings counted in ticks now default to durations, so
  `PRESSAGIO_TAU_US` alone changes the tick length. The default stays 250 µs.
  `PRESSAGIO_TAU_US=100` lowers the release wait to about 200 µs, at the price of a forced epoch
  change about every 5 days instead of every 12.

### Added

- Gate metrics for the stages of a wrapped autocommit write (#8): `wrapped_execute_ns`,
  `wrapped_register_ns`, `wrapped_commit_ns`, `wrapped_total_ns` and `wrapped_timed`.
- `sql/test.sql` runs in CI (#18).
- `docs/DESIGN-DECISIONS.md` records the write-path options that were measured and not taken.

### Dependencies

- base64 0.23, chacha20poly1305 0.11, getrandom 0.4, zstd 0.14, and redis 1.8 in the benchmark
  tool (#14). The sealed backpack format does not change.

The known limitations of 0.1.0 still apply.

## [0.1.0] - 2026-12-06

First public release. Experimental: measured against managed databases on AWS and under local
chaos, not yet operated as a production service.

### Added

- **Protocol core** (`pressagio-core`): Sequencer, Edge serving rules, touch tables, time
  bounds, epoch fence and the quorum of announcers, with no I/O, so the same code runs in the
  model checker, in the simulation and in the binaries.
- **Gate** (`pressagio-gate`): PostgreSQL proxy next to the database that announces the
  footprint of every write to a tracked table before its `COMMIT` is forwarded. Runs with the
  embedded Sequencer, as the Sequencer alone with a standby, or as a stateless Gate. Includes
  the tripwire, which checks committed changes against the announcements through logical
  decoding.
- **Edge** (`pressagio-edge`): PostgreSQL proxy next to the application that answers a
  cacheable read from memory only while the stream proves the result current, and falls back
  to PostgreSQL otherwise. Standalone, node-agent and pod modes; refresh-ahead; regional
  certifier.
- **Relay** (`pressagio-relay`): stream fan-out to node agents and far regions.
- **Node agent shared memory** (`pressagio-shm`): one stream subscription per node, read by the
  pods of that node.
- **Node.js** (`pressagio-node`, `sdk/node`): the Edge in the application process for the `pg`
  driver, Express and Fastify middleware, draft mode and backpack cookies. The npm packages are
  not published yet.
- **Backpacks** (`pressagio-backpack`): sealed, size-bounded cache entries carried by HTTP
  clients between Edges.
- **`sql/install.sql`**: the database side of the protocol (tracked tables, epoch, triggers
  that refuse writes that bypass the Gate).
- **`pressagio` CLI**: `advise` recommends which tables to track; `announcers` changes the
  membership of a quorum of announcers.
- **Model checker** (`pressagio-model`): Stateright model and seeded simulation over the
  production rules, with mutation tests that require a counterexample for every deliberately
  broken rule.
- **`pressagio-bench`**: open-loop load generator with an online stale-read checker,
  differential tester against PostgreSQL, fanout simulation and a chaos command.
- **Deployment**: Dockerfile, development Compose file and Kustomize manifests (Sequencer with
  standby, stateless Gates, Relays per zone, node agent DaemonSet, Edge sidecar example).
- **Documentation**: protocol specification, proofs, design decisions, compatibility,
  benchmark method and profiling, with the raw benchmark results in `bench/results`.

### Measured

Amazon Aurora PostgreSQL 17.11 and Supabase (PostgreSQL 17.12) on AWS us-west-2, medians of
three repetitions unless noted. Full tables, method and caveats:
[`bench/results/aws-real/REPORT.md`](bench/results/aws-real/REPORT.md) and
[`docs/BENCH.md`](docs/BENCH.md).

- Read p50 at 1 % writes: 82.9 µs against 379 µs direct on Aurora (4.57×); 82.4 µs against
  1,038 µs on Supabase (12.59×). In process (Node.js) on Aurora: 1.78 µs.
- HTTP endpoint with 8 queries, p50: 1.10 ms against 3.24 ms on Aurora (2.94×); 1.08 ms
  against 14.7 ms on Supabase (13.59×).
- sysbench read-only on Aurora, 64 threads: 19,983 QPS against 11,283 (+77 %).
- Aurora CPU at equal load (8,000 ops/s): 25.4 % against 51.0 %.
- Stale reads: 0 of 9,414,077 checked reads on Aurora (including a writer reboot) and 0 of
  459,415 on Supabase (including Edge and Gate kills).

Where it loses:

- **Writes are slower.** Write p50 is +71 % to +97 % on Aurora and +128 % to +130 % on
  Supabase (1 % and 20 % writes): every write goes through the Gate and waits for its
  announcement.
- **BenchBase YCSB-A (50 % updates) is 41 % slower** than direct on Aurora (1,760 against
  3,001 txn/s, one repetition).
- sysbench read-write on Supabase is 15 % slower than direct.
- The YCSB-B p99 is worse than direct (12,962 against 7,398 µs), and the Supabase read p99 is
  no better than direct (0.97× and 0.81×).
- Several targets set before the run were missed: 5× read p50 on Aurora (4.57×), 3× endpoint
  p50 on Aurora (2.94×), −70 % Aurora CPU (−50 %) and the write budgets on both services.

### Fixed

Found by the managed-database benchmark and fixed before this release:

- **Edge:** reads sent with the simple query protocol and literal values were analyzed once
  per statement text, and `character(n)` result columns were refused, which capped sysbench
  without prepared statements at about 520 QPS. Statements are now analyzed by their literal
  shape and `bpchar` results are cacheable.
- **Edge:** a named statement whose first execution was a cache hit (pgjdbc past
  `prepareThreshold`) was recorded without a row description, so its later misses were never
  cached on that connection. The description of the entry that answered is now kept.
- **Edge:** a statement prepared on a cache hit and created on the server after a DDL changed
  its result type returned the new type under the old row description. It now fails with
  PostgreSQL's `0A000 cached plan must not change result type`, as a direct connection does.
- **Edge:** an error inside a lazy `BEGIN` now fails the transaction as PostgreSQL does, and a
  lone `Sync` is answered without a round trip when nothing of the session is on the server.
- **Gate:** a tracking change resolved while the class map was being loaded waited up to 2 s
  for the next reload. A load now counts for the catalog read before its query.

### Known limitations

- Not yet operated as a production service. Interfaces may change before 1.0.
- Write-heavy workloads pay the cost above; track only the tables whose reads repay it
  (`pressagio advise`).
- An uncached read still goes to the database, so a p99 dominated by misses or writes does not
  improve.
- With the application and the database on the same host, a sidecar hit is only 1.6× faster
  than a direct read; use the in-process Edge there.
- Every write to a tracked table, including DDL and migrations, must go through the Gate.
  Direct writes are refused by triggers.
- The runtime control role of the Gate and the Sequencer must be a PostgreSQL superuser.
- The tripwire needs `wal_level = logical` and a replication slot, which a pooled connection
  to a managed service may not offer (it was disabled on Supabase).
- Compatibility differences from a direct connection are listed in
  [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md).
- Release binaries are built for Linux x86_64 and aarch64 only. The npm packages and the
  crates are not published to a registry.

[Unreleased]: https://github.com/leofmarciano/pgpressagio/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/leofmarciano/pgpressagio/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/leofmarciano/pgpressagio/releases/tag/v0.1.0
