# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the
project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html). Before 1.0, a minor
version may change interfaces, the wire encoding of the stream and `sql/install.sql`.

## [Unreleased]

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

[Unreleased]: https://github.com/leofmarciano/pgpressagio/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/leofmarciano/pgpressagio/releases/tag/v0.1.0
