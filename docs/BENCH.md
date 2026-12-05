# Pressagio benchmarks

This document describes how Pressagio was measured, on which machines, against which systems,
what came out (including the targets it missed and the workloads where it is slower), and how
to repeat each measurement. Every number here is copied from a file under
[`bench/results/`](../bench/results/); the file is named next to each table. The complete
report of the managed-database run, with every resource column, is
[`bench/results/aws-real/REPORT.md`](../bench/results/aws-real/REPORT.md).

## Contents

1. Method
2. Environments
3. Managed databases on AWS: Aurora PostgreSQL 17 and Supabase
4. Bugs found by the benchmarks
5. Self-managed PostgreSQL 18 on AWS, emulated network delay
6. Local runs
7. Costs
8. Limitations
9. Reproducing the measurements

## 1. Method

### The stale-read checker

`pressagio-bench run` drives every system with the same operations on table `kv`, where each
key holds a version counter that only writes increment (`UPDATE kv SET ver = ver + 1 WHERE id = $1
RETURNING ver`). The checker is online and keeps two numbers per key:

- `acked[k]`, the largest version whose write was acknowledged before a read started. A read
  that returns less is **stale**.
- `started[k]`, the number of writes to `k` begun so far, read after the reply. A read that
  returns more is **future** (a value no write had produced yet).

Operations that time out stay open and are not judged. The same checker runs, at a low rate and
in parallel, through each system under the third-party workloads (sysbench, BenchBase is not
checked), so every table shows a stale count for every system.

### Open-loop load

`pressagio-bench run` and k6 (`constant-arrival-rate`) are open-loop generators: operations are
issued at their scheduled instants whatever the system's speed, and latency is measured from the
scheduled start, so queueing behind a slow operation is counted (no coordinated omission). An
operation that finds the dispatch queue full is counted as dropped, and a run with drops is not a
valid latency point. `pressagio-bench hit` is a separate closed-loop tool, used only for the
local hot-path measurements in section 6.

### Repetitions and ordering

On the managed databases each cell (one system, one workload) was repeated three times unless
the table says `n = 1`. Tables show the median and, in brackets, the minimum and maximum. The
order of the systems was rotated between repetitions, so no system always ran first or last on a
warm database (interleaved A/B). The local optimization comparison (section 6) alternated the
before and after binaries in the same way. Most other local runs, and the netem run of section 5,
are single runs.

### Network delay

On the managed databases the round trips are real: the client machines sit in the database's
region and availability zone, and the measured `SELECT 1` times are given with the results. The
self-managed run of section 5 emulated delay with `tc netem`; local runs inject it with
toxiproxy (1 ms granularity).

### Third-party workloads

- **sysbench, Percona protocol.** The protocol of Percona's published ReadySet evaluation:
  `oltp_read_only` and `oltp_read_write`, 8 tables × 10 000 000 rows, 64 threads, 1 200 s per
  cell, `--db-ps-mode=disable` (simple query protocol with literal values) and `--skip_trx=on`.
  On Supabase the scale had to be reduced (section 3).
- **BenchBase YCSB** over pgjdbc: workloads A (50 % reads, 50 % updates), B (95/5) and C (100 %
  reads), scale factor 1 000 (1 000 000 rows), 16 terminals, READ COMMITTED, 10 min warm-up and
  20 min measured.

### Systems compared

| System | What it is |
|---|---|
| direct | The application talks to PostgreSQL. |
| Pressagio | An Edge next to the application (sidecar on the same machine), the Gate next to the database. |
| Pressagio in process | The Edge inside the Node.js process (`sdk/node`), measured with its own harness. |
| ReadySet | ReadySet in Docker, deep cache mode with CDC (`--cdc-db-url`), on its own machine. |
| Redis, app invalidation | Cache-aside in the client, Redis next to the client, TTL 60 s, the client deletes the key after each acknowledged write. |
| Redis, TTL 1 s | Cache-aside, TTL 1 s, no invalidation. |
| pgpool-II | pgpool-II query cache (`memory_cache_enabled = on`, shared memory, 256 MB, `memqcache_expire = 0`: invalidation per table on writes), next to the database. |
| pg_doorman | pg_doorman, a transaction pooler without a cache, next to the database. |
| Gate only | Pressagio's Gate without an Edge: the cost of the proxy and of the write path (sections 5 and 6). |

The Redis variants exist only in `pressagio-bench`, so they appear in the read-latency cells and
not in sysbench, BenchBase or the HTTP endpoint. Baselines ran on a database without Pressagio's
objects, because Pressagio's triggers refuse writes to tracked tables that bypass the Gate.

## 2. Environments

| Environment | Database | Clients | Delay | Results |
|---|---|---|---|---|
| Local | PostgreSQL 18 in Docker (Colima, 4 CPUs) on an Apple-silicon laptop | Same laptop, native binaries | toxiproxy | `bench/results/local-*` |
| AWS, self-managed | PostgreSQL 18 on c7g.2xlarge, us-west-2 | Two c7g.xlarge (application with the Edges, load generator) | `tc netem`, 0–50 ms | `bench/results/aws-official/` |
| AWS, Aurora | Aurora PostgreSQL 17.11, db.r7g.large writer, I/O-Optimized, us-west-2a | gate c7g.large, app c7g.xlarge, load c7g.xlarge, ReadySet c7g.xlarge then r7g.xlarge, all in us-west-2a | real | `bench/results/aws-real/aurora/` |
| AWS, Aurora clone 1 | Copy-on-write clone of the same cluster, same instance class and parameters | Its own rig of the same instance types (Spot) | real | YCSB cells |
| AWS, Aurora clone 2 | A second clone | ReadySet on r7g.xlarge, its own load machine | real | ReadySet sysbench cells and direct control cells |
| Supabase | PostgreSQL 17.12, shared free-tier project, Supavisor session pooler (us-west-2) | gate c7g.large, app and load c7g.xlarge (Spot) in us-west-2c | real | `bench/results/aws-real/supabase/` |

Measured round trips: on Aurora, `SELECT 1` application→database 0.28–0.33 ms,
application→Gate→database 0.34–0.37 ms, application→local Edge→Gate→database 0.40–0.42 ms
(`aurora/rtt.txt`); on Supabase, `SELECT 1` ~0.69 ms from us-west-2c, the AZ with the lowest
round trip to the pooler (`supabase/rtt-by-az.md`).

Two clones of the Aurora cluster were used so that YCSB and the ReadySet block could run in
parallel without two measured cells ever sharing a database. The clone's direct control cells
(read-only 9 699 QPS, read-write 5 835 QPS, against 10 738–11 474 and 5 254–5 495 on the
original) put it within about ±10 % of the original (`aurora/clone-control/`).

Supabase specifics: the project is reached through its Supavisor session pooler (the direct
host is IPv6-only); each client machine runs a local pgbouncer (session mode, TLS to Supavisor)
so that both the direct and the Pressagio paths have the same single hop. Supavisor caps the
project at 15 session-mode client connections, so every Supabase cell runs at most 3 client
connections and 300 ops/s. ReadySet could not run there (it needs a logical-replication
connection, which the pooler does not carry), and neither could Pressagio's tripwire (also a
logical slot); tracked writes still go through the Gate.

## 3. Managed databases on AWS

Source for every table in this section: `bench/results/aws-real/REPORT.md` and the per-phase
`tables.md` and `cells.csv` next to it. Ratios are direct ÷ system for latency (above 1× means
faster than direct) and system ÷ direct for writes.

### Targets

| Database | Target | Measured | Result |
|---|---|---|---|
| Aurora | read p50 ≥ 5× faster than direct (1% writes) | 4.57× | **missed** |
| Aurora | read p99 not worse than direct (1% writes) | 7.50× faster | met |
| Aurora | write p50 ≤ +50% vs direct (1% writes) | +71% | **missed** |
| Aurora | read p50 ≥ 5× faster than direct (20% writes) | 4.50× | **missed** |
| Aurora | read p99 not worse than direct (20% writes) | 2.23× faster | met |
| Aurora | write p50 ≤ +50% vs direct (20% writes) | +97% | **missed** |
| Aurora | in-process read ≤ 5 µs (p50) | 1.78 µs | met |
| Aurora | endpoint p50 ≥ 3× faster than direct | 2.94× | **missed** |
| Aurora | endpoint p99 not worse than direct | 5.10× faster | met |
| Aurora | Aurora CPU −70 % at equal load | −50% (25.4 % vs 51.0 %) | **missed** |
| Aurora | 0 stale reads (all Pressagio cells and the writer reboot) | 0 stale of 9,414,077 checked | met |
| Supabase | read p50 ≥ 10× faster than direct (1% writes) | 12.59× | met |
| Supabase | read p99 not worse than direct (1% writes) | 0.97× | **missed** |
| Supabase | write p50 ≤ +40% vs direct (1% writes) | +128% | **missed** |
| Supabase | read p50 ≥ 10× faster than direct (20% writes) | 12.55× | met |
| Supabase | read p99 not worse than direct (20% writes) | 0.81× | **missed** |
| Supabase | write p50 ≤ +40% vs direct (20% writes) | +130% | **missed** |
| Supabase | endpoint p50 ≥ 8× faster than direct | 13.59× | met |
| Supabase | endpoint p99 not worse than direct | 1.97× faster | met |
| Supabase | 0 stale reads (all Pressagio cells and the kill chaos) | 0 stale of 459,415 checked | met |

### Aurora: read latency

`pressagio-bench run`, open loop, 2 000 ops/s, 32 connections, 100 000 keys, Zipf 0.99, 30 s
warm-up and 60 s measured, n = 3. Latency in µs. p95 is not recorded by this client.

1 % writes:

| System | read p50 | read p99 | write p50 | stale | p50 vs direct |
|---|---|---|---|---|---|
| direct | 379 [379–380] | 1,625 [1,531–1,760] | 2,257 [2,230–2,290] | 0 | 1.00× |
| **Pressagio** | **82.9 [79.9–82.9]** | **217 [158–640]** | 3,856 [3,815–3,904] | **0** | **4.57×** |
| Pressagio in process | 1.78 [1.78–1.81] | 162 [159–175] | n/a | 0 | separate harness |
| ReadySet | 130 [130–134] | 183 [176–330] | 2,505 [2,499–2,556] | 67 [65–104] | 2.93× |
| Redis, app invalidation | 74.8 [74.2–77.3] | 601 [595–624] | 2,326 [2,312–2,347] | 0 | 5.07× |
| Redis, TTL 1 s | 444 [440–444] | 806 [705–840] | 2,267 [2,232–2,284] | 11,884 [11,085–13,101] | 0.85× |
| pgpool-II | 622 [618–626] | 398,983 [325,583–726,663] | 2,668 [2,595–3,136] | 29,664 [26,551–39,187] | 0.61× |
| pg_doorman | 421 [419–423] | 1,157 [1,123–1,282] | 2,269 [2,267–2,296] | 0 | 0.90× |

20 % writes:

| System | read p50 | read p99 | write p50 | stale | p50 vs direct |
|---|---|---|---|---|---|
| direct | 398 [394–402] | 2,499 [2,496–2,580] | 2,122 [2,097–2,177] | 0 | 1.00× |
| **Pressagio** | **88.6 [87–89.1]** | **1,120 [1,032–1,248]** | 4,190 [4,176–4,313] | **0** | **4.50×** |
| ReadySet | 143 [142–143] | 205 [205–209] | 2,304 [2,282–2,316] | 987 [896–1,008] | 2.79× |
| Redis, app invalidation | 78.8 [77.8–78.8] | 1,172 [1,169–1,313] | 2,159 [2,128–2,187] | 29 [22–51] | 5.05× |
| Redis, TTL 1 s | 460 [458–464] | 2,038 [1,856–2,122] | 2,144 [2,142–2,185] | 37,926 [37,925–37,930] | 0.87× |
| pgpool-II | 1,275,068 [1,250,951–1,329,594] | 1,495,269 [1,361,052–1,546,650] | 1,276,117 [1,250,951–1,329,594] | 60,377 [53,702–61,611] | 0.00× |
| pg_doorman | 461 [455–461] | 2,585 [2,503–2,693] | 2,196 [2,163–2,226] | 0 | 0.86× |

- Pressagio reads are 4.5–4.6× faster than direct at the median, short of the 5× target, and
  never stale.
- Writes are where Pressagio loses: +71 % at 1 % writes and +97 % at 20 % writes. A write goes
  through the Gate and waits for its announcement before `COMMIT` is released.
- Redis with application-side invalidation is about as fast at the median and, at 20 % writes,
  serves stale reads (29 per cell) from the race between a fill and the invalidating delete.
  ReadySet serves stale reads in every cell; it is eventually consistent by design. A 1 s TTL
  serves thousands. pgpool-II's query cache collapsed at this load (multi-second tails, errors,
  tens of thousands of stale reads).
- The in-process row is a separate harness: 100 000 cached reads of 100 keys in one Node
  process (`aurora/inprocess/`).

### Aurora: HTTP endpoint

A Fastify application whose `GET /dashboard/:sid` runs 8 sequential queries (session, user,
tenant, plan, permissions, features, items, settings; every lookup by primary key or a tracked
column), with `POST /items/:id` as the write path. k6 open loop at 300 requests/s, 30 s warm-up
and 60 s measured, node-postgres pool of 32. Latency of the whole request in ms, n = 3.

| System | p50 | p99 | dropped | p50 vs direct |
|---|---|---|---|---|
| direct | 3.24 [3.23–3.26] | 22.9 [17.3–88.4] | 0 | 1.00× |
| **Pressagio** | **1.10 [1.10–1.10]** | **4.49 [4.47–4.50]** | 0 | **2.94×** |
| ReadySet | 1.54 [1.54–1.56] | 1,186 [1,144–1,289] | 169 [160–210] | 2.10× |

The target was 3× at the median; 2.94× missed it.

### Aurora: database CPU at equal load

Same open-loop load for every system: 8 000 ops/s, 64 connections, 1 % writes, Zipf 0.99 over
100 000 keys, 240 s windows so that CloudWatch reports full minutes; CPU is the writer's
CloudWatch `CPUUtilization` mean over the window. n = 3.

| System | Aurora CPU % | read p50 µs | read p99 µs | stale |
|---|---|---|---|---|
| direct | 51.0 [49.4–51.3] | 369 [364–374] | 2,927 [2,808–3,768] | 0 |
| **Pressagio** | **25.4 [23.6–26.1]** | **73.2 [71.7–79.9]** | 629 [622–637] | **0** |
| ReadySet | 20.3 [19.3–20.4] | 121 [117–121] | 283 [231–326] | 3,436 [2,845–3,450] |

Pressagio halved the database CPU (−50 %), short of the −70 % target. ReadySet used less CPU and
served stale reads.

### Aurora: sysbench, Percona protocol

8 tables × 10 000 000 rows (~19 GB, larger than the writer's buffer cache), 64 threads, 1 200 s
per cell, simple query protocol with literal values. A stale checker (200 ops/s, 10 % writes on
`kv`) runs through the same system during each cell. ReadySet ran on clone 2. n = 3 unless noted.

| System | read-only QPS | read-only p50 ms | read-write QPS | read-write p50 ms | checker stale (ro / rw) |
|---|---|---|---|---|---|
| direct | 11,283 [10,738–11,474] | 80.0 [75.8–80.0] | 5,448 [5,254–5,495] | 215 [212–223] | 0 / 0 |
| **Pressagio** | **19,983 [14,364–20,223]** | **41.1 [40.4–57.9]** | **5,719 [5,644–5,760]** | 197 [197–200] | **0 / 0** |
| Pressagio, build before the simple-protocol fix (n = 2) | 567 [559–576] | 1,576 [1,562–1,590] | not run | | 0 / – |
| ReadySet | 13,472 [10,022–13,541] | 63.3 [63.3–81.5] | 8,323 [7,667–8,415] | 137 [137–140] | 10,111 [5,662–20,671] / 150,351 [120,430–199,368] |

- Read-only: +77 % throughput with a warm Edge cache (19,983 vs 11,283 QPS), with the writer at
  95.0 % CPU against 99.5 %. The lowest repetition (14,364 QPS) is still above direct.
- Read-write: +5 % (5,719 vs 5,448 QPS), within the spread of a 64-thread, I/O-bound run; the
  writer is saturated (98–99 % CPU) either way.
- ReadySet has the highest read-write throughput and returned stale reads to the checker for
  120 430–199 368 of ~210 000 checked reads per read-write cell.

### Aurora: BenchBase YCSB

On clone 1, one repetition per system (n = 1), Edges restarted cold before each Pressagio cell,
the build with the pgjdbc fix (section 4). Latency in µs.

| Workload | System | txn/s | p50 | p99 | writer CPU % | Edge hit % at end |
|---|---|---|---|---|---|---|
| A (50 % updates) | direct | 3,001 | 4,611 | 23,142 | 94.1 | – |
| A (50 % updates) | **Pressagio** | **1,760** | 6,759 | 39,541 | 94.0 | 45.1 |
| B (5 % updates) | direct | 9,624 | 1,156 | 7,398 | 98.1 | – |
| B (5 % updates) | **Pressagio** | **11,856** | **627** | 12,962 | 90.5 | – |
| C (read-only) | direct | 17,670 | 791 | 3,348 | 96.8 | – |
| C (read-only) | **Pressagio** | **22,196** | **644** | **1,389** | **23.3** | – |

- YCSB-A, write-heavy: Pressagio is **41 % slower** (1,760 vs 3,001 txn/s) with worse
  latency at every percentile. Half of the operations are updates, each paying the Gate's
  announcement, and the hit rate stays at 45 %.
- YCSB-B: +23 % throughput and a lower median, but the p99 is **worse** (12,962 vs 7,398 µs).
- YCSB-C: +26 % throughput, lower p50 and p99, and the writer at 23.3 % CPU instead of 96.8 %.
- ReadySet, Redis, pgpool-II and pg_doorman were not run under YCSB (30 min per cell, budget).

### Aurora: chaos with a writer reboot

`aws rds reboot-db-instance` 90 s into a 2 000 ops/s checker run through both Edges, writes
through the Edges and the Gate (`aurora/chaos/`). The writer was back after ~55 s; the Gate
exited on its lost control connection and was restarted once by its supervisor.

| Checked reads | stale | future | errors | read p50 µs | read p99 µs |
|---|---|---|---|---|---|
| 782,167 | 0 | 0 | 16,825 | 248 | 1,327 |

The errors are the requests made while the writer was down.

### Supabase: read latency

Open loop, 300 ops/s, 3 connections, Zipf 0.99, 30 s warm-up and 60 s measured, n = 3. µs.

| Writes | System | read p50 | read p99 | write p50 | stale | p50 vs direct |
|---|---|---|---|---|---|---|
| 1 % | direct | 1,038 [1,033–1,725] | 2,752 [2,548–2,773] | 2,961 [2,941–3,873] | 0 | 1.00× |
| 1 % | **Pressagio** | **82.4 [81.4–87]** | 2,851 [126–3,045] | 6,746 [6,459–6,836] | **0** | **12.59×** |
| 1 % | Redis, app invalidation | 79.9 [79.4–80.9] | 2,933 [2,927–3,183] | 2,998 [2,159–3,639] | 0 | 12.99× |
| 1 % | Redis, TTL 1 s | 2,435 [1,856–2,449] | 2,951 [2,632–4,940] | 2,845 [2,107–2,912] | 366 [207–411] | 0.43× |
| 20 % | direct | 1,048 [936–1,998] | 2,294 [1,401–2,476] | 2,783 [2,708–2,877] | 0 | 1.00× |
| 20 % | **Pressagio** | **83.5 [82.9–85]** | 2,826 [2,769–2,951] | 6,402 [6,140–6,636] | **0** | **12.55×** |
| 20 % | Redis, app invalidation | 89.6 [89.6–94.2] | 2,306 [2,140–2,906] | 2,966 [2,775–3,013] | 0 | 11.70× |
| 20 % | Redis, TTL 1 s | 1,893 [1,137–1,967] | 2,372 [1,522–2,435] | 2,712 [2,687–2,843] | 2,655 [2,554–2,659] | 0.55× |

- The median read is 12.6× faster than direct; the p99 is not better (0.97× and 0.81× of
  direct), so both p99 targets were missed.
- Writes cost +128 % and +130 %: each write takes the extra hop through the Gate and waits for
  its announcement.

### Supabase: HTTP endpoint

Same application as on Aurora, k6 at 50 requests/s (the connection cap), n = 3. ms.

| System | p50 | p99 | p50 vs direct |
|---|---|---|---|
| direct | 14.7 [7.92–15.9] | 16.9 [9.56–17.7] | 1.00× |
| **Pressagio** | **1.08 [1.06–1.13]** | **8.61 [7.47–10.3]** | **13.59×** |

### Supabase: sysbench

Small scale: **4 tables × 100 000 rows** (cut from 8 tables to stay under the free tier's
500 MB disk limit, before any Supabase sysbench cell ran), 3 threads, 300 s per cell, otherwise
the Percona options; a 50 ops/s stale checker runs alongside. n = 3.

| System | read-only QPS | read-write QPS | checker stale |
|---|---|---|---|
| direct | 1,433 [1,406–1,436] | 1,262 [1,237–1,263] | 0 |
| **Pressagio** | **5,630 [5,044–5,798]** | **1,069 [1,056–1,144]** | **0** |

Read-only is 3.9× faster. Read-write is **15 % slower** (1,069 vs 1,262 QPS).

### Supabase: chaos with process kills

Three runs of 300 s, checker at 300 ops/s on 2 connections (reads through both Edges, writes
through the Edges and the Gate): `kill -9` of one Edge at 40 s (restart 10 s later), `kill -9` of
the Gate at 100 s (restart 6 s later), `SIGSTOP` of the other Edge for 5 s at 160 s, `kill -9` of
that Edge at 220 s (restart 10 s later). Logs: `supabase/chaos/`.

| Run | checked reads | stale | future | errors |
|---|---|---|---|---|
| 1 | 80,581 | 0 | 0 | 4013 |
| 2 | 80,561 | 0 | 0 | 4009 |
| 3 | 80,556 | 0 | 0 | 3998 |

### Efficiency on Aurora

Database cost attributed by CPU seconds (db.r7g.large I/O-Optimized at 0.359 $/h for 2 vCPU);
the cache tier is the extra machine a system needs (the Gate's c7g.large for Pressagio, the
ReadySet machine), at list price.

| Workload | System | DB CPU-s per 1 000 reads | Aurora $ per million reads | cache tier $ per million reads |
|---|---|---|---|---|
| database CPU at equal load | direct | 0.129 | 0.0064 | 0.0000 |
| database CPU at equal load | Pressagio | 0.064 | 0.0032 | 0.0025 |
| database CPU at equal load | ReadySet | 0.051 | 0.0026 | 0.0051 |

| sysbench | System | QPS | (Aurora + cache machine) $/h | $ per million queries |
|---|---|---|---|---|
| read-only | direct | 11,283 | 0.3590 | 0.0088 |
| read-only | Pressagio | 19,983 | 0.4315 | 0.0060 |
| read-only | ReadySet | 13,472 | 0.5040 | 0.0104 |
| read-write | direct | 5,448 | 0.3590 | 0.0183 |
| read-write | Pressagio | 5,719 | 0.4315 | 0.0210 |
| read-write | ReadySet | 8,323 | 0.5040 | 0.0168 |

Supabase exposes no instance CPU for a shared project, so its efficiency was not measured.

### Stale reads, all managed-database cells

0 stale and 0 future reads in every Pressagio cell: 9,414,077 checked reads on Aurora
(including the writer reboot) and 459,415 on Supabase (including the kill runs).

## 4. Bugs found by the benchmarks

Both were found during the managed-database run, fixed, and the affected cells were re-run. The
cells measured before each fix are kept and labelled in the results.

### Simple-protocol literal analysis and `bpchar` columns (commit 6f39e75)

With the simple query protocol (`--db-ps-mode=disable`, required by the Percona protocol), the
Edge analyzed every literal SQL text as a new statement and refused `bpchar` result columns (the
latter also hit prepared statements). Almost every fill was rejected and the Edge's miss path
capped at about 510 QPS whatever the client thread count (prepared statements on the same path:
9 165 QPS). Correctness was not affected: refused reads went to the database. Details:
`aurora/diagnostics/simple-protocol.md`.

| Measurement | Before the fix | After the fix |
|---|---|---|
| sysbench read-only, Aurora, 64 threads (QPS) | **567 [559–576]**, n = 2 | **19,983 [14,364–20,223]**, n = 3 |
| oltp_read_only through the Edge at 1 / 8 / 64 threads (QPS) | flat ~530 | 986 / 6 035 / 8 784 |
| single-session point query through the Gate | 1.81 ms | 0.16–0.40 ms (direct 0.07–0.11 ms) |
| `fill_rejected` | almost every fill | 0 |

### pgjdbc row description on a cache hit (commit 13e63a8)

pgjdbc switches to a named statement on the 5th execution (Parse, Bind, Describe portal). When
that execution was a cache hit, the Edge recorded the statement without a row description;
pgjdbc never describes it again, so every later miss of that statement was refused for the rest
of the connection. Correctness was not affected.

| YCSB-C on clone 1 (n = 1) | Before the fix | After the fix |
|---|---|---|
| fills refused (`fill_rejected_types`) | 978,388 of 5,297,735 (18.5 %) | 0 |
| txn/s | 23,185 | 22,196 |
| p50 / p99 µs | 610 / 1,370 | 644 / 1,389 |
| hit rate, 60 s check from cold | 63.5 % | 84.2 % |

The throughput of the two single runs differs by 4 %, within run-to-run variation; the fix
matters for every other pgjdbc workload, where a refused statement stays refused.

## 5. Self-managed PostgreSQL 18 on AWS, emulated network delay

Three Graviton machines in one AZ of us-west-2: `db` (c7g.2xlarge: PostgreSQL 18, the Gate,
pg_doorman, pgpool-II), `app` (c7g.xlarge: two Edges, Redis, the endpoint application, and the
load client, which runs next to the Edge as an application would) and `load` (c7g.xlarge: k6 and
the chaos checker). The round trip was added with `tc netem` on the ingress of `db` and `app`,
half on each side. Single runs, except three repetitions at 1 ms. Source:
`bench/results/aws-official/run-20261204T020842Z/summary.md` (raw JSON, k6 summaries, ping and
netem records next to it).

Read latency, 2 000 ops/s, 1 % writes, Zipf 0.99, run 1 (µs):

| Round trip | direct p50 | Pressagio p50 | Pressagio p99 | Redis TTL stale | Pressagio stale |
|---|---|---|---|---|---|
| 0 | 139.3 | 88.1 | 319.5 | 5318 | 0 |
| 0.2 ms | 352.3 | 86.5 | 539.1 | 5187 | 0 |
| 0.5 ms | 647.2 | 90.1 | 839.2 | 5040 | 0 |
| 1 ms | 1155.1 | 87.6 | 1327.1 | 5037 | 0 |
| 2 ms | 2158.6 | 87.0 | 2320.4 | 4741 | 0 |
| 5 ms | 5156.9 | 87.0 | 5341.2 | 5165 | 0 |
| 50 ms | 50200.6 | 96.8 | 50364.4 | 5014 | 0 |

The median read does not depend on the round trip; the p99 does, because misses and waits go to
the database. The Edge hit ratio at the end of these first runs was 70–72 %; in repetitions 2
and 3 at 1 ms it was 98.8 % and the p99 fell to 148.0 and 136.2 µs. At 0 delay the gain is only
1.6× (88.1 vs 139.3 µs) while writes still pay the Gate (write p50 3833.9 vs 1232.9 µs).

HTTP endpoint (8 queries per request, k6 at 300 requests/s; ms):

| Round trip | direct p50 | Gate only p50 | Pressagio p50 | Pressagio p99 |
|---|---|---|---|---|
| 0 | 1.47 | 1.77 | 1.11 | 4.15 |
| 1 ms | 9.74 | 10.09 | 1.16 | 5.17 |
| 5 ms | 41.95 | 42.28 | 1.18 | 16.79 |

Lead sweep at 1 ms (1 000 ops/s, 20 % writes): with the lead (`L`, ticks of 250 µs) below the
round trip, the Edge could not prove entries current in time and every read waited and then
missed. Read p50 was 6770.7, 6557.7, 6598.7 and 6561.8 µs at `L` = 0, 1, 2 and 4 (0 % hits), against
1172.5 µs direct; at `L` = 8 and 16 it was 114.2 and 109.6 µs (52 % hits), with write p50 4644.9
and 6475.8 µs against 2189.3 µs direct. This is the finding behind the wait-or-go rule
(docs/DESIGN-DECISIONS.md): a read now waits only while the expected wait is cheaper than a fill.

Chaos at 0.5 ms: a 40 min closed-loop checker run (64 connections, Zipf 1.1, 5 % writes) with
the fault injector running: 60,419,752 checked reads, 0 stale, 0 future, 502,492 errors from
the injected faults (`chaos/checker.json`).

## 6. Local runs

Apple-silicon laptop, PostgreSQL 18 in Docker under Colima, binaries native, single runs unless
stated. These show behaviour and orders of magnitude, not production numbers: everything shares
one machine.

### Chaos, one Gate and two Edges

`pressagio-bench chaos` (section 9) with 30 ppm of dropped stream frames, which forces gap
detection and resync. Reads through both Edges, writes through both Edges and the Gate (so reads
follow writes made through the other Edge), closed loop, 48 connections, 1 000 keys, Zipf 1.1,
5 % writes, one fault every 2–8 s. `bench/results/local-chaos-single-gate/`:

| | |
|---|---|
| checked reads | **99,314,790** |
| stale / future reads | **0 / 0** |
| writes | 5,209,158 |
| duration | 4 306 s |
| client errors | 739,272 (connections cut by the faults) |
| faults | 763: `SIGSTOP` of the Gate or an Edge (0.05–3 s), `kill -9` and restart of the Gate (new epoch) or of an Edge (joins mid-stream), `kill -9` of both Edges, DDL through the Gate, DDL inside a write transaction |
| Edge counters (lower bounds, summed across restarts) | 58.6 M hits, 32.6 M fills, 30.4 M misses on a touched key, 2 155 resyncs, 1 503 dropped frames, 10 620 misses while fenced |

The same check on the binaries after the optimization pass: 10,142,572 checked reads, 0 stale,
0 future (`local-optimization/chaos-checker.json`).

### Quorum of announcers

Three announcers (`PRESSAGIO_ROLE=sequencer PRESSAGIO_ANNOUNCERS=quorum PRESSAGIO_LANE=0|1|2`,
each restarted in its lane by a supervisor), two stateless Gates linked to all three (a `COMMIT`
is forwarded after 2 of 3 releases), two Edges subscribed to all three (a read is served when it
is current in 2 lanes), lease 500 ms, 48 connections, Zipf 1.1, 5 % writes. One announcer at a
time is hit every 2–6 s: `kill -9` or `SIGSTOP` for 0.05–1.5 s.

| Run | checked reads | stale / future | errors | Results |
|---|---|---|---|---|
| kills and pauses | 10,098,606 | 0 / 0 | 5,856 | `local-quorum-chaos/` |
| kills and pauses, earlier build | 9,998,972 | 0 / 0 | 4,608 | `local-quorum-chaos-first-run/` |
| kills, pauses and a live membership change every 6th fault | 10,097,693 | 0 / 0 | 5,470 | `local-quorum-chaos-with-replacement/` |
| one live replacement under load, no faults | 1,642,191 | 0 / 0 | 0 | `local-quorum-replace/` |
| drafts, backpacks and a wall-clock-bounded Edge across a replacement | 1,002,392 | 0 / 0 | 0 | `local-quorum-compat/` |

Errors are statements refused while a lane was going down; each fails closed (no `COMMIT`
forwarded without 2 releases). In the run with membership changes the longest gap between
acknowledged writes was 1 426 ms, during a `SIGSTOP` of about the same length; in the single
replacement it was 29 ms.

### Read latency and endpoint by injected delay

Same checker and systems as above, toxiproxy delay, 2 000 ops/s, 1 % writes, 10 000 keys
(`local-read-latency/summary.md`; µs):

| Delay | direct p50 | Pressagio p50 | Pressagio hit % | Redis TTL stale | pgpool-II stale |
|---|---|---|---|---|---|
| 0 | 310.3 | 41.5 | 85.4 | 4403 | 17691 |
| 1 ms | 1324.0 | 30.2 | 85.3 | 4087 | 15384 |
| 5 ms | 5328.9 | 11436.0 | 0.0 | 3911 | 11980 |

At 5 ms the default lead (8 ticks, 2 ms) was shorter than the delay and every read waited and
missed: the same effect as the AWS lead sweep. Endpoint, k6 at 200 requests/s
(`local-endpoint/`; ms): direct 2.61 / 15.06 / 47.21 and Pressagio 0.54 / 0.50 / 94.93 at the
median for 0 / 1 / 5 ms.

### Far regions and drafts

A far Edge reaches the Gate and a certifier Edge through toxiproxy; a request reads 5 cached keys
(`local-far-edge-drafts/`). With a draft, the request is verified in one round trip to the
certifier instead of one per read:

| One way | through the Gate p50 ms | far Edge p50 ms | far Edge with draft p50 ms |
|---|---|---|---|
| 40 ms | 408.27 | 435.82 | **80.75** |

Without a draft the far Edge was slower than the Gate: with a 2 ms lead and a 40 ms stream delay
every read timed out waiting and then filled across the link.

With a regional Relay, a wall-clock bound and `kv` in a long-lead class (480 ticks = 120 ms), 60
± 20 ms each way (`local-regions/`): through the Gate p50 616.84 ms, far Edge 0.35 ms, far Edge
with draft 0.47 ms; the checker through the far Edge saw 1,000,185 reads, 0 stale, 0 future.

### Backpack on a cold cache

Sealed cache entries carried by the client to an Edge that never saw the user's keys, 1 ms one
way, lead 40 (`local-backpack-warm-start/backpack.jsonl`; ms):

| Variant | cold p50 | with backpack p50 | served from backpack |
|---|---|---|---|
| running standalone Edge (scale-out) | 16.599 | 0.297 | 100 of 100 |
| new pod of a node agent | 16.809 | 0.259 | 100 of 100 |
| freshly started standalone Edge | 16.874 | 17.363 | 0 of 100 |

A freshly started Edge cannot serve entries sealed before it started, by design. With the
default lead of 8 the backpack was slower than cold (44.958 and 45.126 ms,
`local-backpack-warm-start-lead8/`), the short-lead effect again.

### Fan-out to 10 000 simulated pods

One Sequencer, 2 Relays, 20 node agents each merging both Relays, 10 000 simulated pods reading
the agents' shared memory 100 times a second each, 1 000 writes/s through a stateless Gate
(`local-fanout-10k-edges/summary.txt`):

| | |
|---|---|
| visibility delay (newest heartbeat a pod sees) | p50 0.286 ms, p99 1.082 ms, p99.9 3.992 ms, p99.99 11.911 ms |
| checks | 994,787/s, hit ratio 0.991 |
| node agent CPU | 8.74 % average |
| Relay CPU / egress | 45.0 % and 44.8 %; 6.33 MB/s each |
| resyncs, merge gaps, Relay cuts | 0 |

Everything ran on one laptop; the p99.99 is the measuring process (10 000 tasks on about two
cores).

### Edge in the Node.js process

100 000 reads through the wrapped `pg.Client` answered in process, three runs, before the
optimization pass: p50 1.292 µs (`local-inprocess-latency/latency.jsonl`). Differential test of
the wrapped client against a direct connection: 80 000 results compared, 0 mismatches
(`local-inprocess-latency/diff-20000.txt`).

### First-touch announcement

pgbench, 4 clients, `BEGIN; UPDATE kv …; \sleep think; COMMIT` through one Gate, with the
first-touch announcement on and off (`local-first-touch/results2.txt`, second of two runs; ms):

| Think time | `COMMIT` on / off | tps on / off |
|---|---|---|
| 0 | 2.581 / 2.747 | 1273 / 1154 |
| 1 ms | 1.350 / 2.998 | 1290 / 776 |
| 2 ms | 1.114 / 3.300 | 865 / 580 |
| 5 ms | 1.529 / 4.129 | 443 / 329 |

### Optimization pass

A profiling-guided pass over the hot paths (hardware SHA-256, hashing the session context once
per change, seeded fast hashing for in-memory maps, an indexed counter table, less work per
request); no protocol rule changed. Tools and commands: [`PROFILING.md`](PROFILING.md). Raw
data: `local-optimization/`.

| Path | Before | After | Floor |
|---|---|---|---|
| Edge hit, 1 connection, p50 / p99 µs | 18.015 / 37.023 | 15.007 / 36.031 | 15.007 / 34.015 |
| Edge hit, 16 connections, ops/s | 182,162 | 212,988 | 218,625 |
| Edge hits per CPU second, 16 connections | 54,704 | 83,821 | |
| Edge hits/s on one saturated worker (2 runs) | 161,955 / 169,854 | 278,201 / 288,585 | |
| In process p50 ns (3 runs) | 1250 / 1250 / 1250 | 625 / 584 / 625 | |
| Gate passthrough, 1 connection, p50 µs | 224.127 | 222.079 | direct 203.007 |
| Open loop through the Edge, read p50 / p99 µs | 64.5 / 2662.4 | 60.4 / 2336.8 | |

Floor = the same client against `pressagio-bench fake-pg`, which does no work. An Edge hit over
a socket is now at the floor of the machine. BenchBase TATP, Twitter and YCSB through the Edge
showed no change beyond run-to-run noise (`local-optimization/benchbase.txt`): TATP, alternating
before and after, gave 5 023 / 6 341 / 5 928 txn/s before and 3 296 / 5 347 / 6 469 after.

### Model checking on AWS

The exhaustive Sequencer-handover model at `t_max = 40` did not fit in an r7g.4xlarge (128 GB):
the kernel's OOM killer stopped it (`aws-modelcheck/dmesg-oom.txt`). The reductions and the
case split that made the check complete are described in docs/PROOFS.md, "Reductions".

### Other topologies

Two topologies were exercised with the same checker without a results directory in this
repository: a Sequencer with a standby (lease handover and epoch fence) behind two stateless
Gates and two Relays, with `kill -9` and `SIGSTOP` of the active Sequencer; and the
differential test through Relays and node agents. They are not quoted with numbers here.

## 7. Costs

The managed-database run cost about **20.3 US$** of AWS (cap 44 US$; on-demand list prices,
Spot for the Supabase and clone rigs), itemised with its timeline in
[`bench/results/aws-real/COST.md`](../bench/results/aws-real/COST.md). About 5.3 US$ had been
spent before it, on the self-managed run and the model check. Supabase was the free tier
(0 US$). Every AWS resource was deleted at the end of the run.

## 8. Limitations

- YCSB ran once per system; the YCSB conclusions rest on single 20-minute cells.
- The netem run (section 5) and most local runs are single runs.
- Supabase is a shared, multi-tenant service reached through a pooler; its latency varied
  between repetitions more than Aurora's (direct read p50 1.0–1.7 ms at the same load), and the
  connection cap forced 3-connection cells and a 4-table sysbench.
- On Supabase, the stale checker of the direct sysbench cells shared the 4-connection pool with
  sysbench and checked only ~350 reads per cell (direct reads cannot be stale).
- ReadySet needs `--cdc-db-url` and `--cache-mode deep` for these queries, cannot cache
  sysbench's `SUM(k)` range query (it is proxied), and was OOM-killed twice on 8 GB before it was
  moved to a 32 GB machine; its sysbench cells ran on clone 2.
- The per-process resource logs of the first Aurora rig (read latency, endpoint, database CPU)
  were lost when the machines self-terminated during an AWS-session gap; the database-side data
  of those cells is complete.
- pgpool-II and pg_doorman were not run on Supabase, and Redis, pgpool-II and pg_doorman were
  not run under sysbench or YCSB.
- Local numbers share one laptop between the database, the proxies and the load generator.

## 9. Reproducing the measurements

### Development database and binaries

```sh
docker compose -f deploy/dev/compose.yml up -d postgres      # PostgreSQL 18 on 127.0.0.1:55432
export PGPASSWORD=pressagio
psql -h 127.0.0.1 -p 55432 -U postgres -d bench -f sql/install.sql
cargo build --release --workspace
cargo build --release --workspace --features chaos --target-dir target/chaos   # fault injection
```

### Gate and Edge

```sh
PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"
PRESSAGIO_UPSTREAM=127.0.0.1:55432 PRESSAGIO_CONTROL_URL="$PG" \
  PRESSAGIO_GATE_LISTEN=127.0.0.1:6543 PRESSAGIO_STREAM_LISTEN=127.0.0.1:7432 \
  PRESSAGIO_GATE_METRICS=127.0.0.1:9187 target/release/pressagio-gate &
PRESSAGIO_EDGE_LISTEN=127.0.0.1:6432 PRESSAGIO_EDGE_METRICS=127.0.0.1:9188 \
  PRESSAGIO_GATE=127.0.0.1:6543 PRESSAGIO_STREAM=127.0.0.1:7432 target/release/pressagio-edge &
```

On a managed database, `PRESSAGIO_UPSTREAM` and `PRESSAGIO_CONTROL_URL` point at the database
endpoint, the Gate runs on its own machine in the database's AZ, and the Edge runs next to the
application with `PRESSAGIO_GATE` and `PRESSAGIO_STREAM` pointing at the Gate.

### Differential test

```sh
target/release/pressagio-bench setup --url "host=127.0.0.1 port=6543 user=postgres password=pressagio dbname=bench" --keys 1000
target/release/pressagio-bench diff --steps 3000 \
  --edge   "host=127.0.0.1 port=6432 user=postgres password=pressagio dbname=bench" \
  --direct "host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"
```

### Chaos

Stop any Gate or Edge started above (the chaos command uses the same ports), then:

```sh
target/chaos/release/pressagio-bench chaos --max-reads 100000000 --out target/chaos-run
```

It starts a Gate and two Edges from the directory of the `pressagio-bench` binary, loads 1 000
keys, runs the checker (48 connections, Zipf 1.1, 5 % writes) and injects a fault every 2–8 s
until `--max-reads` reads or `--duration` seconds; `--drop-ppm` sets the rate of dropped stream
frames (default 30; needs the `chaos` build). Output: `checker.json`, `events.log`,
`edge-totals.txt` and the three process logs. The exit code is 1 on any stale or future read.

### Read latency

One cell, run from the application machine. Pressagio reads through the Edge and writes through
the Gate; every other system reads and writes through its own URL on a database without
Pressagio's objects (`setup --no-track`):

```sh
target/release/pressagio-bench setup --url "$GATE_URL" --keys 100000
target/release/pressagio-bench run --read-url "$EDGE_URL" --write-url "$GATE_URL" \
  --rate 2000 --conns 32 --keys 100000 --dist zipf:0.99 --write-ratio 0.01 \
  --warmup 30 --duration 60 --metrics EDGE_HOST:9188,GATE_HOST:9187 \
  --label "read-latency pressagio writes=0.01 run 1" --out pressagio-wr0.01-r1.json

target/release/pressagio-bench run --read-url "$DIRECT_URL" --write-url "$DIRECT_URL" \
  --rate 2000 --conns 32 --keys 100000 --dist zipf:0.99 --write-ratio 0.01 --warmup 30 --duration 60 \
  --out direct-wr0.01-r1.json
# Redis with invalidation: add --redis redis://127.0.0.1:6379 --ttl-ms 60000
# Redis with a TTL:        add --redis redis://127.0.0.1:6379 --ttl-ms 1000 --redis-ttl-only
# pgpool-II, pg_doorman, ReadySet: point --read-url and --write-url at them
```

Use `--write-ratio 0.2` for the 20 % cells. The database-CPU cells use `--rate 8000 --conns 64`
and `--duration 240`. pgpool-II ran with `memory_cache_enabled = on`, `memqcache_method = shmem`,
`memqcache_total_size = 256MB`, `memqcache_expire = 0` and `num_init_children` = 2 × connections
+ 16; ReadySet with `--cache-mode deep --cdc-db-url <database URL>` (image
`readysettech/readyset`), after `CREATE CACHE` for each query.

### HTTP endpoint

The application (Fastify and node-postgres, pool 32) creates eight tables (`plans`, `tenants`,
`features`, `users`, `sessions`, `permissions`, `items`, `settings`; 5 plans, 100 tenants, 2 000
users and sessions, 6 000 permissions, 5 000 items, 1 000 settings), tracks them through the Gate
(`SELECT pressagio.track('<table>')`), and serves `GET /dashboard/:sid` (the 8 sequential
queries) and `POST /items/:id` (`UPDATE items SET ver = ver + 1, updated_at = now() WHERE id =
$1`). k6 runs a `constant-arrival-rate` scenario at 300 requests/s with 2 % `POST`s, 30 s
warm-up, then 60 s measured, against the application started with `DATABASE_URL` pointing at
the database, the Gate or the Edge.

### sysbench, Percona protocol

```sh
sysbench oltp_read_only --db-driver=pgsql --pgsql-host=HOST --pgsql-port=PORT \
  --pgsql-user=postgres --pgsql-password=... --pgsql-db=DB \
  --tables=8 --table_size=10000000 prepare      # once, directly on the database
sysbench oltp_read_only --db-driver=pgsql --pgsql-host=HOST --pgsql-port=PORT \
  --pgsql-user=postgres --pgsql-password=... --pgsql-db=DB \
  --db-ps-mode=disable --skip_trx=on --tables=8 --table_size=10000000 \
  --threads=64 --time=1200 --report-interval=1 --histogram=on run
```

Same for `oltp_read_write`. For Pressagio, track `sbtest1`..`sbtest8` through the Gate and point
sysbench at the Edge. During each cell, a stale checker runs through the same system:
`pressagio-bench run --rate 200 --conns 4 --keys 1000 --write-ratio 0.1`. Supabase:
`--tables=4 --table_size=100000 --threads=3 --time=300`.

### BenchBase YCSB

BenchBase built from source (`postgres` profile), `config/postgres/sample_ycsb_config.xml` with:
JDBC URL `jdbc:postgresql://HOST:PORT/DB?sslmode=disable&ApplicationName=ycsb&reWriteBatchedInserts=true`,
`TRANSACTION_READ_COMMITTED`, `batchsize` 128, `scalefactor` 1000, `terminals` 16, a warm-up of
600 s and a measured `time` of 1200 s, and weights (ReadRecord, InsertRecord, ScanRecord,
UpdateRecord, DeleteRecord, ReadModifyWriteRecord) A = `50,0,0,50,0,0`, B = `95,0,0,5,0,0`,
C = `100,0,0,0,0,0`. Load once with `--create=true --load=true`, then run each workload with
`--execute=true`. For Pressagio, track `usertable` through the Gate and point the URL at the
Edge. The configurations of the measured cells are in `bench/results/aws-real/aurora/ycsb-*/`.

### Netem delay (section 5)

On the database and application machines, half the round trip on the ingress of each, filtered
on the peer's address:

```sh
sudo modprobe ifb && sudo ip link add ifb0 type ifb && sudo ip link set ifb0 up
sudo tc qdisc add dev ens5 handle ffff: ingress
sudo tc filter add dev ens5 parent ffff: protocol ip u32 match ip src PEER_IP flowid 1:1 \
  action mirred egress redirect dev ifb0
sudo tc qdisc add dev ifb0 root netem delay 0.5ms        # half of a 1 ms round trip
```
