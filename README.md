<div align="center">

# Pressagio

### PostgreSQL reads at microsecond scale. Stale reads as a protocol violation.

**Pressagio is a strictly consistent PostgreSQL result cache.** It speaks the PostgreSQL wire
protocol, lives next to your application, and serves a cached result only when the protocol can
prove that the result is still current. If it cannot prove freshness, it falls back to
PostgreSQL. Uncertainty costs latency — never correctness.

<p>
  <a href="https://github.com/leofmarciano/pgpressagio/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/leofmarciano/pgpressagio/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://github.com/leofmarciano/pgpressagio/releases/latest"><img alt="Latest release" src="https://img.shields.io/github/v/release/leofmarciano/pgpressagio?sort=semver"></a>
  <a href="LICENSE"><img alt="License: Apache 2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
  <a href="#development"><img alt="Rust 1.90+" src="https://img.shields.io/badge/rust-1.90%2B-orange.svg"></a>
  <a href="docs/COMPATIBILITY.md"><img alt="PostgreSQL 16+" src="https://img.shields.io/badge/postgresql-16%2B-336791.svg"></a>
  <a href="#kubernetes-deployment"><img alt="Kubernetes Kustomize" src="https://img.shields.io/badge/kubernetes-kustomize-326ce5.svg"></a>
  <a href="#correctness-is-the-product"><img alt="0 stale reads in 200M+ checks" src="https://img.shields.io/badge/stale%20reads-0%20in%20200M%2B%20checks-brightgreen.svg"></a>
</p>

<sub>An open-source infrastructure project by <strong>Marciano Theory SI</strong>.</sub>

<sub><strong>Status:</strong> 0.1.0, first public release, experimental. See <a href="#project-status">Project status</a> and the <a href="CHANGELOG.md">changelog</a>.</sub>

<table>
  <tr>
    <td align="center"><h2>0</h2><sub>stale reads<br>200M+ checked reads</sub></td>
    <td align="center"><h2>4.57×</h2><sub>faster Aurora<br>read p50</sub></td>
    <td align="center"><h2>12.59×</h2><sub>faster Supabase<br>read p50</sub></td>
    <td align="center"><h2>+77%</h2><sub>sysbench<br>read-only QPS</sub></td>
    <td align="center"><h2>−50%</h2><sub>Aurora CPU<br>at equal load</sub></td>
  </tr>
</table>

[Benchmarks](#benchmark-highlights) · [How it works](#how-it-works) ·
[Quick start](#quick-start) · [Kubernetes](#kubernetes-deployment) ·
[Documentation](#documentation)

</div>

---

## Why Pressagio exists

Every application cache makes the same uncomfortable choice:

- a TTL is simple, fast and wrong for the length of the TTL;
- application invalidation is fast until one code path forgets or races the invalidation;
- replicas offload reads but lag behind the primary;
- direct PostgreSQL is correct, but every read pays the network.

Pressagio removes the correctness compromise. Writes are announced **before** they become
visible; reads are answered locally only while the write stream proves that nothing touching
their footprint can have changed. The result is a cache with the operational shape of a sidecar
and the safety discipline of a consensus protocol.

> **The cache does not guess. It proves — or it goes to PostgreSQL.**

## Benchmark highlights

Measured on AWS `us-west-2` against managed PostgreSQL 17 services: Amazon Aurora PostgreSQL
17.11 and Supabase PostgreSQL 17.12. Numbers are medians of three repetitions unless noted;
the load generators are open-loop and freshness is checked online. Complete methodology,
limitations, missed targets, raw artifacts and reproduction commands are in
[`docs/BENCH.md`](docs/BENCH.md) and
[`bench/results/aws-real/REPORT.md`](bench/results/aws-real/REPORT.md). The managed run cost
about US$20.30 of AWS, itemized in [`bench/results/aws-real/COST.md`](bench/results/aws-real/COST.md).

| Benchmark | Direct PostgreSQL | Pressagio | Result |
|---|---:|---:|---:|
| Aurora point-read p50, 1% writes | 379 µs | **82.9 µs** | **4.57× faster** |
| Supabase point-read p50, 1% writes | 1,038 µs | **82.4 µs** | **12.59× faster** |
| Aurora HTTP endpoint p50, 8 queries/request | 3.24 ms | **1.10 ms** | **2.94× faster** |
| Supabase HTTP endpoint p50, 8 queries/request | 14.7 ms | **1.08 ms** | **13.59× faster** |
| Aurora sysbench read-only, 64 threads | 11,283 QPS | **19,983 QPS** | **+77% throughput** |
| Aurora BenchBase YCSB-C | 17,670 txn/s | **22,196 txn/s** | **+26% throughput** |
| Aurora writer CPU during YCSB-C | 96.8% | **23.3%** | **73.5 points lower** |
| Aurora CPU at equal offered load, 8,000 ops/s | 51.0% | **25.4%** | **−50% database CPU** |
| Node.js in-process read p50 | — | **1.78 µs** | microsecond reads |
| Stale reads in managed-database cells | — | **0 in 9,414,077 Aurora checks and 459,415 Supabase checks** | zero observed |

### All managed-database results

Every Pressagio cell of the managed-database run, against the same load sent directly to the
database. Medians of three repetitions; BenchBase YCSB cells are single runs. Point-read cells
run open loop with Zipf 0.99 keys, at 2,000 ops/s on Aurora and 300 ops/s on Supabase. Full
tables, including p90, p99.9 and the database counters of every cell:
[`bench/results/aws-real/REPORT.md`](bench/results/aws-real/REPORT.md).

**Amazon Aurora PostgreSQL 17.11** (`db.r7g.large`, I/O-Optimized)

| Benchmark | Direct PostgreSQL | Pressagio | Result |
|---|---:|---:|---:|
| Point-read p50, 1% writes | 379 µs | **82.9 µs** | **4.57× faster** |
| Point-read p99, 1% writes | 1,625 µs | **217 µs** | **7.50× faster** |
| Write p50, 1% writes | 2,257 µs | 3,856 µs | +71% |
| Write p99, 1% writes | 6,734 µs | 8,290 µs | +23% |
| Point-read p50, 20% writes | 398 µs | **88.6 µs** | **4.50× faster** |
| Point-read p99, 20% writes | 2,499 µs | **1,120 µs** | **2.23× faster** |
| Write p50, 20% writes | 2,122 µs | 4,190 µs | +97% |
| Write p99, 20% writes | 8,823 µs | 15,180 µs | +72% |
| HTTP endpoint p50, 8 queries/request | 3.24 ms | **1.10 ms** | **2.94× faster** |
| HTTP endpoint p99, 8 queries/request | 22.9 ms | **4.49 ms** | **5.10× faster** |
| Database CPU at 8,000 ops/s | 51.0% | **25.4%** | **−50%** |
| sysbench `oltp_read_only`, 64 threads | 11,283 QPS | **19,983 QPS** | **+77%** |
| sysbench `oltp_read_write`, 64 threads | 5,448 QPS | **5,719 QPS** | **+5%** |
| BenchBase YCSB-A, 50% updates | 3,001 txn/s | 1,760 txn/s | −41% |
| BenchBase YCSB-B, 5% updates | 9,624 txn/s | **11,856 txn/s** | **+23%** |
| BenchBase YCSB-C, read-only | 17,670 txn/s | **22,196 txn/s** | **+26%** |
| Writer CPU during YCSB-C | 96.8% | **23.3%** | **73.5 points lower** |
| Writer reboot under the stale-read checker | — | **782,167 checked reads, 0 stale** | zero observed |

What the slower rows buy:

- **Writes are slower because Pressagio refuses to serve a stale read.** Before `COMMIT` is
  released, the Gate makes the write's footprint known to every Edge. That is what keeps every
  cached read current. In the same run, ReadySet and Redis with a 1 s TTL wrote at about direct
  speed and paid in correctness instead. ReadySet served 67 and 987 stale reads per cell at 1%
  and 20% writes, and Redis 11,884 and 37,926. pgpool-II's query cache was slower on writes
  (1.28 s p50 at 20% writes) and still served 29,664 and 60,377 stale reads. Pressagio served
  none. The tail cost is smaller than the median one: write p99 rose 23% at 1% writes.
- **YCSB-A is the workload Pressagio is not built for.** Half of its operations update
  Zipf-hot keys, and its 16 terminals run in closed loop. Every terminal waits for its update
  before sending the next request, and the updates keep invalidating the entries the reads would
  hit (45.1% hit rate). On the same cluster, YCSB-B, with 5% updates, gained 23% throughput and
  YCSB-C gained 26% while the writer dropped from 96.8% to 23.3% CPU.
  sysbench `oltp_read_write`, whose transactions also write, still came out 5% ahead.

**Supabase PostgreSQL 17.12** (shared project, through its Supavisor session pooler)

| Benchmark | Direct PostgreSQL | Pressagio | Result |
|---|---:|---:|---:|
| Point-read p50, 1% writes | 1,038 µs | **82.4 µs** | **12.59× faster** |
| Point-read p99, 1% writes | 2,752 µs | 2,851 µs | 4% slower |
| Write p50, 1% writes | 2,961 µs | 6,746 µs | +128% |
| Point-read p50, 20% writes | 1,048 µs | **83.5 µs** | **12.55× faster** |
| Point-read p99, 20% writes | 2,294 µs | 2,826 µs | 23% slower |
| Write p50, 20% writes | 2,783 µs | 6,402 µs | +130% |
| HTTP endpoint p50, 8 queries/request | 14.7 ms | **1.08 ms** | **13.59× faster** |
| HTTP endpoint p99, 8 queries/request | 16.9 ms | **8.61 ms** | **1.97× faster** |
| sysbench `oltp_read_only`, 3 threads, 4 × 100,000 rows | 1,433 QPS | **5,630 QPS** | **3.93× throughput** |
| sysbench `oltp_read_write`, 3 threads, 4 × 100,000 rows | 1,262 QPS | 1,069 QPS | −15% |
| Edge and Gate kills under the stale-read checker, 3 runs | — | **241,698 checked reads, 0 stale** | zero observed |

What the slower rows mean:

- **Read p99 measures cache misses, not the cached path.** The Supabase cells ended at 92.9% and
  93.8% cache hits (99.1% on Aurora). The slowest 1% of reads were misses, and a miss pays the
  same pooler round trip as a direct read. The repetition with the warmest cache had a read p99
  of 126 µs, against a direct median of 2,752 µs. Redis with application invalidation, also a
  cache, showed the same p99 (2,933 µs). The HTTP endpoint, which ended at a 99.7% hit rate, had
  a p99 1.97× better than direct.
- **Writes cross the Supavisor pooler at least twice.** A write through the Gate makes at least
  two round trips to the database: the statement and its footprint, then `COMMIT` after the
  announcement. On Supabase, each round trip goes through a shared, multi-tenant pooler whose
  latency varies between repetitions (direct read p50 1.0–1.7 ms at the same load). That write
  cost is what kept all 459,415 reads checked on Supabase at 0 stale.
- **sysbench `oltp_read_write` ran on three connections.** Supavisor caps a project at 15
  session-mode client connections, so these cells ran 3 client threads in closed loop. Each
  transaction's write wait then lowers throughput directly. At the same scale and connection
  count, read-only sysbench reached 3.93× the direct throughput through Pressagio.

### Correctness under the same workload

Speed is easy when correctness is optional. This table is the interesting one: the same
open-loop workload, the same online stale-read checker, Aurora PostgreSQL, 1% and 20% writes.

| System | Read p50, 1% writes | Stale reads/cell, 1% writes | Stale reads/cell, 20% writes |
|---|---:|---:|---:|
| **Pressagio** | **82.9 µs** | **0** | **0** |
| Redis, application invalidation | 74.8 µs | 0 | 29 |
| ReadySet | 130 µs | 67 | 987 |
| Redis, 1 s TTL | 444 µs | 11,884 | 37,926 |
| pgpool-II query cache | 622 µs | 29,664 | 60,377 |
| PostgreSQL directly | 379 µs | 0 | 0 |

Under sysbench, ReadySet returned 5,662–20,671 stale reads per read-only cell and
120,430–199,368 stale reads out of roughly 210,000 checked reads per read-write cell.
Pressagio returned none.

### Distance stops dominating read latency

Self-managed PostgreSQL 18 on AWS, network delay injected with `tc netem`, 2,000 ops/s,
1% writes, Zipf 0.99, single runs. Source:
[`bench/results/aws-official/run-20261204T020842Z/summary.md`](bench/results/aws-official/run-20261204T020842Z/summary.md).

| Network round trip to PostgreSQL | Direct read p50 | Pressagio read p50 | Median speed-up |
|---:|---:|---:|---:|
| 0.2 ms | 352.3 µs | **86.5 µs** | **4.1×** |
| 1 ms | 1,155.1 µs | **87.6 µs** | **13.2×** |
| 5 ms | 5,156.9 µs | **87.0 µs** | **59.3×** |
| 50 ms | 50,200.6 µs | **96.8 µs** | **518.6×** |

The median hit is local, so it does not grow with the database round trip. Cache misses and
writes still cross the network; that is the deliberate engineering trade-off, and it is measured
in [`docs/BENCH.md`](docs/BENCH.md).

## Correctness is the product

Pressagio's central invariant is simple to state and difficult to engineer:

> A cached result may be served only while the stream proves that no write in its footprint can
> have become visible.

That invariant is backed by three independent layers of evidence:

1. **A written safety argument.** The serving rule, time bounds, epoch fence, backpack and draft
   rules are documented in [`docs/PROOFS.md`](docs/PROOFS.md) against the normative protocol in
   [`docs/SPEC.md`](docs/SPEC.md).
2. **Executable models and mutation tests.** The protocol model is checked with Stateright.
   Protocol mutations must produce counterexamples; if a broken rule is not caught, the test
   suite fails. See `crates/pressagio-model/tests/`.
3. **Adversarial runtime verification.** Chaos runs inject `kill -9`, `SIGSTOP`, dropped stream
   frames, DDL during traffic, Sequencer failover and live quorum membership changes while an
   online checker compares reads with acknowledged writes. Across the documented managed,
   emulated-network and local chaos harnesses, Pressagio has **0 stale reads in more than 200
   million checked reads**.

Compatibility is treated with the same seriousness: the test suites of `node-postgres`,
`psycopg` and `pgjdbc` run through both the Gate and the Edge, and a differential tester
compares proxied answers with direct PostgreSQL answers. Details:
[`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md).

## How it works

A conventional cache learns about writes too late. Pressagio orders the write announcement
before the write becomes visible.

```text
WRITE PATH — the announcement precedes visibility

  application ── write ─▶ Gate ── SQL ─▶ PostgreSQL
                              │
                              ├─ 1. extract the write footprint
                              ├─ 2. announce it with a future visibility tick
                              └─ 3. release COMMIT only after the announcement is out

                                        │
                                        ▼
                              total-ordered write stream
                                        │
                         ┌──────────────┼──────────────┐
                         ▼              ▼              ▼
                       Edge           Edge           Edge


READ PATH — local only when freshness is provable

  application ── read ─▶ Edge
                           │
                           ├─ stream proves the entry untouched ─▶ local answer, microseconds
                           └─ cannot prove it ───────────────────▶ PostgreSQL, always correct
```

The protocol calls each announced write footprint an **omen**. An omen names the table tokens,
primary-key values, column values or ranges that may change, stamped with the future tick at
which the transaction may become visible. Edges maintain a compact touch table from the stream.
A cache entry is valid only when its footprint has no omen at or before the Edge's proven time
bound.

No system makes reads and writes equally free. Pressagio moves synchronization cost away from
the hot read path and places it, explicitly and measurably, on the write path.

## Capabilities

| Capability | What it means in practice |
|---|---|
| **PostgreSQL wire compatibility** | Keep the existing driver, ORM, migration workflow and connection pooling model. Point the application at the Edge instead of PostgreSQL. |
| **Strictly consistent serving** | Cached results are served only under the protocol's freshness proof; everything else falls back to PostgreSQL. |
| **Sidecar or in-process execution** | Run the Edge as a pod sidecar, a node-level shared-memory topology, or inside Node.js through `@pressagio/node`. |
| **Kubernetes-scale fan-out** | One node agent per node feeds pod Edges through shared memory. In the local fan-out harness, 10,000 simulated pods behind 20 agents and 2 Relays saw writes within 11.9 ms at p99.99. |
| **High availability by design** | Stateless Gates, active/standby Sequencer with a PostgreSQL-arbitrated epoch fence, dual Relay sets, and an optional quorum of announcers. |
| **Regional reads** | Far Edges can serve behind a bounded wall clock and stop serving when the clock bound is no longer trustworthy. |
| **Draft mode** | Run a request against cached reads, verify all reads in one round trip before bytes leave the process, and transparently re-run the handler if verification fails: 80.75 ms instead of 408.27 ms with a 40 ms one-way delay in the local harness. |
| **Backpack warm starts** | Sealed XChaCha20-Poly1305 cache entries travel with the user's session. A new pod of a node agent answered in 0.259 ms instead of 16.809 ms in the cold-start harness. |
| **Admission control** | `pressagio advise` samples database statistics and recommends which tables are worth tracking, so write cost is spent only where reads repay it. |
| **Observable** | Every binary exposes plaintext metrics on `GET /metrics`; the benchmark harness records latency, hit rate, errors, stale reads and resource usage. |

## Quick start

The fastest local topology is Docker Compose: PostgreSQL 18, the installer, a Gate and an Edge.

```sh
docker compose -f deploy/dev/compose.yml up -d --build
```

Create a small table, track it, and write through the Gate on port `6543`:

```sh
psql "host=127.0.0.1 port=6543 user=postgres password=pressagio dbname=bench" <<'SQL'
CREATE TABLE IF NOT EXISTS notes (
  id bigint PRIMARY KEY,
  body text NOT NULL
);
INSERT INTO notes VALUES (1, 'hello pressagio')
ON CONFLICT (id) DO UPDATE SET body = excluded.body;
SELECT pressagio.track('notes');
SQL
```

Read through the Edge on port `6432`:

```sh
psql "host=127.0.0.1 port=6432 user=postgres password=pressagio dbname=bench" \
  -c 'SELECT * FROM notes WHERE id = 1;'
```

The first read fills the cache; repeated reads can be served locally. Your application does not
need a new query API — only a new endpoint:

```diff
- DATABASE_URL=postgres://app:secret@postgres.internal:5432/shop
+ DATABASE_URL=postgres://app:secret@127.0.0.1:6432/shop
```

Track only the tables whose repeated reads repay the write cost:

```sql
SELECT pressagio.track('orders');
```

After a source build, let the admission rule inspect the workload:

```sh
target/release/pressagio advise --url "host=127.0.0.1 port=6543 user=postgres password=pressagio dbname=bench"
```

<details>
<summary><strong>Build and run without Compose</strong></summary>

Requirements: Rust 1.90+, clang/libclang and PostgreSQL for the development database.

```sh
docker compose -f deploy/dev/compose.yml up -d postgres
psql "host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench" -f sql/install.sql
cargo build --release --workspace

PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"
PRESSAGIO_UPSTREAM=127.0.0.1:55432 \
PRESSAGIO_CONTROL_URL="$PG" \
PRESSAGIO_GATE_LISTEN=127.0.0.1:6543 \
PRESSAGIO_STREAM_LISTEN=127.0.0.1:7432 \
  target/release/pressagio-gate &

PRESSAGIO_EDGE_LISTEN=127.0.0.1:6432 \
PRESSAGIO_GATE=127.0.0.1:6543 \
PRESSAGIO_STREAM=127.0.0.1:7432 \
  target/release/pressagio-edge &
```

</details>

## Node.js integration

`@pressagio/node` keeps the familiar `pg` driver while adding the in-process Edge, draft mode,
session marking and backpack cookies. Express and Fastify integrations are included.

The npm packages are prepared in this repository but are not published yet. During the pre-1.0
phase, build the native binding from source and use `sdk/node` as a file dependency or directly
inside the checkout:

```sh
(cd crates/pressagio-node && npm ci && npm run build)
(cd sdk/node && npm ci && npm test)
```

The application-facing API shape is already stable enough to evaluate:

```js
const pg = require('pg')
const { createEdge, wrapClient } = require('@pressagio/node/inprocess')

const edge = createEdge({ stream: 'pressagio-relay-a:7442' })
const client = wrapClient(new pg.Client({ connectionString: GATE_URL }), edge)

await client.connect()
const { rows } = await client.query('SELECT * FROM posts WHERE id = $1', [7])
```

Draft mode is where the SDK becomes especially powerful: a handler reads speculatively, the
SDK verifies the complete read set in one round trip before the response leaves the process,
and the handler is re-executed if verification fails. The client never sees the stale attempt.

Full API, framework examples and semantics: [`sdk/node/README.md`](sdk/node/README.md).

## Kubernetes deployment

The repository ships a Kustomize topology in [`deploy/k8s`](deploy/k8s) that is designed for
real clusters rather than a single demo pod:

| Component | Kubernetes object | Responsibility |
|---|---|---|
| Sequencer | `StatefulSet`, 2 pods | Active/standby write sequencing. The lease and epoch fence are arbitrated through PostgreSQL, not a separate Kubernetes Lease. |
| Gate | `Deployment`, 3 pods | Stateless PostgreSQL protocol proxies. Writes and cache misses enter the database through them. |
| Relay sets A/B | two `Deployments`, 3 pods each | Independent stream fan-out layers spread across zones; node agents merge both sets by sequence number. |
| Node agent | `DaemonSet` | Maintains the node-local touch table in shared memory for every Edge sidecar on that node. |
| Edge sidecar | application pod container | Presents PostgreSQL on `127.0.0.1:6432` and serves provably fresh reads locally. |

The base also includes topology spread constraints, sequencer anti-affinity, a PodDisruptionBudget,
readiness probes, resource requests and metrics ports.

Required network flow inside the cluster:

| Source | Destination | Purpose |
|---|---|---|
| Application | `127.0.0.1:6432` on its own pod | PostgreSQL wire protocol to the Edge sidecar. |
| Edge sidecar | `pressagio-gate:6543` | Writes, cache misses and upstream PostgreSQL sessions. |
| Edge sidecar | `pressagio-relay-a:7442` | Control traffic such as analysis and slack reports. |
| Node agent | `pressagio-relay-a:7442` and `pressagio-relay-b:7442` | Independent stream subscriptions merged by sequence number. |
| Relay | Sequencer pods on `7432` | Upstream write-announcement stream. |
| Gate | Sequencer pods on `7432` | Registration, release and resolution control. |
| Gate / Sequencer | PostgreSQL primary | SQL sessions, epoch lease, epoch fence and backend termination. |

Before you start:

- Kubernetes 1.33+ is recommended: the Relay Services use
  [`spec.trafficDistribution: PreferClose`](https://kubernetes.io/docs/concepts/services-networking/service/#traffic-distribution),
  which graduated to GA in 1.33.
- `kubectl` with Kustomize support (`kubectl apply -k`).
- PostgreSQL 16+ reachable from the cluster, with network policy allowing Gates to reach the
  primary and Relays/node agents to reach the stream path.
- A container registry accessible by the cluster.

### 1. Prepare PostgreSQL

Apply the idempotent database installation once. It requires PostgreSQL 16+ and a superuser for
installation because it creates event triggers. If you want a dedicated runtime control role,
create it first with a long random password (the role is cluster-wide, not created by
`install.sql`):

```sql
CREATE ROLE pressagio_control LOGIN SUPERUSER PASSWORD 'replace-with-a-long-random-secret';
```

Set `CONTROL_URL` to a libpq connection string for an installation superuser, then apply the SQL:

```sh
export CONTROL_URL='host=postgres-primary.internal port=5432 user=postgres dbname=app sslmode=require'
psql "$CONTROL_URL" -v ON_ERROR_STOP=1 -f sql/install.sql
```

If the optional tripwire is enabled, the database also needs `wal_level = logical`. The default
configuration leaves the tripwire off.

Every write to a tracked table must pass through the Gate. Direct writes are intentionally
refused by triggers, because a write outside the write stream would make the cache impossible
to prove correct. DDL and migrations therefore run through the Gate as well.

### 2. Build and publish the image

There is no magic mutable production tag: build the exact commit you intend to run and push it
to your registry.

```sh
docker build -t registry.example.com/pressagio:0.1.0 .
docker push registry.example.com/pressagio:0.1.0
```

Point the overlay at that immutable image by adding this override to
`deploy/k8s/overlays/example/kustomization.yaml` — preferably in your own copy or overlay rather
than editing the example in place:

```yaml
images:
  - name: pressagio
    newName: registry.example.com/pressagio
    newTag: "0.1.0"
```

Equivalently, with the optional standalone Kustomize CLI:

```sh
(
  cd deploy/k8s/overlays/example
  kustomize edit set image pressagio=registry.example.com/pressagio:0.1.0
)
```

If the registry is private, add the appropriate `imagePullSecrets` patch to your own overlay.

### 3. Create the control Secret

The manifests expect a Secret named `pressagio-control` with two keys:

- `url`: libpq connection string for the control role;
- `upstream`: `host:port` of the PostgreSQL primary.

```sh
kubectl create namespace pressagio

# Replace the host, user, database and password with your primary/control credentials.
kubectl -n pressagio create secret generic pressagio-control \
  --from-literal=url='host=postgres-primary.internal port=5432 user=pressagio_control password=CHANGE_ME dbname=app sslmode=require' \
  --from-literal=upstream='postgres-primary.internal:5432'
```

The current high-availability design uses the control connection to renew the sequencer lease,
commit epoch transitions and terminate backends fenced by an older epoch. The manifests
therefore expect the runtime control role to be a PostgreSQL superuser. Treat it as a highly
privileged database credential: scope network access tightly, rotate it with your normal secret
pipeline, and do not reuse an application password.

### 4. Apply the topology

```sh
kubectl apply -k deploy/k8s/overlays/example
```

Inspect the rollout:

```sh
kubectl -n pressagio rollout status deployment/pressagio-gate
kubectl -n pressagio rollout status deployment/pressagio-relay-a
kubectl -n pressagio rollout status deployment/pressagio-relay-b
kubectl -n pressagio rollout status daemonset/pressagio-nodeagent
kubectl -n pressagio get pods -o wide
```

One Sequencer pod is active and ready; the standby is healthy but intentionally not ready
because only the active Sequencer listens. Do not “fix” the standby into accepting traffic —
that readiness distinction is part of the failover design.

### 5. Connect an application pod

The example overlay includes [`app-with-edge.yaml`](deploy/k8s/overlays/example/app-with-edge.yaml).
The essential shape is:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: shop-api
  namespace: pressagio
spec:
  replicas: 2
  selector:
    matchLabels:
      app.kubernetes.io/name: shop-api
  template:
    metadata:
      labels:
        app.kubernetes.io/name: shop-api
    spec:
      containers:
        - name: app
          image: your-application:immutable-tag
          env:
            - name: DATABASE_URL
              valueFrom:
                secretKeyRef:
                  # Your application Secret; its URL points at the loopback Edge below.
                  name: shop-db
                  key: url

        - name: pressagio-edge
          image: registry.example.com/pressagio:0.1.0
          command: ["pressagio-edge"]
          env:
            - name: PRESSAGIO_EDGE_MODE
              value: pod
            - name: PRESSAGIO_GATE
              value: pressagio-gate:6543
            - name: PRESSAGIO_STREAM
              value: pressagio-relay-a:7442
            - name: PRESSAGIO_SHM
              value: /dev/shm/pressagio/agent
            - name: PRESSAGIO_EDGE_LISTEN
              value: 127.0.0.1:6432
            - name: PRESSAGIO_EDGE_METRICS
              value: 0.0.0.0:9188
          volumeMounts:
            - name: shm
              mountPath: /dev/shm/pressagio
          resources:
            requests:
              cpu: 100m
              memory: 128Mi
            limits:
              memory: 512Mi

      volumes:
        - name: shm
          hostPath:
            path: /dev/shm/pressagio
            type: Directory
```

The application still speaks PostgreSQL. Its `DATABASE_URL` uses the loopback Edge, for example
`postgres://app:secret@127.0.0.1:6432/shop`, stored in the application Secret. The Edge uses the
node agent's shared-memory touch table, forwards writes and cache misses to the Gate service,
and uses the Relay path for stream-dependent control traffic such as analysis and slack reports.

### 6. Verify operations and metrics

Ports exposed by the default manifests:

| Process | PostgreSQL / stream | Metrics |
|---|---:|---:|
| Gate | `6543` | `9187` |
| Sequencer | `7432` | `9187` |
| Relay | `7442` | `9190` |
| Edge / node agent | `6432` when serving clients | `9188` |

Default resource requests are deliberately small enough for sidecar and node-level deployment:
Gate `500m/128Mi`, Relay `500m/128Mi`, node agent `200m/192Mi`, Edge sidecar `100m/128Mi`, and
Sequencer `1 CPU/256Mi`. Memory limits in the base are 512 MiB for Gates, Relays, agents and
Edges, and 1 GiB for Sequencers. Adjust them with evidence from your workload.

Example:

```sh
kubectl -n pressagio port-forward deployment/pressagio-gate 9187:9187
curl -s http://127.0.0.1:9187/metrics
```

Core tuning lives in [`deploy/k8s/base/config.yaml`](deploy/k8s/base/config.yaml):

| Variable | Default in manifests | Meaning |
|---|---:|---|
| `PRESSAGIO_TAU_US` | `250` | Duration of one protocol tick, in microseconds. Shorter ticks shorten the wait of every write, at the cost of more heartbeats and more frequent forced epoch changes ([tick length](docs/DESIGN-DECISIONS.md#tick-length)). |
| `PRESSAGIO_LEAD` | `8` | Default write-announcement lead, in ticks. Unset, it is 2 ms worth of ticks; set it again when changing `PRESSAGIO_TAU_US`. |
| `PRESSAGIO_PREDICT` | `on` | Register an autocommit write's predicted footprint while its statement runs ([predicted announcement](docs/DESIGN-DECISIONS.md#predicted-announcement-of-autocommit-writes)). Off when the tripwire is on. |
| `PRESSAGIO_LEASE_MS` | `1000` | Sequencer lease period used for active/standby failover. |
| `PRESSAGIO_RHO_PPM` | `500` | Clock-rate error bound used by the protocol's time model. |
| `PRESSAGIO_SEQUENCER` | both StatefulSet pods | Sequencer endpoints followed by Gates and Relays. |

The normative meaning of these knobs is documented in [`docs/SPEC.md`](docs/SPEC.md). Tune them
with benchmark evidence, not intuition: the lead determines how much synchronization cost writes
carry and how far into the future Edges can prove freshness.

## Choose the right workload

Pressagio is optimized for applications whose hottest reads are repeated and correctness is
non-negotiable:

- sessions, users, permissions and tenant settings;
- feature flags, plans and entitlement checks;
- catalogs, product pages, profiles and feed metadata;
- dashboard endpoints that perform several small lookups per request;
- multi-region read paths where every uncached read is expensive.

The trade-off is explicit, and it is the one that makes the guarantee possible. Writes pass
through the Gate and wait for their announcement before `COMMIT` is released. In the
managed-database benchmark, write p50 rose 71% on Aurora and 128% on Supabase at 1% writes.
YCSB-A, a 50%-update workload in closed loop, was slower than direct. Uncached reads still pay
the database round trip.

In exchange, every read is either current or goes to PostgreSQL. In the same run, every other
cache served stale reads in at least one cell: ReadySet up to 987 per cell and up to 199,368 per
sysbench read-write cell, Redis with a 1 s TTL up to 37,926, pgpool-II up to 60,377, and Redis
with application invalidation 29.
Pressagio served 0 stale reads in 9.9 million checked reads on managed databases. Meanwhile it
cut point-read p50 4.57× on Aurora and 12.59× on Supabase and halved Aurora's CPU at equal load.

That is not an implementation accident; it is the price of moving correctness work off the read
path. Use `pressagio advise`, track selective tables, and measure with your own read/write mix.
Pressagio is at its best when a small amount of write coordination buys a large amount of
correct, local reads.

## Architecture and repository map

```text
                        application pods
  ┌────────────────────────────────────────────────┐
  │ app ── PostgreSQL protocol ─▶ Edge sidecar     │
  │                                or in-process   │
  └───────────────────────────────┬────────────────┘
                                  │ misses + writes
                                  ▼
┌─────────────┐ stream ┌──────────┴───────────┐ SQL ┌──────────────┐
│ Sequencer   │───────▶│ stateless Gates      │────▶│ PostgreSQL   │
│ active +    │        │                      │     │ primary      │
│ standby     │        └──────────────────────┘     └──────────────┘
└─────┬───────┘
      │ stream
      ▼
┌─────────────┐   dual fan-out   ┌────────────────┐ shared memory ┌─────────────┐
│ Relay sets  │─────────────────▶│ node agents    │──────────────▶│ pod Edges   │
│ A and B     │                  │ per node       │               │             │
└─────────────┘                  └────────────────┘               └─────────────┘
```

| Path | Role |
|---|---|
| `crates/pressagio-core` | Protocol logic without I/O: Sequencer, Edge rules, touch tables, time bounds, epoch fence, quorum. |
| `crates/pressagio-proto` | CRC-checked wire encoding of the stream and control messages. |
| `crates/pressagio-pgwire` | PostgreSQL wire protocol framing. |
| `crates/pressagio-sql` | Statement classification and cacheable-query recognition using the PostgreSQL parser. |
| `crates/pressagio-proxy` | Shared proxy plumbing: message I/O, sessions, stream I/O, certifier service, configuration. |
| `crates/pressagio-shm` | Node-agent shared memory consumed by pod Edges. |
| `crates/pressagio-backpack` | Sealed, size-bounded cache entries carried by clients. |
| `crates/pressagio-gate` | Gate binary and Sequencer roles. |
| `crates/pressagio-edge` | Edge binary and library: standalone, node-agent and pod modes. |
| `crates/pressagio-relay` | Stream fan-out and optional regional certifier. |
| `crates/pressagio-node` | Native Node.js binding for the in-process Edge. |
| `sdk/node` | Express/Fastify SDK, draft mode and backpack integration. |
| `crates/pressagio-cli` | `pressagio advise` and quorum membership operations. |
| `crates/pressagio-model` | Stateright model checking, simulation and mutation tests. |
| `crates/pressagio-bench` | Open-loop load generator, stale-read checker and differential tester. |
| `deploy/k8s` | Kustomize base and example overlay for Kubernetes. |
| `bench/results` | Raw benchmark evidence, reports and artifacts. |

## Development

```sh
cargo build --release --workspace
cargo test --release --workspace

# With PostgreSQL integration tests:
PRESSAGIO_TEST_PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench" \
  cargo test --release --workspace

# Mutation tests: deliberately broken protocol rules must be caught.
cargo test --release -p pressagio-model --features mutations

# Node.js SDK tests:
(cd sdk/node && npm test)
```

Fault injection used by chaos tests is compiled only with `--features chaos`; production builds
refuse to start when those fault-injection variables are set.

## Contributing

Pressagio is a correctness-first infrastructure project. The most valuable contributions improve
the evidence as well as the implementation:

- reproduce or extend the benchmark harness on a new database, network shape or workload;
- widen driver, ORM and PostgreSQL compatibility coverage;
- sharpen the model, mutation tests, proofs and protocol documentation;
- harden the Kubernetes topology and operational runbooks;
- optimize hot paths with before-and-after measurements rather than intuition.

Before sending a patch, run the relevant Rust and Node.js tests, keep user-visible protocol
semantics synchronized with [`docs/SPEC.md`](docs/SPEC.md), and include measurements for any
performance claim. A correctness regression is never an acceptable price for a faster benchmark.

The full guide, with the exact gates and the commit conventions, is in
[`CONTRIBUTING.md`](CONTRIBUTING.md). Report security problems (a stale read counts as one)
privately, as described in [`SECURITY.md`](SECURITY.md).

## Documentation

| Document | What you will find |
|---|---|
| [`docs/SPEC.md`](docs/SPEC.md) | The normative protocol rules and assumptions. |
| [`docs/PROOFS.md`](docs/PROOFS.md) | Safety arguments, proof obligations and where code enforces them. |
| [`docs/DESIGN-DECISIONS.md`](docs/DESIGN-DECISIONS.md) | Design decisions, model-checker counterexamples and the fixes they forced. |
| [`docs/BENCH.md`](docs/BENCH.md) | Benchmark method, environments, complete tables, limitations and reproduction. |
| [`bench/results/aws-real/REPORT.md`](bench/results/aws-real/REPORT.md) | Full managed-database benchmark report. |
| [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md) | Driver compatibility, deliberate differences and the cacheable query class. |
| [`docs/PROFILING.md`](docs/PROFILING.md) | Hot-path profiling workflow. |
| [`sdk/node/README.md`](sdk/node/README.md) | Node.js SDK, Express/Fastify middleware, draft mode and backpack semantics. |

## Project status

Pressagio is pre-1.0 open infrastructure: the protocol, proofs, implementation, benchmark raw
data and chaos harnesses are included in this repository, and interfaces may still change before
a stable release. It has been measured against Aurora and Supabase on real AWS networks and under
aggressive local chaos. It has not yet been operated as a production service. Evaluate it with
your workload, inspect the evidence, and treat the benchmark harness as part of the product.

That transparency is intentional: infrastructure that asks you to trust correctness should show
its work.

## License

Apache License 2.0. See [`LICENSE`](LICENSE) and [`NOTICE`](NOTICE).

Commercial use, modification and redistribution are permitted. Redistributions must preserve
the license text, copyright notices and attribution required by the license.

---

<div align="center">

**Pressagio is authored and maintained by Marciano Theory SI.**

Built for developers who want the speed of a cache without turning correctness into a
best-effort feature.

— **Marciano Theory SI**

</div>
