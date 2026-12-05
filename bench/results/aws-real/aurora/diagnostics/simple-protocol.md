# Edge throughput with the simple query protocol (2026-12-05 ~14:05 UTC, before the sysbench cells)

Found during the stack check of the relaunched rig (`sbpress`, 8 × 10 M rows, cold Edge cache).
sysbench `oltp_point_select`, 8 s per line, load VM → target:

| path | `--db-ps-mode` | threads | QPS |
|---|---|---|---|
| Gate directly (port 6543) | disable | 1 / 8 / 32 | 1 306 / 7 644 / 10 702 |
| Edge (port 6432) | disable | 1 / 8 / 32 | 344 / 528 / 509 |
| Edge (port 6432) | auto (prepared) | 8 | 9 165 |

`oltp_read_only` through the Edge, 8 threads, 60 s: flat 526–535 QPS (no warm-up), 95th 230–270 ms;
direct 5 998 QPS. Edge counters after these runs: `miss_cold` 123 191, `fills` 2 643,
`fill_rejected` 120 548, `not_cacheable` 0: with the simple protocol (literal values, as the
Percona protocol requires: `--db-ps-mode=disable`) almost every fill is rejected and the Edge's
miss path does not scale with client concurrency (~2 ms per miss, serialized). Single-session
`psql` point query: direct 0.20 ms, through the Gate 1.81 ms, through the Edge 2.26 ms.

The sysbench cells keep the Percona protocol unchanged; the Pressagio numbers there reflect this
limitation.

## After the fix (commit 6f39e75, 2026-12-05 17:58–18:01 UTC)

Root causes, per the fix: the Edge memoized `ANALYZE` per exact SQL text, so every new literal sent
a new `ANALYZE` to the Gate, which runs them one at a time on one control connection; and `bpchar`
result columns (sysbench `c`/`pad`) were refused, which also hit prepared statements. The fixed
binaries were built on the app VM and deployed to both rigs; Gate and Edges restarted (cold cache).
Raw files: `diagnostics/after-fix/`.

**Scaling**, sysbench `oltp_read_only`, 8 × 10 M rows, 30 s per line, load VM → Edge (port 6432),
cold Edge cache:

| `--db-ps-mode` | threads | QPS before the fix (same workload) | QPS after | p95 ms after |
|---|---|---|---|---|
| disable (simple) | 1 | not measured | 986 | 23.5 |
| disable (simple) | 8 | 526–535 (60 s) | 6 035 | 30.3 |
| disable (simple) | 64 | 559 / 576 (the two 1 200 s "before fix" cells) | 8 784 | 142.4 |
| auto (prepared) | 64 | not measured | 10 934 | 110.7 |

Edge counters after these runs: `fills` 718 459, `miss_cold` 718 431, `hits` 29 457,
`analyze_requests` 32, `analyze_by_shape` 415 036, **`fill_rejected` 0** (before: 120 548 of
123 191 misses). Over 2 minutes on a 19 GB uniform key space almost every read is a first read
(a miss), so these lines measure the miss path, not the cache.

**Single session, 1 client thread**, sysbench `oltp_point_select` on `sbtest1`, 15 s per line,
from the load VM. "hot" draws ids from 1..1 000 (`--table_size=1000`), "cold" from 1..10 000 000:

| path | protocol | key set | QPS | avg ms | p95 ms |
|---|---|---|---|---|---|
| direct | simple | hot | 10 559 | 0.09 | 0.11 |
| direct | simple | cold | 8 738 | 0.11 | 0.14 |
| direct | prepared | hot | 14 344 | 0.07 | 0.08 |
| direct | prepared | cold | 11 854 | 0.08 | 0.10 |
| Gate | simple | hot | 5 590 | 0.18 | 0.22 |
| Gate | simple | cold | 2 516 | 0.40 | 1.25 |
| Gate | prepared | hot | 6 300 | 0.16 | 0.20 |
| Gate | prepared | cold | 2 973 | 0.34 | 1.14 |
| Edge (remote, load VM → app VM) | simple | hot | 19 811 | 0.05 | 0.06 |
| Edge (remote) | simple | cold | 2 227 | 0.45 | 1.34 |
| Edge (remote) | prepared | hot | 20 011 | 0.05 | 0.06 |
| Edge (remote) | prepared | cold | 2 642 | 0.38 | 1.21 |

Raw round trips: ICMP load → gate VM 0.12 ms, load → app VM 0.11 ms. `SELECT 1` × 2 000 in one
`psql` session (simple protocol, connection setup included): direct ~84 µs per query, through the
Gate ~194 µs, through the Edge ~235 µs.

Reading: the 1.6 ms Gate overhead measured before the fix (`psql` point query 1.81 ms through
the Gate) is gone. It came from the per-literal `ANALYZE` round trip, serialized on the Gate's
control connection. After the fix, the Gate adds ~0.1 ms per statement on a hot key and ~0.25–0.3 ms
on a cold one (the miss also pays the fill bookkeeping). A cached read through the Edge is faster than
direct even across the network (0.05 vs 0.07–0.09 ms). The fixer measured 25–35 µs of Gate overhead
locally; the difference here is one extra network hop (load → gate VM → Aurora, against
load → Aurora) plus the Gate's per-statement work on a 2-vCPU c7g.large.
