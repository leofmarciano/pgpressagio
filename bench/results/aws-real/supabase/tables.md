## Results: supabase

Median over the repetitions, [min–max] when they differ; n = repetitions. Latencies in µs unless the column says ms. Resources are averages over the measurement window (1 s samples); RSS is the maximum. Aurora columns are CloudWatch 1-minute averages over the window.

### Read latency (pressagio-bench, open loop), 1% writes

| system | n | read p50 | read p90 | read p99 | read p99.9 | read max | read mean | write p50 | write p99 | write max | ops/s | stale | errors | timeouts | hit % start | hit % end | Aurora CPU % | DB CPU-s / 1k reads |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,038 [1,033–1,725] | 1,722 [1,249–1,938] | 2,752 [2,548–2,773] | 3,072 [2,814–129,827] | 5,980 [5,349–177,078] | 1,502 [1,139–1,765] | 2,961 [2,941–3,873] | 1,083,179 [921,174–1,524,630] | 2,022,703 [1,727,005–4,200,596] | 300 | 0.00 | 10.0 | 10.0 | - | - | - | - |
| Pressagio (sidecar) | 3 | 82.4 [81.4–87.0] | 98.3 [94.2–2639.9] | 2,851 [126–3,045] | 4,071 [3,381–4,288] | 9,437 [4,669–33,980] | 150 [106–813] | 6,746 [6,459–6,836] | 12,419 [8,700–15,638] | 13,763 [9,200–31,474] | 300 | 0.00 | 0.00 | 0.00 | 99.8 [63.3–99.9] | 92.9 [70.9–96.8] | - | - |
| Redis, app invalidation | 3 | 79.9 [79.4–80.9] | 2,673 [2,658–2,920] | 2,933 [2,927–3,183] | 3,494 [3,428–3,697] | 6,136 [5,493–10,969] | 980 [975–1,054] | 2,998 [2,159–3,639] | 1,722,810 [1,484,784–2,142,241] | 4,123,001 [3,460,301–4,177,527] | 300 | 0.00 | 10.0 | 10.0 | - | - | - | - |
| Redis, TTL 1 s | 3 | 2,435 [1,856–2,449] | 2,685 [2,126–2,763] | 2,951 [2,632–4,940] | 3,510 [3,008–42,500] | 5,882 [4,854–67,371] | 1,777 [1,407–1,970] | 2,845 [2,107–2,912] | 1,346,372 [564,658–1,370,489] | 3,659,530 [3,470,787–4,175,430] | 300 | 366 [207–411] | 10.0 | 10.0 | - | - | - | - |

### Resources: read latency (pressagio-bench, open loop), 1% writes

| system | n |  |
|---|---|
| direct (no cache) | 3 |  |
| Pressagio (sidecar) | 3 |  |
| Redis, app invalidation | 3 |  |
| Redis, TTL 1 s | 3 |  |

### Read latency (pressagio-bench, open loop), 20% writes

| system | n | read p50 | read p90 | read p99 | read p99.9 | read max | read mean | write p50 | write p99 | write max | ops/s | stale | errors | timeouts | hit % start | hit % end | Aurora CPU % | DB CPU-s / 1k reads |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,048 [936–1,998] | 1,225 [1,091–2,185] | 2,294 [1,401–2,476] | 7,545 [2,523–15,720] | 9,932,112 [9,923,723–9,940,500] | 2,513 [1,649–3,414] | 2,783 [2,708–2,877] | 3,484 [3,297–4,391] | 44,827 [8,282–9,495,904] | 300 | 0.00 | 10.0 | 10.0 | - | - | - | - |
| Pressagio (sidecar) | 3 | 83.5 [82.9–85.0] | 107 [102–107] | 2,826 [2,769–2,951] | 4,032 [3,447–35,291] | 29,491 [28,508–79,102] | 265 [217–294] | 6,402 [6,140–6,636] | 9,044 [8,430–9,159] | 30,442 [23,904–105,710] | 300 | 0.00 | 0.00 | 0.00 | 94.5 [93.9–94.5] | 93.8 [88.9–95.4] | - | - |
| Redis, app invalidation | 3 | 89.6 [89.6–94.2] | 1,947 [1,898–2,030] | 2,306 [2,140–2,906] | 3,064 [2,650–133,693] | 9,839,837 [9,739,174–9,865,003] | 2,262 [1,971–2,326] | 2,966 [2,775–3,013] | 3,678 [3,500–4,571] | 8,372 [4,932–9,353,298] | 300 | 0.00 | 10.0 | 10.0 | - | - | - | - |
| Redis, TTL 1 s | 3 | 1,893 [1,137–1,967] | 2,112 [1,306–2,185] | 2,372 [1,522–2,435] | 2,859 [2,130–5,067] | 9,906,946 [9,873,392–9,915,335] | 2,263 [2,123–2,884] | 2,712 [2,687–2,843] | 3,371 [3,199–3,404] | 27,050 [5,804–9,512,682] | 300 | 2,655 [2,554–2,659] | 10.0 | 10.0 | - | - | - | - |

### Resources: read latency (pressagio-bench, open loop), 20% writes

| system | n |  |
|---|---|
| direct (no cache) | 3 |  |
| Pressagio (sidecar) | 3 |  |
| Redis, app invalidation | 3 |  |
| Redis, TTL 1 s | 3 |  |

### Endpoint (8 sequential queries per request, k6 open loop)

| system | n | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | mean ms | req/s | failed % | dropped | hit % start | hit % end | Aurora CPU % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 14.7 [7.9–15.9] | 15.8 [8.7–16.8] | 16.9 [9.6–17.7] | 19.6 [11.8–19.9] | 43.8 [15.0–55.6] | 14.6 [7.9–15.8] | 50.0 [50.0–50.0] | 0.00 | 0.00 | - | - | - |
| Pressagio (sidecar) | 3 | 1.08 [1.06–1.13] | 1.30 [1.24–7.20] | 8.61 [7.47–10.30] | 10.7 [10.0–15.9] | 15.4 [11.0–84.4] | 1.47 [1.36–2.96] | 50.0 [50.0–50.0] | 0.00 | 0.00 | 98.2 [85.1–99.9] | 99.7 [95.4–99.9] | - |

### Resources: endpoint

| system | n |  |
|---|---|
| direct (no cache) | 3 |  |
| Pressagio (sidecar) | 3 |  |

### sysbench oltp_read_only (Percona protocol)

| system | n | QPS | TPS | p50 ms | p90 ms | p95 ms | p99 ms | max ms | avg ms | errors | checker stale | checker reads | Aurora CPU % | Aurora read IOPS |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,433 [1,406–1,436] | 102 [100–103] | 28.7 | 34.3 [34.3–35.0] | 35.0 [35.0–35.6] | 36.2 [36.2–41.1] | 58.2 [53.9–230.3] | 29.3 [29.2–29.9] | 0.00 | 0.00 | 349 | - | - |
| Pressagio (sidecar) | 3 | 5,630 [5,044–5,798] | 402 [360–414] | 7.17 [6.79–7.84] | 11.0 [10.8–12.8] | 13.2 [12.8–14.5] | 16.4 [15.8–19.3] | 211 [120–278] | 7.46 [7.24–8.33] | 0.00 | 0.00 | 12,141 | - | - |

### Resources: sysbench oltp_read_only (Percona protocol)

| system | n |  |
|---|---|
| direct (no cache) | 3 |  |
| Pressagio (sidecar) | 3 |  |

### sysbench oltp_read_write (Percona protocol)

| system | n | QPS | TPS | p50 ms | p90 ms | p95 ms | p99 ms | max ms | avg ms | errors | checker stale | checker reads | Aurora CPU % | Aurora read IOPS |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,262 [1,237–1,263] | 70.1 [68.7–70.2] | 41.9 | 49.2 | 50.1 [50.1–51.0] | 56.8 [54.8–62.2] | 562 [158–742] | 42.8 [42.8–43.6] | 1.00 [0.00–3.00] | 0.00 | 349 | - | - |
| Pressagio (sidecar) | 3 | 1,069 [1,056–1,144] | 59.4 [58.7–63.6] | 50.1 [45.0–50.1] | 57.9 [57.9–58.9] | 60.0 [60.0–62.2] | 69.3 [69.3–70.5] | 331 [310–458] | 50.5 [47.2–51.1] | 1.00 [0.00–1.00] | 0.00 | 12,141 | - | - |

### Resources: sysbench oltp_read_write (Percona protocol)

| system | n |  |
|---|---|
| direct (no cache) | 3 |  |
| Pressagio (sidecar) | 3 |  |
