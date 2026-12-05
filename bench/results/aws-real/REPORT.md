# Pressagio on real managed databases (AWS us-west-2)

Pressagio measured against two managed PostgreSQL services on AWS us-west-2 (5–6 December 2026): Amazon Aurora PostgreSQL 17.11 (db.r7g.large, I/O-Optimized, us-west-2a) and Supabase (PostgreSQL 17.12, shared project reached through its Supavisor session pooler, client rig in us-west-2c). Every system is compared on the same rig, same data and same open-loop load. Numbers are medians over the repetitions unless stated; each table shows min–max where there is more than one repetition. Freshness is checked online for every system: a read is stale if it returns a version older than a write acknowledged before the read started.

## Targets

| database | target | measured (median of the repetitions) | result |
|---|---|---|---|
| Aurora | read p50 ≥ 5× faster than direct (1% writes) | 4.57× | **MISSED** |
| Aurora | read p99 not worse than direct (1% writes) | 7.50× faster | **MET** |
| Aurora | write p50 ≤ +50% vs direct (1% writes) | +71% | **MISSED** |
| Aurora | read p50 ≥ 5× faster than direct (20% writes) | 4.50× | **MISSED** |
| Aurora | read p99 not worse than direct (20% writes) | 2.23× faster | **MET** |
| Aurora | write p50 ≤ +50% vs direct (20% writes) | +97% | **MISSED** |
| Aurora | in-process read ≤ 5 µs (p50) | 1.78 µs | **MET** |
| Aurora | endpoint p50 ≥ 3× faster than direct | 2.94× | **MISSED** |
| Aurora | endpoint p99 not worse than direct | 5.10× faster | **MET** |
| Aurora | Aurora CPU −70 % at equal load | -50% (25.4 % vs 51.0 %) | **MISSED** |
| Aurora | 0 stale reads (all Pressagio cells and the writer reboot) | 0 stale of 9,414,077 checked | **MET** |
| Supabase | read p50 ≥ 10× faster than direct (1% writes) | 12.59× | **MET** |
| Supabase | read p99 not worse than direct (1% writes) | 0.97× faster | **MISSED** |
| Supabase | write p50 ≤ +40% vs direct (1% writes) | +128% | **MISSED** |
| Supabase | read p50 ≥ 10× faster than direct (20% writes) | 12.55× | **MET** |
| Supabase | read p99 not worse than direct (20% writes) | 0.81× faster | **MISSED** |
| Supabase | write p50 ≤ +40% vs direct (20% writes) | +130% | **MISSED** |
| Supabase | endpoint p50 ≥ 8× faster than direct | 13.59× | **MET** |
| Supabase | endpoint p99 not worse than direct | 1.97× faster | **MET** |
| Supabase | 0 stale reads (all Pressagio cells and the kill chaos) | 0 stale of 459,415 checked | **MET** |

**0 stale reads in every Pressagio cell** (9.4 M checked reads on Aurora including a writer reboot, 459 k on Supabase including Edge and Gate kills), while ReadySet under the same checker returned stale reads in every cell (5 662–20 671 per sysbench read-only cell, 120 430–199 368 of ~210 000 per read-write cell). Reads: p50 82.9 µs vs 379 µs direct on Aurora (4.6×, target 5× missed) and 82.4 µs vs 1 038 µs on Supabase (12.6×, target met); in-process 1.78 µs. sysbench read-only on Aurora (Percona protocol, 64 threads): 19 983 QPS vs 11 283 direct; YCSB-C 22 196 vs 17 670 txn/s with the writer at 23 % CPU vs 97 %. Writes pay the Gate: +71 % (Aurora) and +128 % (Supabase) write p50, YCSB-A 1 760 vs 3 001 txn/s. Two Edge bugs were found and fixed during the run (simple-protocol literal reads, pgjdbc row descriptions); cells measured before each fix are kept, labelled.

## Aurora

Rig in us-west-2a, same AZ as the writer: gate c7g.large (Pressagio Gate; also pgpool-II and pg_doorman for their cells), app c7g.xlarge (two Pressagio Edge sidecars on ports 6432/6433, Redis, the Fastify endpoint app, the pressagio-bench client), load c7g.xlarge (k6, sysbench, BenchBase, orchestration), readyset c7g.xlarge (ReadySet in Docker, deep cache mode with CDC; resized to r7g.xlarge after two OOM kills). Each Pressagio client session holds one upstream session through the Gate. Measured RTTs: SELECT 1 app→Aurora 0.28–0.33 ms; app→Gate→Aurora 0.34–0.37 ms; app→local Edge→Gate→Aurora 0.40–0.42 ms. To fit the time budget, YCSB and the ReadySet block ran in parallel on two copy-on-write clones of the same cluster (`pressagio-bench-ycsb`, `pressagio-bench-readyset`), each with a db.r7g.large writer in us-west-2a; the original cluster ran only the direct and Pressagio sysbench cells (plus the earlier latency, endpoint and chaos cells). ReadySet on clone 2 ran on r7g.xlarge with `--memory-limit 12 GiB` (an eviction threshold; RSS exceeds it, see Problems). Clone CloudWatch metrics are attributed to the clone's writer per cell.

### Read latency, 1% writes

pressagio-bench, open loop, 30 s warm-up + 60 s measured, Zipf 0.99; stale = reads older than a write acknowledged before the read started (online checker). p95 is not recorded by this client.

| system | n | read p50 µs | p90 | p95 | p99 | p99.9 | max | mean | write p50 µs | write p99 | ops/s | errors | timeouts | stale | hit % end | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 379 [379–380] | 421 [418–424] | n/a | 1,625 [1,531–1,760] | 5,755 [5,472–6,681] | 22,790 [15,942–29,934] | 418 [418–427] | 2,257 [2,230–2,290] | 6,734 [5,566–7,651] | 2,000 | 0 | 0 | 0 | - | 1.00× |
| Pressagio (sidecar) | 3 | 82.9 [79.9–82.9] | 118 [112–536] | n/a | 217 [158–640] | 1,224 [947–2,200] | 7,778 [7,148–19,218] | 91.2 [90.4–166] | 3,856 [3,815–3,904] | 8,290 [7,328–8,340] | 2,000 | 0 | 0 | 0 | 99.1 [86.7–99.3] | 4.57× |
| Pressagio (in-process, Node) | 3 | 1.78 [1.78–1.81] | 2.24 [2.07–3.00] | n/a | 162 [159–175] | 182 [179–197] | 3,241 [3,166–3,274] | 5.48 [5.40–6.98] | n/a | n/a | - | 0 | 0 | 0 | 100.0 | separate harness: 100,000 cached reads of 100 keys in one Node process |
| ReadySet | 3 | 130 [130–134] | 150 [146–266] | n/a | 183 [176–330] | 920 [912–978] | 1,774 [1,744–3,690] | 133 [132–157] | 2,505 [2,499–2,556] | 4,850 [4,682–5,595] | 2,000 | 0 | 0 | 67 [65–104] | - | 2.93× |
| Redis, app invalidation | 3 | 74.8 [74.2–77.3] | 510 [502–516] | n/a | 601 [595–624] | 2,412 [2,138–2,947] | 9,175 [9,019–41,943] | 169 [168–173] | 2,326 [2,312–2,347] | 5,714 [4,460–6,201] | 2,000 | 0 | 0 | 0 | - | 5.07× |
| Redis, TTL 1 s | 3 | 444 [440–444] | 530 [523–534] | n/a | 806 [705–840] | 3,303 [3,148–3,629] | 16,097 [12,362–53,543] | 317 [312–318] | 2,267 [2,232–2,284] | 5,493 [4,874–6,427] | 2,000 | 0 | 0 | 11,884 [11,085–13,101] | - | 0.85× |
| pgpool-II query cache | 3 | 622 [618–626] | 5,513 [722–40,993] | n/a | 398,983 [325,583–726,663] | 749,208 [742,392–1,148,191] | 774,898 [769,655–1,181,745] | 17,030 [7,935–24,237] | 2,668 [2,595–3,136] | 7,386,169 [6,627,000–7,780,434] | 1,999 [1,995–2,000] | 18 [3–80] | 15 [2–78] | 29,664 [26,551–39,187] | - | 0.61× |
| pg_doorman (pooler, no cache) | 3 | 421 [419–423] | 479 [476–480] | n/a | 1,157 [1,123–1,282] | 4,559 [4,194–4,563] | 16,622 [10,986–54,690] | 451 [451–452] | 2,269 [2,267–2,296] | 5,448 [5,100–6,148] | 2,000 | 0 | 0 | 0 | - | 0.90× |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 24.9 [23.7–28.7] | 3.24 [3.10–3.24] | 51.5 [50.5–76] | 7.44 [0–265] | 446 [133–627] | 0.50 [0–1.10] | 0.80 [0.50–0.80] | 0.03 [0.03–0.29] | 100 | 186,997 [186,743–187,056] | 2,721,903 [2,626,745–2,766,907] | 0 | 1,729,613 [1,666,349–1,763,940] |
| Pressagio (sidecar) | 3 | 18.5 [17.7–20.1] | 3.04 [2.98–3.05] | 76 | 0 [0–295] | 137 [136–144] | 0 [0–1.10] | 0.80 | 0.05 [0.04–0.09] | 100 | 11,126 [11,096–41,709] | 2,347,152 [2,330,275–2,365,163] | 0 | 1,648,793 [1,610,378–1,657,546] |
| ReadySet | 3 | 15.8 [15.3–18.6] | 3.12 [3.08–3.20] | 76 | 0 [0–291] | 131 [130–145] | 0 [0–1] | 0.80 | 0.43 [0.29–0.45] | 100 | 8,908 [8,863–8,926] | 2,163,260 [2,147,565–2,167,741] | 0 | 1,540,440 [1,529,028–1,552,010] |
| Redis, app invalidation | 3 | 18.3 [17.7–19.4] | 3.08 [3.07–3.14] | 76 | 0 [0–287] | 136 [131–137] | 0 [0–1] | 0.80 | 0.18 [0.13–0.30] | 100 | 51,184 [51,079–51,187] | 2,290,453 [2,259,014–2,296,696] | 0 | 1,584,620 [1,565,161–1,590,581] |
| Redis, TTL 1 s | 3 | 21.0 [18.8–22.9] | 3.07 [3.07–3.08] | 76 | 0 [0–286] | 134 [134–296] | 0 [0–1] | 0.80 [0.50–0.80] | 0.07 [0.06–0.08] | 100 | 105,880 [105,791–106,193] | 2,486,616 [2,431,768–2,487,431] | 0 | 1,656,835 [1,624,139–1,659,410] |
| pgpool-II query cache | 3 | 23.1 [23.0–24.2] | 2.97 [2.96–3.03] | 89 [84–92] | 0 [0–122] | 123 [114–125] | 0 [0–1.10] | 0.80 | 0.11 [0.07–0.28] | 100 | 8,501 [8,120–8,591] | 2,755,277 [2,751,642–2,773,120] | 0 | 1,758,234 [1,753,130–1,765,938] |
| pg_doorman (pooler, no cache) | 3 | 20.4 [18.5–20.6] | 3.42 [3.18–3.44] | 25 [22–58] | 0 [0–18.6] | 138 [130–1,355] | 0 [0–1] | 0.80 [0.20–0.80] | 0.07 [0.04–0.28] | 100 | 185,692 [184,771–186,151] | 2,740,603 [2,631,665–2,742,557] | 0 | 1,746,200 [1,682,126–1,751,366] |

### Read latency, 20% writes

pressagio-bench, open loop, 30 s warm-up + 60 s measured, Zipf 0.99; stale = reads older than a write acknowledged before the read started (online checker). p95 is not recorded by this client.

| system | n | read p50 µs | p90 | p95 | p99 | p99.9 | max | mean | write p50 µs | write p99 | ops/s | errors | timeouts | stale | hit % end | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 398 [394–402] | 545 [544–560] | n/a | 2,499 [2,496–2,580] | 6,681 [6,652–7,279] | 19,776 [19,759–49,447] | 490 [483–498] | 2,122 [2,097–2,177] | 8,823 [8,307–9,216] | 2,000 | 0 | 0 | 0 | - | 1.00× |
| Pressagio (sidecar) | 3 | 88.6 [87–89.1] | 495 [468–499] | n/a | 1,120 [1,032–1,248] | 3,916 [3,729–4,104] | 19,268 [16,876–24,281] | 166 [163–168] | 4,190 [4,176–4,313] | 15,180 [15,098–16,908] | 2,000 | 0 | 0 | 0 | 90.1 [89.9–90.5] | 4.50× |
| Pressagio (in-process, Node) | 3 | 1.78 [1.78–1.81] | 2.24 [2.07–3.00] | n/a | 162 [159–175] | 182 [179–197] | 3,241 [3,166–3,274] | 5.48 [5.40–6.98] | n/a | n/a | - | 0 | 0 | 0 | 100.0 | separate harness: 100,000 cached reads of 100 keys in one Node process |
| ReadySet | 3 | 143 [142–143] | 166 [165–166] | n/a | 205 [205–209] | 815 [798–845] | 1,866 [1,734–2,454] | 146 [145–146] | 2,304 [2,282–2,316] | 9,757 [8,970–10,150] | 2,000 | 0 | 0 | 987 [896–1,008] | - | 2.79× |
| Redis, app invalidation | 3 | 78.8 [77.8–78.8] | 541 [535–541] | n/a | 1,172 [1,169–1,313] | 4,571 [4,133–4,714] | 12,886 [12,837–24,199] | 252 [249–253] | 2,159 [2,128–2,187] | 9,159 [9,003–9,634] | 2,000 | 0 | 0 | 29 [22–51] | - | 5.05× |
| Redis, TTL 1 s | 3 | 460 [458–464] | 576 [561–578] | n/a | 2,038 [1,856–2,122] | 5,644 [4,903–5,816] | 25,592 [20,775–41,189] | 370 [360–372] | 2,144 [2,142–2,185] | 9,200 [8,757–9,830] | 2,000 | 0 | 0 | 37,926 [37,925–37,930] | - | 0.87× |
| pgpool-II query cache | 3 | 1,275,068 [1,250,951–1,329,594] | 1,343,226 [1,304,428–1,400,898] | n/a | 1,495,269 [1,361,052–1,546,650] | 1,506,804 [1,369,440–1,591,738] | 1,514,144 [1,374,683–1,624,244] | 1,278,168 [1,251,074–1,332,262] | 1,276,117 [1,250,951–1,329,594] | 1,498,415 [1,364,197–1,551,892] | 1,601 [1,536–1,636] | 156 [155–164] | 156 [155–164] | 60,377 [53,702–61,611] | - | 0.00× |
| pg_doorman (pooler, no cache) | 3 | 461 [455–461] | 572 [567–584] | n/a | 2,585 [2,503–2,693] | 8,200 [7,463–9,355] | 151,650 [138,019–215,089] | 545 [539–564] | 2,196 [2,163–2,226] | 9,699 [8,872–10,035] | 2,000 | 0 | 0 | 0 | - | 0.86× |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 47.4 [46.7–48.2] | 3.11 [3.08–3.20] | 76 [55.5–76] | 139 [8.75–260] | 1,814 [1,201–2,678] | 1.40 [0.70–1.40] | 0.90 [0.70–1] | 0.41 [0.25–0.43] | 100 | 186,541 [186,411–186,644] | 2,615,408 [2,534,191–2,667,503] | 0 | 1,613,006 [1,558,866–1,638,496] |
| Pressagio (sidecar) | 3 | 54.1 [52.2–58.5] | 3.00 [2.98–3.05] | 76 | 142 [16.0–212] | 1,845 [1,838–2,814] | 1.20 [1.10–1.30] | 0.80 [0.60–0.90] | 0.79 [0.56–0.80] | 100 | 72,821 [70,664–73,725] | 2,407,528 [2,196,317–2,513,640] | 0 | 1,501,319 [1,365,397–1,563,594] |
| ReadySet | 3 | 44.7 [39.6–45.5] | 3.17 [3.09–3.18] | 76 | 241 [29.6–250] | 2,709 [1,764–3,083] | 1.30 [1–1.60] | 0.60 [0.50–0.90] | 1.45 [1.44–1.54] | 100 [100.0–100] | 41,705 [41,672–42,109] | 2,035,653 [1,993,617–2,202,098] | 0 [0–19] | 1,374,549 [1,351,089–1,485,015] |
| Redis, app invalidation | 3 | 42.5 [42–42.7] | 3.07 [3.06–3.07] | 76 | 270 [266–272] | 1,868 [1,827–1,875] | 1.50 [1.30–1.60] | 0.90 [0.80–0.90] | 1.12 [0.96–1.26] | 100 | 96,672 [96,618–96,729] | 2,256,525 [2,256,454–2,348,900] | 0 | 1,467,307 [1,462,666–1,526,755] |
| Redis, TTL 1 s | 3 | 43.4 [42.1–44.8] | 3.06 [3.06–3.07] | 76 | 270 [264–281] | 1,865 [1,831–1,895] | 1.40 [1.30–1.40] | 0.90 | 0.70 [0.70–0.73] | 100 | 123,583 [123,446–123,598] | 2,410,325 [2,396,319–2,411,126] | 0 | 1,537,838 [1,520,711–1,538,495] |
| pgpool-II query cache | 3 | 26.4 [25.0–33.5] | 2.96 [2.94–3.21] | 92 [52.5–92] | 265 [255–272] | 1,301 [1,093–2,026] | 1.30 | 0.60 [0.50–0.90] | 0.60 [0.52–0.61] | 100 | 7,232 [7,206–8,035] | 3,278,879 [3,200,908–3,296,320] | 0 | 6,600,655 [5,729,744–7,870,015] |
| pg_doorman (pooler, no cache) | 3 | 44.6 [39.2–48.9] | 3.37 [3.18–3.42] | 29 [29–61] | 252 [251–271] | 1,767 [1,638–4,543] | 1.40 [1.20–1.40] | 0.40 [0.30–0.60] | 0.43 [0.42–0.44] | 100 | 184,067 [183,483–184,187] | 2,518,996 [2,322,251–2,573,161] | 0 [0–1] | 1,552,461 [1,434,233–1,589,422] |

### Endpoint (8 sequential queries per request, Fastify app, k6 open loop)

Latency of the whole HTTP request; p95 is not exported by the k6 summary used.

| system | n | p50 ms | p90 | p95 | p99 | p99.9 | max | mean | req/s | failed % | dropped | hit % end | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 3.24 [3.23–3.26] | 3.82 [3.79–3.85] | n/a | 22.9 [17.3–88.4] | 431 [386–560] | 547 [427–659] | 5.05 [4.73–6.17] | 300 [300–300] | 0 | 0 | - | 1.00× |
| Pressagio (sidecar) | 3 | 1.10 [1.10–1.10] | 1.22 [1.22–1.24] | n/a | 4.49 [4.47–4.50] | 7.15 [6.85–7.56] | 51.1 [47.6–64.5] | 1.23 [1.23–1.23] | 300 [300–300] | 0 | 0 | 100 [99.9–100] | 2.94× |
| Pressagio (in-process, Node) | 0 | n/a: the endpoint app uses the sidecar over TCP (in-process measured separately) | | | | | | | | | | | |
| ReadySet | 3 | 1.54 [1.54–1.56] | 1.81 [1.77–2.70] | n/a | 1,186 [1,144–1,289] | 1,485 [1,451–1,518] | 1,531 [1,514–1,561] | 38.3 [36.4–60.8] | 297 [296–297] | 0 | 169 [160–210] | - | 2.10× |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 19.9 [19.2–19.9] | 3.37 [3.28–3.39] | 35.5 [30.5–49.5] | 285 [283–285] | 80.7 [74.4–84.1] | 1 | 0.70 [0.60–0.70] | 0.02 [0.02–0.04] | 100 | 146,240 [145,581–146,805] | 2,487,705 [2,475,736–2,503,017] | 0 | 4,325,763 [4,313,572–4,342,206] |
| Pressagio (sidecar) | 3 | 16.7 [15.7–17.4] | 3.39 [3.30–3.43] | 29.5 [29.5–47.5] | 286 [285–286] | 82.8 [76.8–83.0] | 1 | 0.70 | 0.12 [0.11–0.13] | 100 | 5,701 [5,603–5,845] | 1,490,238 [1,479,717–1,496,237] | 0 | 1,008,720 [1,001,186–1,011,708] |
| ReadySet | 3 | 17.7 [17.0–28.7] | 3.29 [3.07–3.38] | 54 [44–78] | 285 [283–286] | 82.7 [79.0–90.7] | 1.10 [1–1.10] | 0.70 [0.60–0.70] | 0.21 [0.15–0.23] | 100 | 5,607 [5,261–5,969] | 1,443,373 [1,416,495–1,443,787] | 0 | 964,957 [950,295–966,778] |

### Database CPU at equal offered load

Same open-loop load for every system (8 000 ops/s, 64 connections, 1 % writes, Zipf 0.99 over 100 000 keys), 240 s windows so that CloudWatch has full minutes; database CPU is the CloudWatch CPUUtilization mean of the writer over the window.

| system | n | read p50 µs | p90 | p95 | p99 | p99.9 | max | mean | write p50 µs | write p99 | ops/s | errors | timeouts | stale | hit % end | DB CPU % | DB CPU-s / 1k reads | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 369 [364–374] | 479 [445–536] | n/a | 2,927 [2,808–3,768] | 13,738 [9,658–29,327] | 123,404 [64,291–216,007] | 478 [476–583] | 2,419 [2,400–2,421] | 11,239 [10,314–12,329] | 8,000 | 0 | 0 | 0 | - | 51.0 [49.4–51.3] | 0.13 [0.12–0.13] | 1.00× |
| Pressagio (sidecar) | 3 | 73.2 [71.7–79.9] | 92.2 [91.6–97.3] | n/a | 629 [622–637] | 2,441 [2,259–2,480] | 15,499 [11,542–39,977] | 99.7 [99.6–104] | 3,988 [3,862–4,026] | 9,593 [9,003–10,052] | 8,000 | 0 | 0 | 0 | 98.1 [94.7–98.7] | 25.4 [23.6–26.1] | 0.06 [0.06–0.07] | 5.04× |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | | | | | |
| ReadySet | 3 | 121 [117–121] | 150 [146–151] | n/a | 283 [231–326] | 1,372 [1,165–2,022] | 10,027 [3,457–71,828] | 133 [128–140] | 2,398 [2,386–2,501] | 6,226 [6,091–6,537] | 8,000 | 0 | 0 | 3,436 [2,845–3,450] | - | 20.3 [19.3–20.4] | 0.05 [0.05–0.05] | 3.04× |
| Redis, app invalidation | 0 | n/a: not run at equal load (budget); its database CPU at 2 000 ops/s is in the read-latency table | | | | | | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: not run at equal load (budget); its database CPU at 2 000 ops/s is in the read-latency table | | | | | | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: no database CPU to save | | | | | | | | | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 51.0 [49.4–51.3] | 2.84 [2.65–2.84] | 140 [140–140] | 270 [8.52–278] | 412 [411–414] | 1.10 [0.50–1.20] | 0.90 [0.90–1] | 0.04 [0.04–0.04] | 100 | 2,175,701 [2,175,537–2,175,926] | 12,514,600 [12,438,235–12,680,303] | 0 | 6,279,481 [6,232,459–6,383,913] |
| Pressagio (sidecar) | 3 | 25.4 [23.6–26.1] | 2.62 [2.61–2.66] | 140 | 274 [4.98–276] | 404 [403–413] | 1.10 [0.30–1.20] | 0.90 | 0.38 [0.30–0.61] | 100 | 144,625 [97,025–167,907] | 7,170,952 [6,916,752–7,225,527] | 0 | 4,647,792 [4,552,544–4,702,955] |
| ReadySet | 3 | 20.3 [19.3–20.4] | 2.96 [2.85–2.98] | 140 | 248 [125–291] | 399 [391–409] | 1 [0.80–1.10] | 0.80 [0.80–0.90] | 0.97 [0.84–1.06] | 100 | 41,644 [41,593–41,688] | 6,352,514 [6,344,077–6,363,798] | 0 | 4,308,225 [4,296,646–4,315,705] |

### sysbench oltp_read_only (Percona protocol)

Percona protocol: 8 tables × 10 000 000 rows (~19 GB, larger than the writer's buffer cache), 64 client threads, 1 200 s per cell, `--db-ps-mode=disable` (simple query protocol with literal values) `--skip_trx=on`, systems rotated per repetition. A low-rate stale checker (200 ops/s, 10 % writes on `kv`) runs through the same system during each cell. "Pressagio (before fix)" rows are the two cells run with the build that had the simple-protocol bug (see Problems); the Pressagio rows use the fixed build (commit 6f39e75). ReadySet rows ran on copy-on-write clone 2 (same instance class, ReadySet on r7g.xlarge with `--memory-limit 12 GiB`). Control cells on that clone, direct, no cache: read-only 9 699 QPS, read-write 5 835 QPS (original cluster: 10 738–11 474 and 5 254–5 495), so the clone is within about ±10 % of the original; they are in `aurora/clone-control/` and not in the tables.

| system | n | QPS | TPS | p50 ms | p90 | p95 | p99 | p99.9 | max | mean | errors | reconnects | checker stale | checker reads |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 11,283 [10,738–11,474] | 806 [767–820] | 80.0 [75.8–80.0] | 95.8 [90.8–107] | 103 [99.3–123] | 130 [128–150] | 180 [177–204] | 420 [400–748] | 79.4 [78.1–83.4] | 0 | 0 | 0 | 210,766 [210,723–210,793] |
| Pressagio (sidecar) | 3 | 19,983 [14,364–20,223] | 1,427 [1,026–1,445] | 41.1 [40.4–57.9] | 54.8 [53.9–95.8] | 63.3 [62.2–111] | 197 [193–197] | 227 [223–236] | 303 [299–457] | 44.8 [44.3–62.4] | 0 | 0 | 0 | 210,720 [210,610–210,759] |
| Pressagio (sidecar), build before the simple-protocol fix | 2 | 567 [559–576] | 40.5 [39.9–41.1] | 1,576 [1,562–1,590] | 1,648 [1,619–1,678] | 1,678 [1,648–1,709] | 1,756 [1,709–1,803] | 1,956 [1,904–2,009] | 2,009 [1,967–2,050] | 1,579 [1,555–1,604] | 0 | 0 | 0 | 210,660 [210,523–210,796] |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | |
| ReadySet | 3 | 13,472 [10,022–13,541] | 962 [716–967] | 63.3 [63.3–81.5] | 81.5 [80.0–101] | 89.2 [87.6–130] | 137 [130–164] | 427 [419–1,070] | 1,067 [705–2,896] | 66.5 [66.2–89.4] | 0 | 0 | 10,111 [5,662–20,671] | 210,380 [209,166–210,402] |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 99.5 [99.4–99.5] | 3.19 [3.16–3.20] | 77.3 [77.1–85.1] | 277 [164–597] | 136 [135–141] | 0.90 | 0.70 | 0.02 [0.02–0.02] | 99.7 [99.1–99.9] | 13,812,012 [13,157,619–14,043,607] | 79,485,063 [75,128,896–80,087,106] | 224,934 [92,650–601,118] | 403,468,326 [384,028,223–409,833,364] |
| Pressagio (sidecar) | 3 | 95.0 [94.7–95.5] | 3.11 [3.11–3.12] | 83.9 [83.6–84.1] | 194 [137–908] | 240 [189–266] | 0.90 [0.80–0.90] | 0.50 [0.50–0.60] | 0.04 [0.04–0.05] | 99.9 [98.8–99.9] | 12,181,100 [11,506,525–12,310,039] | 83,134,961 [80,920,362–85,448,941] | 119,596 [56,630–872,613] | 694,776,367 [507,495,071–703,204,335] |
| Pressagio (sidecar), build before the simple-protocol fix | 2 | 49.5 [48.0–51.1] | 2.94 [2.93–2.95] | 80.5 [77–84.1] | 484 [427–541] | 143 [141–145] | 0.90 | 0.65 [0.60–0.70] | 0.01 [0.01–0.01] | 99.6 [99.4–99.7] | 7,723,506 [7,621,561–7,825,452] | 57,158,609 [56,716,369–57,600,849] | 244,562 [173,635–315,489] | 46,525,684 [46,185,276–46,866,093] |
| ReadySet | 3 | 70.6 [53.9–73.3] | 3.22 [3.19–3.22] | 79 [79–79.1] | 41.7 [23.2–64.7] | 114 [112–207] | 1 | 0.60 | 0.02 [0.02–0.02] | 99.9 [99.9–100.0] | 5,064,895 [3,819,841–5,118,398] | 70,634,915 [65,283,586–94,252,432] | 49,655 [28,075–76,394] | 463,835,162 [346,316,574–467,834,800] |

Rig resources (averages over the window from 1 s /proc samples; RSS = maximum; network per VM, per-process network is not sampled):

| system | app CPU % | app edge-a CPU % | app edge-a RSS MB | app edge-b CPU % | app edge-b RSS MB | app net_rx_MBps | app net_tx_MBps | app node RSS MB | app pressagio-bench CPU % | app pressagio-bench RSS MB | gate CPU % | gate net_rx_MBps | gate net_tx_MBps | gate pressagio-gate CPU % | gate pressagio-gate RSS MB | load CPU % | load net_rx_MBps | load net_tx_MBps | load pressagio-bench CPU % | load pressagio-bench RSS MB | load readyset CPU % | load readyset RSS MB | load sysbench CPU % | load sysbench RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 4.40 | 261 [3–261] | 4.40 | 3 | 1 | 0.31 | 20 | 4.50 | 5 | 3.90 | 0.24 | 1.11 | 12.5 | 32 [25–32] | 5.90 [5.60–6.40] | 34.3 [32.6–34.8] | 1.74 [1.66–1.77] | 23.8 [22.5–26.2] | 66 | - | - | 0 | 8 [8–11] |
| Pressagio (sidecar) | 43.6 [34.7–43.8] | 184 [144–185] | 3,955 [2,346–4,656] | 8.10 [7.70–8.10] | 3 | 61.4 [45.1–61.9] | 62.9 [45.8–63.5] | 21 [20–21] | 5.30 [5.30–5.50] | 5 | 38.8 [38.2–40] | 59.3 [43.6–59.9] | 60.6 [44.9–61.2] | 84.8 [83.1–87.5] | 29 [29–30] | 6.20 [4.90–6.40] | 60.6 [43.7–61.3] | 3.03 [2.37–3.48] | 0 | 11 | 0.10 | 3 | 26.9 [20.9–26.9] | 58 [58–60] |
| Pressagio (sidecar), build before the simple-protocol fix | 4.75 [4.70–4.80] | 12.8 [12.6–12.9] | 222 [184–261] | 4.70 | 3 | 2.86 [2.83–2.89] | 2.28 [2.25–2.31] | 21 | 5 | 5 | 12.4 [12.3–12.5] | 3.44 [3.39–3.48] | 4.31 [4.27–4.36] | 29.7 [29.4–30] | 32 | 0.90 | 1.77 [1.74–1.79] | 0.11 [0.10–0.11] | - | - | - | - | 1.45 [1.40–1.50] | 57 |
| ReadySet | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - | 5 [3.90–7.30] | 40.5 [30.1–40.7] | 1.80 [1.34–1.81] | 4.70 [4.50–4.80] | 5 | 0 | 24 [21–24] | 20.1 [15.8–20.2] | 41 |

### sysbench oltp_read_write (Percona protocol)

Percona protocol: 8 tables × 10 000 000 rows (~19 GB, larger than the writer's buffer cache), 64 client threads, 1 200 s per cell, `--db-ps-mode=disable` (simple query protocol with literal values) `--skip_trx=on`, systems rotated per repetition. A low-rate stale checker (200 ops/s, 10 % writes on `kv`) runs through the same system during each cell. "Pressagio (before fix)" rows are the two cells run with the build that had the simple-protocol bug (see Problems); the Pressagio rows use the fixed build (commit 6f39e75). ReadySet rows ran on copy-on-write clone 2 (same instance class, ReadySet on r7g.xlarge with `--memory-limit 12 GiB`). Control cells on that clone, direct, no cache: read-only 9 699 QPS, read-write 5 835 QPS (original cluster: 10 738–11 474 and 5 254–5 495), so the clone is within about ±10 % of the original; they are in `aurora/clone-control/` and not in the tables.

| system | n | QPS | TPS | p50 ms | p90 | p95 | p99 | p99.9 | max | mean | errors | reconnects | checker stale | checker reads |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 5,448 [5,254–5,495] | 303 [292–305] | 215 [212–223] | 253 [253–258] | 267 [267–272] | 320 [314–320] | 405 [405–419] | 630 [626–912] | 211 [210–219] | 1 [1–6] | 0 | 0 | 210,713 [210,621–210,801] |
| Pressagio (sidecar) | 3 | 5,719 [5,644–5,760] | 318 [314–320] | 197 [197–200] | 244 [244–253] | 272 [267–277] | 357 [350–363] | 419 [412–427] | 615 [584–654] | 201 [200–204] | 5 [4–13] | 0 | 0 | 210,701 [210,632–210,718] |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | |
| ReadySet | 3 | 8,323 [7,667–8,415] | 462 [426–467] | 137 [137–140] | 177 [170–190] | 197 [190–293] | 267 [253–451] | 419 [412–862] | 797 [775–1,335] | 138 [137–150] | 7 [5–10] | 0 | 150,351 [120,430–199,368] | 210,372 [210,332–210,414] |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 99.1 [98.9–99.1] | 3.13 [3.12–3.13] | 84.3 [83.1–84.6] | 260 [215–432] | 7,175 [6,998–7,232] | 1.60 [1.60–1.90] | 0.70 | 2.30 [2.26–2.31] | 99.8 [99.7–100.0] | 6,792,198 [6,569,626–6,849,530] | 62,465,370 [62,099,825–69,820,370] | 133,205 [31,364–168,231] | 152,945,443 [148,901,703–154,573,519] |
| Pressagio (sidecar) | 3 | 98.3 [98.3–98.4] | 2.94 [2.94–2.94] | 77.1 [77–77.2] | 538 [496–597] | 7,599 [7,370–7,812] | 1.40 [1.30–1.50] | 0.20 | 2.69 [2.68–2.70] | 99.8 [99.8–100.0] | 5,081,902 [5,069,069–5,140,788] | 68,459,817 [64,709,976–73,687,121] | 116,168 [17,012–145,238] | 160,182,070 [158,083,769–161,206,916] |
| ReadySet | 3 | 96.0 [89.3–97.0] | 3.15 [3.11–3.17] | 79.3 [79.2–79.4] | 27.3 [24.6–164] | 10,454 [9,576–10,528] | 1.60 [1.30–1.80] | 0.60 [0.50–0.60] | 4.48 [3.93–4.50] | 99.9 [99.7–100.0] | 4,706,093 [4,332,606–4,752,804] | 50,913,530 [48,515,288–56,323,519] | 45,199 [21,668–152,483] | 227,215,872 [209,865,015–229,830,690] |

Rig resources (averages over the window from 1 s /proc samples; RSS = maximum; network per VM, per-process network is not sampled):

| system | app CPU % | app edge-a CPU % | app edge-a RSS MB | app edge-b CPU % | app edge-b RSS MB | app net_rx_MBps | app net_tx_MBps | app node RSS MB | app pressagio-bench CPU % | app pressagio-bench RSS MB | app pressagio-gate CPU % | app pressagio-gate RSS MB | gate CPU % | gate net_rx_MBps | gate net_tx_MBps | gate pressagio-gate CPU % | gate pressagio-gate RSS MB | load CPU % | load net_rx_MBps | load net_tx_MBps | load pressagio-bench CPU % | load pressagio-bench RSS MB | load readyset CPU % | load readyset RSS MB | load sysbench CPU % | load sysbench RSS MB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 [3–5.10] | 4.50 [4.50–8.20] | 270 [270–790] | 4.40 [4.40–4.50] | 3 | 1 [1–1.09] | 0.31 [0.31–0.40] | 20 [20–21] | 4.50 | 5 | 3.70 | 607 | 4 [3.90–4] | 0.23 [0.23–0.32] | 1.11 [1.10–1.11] | 12.5 [12.4–12.5] | 32 | 3.30 [3–3.40] | 13.0 [12.5–13.2] | 0.91 [0.88–0.92] | 13 [11.6–13.1] | 71 | - | - | 0 | 8 |
| Pressagio (sidecar) | 18.2 [17.5–18.7] | 70 [67–72.2] | 4,433 [4,364–4,445] | 7 [6.90–7] | 53 [28–53] | 15.3 [15.1–15.4] | 15.0 [14.8–15.1] | 20 | 5.40 | 5 | - | - | 22.2 [22.2–22.3] | 15.2 [15.1–15.3] | 16.6 [16.4–16.7] | 50.1 [50–50.4] | 52 [52–53] | 2.50 [2.40–2.50] | 13.6 [13.5–13.7] | 0.94 [0.93–0.95] | 0 | 11 | 0.10 | 3 | 8.70 [8.50–8.70] | 63 [62–63] |
| ReadySet | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - | - | 4.90 [4.30–5.10] | 19.6 [18.1–19.8] | 1.23 [1.14–1.25] | 4.60 [4.60–4.90] | 5 [5–10] | 0 | 26 [22–26] | 13 [13–13.1] | 45 |

### BenchBase YCSB-A

**YCSB on a copy-on-write clone of the same cluster, same instance class** (Aurora clone `pressagio-bench-ycsb`, writer db.r7g.large, with its own Spot rig of the same instance types: gate c7g.large, app c7g.xlarge, load c7g.xlarge). BenchBase YCSB over pgjdbc 42.x (scale factor 1 000 = 1 000 000 rows in `usertable`), 16 terminals, 10 min warm-up + 20 min measured, **one repetition per system**; Pressagio runs on a copy of the database whose `usertable` is tracked through the Gate. The Pressagio rows use the build with the pgjdbc row-description fix (commit 13e63a8), with the Edges restarted cold before each cell. "Pressagio, before the pgjdbc row-description fix" is the YCSB-C cell run with commit 6f39e75: there the Edge refused 978 388 of 5 297 735 fills (18.5 %, all `fill_rejected_types`) because pgjdbc's named statements first described from a cache hit kept no row description; it still reached 23 185 txn/s vs 17 670 direct (p50 610 vs 791 µs). The load step (`aurora/ycsb-load/`) is not a measured cell.

| system | n | txn/s | p50 µs | p90 | p95 | p99 | p99.9 | max | mean | hit % end |
|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1 | 3,001 | 4,611 | 10,643 | 13,316 | 23,142 | n/a | 183,802 | 5,331 | - |
| Pressagio (sidecar) | 1 | 1,760 | 6,759 | 19,361 | 23,689 | 39,541 | n/a | 282,591 | 9,092 | 45.1 |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | |
| ReadySet | 0 | n/a: not run: 30 min per cell, budget; ReadySet's consistency and speed are measured by the other suites | | | | | | | | |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1 | 94.1 | 3.45 | 21 | 4,754 | 18,249 | 2.30 | 0.50 | 3.44 | 100 | 5,491,044 | 65,965,945 | 0 | 17,124,009 |
| Pressagio (sidecar) | 1 | 94.0 | 3.41 | 21 | 3,613 | 10,916 | 1.10 | 0.30 | 2.09 | 100 | 3,537,013 | 61,435,155 | 0 | 32,150,912 |

Rig resources (averages over the window from 1 s /proc samples; RSS = maximum; network per VM, per-process network is not sampled):

| system | app CPU % | app edge-a CPU % | app edge-a RSS MB | app edge-b CPU % | app edge-b RSS MB | app net_rx_MBps | app net_tx_MBps | app node RSS MB | gate CPU % | gate net_rx_MBps | gate net_tx_MBps | gate pressagio-gate CPU % | gate pressagio-gate RSS MB | load CPU % | load java CPU % | load java RSS MB | load net_rx_MBps | load net_tx_MBps |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1.80 | 3.40 | 2,377 | 3.30 | 3 | 0.99 | 0.29 | 20 | 3.90 | 0.23 | 1.10 | 12.1 | 11 | 2.40 | 9.50 | 583 | 2.10 | 2.30 |
| Pressagio (sidecar) | 4.90 | 20.7 | 2,447 | 4.80 | 16 | 3.44 | 3.06 | 20 | 10.4 | 4.27 | 4.57 | 25.7 | 27 | 4.80 | 6.30 | 504 | 1.25 | 2.09 |

### BenchBase YCSB-B

**YCSB on a copy-on-write clone of the same cluster, same instance class** (Aurora clone `pressagio-bench-ycsb`, writer db.r7g.large, with its own Spot rig of the same instance types: gate c7g.large, app c7g.xlarge, load c7g.xlarge). BenchBase YCSB over pgjdbc 42.x (scale factor 1 000 = 1 000 000 rows in `usertable`), 16 terminals, 10 min warm-up + 20 min measured, **one repetition per system**; Pressagio runs on a copy of the database whose `usertable` is tracked through the Gate. The Pressagio rows use the build with the pgjdbc row-description fix (commit 13e63a8), with the Edges restarted cold before each cell. "Pressagio, before the pgjdbc row-description fix" is the YCSB-C cell run with commit 6f39e75: there the Edge refused 978 388 of 5 297 735 fills (18.5 %, all `fill_rejected_types`) because pgjdbc's named statements first described from a cache hit kept no row description; it still reached 23 185 txn/s vs 17 670 direct (p50 610 vs 791 µs). The load step (`aurora/ycsb-load/`) is not a measured cell.

| system | n | txn/s | p50 µs | p90 | p95 | p99 | p99.9 | max | mean | hit % end |
|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1 | 9,624 | 1,156 | 3,227 | 4,352 | 7,398 | n/a | 193,276 | 1,661 | - |
| Pressagio (sidecar) | 1 | 11,856 | 627 | 2,008 | 5,270 | 12,962 | n/a | 220,276 | 1,348 | - |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | |
| ReadySet | 0 | n/a: not run: 30 min per cell, budget; ReadySet's consistency and speed are measured by the other suites | | | | | | | | |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1 | 98.1 | 3.45 | 21 | 1,718 | 4,735 | 1.10 | 0.50 | 0.14 | 100.0 | 17,364,043 | 97,068,427 | 6,122 | 33,165,017 |
| Pressagio (sidecar) | 1 | 90.5 | 3.42 | 21 | 5,069 | 6,330 | 1.30 | 0.50 | 0.64 | 100.0 | 6,141,917 | 53,363,225 | 362 | 21,533,032 |

Rig resources (averages over the window from 1 s /proc samples; RSS = maximum; network per VM, per-process network is not sampled):

| system | app CPU % | app edge-a CPU % | app edge-a RSS MB | app edge-b CPU % | app edge-b RSS MB | app net_rx_MBps | app net_tx_MBps | app node RSS MB | gate CPU % | gate net_rx_MBps | gate net_tx_MBps | gate pressagio-gate CPU % | gate pressagio-gate RSS MB | load CPU % | load java CPU % | load java RSS MB | load net_rx_MBps | load net_tx_MBps |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 0 | - | - | - | - | 0 | 0 | 19 | 0.40 | 0.01 | 0.01 | 1 | 9 | 6.30 | 27.7 | 1,318 | 11.1 | 2.87 |
| Pressagio (sidecar) | 15.5 | 66.9 | 3,441 | 6.50 | 16 | 7 | 15.6 | 20 | 10.1 | 5.15 | 5.70 | 25.3 | 16 | 8.50 | 34.7 | 1,477 | 13.7 | 3.65 |

### BenchBase YCSB-C

**YCSB on a copy-on-write clone of the same cluster, same instance class** (Aurora clone `pressagio-bench-ycsb`, writer db.r7g.large, with its own Spot rig of the same instance types: gate c7g.large, app c7g.xlarge, load c7g.xlarge). BenchBase YCSB over pgjdbc 42.x (scale factor 1 000 = 1 000 000 rows in `usertable`), 16 terminals, 10 min warm-up + 20 min measured, **one repetition per system**; Pressagio runs on a copy of the database whose `usertable` is tracked through the Gate. The Pressagio rows use the build with the pgjdbc row-description fix (commit 13e63a8), with the Edges restarted cold before each cell. "Pressagio, before the pgjdbc row-description fix" is the YCSB-C cell run with commit 6f39e75: there the Edge refused 978 388 of 5 297 735 fills (18.5 %, all `fill_rejected_types`) because pgjdbc's named statements first described from a cache hit kept no row description; it still reached 23 185 txn/s vs 17 670 direct (p50 610 vs 791 µs). The load step (`aurora/ycsb-load/`) is not a measured cell.

| system | n | txn/s | p50 µs | p90 | p95 | p99 | p99.9 | max | mean | hit % end |
|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1 | 17,670 | 791 | 1,108 | 1,395 | 3,348 | n/a | 213,271 | 904 | - |
| Pressagio (sidecar) | 1 | 22,196 | 644 | 1,210 | 1,290 | 1,389 | n/a | 33,546 | 720 | - |
| Pressagio (sidecar), build before the pgjdbc row-description fix | 1 | 23,185 | 610 | 1,177 | 1,263 | 1,370 | n/a | 28,807 | 689 | - |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | |
| ReadySet | 0 | n/a: not run: 30 min per cell, budget; ReadySet's consistency and speed are measured by the other suites | | | | | | | | |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | |

Aurora (CloudWatch 1-minute averages over the window) and pg_stat_database deltas over the cell:

| system | n | CPU % | FreeableMemory GB | connections | read IOPS | write IOPS | read latency ms | write latency ms | commit latency ms | buffer hit % | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1 | 96.8 | 3.44 | 20.5 | 250 | 40.9 | 0.90 | 0.40 | 0.01 | 100.0 | 31,971,804 | 176,411,421 | 760 | 56,423,008 |
| Pressagio (sidecar) | 1 | 23.3 | 3.43 | 20.5 | 284 | 43.6 | 0.90 | 0.40 | 0.01 | 100 | 5,222,447 | 77,030,812 | 0 | 33,756,248 |
| Pressagio (sidecar), build before the pgjdbc row-description fix | 1 | 24.3 | 3.43 | 20.5 | 330 | 40.2 | 0.90 | 0.40 | 0.01 | 99.9 | 5,431,705 | 77,004,905 | 142,926 | 33,996,591 |

Rig resources (averages over the window from 1 s /proc samples; RSS = maximum; network per VM, per-process network is not sampled):

| system | app CPU % | app edge-a CPU % | app edge-a RSS MB | app edge-b CPU % | app edge-b RSS MB | app net_rx_MBps | app net_tx_MBps | app node RSS MB | gate CPU % | gate net_rx_MBps | gate net_tx_MBps | gate pressagio-gate CPU % | gate pressagio-gate RSS MB | load CPU % | load edge-a RSS MB | load java CPU % | load java RSS MB | load net_rx_MBps | load net_tx_MBps |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 1.10 | 1.40 | 5 | 1.30 | 3 | 0.40 | 0.12 | 20 | 1.80 | 0.10 | 0.46 | 5.60 | 10 | 11.5 | - | 50.5 | 2,098 | 20.9 | 4.31 |
| Pressagio (sidecar) | 25.7 | 110 | 3,679 | 7.20 | 3 | 8.81 | 27.4 | 20 | 6.30 | 3.47 | 4.42 | 17.2 | 15 | 15.5 | - | 65.4 | 2,174 | 26.1 | 5.52 |
| Pressagio (sidecar), build before the pgjdbc row-description fix | 26.4 | 110 | 3,605 | 7.40 | 3 | 9.13 | 28.5 | 20 | 6.80 | 3.60 | 4.55 | 18.1 | 12 | 17.1 | 2 | 70.7 | 2,269 | 27.2 | 5.93 |

### Chaos under the online stale checker

| run | checked reads | stale | future | errors | timeouts | read p50 µs | read p99 µs | write p50 µs |
|---|---|---|---|---|---|---|---|---|
| chaos: Aurora writer reboot | 782,167 | 0 | 0 | 16825 | 0 | 248 | 1,327 | 3,953 |

Writer reboot (`aws rds reboot-db-instance` at 90 s into a 2 000 ops/s checker run through both Edges, writes through the Edges and the Gate): the writer was back after ~55 s; the Gate exited on its lost control connection and was restarted once by the supervisor. 0 stale and 0 future reads in 782 167 checked reads; the errors are the requests made while the writer was down. Event log: `aurora/chaos/events.log`.

### Efficiency

Database cost attributed by CPU: Aurora db.r7g.large I/O-Optimized at 0.359 $/h for 2 vCPU, so a CPU-second costs 0.000050 $. Cache tier: the VM(s) the system adds (Gate c7g.large for Pressagio; the ReadySet c7g.xlarge), billed per hour at the measured throughput. At saturation (sysbench) the $ per million queries = (Aurora + cache VMs) $/h ÷ queries per hour.

| workload | system | DB CPU-s per 1 000 reads | Aurora $ per million reads (CPU-attributed) | cache tier $ per million reads |
|---|---|---|---|---|
| db-cpu | direct (no cache) | 0.129 | 0.0064 | 0.0000 |
| db-cpu | Pressagio (sidecar) | 0.064 | 0.0032 | 0.0025 |
| db-cpu | ReadySet | 0.051 | 0.0026 | 0.0051 |
| read-latency 1 % | direct (no cache) | 0.252 | 0.0126 | 0.0000 |
| read-latency 1 % | Pressagio (sidecar) | 0.187 | 0.0093 | 0.0102 |
| read-latency 1 % | ReadySet | 0.160 | 0.0080 | 0.0203 |
| read-latency 1 % | Redis, app invalidation | 0.185 | 0.0092 | 0.0000 |
| read-latency 1 % | Redis, TTL 1 s | 0.213 | 0.0106 | 0.0000 |
| read-latency 1 % | pgpool-II query cache | 0.233 | 0.0116 | 0.0000 |
| read-latency 1 % | pg_doorman (pooler, no cache) | 0.206 | 0.0103 | 0.0000 |

| sysbench | system | QPS | (Aurora + cache VM) $/h | $ per million queries |
|---|---|---|---|---|
| ro | direct (no cache) | 11,283 | 0.3590 | 0.0088 |
| ro | Pressagio (sidecar) | 19,983 | 0.4315 | 0.0060 |
| ro | Pressagio (sidecar), build before the simple-protocol fix | 567 | 0.3590 | 0.1758 |
| ro | ReadySet | 13,472 | 0.5040 | 0.0104 |
| rw | direct (no cache) | 5,448 | 0.3590 | 0.0183 |
| rw | Pressagio (sidecar) | 5,719 | 0.4315 | 0.0210 |
| rw | ReadySet | 8,323 | 0.5040 | 0.0168 |

### Charts

![db-cpu-db-cpu](aurora/charts/db-cpu-db-cpu.png)
![db-cpu-sysbench-ro](aurora/charts/db-cpu-sysbench-ro.png)
![db-cpu-sysbench-rw](aurora/charts/db-cpu-sysbench-rw.png)
![hit-ratio-endpoint](aurora/charts/hit-ratio-endpoint.png)
![hit-ratio-read-latency](aurora/charts/hit-ratio-read-latency.png)
![hit-ratio-ycsb-b](aurora/charts/hit-ratio-ycsb-b.png)
![read-latency-wr0.01](aurora/charts/read-latency-wr0.01.png)
![read-latency-wr0.2](aurora/charts/read-latency-wr0.2.png)
![sysbench-ro-qps](aurora/charts/sysbench-ro-qps.png)
![sysbench-rw-qps](aurora/charts/sysbench-rw-qps.png)

## Supabase

Rig on Spot in us-west-2c (the AZ with the lowest RTT to the Supabase pooler; the on-demand vCPU quota was taken by the Aurora rig): supabase-gate c7g.large, supabase-app and supabase-load c7g.xlarge. Supabase is reached through its Supavisor session pooler (the direct database host is IPv6-only); each VM runs a local pgbouncer (session mode, TLS to Supavisor) so that connections are reused. Supavisor caps the project at 15 client connections in session mode: 11 on the Gate VM (4 are the Gate's own control connections) and 4 on the app VM for the direct baselines, so every Supabase cell runs at most 3 client connections and the rates are calibrated to that (300 ops/s for read latency). The tripwire (logical decoding slot) is not available through the pooler and is off; tracked writes still go through the Gate. Each path (direct and Pressagio) has the same single pgbouncer hop. SELECT 1 from us-west-2c: ~0.69 ms.

### Read latency, 1% writes

pressagio-bench, open loop, 30 s warm-up + 60 s measured, Zipf 0.99; stale = reads older than a write acknowledged before the read started (online checker). p95 is not recorded by this client.

| system | n | read p50 µs | p90 | p95 | p99 | p99.9 | max | mean | write p50 µs | write p99 | ops/s | errors | timeouts | stale | hit % end | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,038 [1,033–1,725] | 1,722 [1,249–1,938] | n/a | 2,752 [2,548–2,773] | 3,072 [2,814–129,827] | 5,980 [5,349–177,078] | 1,502 [1,139–1,765] | 2,961 [2,941–3,873] | 1,083,179 [921,174–1,524,630] | 300 | 10 | 10 | 0 | - | 1.00× |
| Pressagio (sidecar) | 3 | 82.4 [81.4–87] | 98.3 [94.2–2,640] | n/a | 2,851 [126–3,045] | 4,071 [3,381–4,288] | 9,437 [4,669–33,980] | 150 [106–813] | 6,746 [6,459–6,836] | 12,419 [8,700–15,638] | 300 | 0 | 0 | 0 | 92.9 [70.9–96.8] | 12.59× |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | | | |
| ReadySet | 0 | n/a: needs a logical-replication connection: the Supabase pooler does not carry replication and the direct host is IPv6-only (the VPC has no IPv6) | | | | | | | | | | | | | | |
| Redis, app invalidation | 3 | 79.9 [79.4–80.9] | 2,673 [2,658–2,920] | n/a | 2,933 [2,927–3,183] | 3,494 [3,428–3,697] | 6,136 [5,493–10,969] | 980 [975–1,054] | 2,998 [2,159–3,639] | 1,722,810 [1,484,784–2,142,241] | 300 | 10 | 10 | 0 | - | 12.99× |
| Redis, TTL 1 s | 3 | 2,435 [1,856–2,449] | 2,685 [2,126–2,763] | n/a | 2,951 [2,632–4,940] | 3,510 [3,008–42,500] | 5,882 [4,854–67,371] | 1,777 [1,407–1,970] | 2,845 [2,107–2,912] | 1,346,372 [564,658–1,370,489] | 300 | 10 | 10 | 366 [207–411] | - | 0.43× |
| pgpool-II query cache | 0 | n/a: not run on Supabase (unusable on Aurora at the same load) | | | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: not run on Supabase (equal to direct on Aurora) | | | | | | | | | | | | | | |

pg_stat_database deltas over the cell (Supabase exposes no instance metrics for a shared project):

| system | n | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|
| direct (no cache) | 3 | 27,837 [27,696–27,923] | 86,289 [85,402–86,519] | 0 [0–2,226] | 135,385 [134,605–136,150] |
| Pressagio (sidecar) | 3 | 2,015 [1,780–11,319] | 11,428 [10,682–38,659] | 0 [0–3,876] | 110,823 [109,892–122,060] |
| Redis, app invalidation | 3 | 11,715 [11,710–11,737] | 38,847 [38,489–39,004] | 0 | 118,789 [117,775–119,648] |
| Redis, TTL 1 s | 3 | 19,809 [19,769–19,901] | 62,293 [61,792–62,568] | 0 [0–1] | 126,474 [125,796–127,505] |

### Read latency, 20% writes

pressagio-bench, open loop, 30 s warm-up + 60 s measured, Zipf 0.99; stale = reads older than a write acknowledged before the read started (online checker). p95 is not recorded by this client.

| system | n | read p50 µs | p90 | p95 | p99 | p99.9 | max | mean | write p50 µs | write p99 | ops/s | errors | timeouts | stale | hit % end | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,048 [936–1,998] | 1,225 [1,091–2,185] | n/a | 2,294 [1,401–2,476] | 7,545 [2,523–15,720] | 9,932,112 [9,923,723–9,940,500] | 2,513 [1,649–3,414] | 2,783 [2,708–2,877] | 3,484 [3,297–4,391] | 300 | 10 | 10 | 0 | - | 1.00× |
| Pressagio (sidecar) | 3 | 83.5 [82.9–85] | 107 [102–107] | n/a | 2,826 [2,769–2,951] | 4,032 [3,447–35,291] | 29,491 [28,508–79,102] | 265 [217–294] | 6,402 [6,140–6,636] | 9,044 [8,430–9,159] | 300 | 0 | 0 | 0 | 93.8 [88.9–95.4] | 12.55× |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | | | |
| ReadySet | 0 | n/a: needs a logical-replication connection: the Supabase pooler does not carry replication and the direct host is IPv6-only (the VPC has no IPv6) | | | | | | | | | | | | | | |
| Redis, app invalidation | 3 | 89.6 [89.6–94.2] | 1,947 [1,898–2,030] | n/a | 2,306 [2,140–2,906] | 3,064 [2,650–133,693] | 9,839,837 [9,739,174–9,865,003] | 2,262 [1,971–2,326] | 2,966 [2,775–3,013] | 3,678 [3,500–4,571] | 300 | 10 | 10 | 0 | - | 11.70× |
| Redis, TTL 1 s | 3 | 1,893 [1,137–1,967] | 2,112 [1,306–2,185] | n/a | 2,372 [1,522–2,435] | 2,859 [2,130–5,067] | 9,906,946 [9,873,392–9,915,335] | 2,263 [2,123–2,884] | 2,712 [2,687–2,843] | 3,371 [3,199–3,404] | 300 | 10 | 10 | 2,655 [2,554–2,659] | - | 0.55× |
| pgpool-II query cache | 0 | n/a: not run on Supabase (unusable on Aurora at the same load) | | | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: not run on Supabase (equal to direct on Aurora) | | | | | | | | | | | | | | |

pg_stat_database deltas over the cell (Supabase exposes no instance metrics for a shared project):

| system | n | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|
| direct (no cache) | 3 | 27,881 [27,836–27,884] | 98,878 [97,329–100,047] | 0 | 133,582 [133,559–134,851] |
| Pressagio (sidecar) | 3 | 10,369 [10,334–10,541] | 78,769 [73,403–80,573] | 0 | 167,278 [166,065–167,379] |
| Redis, app invalidation | 3 | 17,175 [17,165–17,386] | 66,009 [65,173–67,129] | 0 | 124,246 [123,418–124,745] |
| Redis, TTL 1 s | 3 | 21,814 [21,759–21,844] | 80,807 [78,674–82,215] | 0 [0–2] | 128,706 [128,534–130,349] |

### Endpoint (8 sequential queries per request, Fastify app, k6 open loop)

Latency of the whole HTTP request; p95 is not exported by the k6 summary used.

| system | n | p50 ms | p90 | p95 | p99 | p99.9 | max | mean | req/s | failed % | dropped | hit % end | p50 vs direct |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 14.7 [7.92–15.9] | 15.8 [8.66–16.8] | n/a | 16.9 [9.56–17.7] | 19.6 [11.8–19.9] | 43.8 [15.0–55.6] | 14.6 [7.89–15.8] | 50.0 [50.0–50.0] | 0 | 0 | - | 1.00× |
| Pressagio (sidecar) | 3 | 1.08 [1.06–1.13] | 1.30 [1.24–7.20] | n/a | 8.61 [7.47–10.3] | 10.7 [10.0–15.9] | 15.4 [11.0–84.4] | 1.47 [1.36–2.96] | 50.0 [50.0–50.0] | 0 | 0 | 99.7 [95.4–99.9] | 13.59× |
| Pressagio (in-process, Node) | 0 | n/a: the endpoint app uses the sidecar over TCP (in-process measured separately) | | | | | | | | | | | |
| ReadySet | 0 | n/a: needs a logical-replication connection: the Supabase pooler does not carry replication and the direct host is IPv6-only (the VPC has no IPv6) | | | | | | | | | | | |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | | | | |

pg_stat_database deltas over the cell (Supabase exposes no instance metrics for a shared project):

| system | n | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|
| direct (no cache) | 3 | 24,119 [24,101–24,132] | 112,774 [112,644–112,783] | 1 [0–8] | 474,325 [473,975–474,750] |
| Pressagio (sidecar) | 3 | 1,012 [901–3,090] | 10,926 [4,782–19,778] | 11 [0–81] | 11,086 [7,375–40,758] |

### sysbench oltp_read_only (Percona protocol)

Small scale (the shared project has 60 connections and a 15-connection session-pool cap): **4 tables × 100 000 rows** (cut from 8 to stay under the free tier's 500 MB disk limit; every cell in the tables ran at 4 tables), 3 client threads, 300 s per cell, otherwise the Percona options (`--db-ps-mode=disable --skip_trx=on`); a 50 ops/s stale checker on 1 connection runs alongside.

| system | n | QPS | TPS | p50 ms | p90 | p95 | p99 | p99.9 | max | mean | errors | reconnects | checker stale | checker reads |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,433 [1,406–1,436] | 102 [100–103] | 28.7 | 34.3 [34.3–35.0] | 35.0 [35.0–35.6] | 36.2 [36.2–41.1] | 39.6 [38.2–62.2] | 58.2 [53.9–230] | 29.3 [29.2–29.9] | 0 | 0 | 0 | 349 |
| Pressagio (sidecar) | 3 | 5,630 [5,044–5,798] | 402 [360–414] | 7.17 [6.79–7.84] | 11.0 [10.8–12.8] | 13.2 [12.8–14.5] | 16.4 [15.8–19.3] | 21.9 [21.5–31.4] | 211 [120–278] | 7.46 [7.24–8.33] | 0 | 0 | 0 | 12,141 |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | |
| ReadySet | 0 | n/a: needs a logical-replication connection: the Supabase pooler does not carry replication and the direct host is IPv6-only (the VPC has no IPv6) | | | | | | | | | | | | |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | | | | | |

pg_stat_database deltas over the cell (Supabase exposes no instance metrics for a shared project):

| system | n | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|
| direct (no cache) | 3 | 433,150 [424,112–433,994] | 10,356,198 [1,626,699–10,683,838] | 228 [94–6,164] | 12,703,215 [12,449,333–12,733,160] |
| Pressagio (sidecar) | 3 | 299,170 [269,503–340,912] | 12,022,619 [1,602,858–12,430,528] | 67 [25–181] | 21,641,638 [19,403,887–22,262,132] |

### sysbench oltp_read_write (Percona protocol)

Small scale (the shared project has 60 connections and a 15-connection session-pool cap): **4 tables × 100 000 rows** (cut from 8 to stay under the free tier's 500 MB disk limit; every cell in the tables ran at 4 tables), 3 client threads, 300 s per cell, otherwise the Percona options (`--db-ps-mode=disable --skip_trx=on`); a 50 ops/s stale checker on 1 connection runs alongside.

| system | n | QPS | TPS | p50 ms | p90 | p95 | p99 | p99.9 | max | mean | errors | reconnects | checker stale | checker reads |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| direct (no cache) | 3 | 1,262 [1,237–1,263] | 70.1 [68.7–70.2] | 41.9 | 49.2 | 50.1 [50.1–51.0] | 56.8 [54.8–62.2] | 71.8 [71.8–267] | 562 [158–742] | 42.8 [42.8–43.6] | 1 [0–3] | 0 | 0 | 349 |
| Pressagio (sidecar) | 3 | 1,069 [1,056–1,144] | 59.4 [58.7–63.6] | 50.1 [45.0–50.1] | 57.9 [57.9–58.9] | 60.0 [60.0–62.2] | 69.3 [69.3–70.5] | 130 [90.8–137] | 331 [310–458] | 50.5 [47.2–51.1] | 1 [0–1] | 0 | 0 | 12,141 |
| Pressagio (in-process, Node) | 0 | n/a: the in-process Edge is a Node addon; this client is not Node (measured separately, see In-process) | | | | | | | | | | | | |
| ReadySet | 0 | n/a: needs a logical-replication connection: the Supabase pooler does not carry replication and the direct host is IPv6-only (the VPC has no IPv6) | | | | | | | | | | | | |
| Redis, app invalidation | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| Redis, TTL 1 s | 0 | n/a: client-side cache: only the pressagio-bench client implements it, the workload's own client does not | | | | | | | | | | | | |
| pgpool-II query cache | 0 | n/a: unusable at this load in the read-latency cells (multi-second tails, errors, stale reads) | | | | | | | | | | | | |
| pg_doorman (pooler, no cache) | 0 | n/a: pooler without a cache: equal to direct in the read-latency cells, not repeated | | | | | | | | | | | | |

pg_stat_database deltas over the cell (Supabase exposes no instance metrics for a shared project):

| system | n | pg xact_commit | pg blks_hit | pg blks_read | pg tup_returned |
|---|---|---|---|---|---|
| direct (no cache) | 3 | 382,084 [375,015–382,475] | 7,817,998 [7,093,765–7,875,449] | 7,306 [5,998–9,311] | 8,845,487 [8,686,146–8,855,622] |
| Pressagio (sidecar) | 3 | 218,073 [212,904–238,715] | 6,518,721 [6,310,033–6,649,581] | 2,224 [1,228–2,499] | 8,246,504 [8,135,340–8,830,613] |

### Chaos under the online stale checker

| run | checked reads | stale | future | errors | timeouts | read p50 µs | read p99 µs | write p50 µs |
|---|---|---|---|---|---|---|---|---|
| chaos: Edge and Gate kills run 1 | 80,581 | 0 | 0 | 4013 | 1 | 78.3 | 3,090 | 5,218 |
| chaos: Edge and Gate kills run 2 | 80,561 | 0 | 0 | 4009 | 1 | 78.8 | 3,199 | 6,021 |
| chaos: Edge and Gate kills run 3 | 80,556 | 0 | 0 | 3998 | 2 | 80.9 | 3,088 | 4,948 |

Three runs of 300 s each, checker at 300 ops/s on 2 connections (reads through both Edges, writes through the Edges and the Gate), with the fixed build: kill -9 of edge-a at 40 s (restart 10 s later), kill -9 of the Gate at 100 s (restart 6 s later), SIGSTOP of edge-b for 5 s at 160 s, kill -9 of edge-b at 220 s (restart 10 s later). 0 stale and 0 future reads in each run; the errors (~4 000 per run) are the requests refused while a process was down. Event logs: `supabase/chaos/events-r*.log`.

### Efficiency

Supabase does not expose instance CPU or I/O metrics for a shared project, so database-side efficiency (CPU-seconds per 1 000 reads, $ per million reads) is not measured on this phase; `pg_stat_database` deltas are kept in cells.csv.

### Charts

![db-cpu-sysbench-ro](supabase/charts/db-cpu-sysbench-ro.png)
![db-cpu-sysbench-rw](supabase/charts/db-cpu-sysbench-rw.png)
![hit-ratio-endpoint](supabase/charts/hit-ratio-endpoint.png)
![hit-ratio-read-latency](supabase/charts/hit-ratio-read-latency.png)
![read-latency-wr0.01](supabase/charts/read-latency-wr0.01.png)
![read-latency-wr0.2](supabase/charts/read-latency-wr0.2.png)
![sysbench-ro-qps](supabase/charts/sysbench-ro-qps.png)
![sysbench-rw-qps](supabase/charts/sysbench-rw-qps.png)

## Methodology

- Open-loop load generators (pressagio-bench, k6 constant-arrival-rate): latency includes queueing when a system falls behind; dropped arrivals are reported.
- Every cell starts from the same state: the Gate and Edges are restarted between workloads, not between repetitions; repetitions rotate the system order.
- Resource data per cell: Aurora CloudWatch 1-minute metrics over the cell window (CPU, FreeableMemory, DatabaseConnections, Read/Write IOPS, Read/Write/Commit latency, BufferCacheHitRatio), pg_stat_database deltas, and per-process CPU/RSS of every VM sampled each second.
- Efficiency: Aurora cost is attributed by CPU-seconds (0.359 $/h for 2 vCPU); the cache tier is the extra VM a system needs (Pressagio Gate c7g.large, ReadySet VM), billed at list price over the measured throughput.

## Limitations

- The tripwire costs ~5 % of a vCPU on the Gate VM on Aurora; it is disabled on Supabase (no logical slots through the pooler).
- `pg_stat_statements_reset()` is denied on both services, so per-cell statement statistics are deltas of snapshots; in the read-latency, endpoint and database-CPU cells on Aurora (run with an older orchestrator) the statement table is cumulative.
- pgpool-II's query cache was unusable at the measured load (multi-second tails, errors, tens of thousands of stale reads); its rows are kept for completeness.
- ReadySet needs `--cdc-db-url` and `--cache-mode deep` to cache these queries, cannot cache sysbench's `SUM(k)` range query (proxied to Aurora), and is eventually consistent by design: its stale counts are expected, not a malfunction.
- The per-process resource logs of the first rig (read latency, endpoint, database CPU cells) were lost when those VMs self-terminated during the AWS-session gap; Aurora-side data for those cells is complete.
- YCSB has one repetition per system.
- Supabase is a shared, multi-tenant service reached through Supavisor; its latency varies between repetitions more than Aurora's (direct read p50 1.0–1.7 ms at the same load).
- Supabase sysbench, direct cells: the stale checker (an admin connection plus one worker) shares the 4-connection direct pool with sysbench's 3 threads, so its worker mostly waited: only ~350 reads were checked per direct cell (direct reads cannot be stale anyway). The Pressagio cells' checker goes through the Gate's pool and is not affected.

## Problems during the run

- AWS session expiry (04:21 UTC) stopped the run for ~9.5 h before the long cells; the four VMs self-terminated as scheduled, Aurora stayed up (and billed). The rig was relaunched at 13:50; the per-process resource logs of the short suites were lost with the old VMs.
- Simple-protocol bug in the Edge (found during the stack check): the Edge analyzed every literal SQL text separately and refused `bpchar` result columns, which capped Pressagio sysbench at ~560 QPS. Two Pressagio sysbench ro cells ran with that build and are shown as "Pressagio (before fix)". Fixed in commit 6f39e75 (17:18 UTC); all other Pressagio sysbench and YCSB cells, and the Supabase chaos/sysbench cells, use the fixed build. Diagnostic before/after: `aurora/diagnostics/simple-protocol.md`.
- ReadySet was OOM-killed twice on its c7g.xlarge (8 GB), once with the default memory limit and once with `--memory-limit 4 GiB` (RSS 7.4–7.5 GB both times). Its VM was resized to r7g.xlarge (32 GB, same 4 vCPU); its sysbench cells were then run on a copy-on-write clone with a fresh snapshot and `--memory-limit 12 GiB`. Failed attempts: `aurora/failed-cells/`. The direct rw run 1 and run 2 cells overlapped ReadySet restarts/catch-up on the original cluster.
- BenchBase has no binary release: it was built from source on the load VM with JDK 25 (`-Dfmt.skip=true` and `-Werror` removed from pom.xml, both incompatible with JDK 25).
- Supabase: Supavisor caps the project at 15 session-mode client connections, which forced 3-connection cells; the Gate's session mark is a startup option pgbouncer does not forward, so the hop sets it with a connect query; Supabase's statement timeout cancelled a 100 000-row insert through the capture trigger (`kv` filled in 10 000-row steps); the free tier's 500 MB disk limit was nearly reached (477 MB) and the sysbench scale was cut to 4 tables before any Supabase sysbench cell ran.
- To shorten the run, YCSB and the ReadySet sysbench cells were moved to two copy-on-write clones of the cluster (same instance class and parameters, each with its own client rig), so no two measured cells ever shared a database. The ReadySet clone has one direct control cell per mode to check clone ≈ original.
- When the original cluster's unit was stopped before its ReadySet block (20:01:55), the first ReadySet cell had already launched its stale checker on the app VM; it ran against ReadySet (by then serving clone 2) until 20:04:29, inside ReadySet sysbench ro run 2 on the clone. That cell was set aside (`aurora/failed-cells/`) and re-run after the other clone-2 cells.
- YCSB-B Pressagio run 1 on clone 1 failed at start: the Edges had not been started on the clone's rig (the original rig already had them running). It was not re-run on the old build: all Pressagio YCSB cells were run again on the build with the pgjdbc fix (next item).
- On clone 2, ReadySet's RSS grew from ~13 GiB to 23 GiB of 31 over its three read-only cells despite `--memory-limit 12 GiB`; it was restarted at 20:33 (it resumed from its stored state in ~30 s, caches kept, 1.8 GiB RSS) during the direct read-write control cell, which does not use it, so that its read-write cells did not risk a third OOM kill.
- **Edge refused a share of pgjdbc fills (found on clone 1, fixed in commit 13e63a8).** pgjdbc switches to a named statement on the 5th execution (Parse + Bind + Describe portal); when that execution was a cache hit, the Edge recorded the statement without a row description, and since pgjdbc never describes it again, every later miss of that statement was refused for the rest of the connection (`fill_rejected_types`: 978 388 of 5 297 735 fills on YCSB-C, 18.5 %). Correctness was not affected (the refused reads went to the database). The fix keeps the cached reply's row description on the bound statement; a 60 s YCSB-C check on the fixed build showed 0 rejections and the hit rate reaching 84 % from cold. The Pressagio YCSB cells were re-run on the fixed build; the old YCSB-C cell is kept, labelled.
- When the Gate on clone 1's rig was first restarted on the new build it came up without its parameters (`db=ycsbpress`), so every read was uncacheable; caught by the 60 s check and restarted with the original parameters before any measured cell.
- ReadySet on clone 2 restarted its replication stream at the start of cells from 21:33 on ('connection closed' / 'error communicating with the server'); while it did, new connections waited, and sysbench's 64 worker threads did not finish connecting within sysbench's fixed 30 s limit. Four cells ran with no sysbench load (rw run 3 and three re-runs; only the stale checker ran — 54 394 of 210 794 checked reads stale in the first). Restarting ReadySet (state kept, online in ~10 s, 64 connections in 3.6 s) right before the cell avoided it: ro run 2 was re-run after the 22:15 restart and rw run 3 after the 22:37 restart. In that last rw run 3, the stale checker of the stopped attempt kept running for its first 70 s (22:38:04–22:39:12, +200 ops/s of 10 % writes on `kv`, about 2 % extra load) before it was killed. All set-aside cells are in `aurora/failed-cells/`.

## Run log

Times in UTC, 5 December 2026. Facts recorded during the run that the tables above do not show.

- **Aurora rig and order.** Read latency (7 systems × 2 write ratios × 3 repetitions = 42 cells) 01:09–02:13; endpoint 02:18–02:32; database CPU at equal load 02:32–03:14; writer-reboot chaos 03:15–03:22; sysbench data load (8 × 10 000 000 rows, 19 GB, copied to the Pressagio database, ReadySet snapshot in 668 s) 03:23–04:21. All VMs and the writer in us-west-2a.
- **RTTs** (`aurora/rtt.txt`): `SELECT 1` app→Aurora 0.28–0.33 ms, Gate VM→Aurora 0.07 ms, app→Gate→Aurora 0.34–0.37 ms, app→local Edge→Gate→Aurora 0.40–0.42 ms; TCP connect load→app and load→gate ~0.3 ms. Supabase: per-AZ RTT in `supabase/rtt-by-az.md`; the Supabase rig ran in us-west-2c.
- **In-process Edge** (Node, app VM): 3 runs × 100 000 hits, p50 1.78–1.81 µs, p99 159–175 µs (`aurora/inprocess/`).
- **Gap 04:22–13:48:** the AWS session expired before the long suite; the VMs self-terminated at 07:40 as scheduled, Aurora (with the sysbench data) stayed up. The rig was relaunched at 13:50 in us-west-2a with the same roles and sizes; binaries were rebuilt on the app VM, BenchBase was built from source on the load VM, and the ReadySet snapshot was re-taken in 670 s.
- **Simple-protocol finding (stack check, before the long suite):** with `--db-ps-mode=disable` the Edge rejected almost every fill and its miss path capped at ~510 QPS whatever the client thread count (prepared statements: 9 165 QPS on the same path). The protocol was run unchanged. Long suite from 14:31: direct sysbench read-only × 3 (10 738 / 11 474 / 11 283 QPS), then two Pressagio read-only cells on the affected build (559 / 576 QPS, 0 stale); the third was stopped at 16:34 and Pressagio cells were held until the fix.
- **Fix deployed 17:24** (commit 6f39e75, built in 40 s on the app VM). Post-fix check at 17:58, Edge, simple protocol, oltp_read_only: 986 / 6 035 / 8 784 QPS at 1 / 8 / 64 threads (before: flat ~530), `fill_rejected` 0. Single-session point query through the Gate 0.16–0.40 ms vs direct 0.07–0.11 ms (before: 1.81 ms through the Gate); cached read through the Edge 0.05 ms. Details: `aurora/diagnostics/simple-protocol.md`, "After the fix".
- **Original cluster after the fix:** only the Pressagio sysbench cells ran there from 18:01 (read-only 14 364 / 19 983 / 20 223 QPS, read-write 5 760 / 5 719 / 5 644 QPS, 0 stale in every checker); it was deleted at 20:14.
- **Clone 1 (YCSB)** available 18:51, own Spot rig, BenchBase load of 1 000 000 rows. The pgjdbc finding came from YCSB-C at 20:13 (618 141 of ~3.35 M misses refused as `fill_rejected_types` at that point); the fix (commit 13e63a8) was built on the clone rig and deployed at 21:00; a 60 s YCSB-C check then showed 0 rejections (`fill_rejected_types` and `_unknown`) and the hit rate going from 63.5 % to 84.2 % from cold. Pressagio YCSB-B/C/A re-ran on the fixed build from 21:05 with the Edges cold before each cell. Clone 1 was deleted at 22:52.
- **Clone 2 (ReadySet)** available 19:00. ReadySet (r7g.xlarge, `--memory-limit 12 GiB`) took a fresh snapshot; one direct control cell per mode ran first (read-only 9 699 QPS, about 14 % below the original's direct cells: cold buffer cache and first reads of copy-on-write pages; read-write 5 835 QPS). ReadySet read-write run 1 8 415 QPS with 150 351 stale of 210 414 checked reads, run 2 7 667 QPS with 199 368 stale of 210 332. Clone 2 was deleted at 23:10, after which every leftover-resource list was empty.
- **Supabase phase** (in parallel with the Aurora clones, a different database): Spot rig up 16:46, core suite from 17:11, done 19:15. Calibration (20 s, 300 ops/s, 1 % writes): direct read p50 1.69 ms, Pressagio 0.09 ms. At 18:02 the databases summed 477 MB of the free tier's 500 MB (`kv` bloated to 32 MB); after chaos run 1 the suite paused, `sbtest5`..`sbtest8` were dropped in both databases and `kv` was rewritten with `VACUUM FULL` (267 MB); the size was then logged before every cell (`supabase/db-size.log`, 279–291 MB) with a stop above 450 MB. Read latency × 3 and endpoint × 3 ran on the build from before the simple-protocol fix (that bug does not affect them: pressagio-bench and the endpoint app use prepared statements on non-`bpchar` columns); chaos and sysbench ran on the fixed build.

## External references (published results, not our measurements)

- These are external, published results, **not our measurements**, cited for context only.
- ReadySet's own single-node throughput case study (vendor-published): https://readyset.io/case-studies/how-we-reached-43-million-qps-for-mysql-and-postgresql-workloads-on-a-single-readyset-node. It measures sysbench primary-key lookups only, through server-side prepared statements, at a **100 % cache-hit ratio**, 2 minutes per concurrency level, from 35 load machines against a single bare-metal node (AMD EPYC 9454, 48 cores, 251 GiB RAM, 10 GbE). Peak: ReadySet 4 379 212 q/s at 6 720 connections (p95 2.26 ms; 0.75 ms at 2 240 connections), against PostgreSQL 16 at 2 181 981 q/s and PostgreSQL + pgbouncer at 1 797 759 q/s on the same server. Writes, cache misses, replication and freshness are explicitly out of its scope.
- Percona, "Testing ReadySet as a Query Cacher for PostgreSQL (Plus ProxySQL and HAproxy)", Part 2: Test Results (July 2025): https://www.percona.com/blog/testing-readyset-as-a-query-cacher-for-postgresql-plus-proxysql-and-haproxy-part-2-test-results/ (setup in Part 1). It is the protocol our Aurora sysbench cells follow (oltp_read_only and oltp_read_write, 8 tables × 10 000 000 rows, 64 threads, 1 200 s, `--skip_trx=on`), on small self-managed nodes (4 vCPU / 4 GB primary, standby and ReadySet; 2 vCPU application node; IO-bound disks). Average QPS: primary-ro 971.68, primary-rw 1 074.33, readyset-ro 1 425.70, readyset-rw 1 358.73 (ProxySQL and HAProxy read splitting: 1 565–2 140). No latency percentiles; stale reads not measured (deferred by the author).
- Why the numbers are not directly comparable with ours: different hardware (bare metal at 48 cores, or 4-vCPU VMs, against a managed db.r7g.large with 2 vCPU and a c7g/r7g client rig), different data and access patterns (100 % hits on cached keys in the vendor test; an IO-bound 20 GB set in Percona's), different deployment (self-managed PostgreSQL, not Aurora), and neither checks freshness: our tables count stale reads for every system, and ReadySet, being eventually consistent, returns them under writes.

## Cost

About **20 US$** of AWS for this run (cap 44 US$; on-demand list prices, Spot for the Supabase and clone rigs), itemised in [COST.md](COST.md). Supabase was the free tier (its data — `kv`, `sbtest1`–`sbtest4`, the endpoint workload's tables and the `pressagio` schema — was left in the project).

## Detailed tables

Per phase, with every resource column: [aurora/tables.md](aurora/tables.md), [supabase/tables.md](supabase/tables.md); every cell: [aurora/cells.csv](aurora/cells.csv), [supabase/cells.csv](supabase/cells.csv).

