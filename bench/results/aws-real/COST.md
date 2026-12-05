# Cost of the managed-database run (AWS us-west-2)

Cap for this run: **US$ 44.00** (raised from 6.00, then 20.00, then 24.00, by the owner during the run: 50 US$ authorized in total, ~5.3 US$ of it spent before this managed-database run). On-demand list
prices, us-west-2, December 2026 (AWS Price List API / EC2 pricing page).

| Item | Price |
|---|---|
| c7g.large / c7g.xlarge | 0.0725 / 0.145 $/h |
| r7g.xlarge (ReadySet VM after 17:17) | 0.2142 $/h |
| copy-on-write clone: db.r7g.large writer I/O-Optimized; storage only for changed pages | 0.359 $/h + changed pages |
| c7g.large / c7g.xlarge Spot, us-west-2c (5 Dec 2026, 16:46 UTC) | 0.0409 / 0.0851 $/h |
| Aurora PostgreSQL db.r7g.large, Standard / I/O-Optimized | 0.276 / 0.359 $/h |
| Aurora storage, Standard / I/O-Optimized | 0.10 / 0.225 $/GB-month; Standard also 0.20 $ per million I/Os |
| gp3 EBS | 0.08 $/GB-month |
| public IPv4 | 0.005 $/h per address |

**Standard vs I/O-Optimized.** The sysbench protocol (8 × 10 M rows ≈ 20 GB on an instance with
16 GiB of memory, 64 threads for 20 min per cell, 18 cells) is I/O-bound by design. At a
modest 3 000 storage I/Os per second, Standard storage would bill ~10.8 M I/Os ≈ 2.16 $ per
hour of load, against +0.083 $/h for I/O-Optimized. The cluster was switched to I/O-Optimized
(`aurora-iopt1`) before any data was loaded (01:00 UTC).

## Timeline and running estimate

| UTC | Event | Hourly rate after it |
|---|---|---|
| 00:46 | rig up: gate c7g.large, app c7g.xlarge, load c7g.large (3 × 30 GB gp3, 3 IPv4) | 0.31 |
| 00:47 | Aurora cluster + db.r7g.large writer (Standard) | 0.59 |
| 00:52 | load VM resized to c7g.xlarge (sysbench / BenchBase client) | 0.66 |
| 00:56 | Aurora switched to I/O-Optimized | 0.74 |
| 00:57 | readyset VM c7g.xlarge, 150 GB gp3 | 0.92 |
| 01:21–01:37 | three t4g.nano RTT probes (us-west-2b/c/d, one at a time; the account's 16-vCPU limit allowed only one) | +0.004 while up |
| 03:14 | short suite done (endpoint, database CPU at equal load) | 0.92 |
| 03:15–03:22 | Aurora writer reboot chaos | 0.92 |
| 03:23–04:21 | sysbench data load (80 M rows), copy, ReadySet snapshot | 0.92 |
| 04:21 | VM shutdown moved to 22:00 (readyset 12:45) for the long suite, then put back to 07:40 UTC when the AWS session was found expired; long suite NOT started | 0.92 |

Estimated spend at 04:22 UTC: ~3.3 US$ (3.6 h of rig, ~3.6 h of Aurora). Aurora kept billing
(~0.36 $/h + storage) while the AWS session was expired.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 07:40 | the four VMs self-terminated (scheduled safety net); Aurora idle but billing | 0.37 |
| 13:48 | AWS session valid again; resume | 0.37 |
| 13:50 | rig relaunched in us-west-2a: gate c7g.large, app/load c7g.xlarge (self-terminate after 800 min, 03:10 UTC), readyset c7g.xlarge 150 GB (after 580 min, 23:30 UTC) | 0.93 |

Estimated spend at 13:50 UTC: ~8.5 US$ (rig 00:46–07:40 ≈ 6.9 h × ~0.56 $/h ≈ 3.8; Aurora
00:47–13:50 ≈ 13 h × ~0.365 $/h ≈ 4.7, of which ~3.5 idle while the session was expired).

**Plan from 13:50 (cap then 20 US$, ~11.5 left; superseded below).** Aurora phase until ~01:00: full Percona sysbench
protocol (ro + rw, 3 systems × 3, 1 200 s) and BenchBase YCSB-A/B/C with **one repetition each**
(direct and Pressagio); ReadySet VM terminated as soon as its last sysbench cell ends. Projection
≈ 9.8 US$ → ~18.3 at Aurora deletion. Supabase phase on a smaller rig (the database, not the
client, is the bottleneck there) ≈ 1 US$ → ~19.3. If the projection crosses 20: Supabase sysbench
is dropped first, then Supabase repetitions go to 1.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 14:31 | long suite started (sysbench Percona protocol, then YCSB × 1) | 0.93 |
| 15:21 | ReadySet OOM-killed in its first sysbench cell (7.4 GB RSS on the 8 GB VM) | 0.93 |
| 16:34 | Pressagio sysbench cells stopped (simple-protocol bug, fix in progress); ReadySet restarted with `--memory-limit 4 GiB`; its cells moved to a later block | 0.93 |

Estimated spend at 16:35 UTC: ~11.1 US$. Remaining plan (no idle gaps): direct sysbench rw × 3,
YCSB load + direct × 3 (~2.8 h); ReadySet sysbench ro/rw × 3 and the disturbed direct rw cell
(~2.3 h); Pressagio sysbench ro/rw × 3 and YCSB × 3 with the fixed binary (~3.5 h) ≈ 8.6 h ×
0.93 ≈ 8.0 → ~19.1 US$ at Aurora deletion; Supabase phase ~1.5 → **~20.6 US$ (cap 24)**. Idle
time waiting for the fix costs 0.93 $/h.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 16:46 | Supabase rig on **Spot** in us-west-2c (on-demand vCPU quota full at 16; Spot quota is separate): supabase-gate c7g.large, supabase-app / supabase-load c7g.xlarge, 3 × 30 GB gp3, 3 IPv4; self-terminate after 420 min (23:45 UTC). Runs in parallel with the Aurora unit (different database) | 0.93 + 0.24 = 1.17 |
| 17:09 | ReadySet OOM-killed again (8 GB VM) | 1.17 |
| 17:17 | ReadySet VM resized c7g.xlarge → r7g.xlarge (32 GB, same 4 vCPU) | 1.24 |
| 17:11 | Supabase core suite started (read latency, endpoint, Edge/Gate kill chaos, sysbench small scale; Pressagio sysbench after the fix) | 1.17 |
| 17:24 | fixed build deployed to both rigs | 1.24 |
| 17:54–18:01 | Aurora long suite stopped before YCSB; post-fix check and single-session diagnostic | 1.24 |
| 18:01 | Aurora: Pressagio sysbench × 3 (fixed build), then ReadySet × 3, then YCSB × 1 | 1.24 |
| 18:02–18:03 | Supabase paused for the free-tier disk limit (477 → 267 MB); resumed | 1.24 |

Estimated spend at 17:11 UTC: ~11.6 US$. Projection: Aurora remainder ~8.6 h × 0.93 ≈ 8.0;
Supabase rig ~7 h × 0.24 ≈ 1.7 → **~21.3 US$ (cap 44)**. Waiting for the fix costs 0.93 $/h on the
Aurora side.

Estimated spend at 18:10 UTC: ~12.8 US$. Projection: Aurora remainder (Pressagio × 3 ~2.2 h,
ReadySet × 3 ~2.2 h, YCSB ~2.6 h ≈ 7 h × 1.0 $/h) ≈ 7.0; Supabase rig until ~19:45 ≈ 0.4; teardown
→ **~20.5 US$ (cap 44)**.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 18:42 | copy-on-write clone `pressagio-bench-ycsb` + writer db.r7g.large (YCSB off the critical path) | +0.36 |
| 18:44 | YCSB Spot rig us-west-2a: ycsb-gate c7g.large, ycsb-app / ycsb-load c7g.xlarge (shutdown 01:43) | +0.21 |
| 18:51 | second clone `pressagio-bench-readyset` + writer db.r7g.large (ReadySet off the critical path) | +0.36 |
| 18:55 | readyset-load Spot c7g.xlarge (shutdown 01:53) | +0.09 |
| 19:00 | all tracks running: original (Pressagio), clone 1 (YCSB), clone 2 (ReadySet), Supabase | ~2.3 |

Estimated spend at 19:00 UTC: ~14.2 US$. Projection: 19:00–20:05 at ~2.3 $/h ≈ 2.5; original
cluster and its rig gone at ~20:05, Supabase rig at ~19:20; 20:05–22:15 at ~1.3 $/h ≈ 2.8 →
**~19.5–20.5 US$ (cap 44)**.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 19:16 | Supabase Spot VMs terminated (phase done) | ~2.1 |
| 20:02 | original cluster: last Pressagio cell done | |
| 20:14 | original cluster and writer deleted; gate/app/load VMs terminated | ~1.27 |

Estimated spend at 20:15 UTC: ~16.8 US$. Remaining: two clones (0.36 $/h each), ReadySet r7g.xlarge,
four Spot VMs ≈ 1.27 $/h until ~22:30 (≈ 2.9), plus clone 1 kept for the Pressagio YCSB re-run with
the pgjdbc fix (~1.5 h × ~0.6 $/h) → **~20.5 US$ (cap 44)**.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 20:58 | clone 1 rig: on-VM build of the pgjdbc fix (13e63a8) | |
| 21:05 | Pressagio YCSB re-run on the fixed build starts (ends ~22:36) | |

Estimated spend at 21:05 UTC: ~17.8 US$. Projection with clone 1 until ~22:40 and clone 2 until ~22:15:
**~21 US$ (cap 44)**.

| UTC | Event | Hourly rate after it |
|---|---|---|
| 22:52 | clone 1 (YCSB) and writer deleted; its three Spot VMs terminated | ~0.86 |
| 23:10 | clone 2 (ReadySet) and writer deleted; ReadySet VM and its Spot load VM terminated; leftover-resource check: every list empty | 0 |

From 21:05 to the end: clone 1 writer 1.8 h (~0.64) and its Spot rig (~0.41), clone 2 writer 2.1 h
(~0.75), ReadySet r7g.xlarge (~0.48), its Spot load VM (~0.18), public IPv4 (~0.05) ≈ 2.5 US$.

**Final estimate for the managed-database run: ~20.3 US$** (cap 44 US$; ~25.6 US$ of the 50 US$
authorized in total including the ~5.3 US$ spent before it). Estimates from list prices and the
recorded timeline; Cost Explorer lags by about a day and was not used. Supabase: free tier, 0 US$.
