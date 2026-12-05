Optimization pass, local (docs/BENCH.md, "Local optimization pass"; commands in docs/PROFILING.md).
before/, after/: `pressagio-bench hit` JSON per target and connection count (hit-*-conns-N:
closed loop) and `pressagio-bench run` JSON (open-*: read-latency open loop).
criterion-before.txt: cargo bench output on the tree before the pass (the edge/check and
edge/hit_decision lines in it ran with the default p_max and measured the fenced path; the
before numbers in BENCH.md for those come from the before tree with the fixed bench:
check 142.23 ns, hit_decision 1.5475 us, cache_key_full_material 1.2367 us, cacheable_memo_hit 14.705 ns).
criterion-after.txt: cargo bench -- --baseline before (change: is relative to criterion-before).
In process (100 000 timed reads over 100 keys through sdk/node/src/inprocess.js), p50/p99 ns:
  before 1250/3875, 1250/2125, 1250/7916; after 625/833, 584/1917, 625/1667.
One worker saturated (TOKIO_WORKER_THREADS=1, 16 conns, pressagio-bench hit), hits/s:
  before 161955, 169854; after 278201, 288585.
