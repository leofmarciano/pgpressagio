# Profiling Pressagio

How to measure where the CPU time of the Gate and the Edge goes. For developers changing a hot
path. Benchmarks and their results are in [`BENCH.md`](BENCH.md).

## Tools

| Tool | What it measures | How |
|---|---|---|
| Criterion (`crates/*/benches/`) | One hot-path function in isolation | `cargo bench -p <crate> --bench <name>` |
| `pressagio-bench hit` | Closed-loop latency, throughput and CPU per operation of one path | `pressagio-bench hit` and `fake-pg` |
| samply or perf | CPU flamegraph of the Gate or the Edge under load | samply (macOS), perf (Linux), inferno |
| `dhat-heap` feature | Heap allocations per call site | dhat-rs |
| `tokio-console` feature | Task scheduling, wake-ups, slow polls | console-subscriber |

## Microbenchmarks

```bash
cargo bench -p pressagio-core --bench core          # tokens, touch tables, serve check, Sequencer, certify
cargo bench -p pressagio-edge --bench edge          # cache key, serve decision, cacheable-query memo, full hit decision
cargo bench -p pressagio-pgwire --bench pgwire      # framing, decoding, encoding
cargo bench -p pressagio-proto --bench proto        # stream frames
cargo bench -p pressagio-shm --bench shm            # shared-memory touch table
cargo bench -p pressagio-sql --bench sql            # classification, recognition, cacheable-query tokens (cold)
cargo bench -p pressagio-backpack --bench backpack  # seal/open

cargo bench -p pressagio-core --bench core -- --save-baseline before   # before a change
cargo bench -p pressagio-core --bench core -- --baseline before        # after it
```

The Edge benchmarks drive a real `EdgeState` through two `#[doc(hidden)]` hooks
(`bench_feed`, `bench_generation`), so `check` and `hit_decision` measure the unfenced path.

## Local setup

Every command below runs against the development PostgreSQL and a Gate and an Edge started on
the host:

```bash
docker compose -f deploy/dev/compose.yml up -d postgres
psql "host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench" -f sql/install.sql
cargo build --release --workspace
export PG="host=127.0.0.1 port=55432 user=postgres password=pressagio dbname=bench"
url() { echo "host=127.0.0.1 port=$1 user=postgres password=pressagio dbname=bench"; }

PRESSAGIO_UPSTREAM=127.0.0.1:55432 PRESSAGIO_CONTROL_URL="$PG" \
  PRESSAGIO_GATE_LISTEN=127.0.0.1:6543 PRESSAGIO_STREAM_LISTEN=127.0.0.1:7432 \
  PRESSAGIO_GATE_METRICS=127.0.0.1:9187 target/release/pressagio-gate > gate.log 2>&1 &
PRESSAGIO_EDGE_LISTEN=127.0.0.1:6432 PRESSAGIO_EDGE_METRICS=127.0.0.1:9188 \
  PRESSAGIO_GATE=127.0.0.1:6543 PRESSAGIO_STREAM=127.0.0.1:7432 \
  target/release/pressagio-edge > edge.log 2>&1 &
target/release/pressagio-bench fake-pg --listen 127.0.0.1:6499 > fake.log 2>&1 &
target/release/pressagio-bench setup --url "$(url 6543)" --keys 10000
```

`fake-pg` answers with canned bytes and does no work: measured through it, a client sees the
floor of the machine (client library, loopback TCP and tokio wake-ups).

## End to end: `pressagio-bench hit`

Closed-loop reads (`SELECT ver FROM kv WHERE id = $1`, prepared, keys 1..`--keys`, so every
Edge read after the warm-up is a hit), with 1 and 16 connections, against each path:

```bash
for c in 1 16; do
  target/release/pressagio-bench hit --url "$(url 6499)"  --conns $c --keys 100 --duration 10 --warmup 3 --pid "$(pgrep -f 'pressagio-bench fake-pg')" --label floor-conns-$c  --out hit-floor-conns-$c.json
  target/release/pressagio-bench hit --url "$(url 55432)" --conns $c --keys 100 --duration 10 --warmup 3 --label direct-conns-$c --out hit-direct-conns-$c.json
  target/release/pressagio-bench hit --url "$(url 6543)"  --conns $c --keys 100 --duration 10 --warmup 3 --pid "$(pgrep -f pressagio-gate)" --label gate-conns-$c --out hit-gate-conns-$c.json
  target/release/pressagio-bench hit --url "$(url 6432)"  --conns $c --keys 100 --duration 10 --warmup 3 --pid "$(pgrep -f pressagio-edge)" --label edge-conns-$c --out hit-edge-conns-$c.json
done
```

`ops_per_cpu_s` in the output is operations per CPU second of the process given with `--pid`.
To measure the CPU cost of one request without scheduler parking, start the proxy with
`TOKIO_WORKER_THREADS=1` and saturate it with 16 connections.

The read-latency open-loop point (2 000 ops/s, 1 % writes, Zipf 0.99) with the stale-read
checker on, through the Edge (replace 6432 by 6543 for the Gate):

```bash
target/release/pressagio-bench run --read-url "$(url 6432)" --write-url "$(url 6543)" \
  --rate 2000 --duration 20 --warmup 5 --conns 64 --keys 10000 --write-ratio 0.01 \
  --dist zipf:0.99 --metrics 127.0.0.1:9188,127.0.0.1:9187 --label open-edge --out open-edge.json
```

## Flamegraphs

Run the process under the profiler instead of starting it directly, apply one of the loads
above, then stop it with SIGTERM; the profiler writes its file when the process exits.

```bash
cargo install samply inferno
# macOS: samply (variables exported, not passed through `env`: samply cannot start signed
# system binaries)
export PRESSAGIO_EDGE_LISTEN=127.0.0.1:6432 PRESSAGIO_EDGE_METRICS=127.0.0.1:9188 \
  PRESSAGIO_GATE=127.0.0.1:6543 PRESSAGIO_STREAM=127.0.0.1:7432
samply record --save-only --unstable-presymbolicate -r 4000 -o edge.json.gz target/release/pressagio-edge &
target/release/pressagio-bench hit --url "$(url 6432)" --conns 16 --keys 100 --duration 10 --warmup 2
pkill -TERM -f target/release/pressagio-edge
samply load edge.json.gz

# Linux: perf + inferno
perf record -F 999 -g --call-graph dwarf -o edge.perf.data -- target/release/pressagio-edge &
target/release/pressagio-bench hit --url "$(url 6432)" --conns 16 --keys 100 --duration 10 --warmup 2
pkill -TERM -f target/release/pressagio-edge
perf script -i edge.perf.data | inferno-collapse-perf | inferno-flamegraph > edge.svg
```

The same applies to `pressagio-gate` (load: `hit` against port 6543, the Gate's passthrough
read). `cargo flamegraph --bin pressagio-edge -o edge.svg` also works on Linux. For the
in-process Edge, profile `node` running a loop of `client.query` through the wrapped client of
`sdk/node/src/inprocess.js`.

## Heap: `dhat-heap`

```bash
cargo build --release -p pressagio-edge --features dhat-heap --target-dir target/dhat
target/dhat/release/pressagio-edge     # with the usual PRESSAGIO_* environment, then apply load
kill -INT <pid>                         # writes dhat-heap.json in the working directory
```

Open `dhat-heap.json` in <https://nnethercote.github.io/dh_view/dh_view.html>. The separate
`--target-dir` keeps the normal binary intact. The same works for `pressagio-gate`.

## Tasks: `tokio-console`

```bash
RUSTFLAGS="--cfg tokio_unstable" cargo build --release -p pressagio-edge \
  --features tokio-console --target-dir target/console
target/console/release/pressagio-edge   # then, in another shell:
tokio-console                           # connects to 127.0.0.1:6669
```

## Findings

Measured on one Apple M-series laptop, PostgreSQL 18 in Docker (`deploy/dev/compose.yml`), loopback.
Raw data: `bench/results/local-optimization/`.

- Edge hit, one worker saturated: 162–170 k hits/s before the optimization, 278–289 k after
  (`README.txt`). After it, a flamegraph of the Edge serving hits with `TOKIO_WORKER_THREADS=1` shows the time in
  `writev` and `recvfrom`; Pressagio's own work per hit (decode, key, serve check, answer) is a
  small share. The changes: hardware SHA-256 and hashing the session material once per
  session, fewer allocations of key material, an indexed counter table, no full decode of
  requests that need no interception.
- Edge hit, one connection: p50 15.0 µs, the same as the floor (`after/hit-edge-conns-1.json`,
  `after/hit-floor-conns-1.json`). The round trip is the client library, loopback TCP and two thread
  wake-ups.
- Gate passthrough: about 31.6–31.9 k reads per CPU second (`after/hit-gate-conns-1.json`,
  `after/hit-gate-conns-16.json`); p50 222 µs against 203 µs directly (`after/hit-gate-conns-1.json`,
  `after/hit-direct-conns-1.json`). Its profile is tokio parking and the sockets, not Pressagio code.
- In-process Edge: p50 1 250 ns before, 584–625 ns after (`README.txt`, three runs of 100 000
  timed reads through `sdk/node/src/inprocess.js`). The SDK now hashes the session probe once per session
  instead of on every lookup.
