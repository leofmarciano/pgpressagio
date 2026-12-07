# Pressagio — specification

This document defines the Pressagio protocol for implementers: its vocabulary, hypotheses, rules,
lemmas and theorems. Sections 2–5 are normative. Every rule name used in the other documents is
defined here, once.

Problems found in this text while implementing it, with counterexample traces and the smallest
fix, are in [`DESIGN-DECISIONS.md`](DESIGN-DECISIONS.md). Where a decision strengthens a rule,
the code implements the strengthened rule and says so at the point of use; this file keeps the
original text so that every deviation is visible.

## 0. Context (summary)

Problem: in web services the time goes into network round trips to the database, not into
CPU. An ordinary cache removes the latency and serves stale data.

Goal: serve `SELECT` from inside the pod with zero round trips to the database and never return
stale data, transparently for any framework (the application sees a normal PostgreSQL).

Governing law: Lipton–Sandberg (1988) / Attiya–Welch: with strong consistency,
`read time + write time >= d` (network delay). `d` cannot be eliminated; Pressagio chooses
where to pay it (the read/write trade-off, section 4).

## 1. Vocabulary

| Term | Meaning |
|---|---|
| Gate | PostgreSQL protocol proxy next to the primary. Every connection goes through it. |
| Sequencer | Owner of the timeline and origin of the stream. In v1 it runs inside the Gate, behind a `trait`. |
| Edge | Proxy next to the application (sidecar) or a library inside it. Keeps `SELECT` results. |
| NodeAgent / Relay | Distribute the stream. |
| Footprint `F_W` | Set of tokens transaction `W` touches. |
| Token | 8 bytes of SHA-256 of `ALL`, `TABLE(R)`, `PK(R, pk)` or `COL(R, column, value)`. `R` is the logical id of the root table. |
| Omen | Frame `FP(k, F)`: "footprint `F` only becomes visible from tick `k` on". |
| `τ`, `L` | Tick length (250 µs) and lead, in ticks. |
| `g(t)` | Sequencer clock at real instant `t`. `tick(x) = ⌊x/τ⌋`. |
| `closed` | Promise: every omen with tick `≤ closed` is already in the stream. |
| `applied_through` (`aw`) | Every omen with tick `≤ aw` has finished (visible or aborted). |
| `U_E(t)` | Upper bound that Edge `E` computes for `g(t)`. |
| `touch(x)` | Largest tick of a received omen that contains token `x`. |
| Entry | `(key, V, T, c)`: value `V`, tokens `T`, certified up to tick `c`. |
| `Vis(t)` | Set of transactions visible on the primary at instant `t`. |

## 2. Hypotheses (everything the theorems assume)

- **Mandatory passage.** Every visible change to a tracked table comes from a `COMMIT` that a
  Gate forwarded after sealing (seal rule). Mechanisms: `pg_hba` and roles (only the Gate
  connects); a footprint trigger `ENABLE ALWAYS` that refuses the write if the session lacks
  the Gate's mark; epoch lock (epoch fence). Extensions with a pre-commit hook that write to
  tracked tables are outside the hypothesis.
- **PostgreSQL ordering.** (a) A transaction only becomes visible after the server receives
  the `COMMIT`. (b) The acknowledgement to the client and the release of locks come after
  visibility. (c) The snapshot of a `SELECT` in READ COMMITTED is taken after the server
  receives the `Query` or the `Bind`. (Checked in `xact.c`/`postgres.c` and by a test.)
- **Clock rate.** Between two successful pings, the clock of the Edge (or NodeAgent) and that
  of the Sequencer diverge in rate by at most `ρ` (default 5·10⁻⁴) and neither stops nor goes
  back. `CLOCK_MONOTONIC_RAW` is used (`CLOCK_MONOTONIC` may be slewed by chrony by up to
  83,333 ppm). A synchronized wall clock is not assumed within the region.
- **Channel.** The stream is FIFO, without duplicates or corruption (TCP + gap-free sequence
  number + CRC). A gap becomes a resynchronization.
- **Correct footprint.** For every command accepted in the cache, the tokens `T(q)` cover
  everything the result depends on (footprint correctness).
- **Fill on the primary.** Every miss is answered by the primary, never by a replica.
- **Epoch.** Failover, PITR, restore, postmaster restart (loses asynchronous commits and
  unlogged tables) or a Sequencer change open a new epoch before accepting `COMMIT`. A new epoch
  zeroes touches and entries.
- **Determinism.** A cached command only contains parse nodes from the allow list (deny by
  default), immutable functions and operators over allowed types; its output depends only on
  session state the server reports (`ParameterStatus`) and that is part of the key.

## 3. Protocol (normative rules)

### 3.1 Stream frames (Sequencer → everyone), in total order, with sequence number
- `FP(id, k, classes, F)` — omen; `classes` are the lead classes of the footprint's tables
  (`ALL` ⇒ every class).
- `HB(g, closed, closed_c…, applied_through, horizon, catalog)` — heartbeat every `h` = 250 µs.
  `closed_c` is one value per lead class ([per-class closed](DESIGN-DECISIONS.md#per-class-closed));
  `closed = min_c closed_c`.
  `horizon = max(tick(g) + L_max, largest k registered, largest block issued)`
  ([horizon when the lead decreases](DESIGN-DECISIONS.md#horizon-when-the-lead-decreases),
  [exceptions with finite blocks](DESIGN-DECISIONS.md#exceptions-with-finite-blocks)).
- `EXC(id, b, F)` / `RES(id)` — exception and resolution (exceptions rule,
  [exceptions with finite blocks](DESIGN-DECISIONS.md#exceptions-with-finite-blocks)): the
  tokens `F` are blocked up to tick `b`; `RES` is informational.
- `EPOCH(e)` — new epoch: everybody zeroes.

### 3.2 Sequencer
- **Atomic append.** Reads the clock and appends to the stream within the same critical
  section (a single total order for `FP` and `HB`).
- **Registration.** When registering a footprint with classes `C` (`ALL` ⇒ every class):
  `k = max(tick(g) + max_{c∈C} L_c, max_{c∈C} promised_c + 1)` — the footprint pays the
  largest lead among its classes ([per-class closed](DESIGN-DECISIONS.md#per-class-closed));
  appends `FP`.
- **Heartbeat.** `HB`: for each class `c`, `closed_c = max(tick(g) + L_c − 1, promised_c)`,
  never regresses, and `promised_c ← closed_c`; `closed = min_c closed_c`. `applied_through` =
  largest tick `≤ closed` such that every omen with tick `≤ applied_through` is resolved or
  excepted (exceptions rule) (no future registration can fall at or below `closed`, by the
  registration rule). The class map is constant per `catalog`: a new map is installed under the
  Sequencer lock together with a `catalog` bump.
- **Release.** Sends `RELEASE(id)` to the registering Gate only when `g ≥ k·τ`.
- **Resolution.** Resolves an omen when the Gate reports the end of the `COMMIT`, or after
  confirming that that Gate's backend no longer exists (registered commit, epoch fence).
- **Exceptions** ([exceptions with finite blocks](DESIGN-DECISIONS.md#exceptions-with-finite-blocks)).
  At each heartbeat, an unresolved omen with `g ≥ k·τ + t_exc` is excepted: the Sequencer
  appends `EXC(id, b, F)` with `b = closed + 1 + B` (`B` = `block_ahead` ticks) before the
  `HB`, and renews it the same way whenever its block satisfies `b ≤ closed + B/2`. Excepted
  omens no longer hold `applied_through`; `horizon` includes every block issued. On resolution,
  `RES(id)`.

### 3.3 Gate
- **Session setup.** When opening each backend, in this order:
  `pg_advisory_lock_shared(session_lock_key(e))`; then, in a separate command, check that
  `pressagio.epoch.current = e` (otherwise close the connection); set the session mark
  `pressagio.gate`; prepare its own named statements (never uses simple `Query` nor the
  client's unnamed statement); remember `pid` + `backend_start`.
- **Classification.** Classify each command (`Query` and `Parse`) with `libpg_query`: pure read /
  write / transaction control / DDL / not wrappable / unknown (treated as write).
- **Seal** before every `COMMIT` of a transaction that is not provably read-only, in a single
  send: `SELECT fp, xid FROM pressagio.seal()`, which runs `SET CONSTRAINTS ALL IMMEDIATE` and
  then reads `coalesce(current_setting('pressagio.fp', true), '')` and the transaction id.
  Error ⇒ `ROLLBACK`. After the seal the Gate only sends `COMMIT`. (Deferred triggers fire inside
  the seal, so that what they write enters the footprint; they resolve names with the client's
  `search_path`, as at `COMMIT`.)
- **Empty footprint.** Empty footprint ⇒ forward the `COMMIT` immediately.
- **Registered commit.** Non-empty footprint ⇒ register → wait for `RELEASE` → forward `COMMIT`
  → report the end. (With the embedded Sequencer, an omen already releasable when registered —
  `g ≥ k·τ`, e.g. `L = 0` — is released at once instead of at the next heartbeat: the same
  release-rule check.) Connection dropped in the middle ⇒ report only after seeing that
  `pid`+`backend_start` vanished from `pg_stat_activity` (terminating the backend if needed).
  Does not use `pg_xact_status` as proof of visibility.
- **Autocommit writes** (`INSERT/UPDATE/DELETE/MERGE/COPY FROM`, `SELECT` with a function
  outside the list): inject `BEGIN`, forward the command and the seal in the same send, follow
  the empty-footprint rule or the registered commit and hide from the client what was injected.
  Commands that require or forbid a transaction block pass through untouched.
- **Predicted announcement** (autocommit writes, optional). Before sending an autocommit write,
  the Gate may register any footprint `P` it predicts for it. At the seal it registers
  `F \ P` (nothing if empty), waits for the release of both omens and resolves both after the
  `COMMIT`. If `F` is empty it forwards the `COMMIT` at once and resolves `P` after it. On error
  or rollback `P` is resolved like any omen of the transaction. Nothing depends on `P` being
  right: a wrong prediction costs a spurious invalidation and the remainder's wait.
- **Coarse path** — footprint `{ALL}`, wait for `RELEASE`, forward, report the end only at
  `ReadyForQuery`: `CALL`/`DO`, a message with transaction control in the middle, 2PC, a
  transaction with a `WITH HOLD` cursor, `RESET ALL`/`DISCARD` inside a transaction,
  `TRUNCATE`, any DDL.
- **DDL.** In addition to the coarse path, an event trigger adds `ALL` to the footprint (catches
  DDL inside functions) and reinstalls triggers on new partitions. The `catalog` counter of `HB`
  rises.

### 3.4 Edge / NodeAgent
- **Frame application.** Applies frames in order. `FP(k, F)`: `touch(x) ← max(touch(x), k)` for
  every `x ∈ F` (the exact table keeps the two largest ticks `t1 ≥ t2` of each token: the
  two-tick table). `EXC(id, b, F)`: `touch(x) ← max(touch(x), b)` with both ticks set to `b`.
  Only then publishes `closed_c`/`closed`/`applied_through` of the next `HB`. `RES` changes
  nothing.
- **Ping time bound.** Ping to the upper level: sent at local instant `s`, receives `G` (upper
  bound of the Sequencer clock at that level). Each answered ping gives
  `G + (t − s)(1 + ρ)`; `U_E(t)` is the smallest of these over the recent answered pings still
  valid. No valid ping for more than `P_max` (50 ms), or a jump between `CLOCK_BOOTTIME` and the
  clock in use ⇒ fenced: serves nothing locally.
- **Serve rule.** Reads the local clock `t₀` after the request arrived;
  `target = tick(U_E(t₀))`. Serves `V` if and only if:
  1. not fenced, epoch and catalog match, and the session is clean;
  2. `min_{c ∈ classes(entry)} closed_c ≥ target` (the classes of the `TABLE(R)` of each relation
     read, fixed by the catalog of the fill; a class the stream does not know ⇒ miss) — if it is a
     little short, wait or go ([wait-or-go](DESIGN-DECISIONS.md#wait-or-go)): the read keeps
     its `t₀` and its `target` while it waits (a coalesced read behind another read's fill uses
     its own `t₀`, never the other read's); it waits only while the expected wait — the ticks
     `closed` is short, one per heartbeat — fits before `arrival + min(w_max, M̂)`, where `M̂` is
     the Edge's estimate of what going to the database costs (moving average of its fill
     latencies, or the entry's own fill cost); past that deadline, when the expected wait does
     not fit, or when condition 3 already fails for good (some `x` with `c < t1(x) ≤ target`, or
     with `t2(x) > c`), it goes to the database at once. A read never pays more than about the
     cost of a miss before its own round trip;
  3. for every `x ∈ T ∪ {ALL}`: `t1(x) ≤ c`, or (two-tick table) `t1(x) > target` and
     `t2(x) ≤ c` (the newest omen of `x` is not due yet, so by the visible-only-after-release
     lemma it is not visible). A table that only keeps the maximum (the lossy sketch, the
     shared-memory table) uses `t1(x) ≤ c` only.
  Passed ⇒ may set `c ← closed` (recertification), or `c ← min(closed, t1(x) − 1)` when the
  two-tick case was used.
- **Fill rule.** Reads `applied_through` before sending `Query`/`Bind`; on receiving the
  complete result stores `(V, T, c = applied_through)`. Only READ COMMITTED, only if the
  transaction has not written or locked anything yet.
- **Joining the stream.** Keeps `floor = horizon` of the first `HB` (per subscribed
  class/table group). Only uses `applied_through ≥ floor`.
- **Resynchronization.** A gap in the stream, an epoch change or an `HB` with `g > U_E`
  (clock-rate hypothesis violated) ⇒ zero everything, fence and resynchronize.
- **Drafts** (draft consistency). After `pressagio_draft()`, an entry that passes serve-rule
  conditions 1 and 3 but not 2 is answered at once (a *draft*). Every entry the session answers
  from while in draft mode — hits, drafts and the entries created by its own fills — is kept for
  verification. A read answered by the database without creating an entry (fill rejected)
  marks the draft broken. `pressagio_barrier()`/`pressagio_commit()` verify the kept entries at
  a certifier and return `ok` or `retry` (broken ⇒ `retry`); `commit` ends draft mode, a failed
  `barrier` too. Automatic barrier: before forwarding any statement to the database while in
  draft mode, the Edge verifies; on failure the statement is not sent, draft mode ends, and the
  client gets `40001` "pressagio: draft verification failed; statement not executed".
- **Certifier.** A standalone Edge or node agent (never the Sequencer) answers
  `Validate(epoch, items)` by running the serve rule on every item as an imported entry at
  its own clock reading `t_v`, taken after the request arrived, waiting up to `certify_wait` for
  condition 2. `ok` only if every item passes; any error, timeout or epoch mismatch is `false`
  (fail closed). Without a remote certifier, the Edge certifies against its own stream the same
  way.
- **Backpack** (backpack safety). `pressagio_seal()` collects the entries this session id used
  (`/* prs_sid=… */`, removed before keying), recertifies them (serve-rule hit ⇒
  `c ← recertified`; wait ⇒ keep `c`; miss ⇒ drop), picks a subset maximizing `Σ p_i s_i` under
  the size limit and seals it (zstd + XChaCha20-Poly1305, key id, AAD = epoch ‖ app).
  `pressagio_open($1)` imports the entries of a backpack that opens under the receiver's epoch
  and app as entries without a fill generation; they are then served by the serve rule unchanged
  (including `c ≥ floor`).
- **Refresh-ahead** ([refresh-ahead](DESIGN-DECISIONS.md#refresh-ahead)). An Edge may refill a
  cached entry on its own, with no client waiting: an ordinary fill (fill rule: the ticket
  `applied_through` is read before the query is sent; the entry is stored with
  `c = ticket`), replayed on an idle session of the same context with the same statement and
  parameters, whose answer goes to the cache only. When to refresh is free (it never decides
  what is served): the implementation refreshes an entry read at least twice since its fill,
  once an omen touching it was applied and a heartbeat with `applied_through ≥ k` of that
  omen arrived (so the refill sees the write), at most `PRESSAGIO_REFRESH_MAX` at a time. The
  refill takes the key's single flight (a read that finds the entry touched meanwhile waits for
  it, within its serve-rule wait budget, as for any fill in flight; a refill whose key already
  has a fill in flight is dropped). The refill must not be certified at the omen's tick or at
  any value read after the send.
- **Lazy `BEGIN`.** `BEGIN` in READ COMMITTED is answered locally; cacheable reads are
  served; the first statement that cannot be served opens the real transaction. Documented
  deviation: `now()` becomes the instant of the first forwarded statement.

## 4. Theorems

Each theorem has a proof in `docs/PROOFS.md`, a property in the model checker and a chaos test.

### Lemmas
- **Visible only after release.** `W ∈ Vis(t) ⇒ k_W·τ ≤ g(t)`. *Proof:* by mandatory passage
  visibility comes from a forwarded `COMMIT`; by the registered commit and the coarse path it is
  only forwarded after `RELEASE`; by the release rule that happens with `g ≥ k_W·τ`; by
  PostgreSQL ordering (a) visibility is later. Holds for every internal commit of the coarse
  path.
- **Closed completeness.** If the Edge applied an `HB` with `closed = C`, it already applied
  every `FP` with `k ≤ C` and `k > floor`. *Proof:* atomic append, registration and heartbeat
  rules (every registration after the `HB` has `k > C`), the channel hypothesis, frame
  application, join coverage.
- **Per-class closed completeness.** If the Edge applied an `HB` with `closed_c = C`, it already
  applied every `FP` with `k ≤ C`, `k > floor` and `c` among its classes. *Proof:* as closed
  completeness, with the registration rule per class
  ([per-class closed](DESIGN-DECISIONS.md#per-class-closed)).
- Applied-through completeness (with exceptions,
  [exceptions with finite blocks](DESIGN-DECISIONS.md#exceptions-with-finite-blocks)). If
  `HB(applied_through = a)` was emitted at instant `t_h`, every `W` with `k_W ≤ a` that ever
  becomes visible is in `Vis(t_h)`, unless `W`'s omen was excepted at `t_h`; then every token
  of `F_W` carries a block `b > closed ≥ a` in every Edge that applied that `HB`, renewed for as
  long as `W` is unresolved. *Proof:* the heartbeat, resolution and exceptions rules: an omen not
  excepted is resolved, that is, its `COMMIT` finished (visible, by PostgreSQL ordering (b)) or
  its backend vanished. No future `W` has `k ≤ a`, since `a ≤ closed`.
- **Join coverage.** Every `FP` emitted before the first `HB` the Edge received has
  `k ≤ horizon = floor`. *Proof:* by the registration rule, `k ≤ max(tick(g′) + L_max,
  closed′ + 1) ≤ tick(g_h) + L_max`, because `g′ ≤ g_h`.
- **Time bound.** `U_E(t) ≥ g(t)`. *Proof:* `G` bounds from above the Sequencer clock at some
  instant `≥ s`; by the clock-rate hypothesis it advances at most `(t − s)(1 + ρ)` since then;
  so each answered ping's bound holds on its own, and so does the smallest of them; induction
  over levels.
- **Entry invariant `I(e)`.** For every `W` that ever becomes visible with
  `F_W ∩ (T ∪ {ALL}) ≠ ∅`: `W ∈ S_V` or `k_W > c`, where `S_V = Vis(t_snap)` is the state that
  produced `V`.
- **A fill establishes the invariant.** *Proof:* by the fill rule `applied_through` was read
  before sending; by PostgreSQL ordering (c) and fill on the primary the snapshot is later on the
  primary; by applied-through completeness every `W` with `k_W ≤ applied_through` is in `S_V`, or
  is excepted and then the invariant holds in the form "some token of `T` crossed by `W` carries
  a block `> c`" until `W` is resolved (see `docs/PROOFS.md`, exceptions).
- **Recertification preserves the invariant.** *Proof:* with `closed = C`, by closed
  completeness the table reflects every `FP` with `floor < k ≤ C`; condition 3 denies the
  existence of a `W` crossing `T` with `c < k_W ≤ C`; since `c ≥ floor` (joining the stream),
  every crossing `W` with `k_W ≤ C` has `k_W ≤ c` and is in `S_V`.

### No-stale-read guarantee (safety)
Under the hypotheses of section 2, if the serve rule serves `V` for a request that arrived at
`t₀` and left at `t₁`, then `V = q(Vis(t*))` for some `t* ∈ [t₀, t₁]`. The proof uses neither
`L`, `τ`, `δ`, `h`, nor any Edge acknowledgement.

*Proof.* If `t_snap ≥ t₀`, take `t* = t_snap`. Otherwise take `t* = t₀` and suppose
`W ∈ Vis(t₀) ∖ S_V` crossing `T`. By visible-only-after-release and the time bound,
`k_W ≤ tick(g(t₀)) ≤ target ≤ closed`; by closed completeness the `FP` was applied, hence
`touch(x) ≥ k_W` for some `x ∈ T`. By the entry invariant, `k_W > c`. Then `touch(x) > c`,
contradicting condition 3. Since `S_V ⊆ Vis(t₀)` (monotonicity within the epoch, epoch
hypothesis) and the difference does not cross `T`, the correct-footprint hypothesis gives
`q(Vis(t₀)) = q(S_V) = V`. ∎

*Corollaries.* Read-your-writes works from any connection and any Edge. Reads do not go back in
time across Edges. `L = 0` is safe. A process pause (SIGSTOP, throttled CPU) is harmless,
because the clock keeps running; only a clock that stops or lags beyond `ρ` violates the
clock-rate hypothesis.

### Writer independence
The Sequencer and Gate rules (sections 3.2 and 3.3) neither read Edge state nor wait for an
Edge's answer. Hence write time does not depend on the number, slowness or death of Edges. A
subscriber with a full queue is disconnected, never held.

### Liveness and the read/write trade-off
Let `δ` be the stream delay to the Edge, `h` the heartbeat interval and `ε = U_E − g` the clock
uncertainty. The read wait in the serve rule is at most `r = max(0, δ + h + ε + 2τ − Lτ)` and
the extra write wait is `w ≤ Lτ + seal cost`. Hence `r + w ≈ max(Lτ, δ + h + ε + 2τ)`, within an
additive constant `h + ε + 2τ` of the lower bound `r + w ≥ d` of Lipton–Sandberg.

*Proof.* When the Sequencer clock reads `g(t₀) + r`, the Edge has an `HB` emitted at
`g_h ≥ g(t₀) + r − δ − h`, with `closed ≥ (g(t₀) + r − δ − h)/τ + L − 2`. The `target` is at most
`(g(t₀) + ε)/τ`. It suffices that `r ≥ δ + h + ε + 2τ − Lτ`. ∎

*Operational thesis.* `L` is a per-table-class knob: `L = 0` (the write pays nothing; the read
waits ≈ `δ + h + ε`, still without going to the database) up to `L ≥ (δ + h + ε)/τ + 2` (read
with zero wait). Since the no-stale-read guarantee does not depend on `L`, tuning `L`
automatically is safe.

*Operational rules ([wait-or-go](DESIGN-DECISIONS.md#wait-or-go),
[automatic lead and the lead floor](DESIGN-DECISIONS.md#automatic-lead-and-the-lead-floor)).* A
read waits only while waiting is expected to be cheaper than a miss (the serve rule's
wait-or-go), so no `L` makes a read slower than going to the database: a short lead costs hits,
not latency. The Gate measures, per class, the lead floor — the smallest `L` at which a
fraction `q` (default 99.9 %) of the fleet's reads find `closed_c ≥ target` on arrival, from the
Edges' slack reports (which contain `δ`, `h` and the real `ε`; default `q` = 99 %), and the
delivery bound — the lead below which most reads (the median) find `closed_c` short.
Automatic tuning (`PRESSAGIO_AUTO_LEAD`, on by default) sets each tuned class to the lead of
least total cost: each write of the class pays `Lτ`; each read short by `x` ticks pays
`min(x·τ, M)` (it waits or goes, serve rule), `M` ≈ the Edges' median ping round trip; the cost
is evaluated on the class's slack histogram shifted to every candidate `L` and its write count
over the same window, ties to the smaller `L`. A class with no writes gets the lead that keeps
its reads from waiting; a write-heavy class gets little or none. It lowers at once and raises
only when two rounds in a row ask for it (a burst of late reads must not ratchet the lead of
every write up). A fixed lead `0 < L <` delivery bound is raised to the floor
(`PRESSAGIO_LEAD_FLOOR=raise`, default; same two-round rule) or only reported (`warn`), with a
log line and the metrics `pressagio_gate_class_lead_bound`, `pressagio_gate_class_lead_floor`
and `lead_below_floor`; `L = 0` is a deliberate choice (writes of that class pay no lead) and is
only reported. A tuned class with no cached read for 30 s drops to `L = 0` (its writes stop
paying for reads nobody makes through a cache) and returns to its configured lead at the first
read.

### Write cost and admission rule
(a) Additional delay per tracked transaction: `H ≤ Lτ` + one local round trip for the seal
(+ one Gate↔Sequencer round trip when separate). (b) Writers that do not contend on the same rows
lose no throughput: the waits are concurrent. (c) A hot row accepts at most `1/(s_w + H)`
writes per second. (d) Admission rule (a model, to validate with the admission-rule
benchmark): tracking `R` pays off when `λ_r · p · (RTT + s_q) > λ_w · H`, with
`p = ρ_r/(ρ_r + ρ_w)` per key (Poisson reads and writes: a read hits if the previous event on
that key was a read).

### Footprint correctness
For the cacheable query class:
`tokens(r) = {TABLE(R), PK(R, r.pk)} ∪ {COL(R, c, r.c)} ∪ {dyadic prefixes of the range
columns}`. The trigger emits `tokens(old) ∪ tokens(new)` for every changed row version and
`{TABLE(R), ALL}` on `TRUNCATE` or when the per-transaction limit is exceeded: the rows past the
limit cannot be named, so the footprint is coarsened all the way to `ALL` (condition 3 of §3.4
always checks `ALL`). `ALL` is required, not belt-and-braces: a read pinned by primary key or
column value has `T_R(q) = D` with `TABLE(R) ∉ D`, so a write whose footprint were `{TABLE(R)}`
alone would not intersect `D` and would leave that entry to be served from a changed row. For
each table `R` of `q`, `T_R(q)` is `{TABLE(R)}` or a set `D` such that the result only depends on
rows `r` with `tokens(r) ∩ D ≠ ∅`. Then `F_W ∩ (T(q) ∪ {ALL}) = ∅ ⇒ q(S ∪ {W}) = q(S)`.

*Proof.* `W` only changes `R` by replacing row versions. If `ALL ∈ F_W`, condition 3 of §3.4
fails for every entry and nothing is served. Otherwise `W` was not coarsened, so for every
changed row version `tokens(old) ⊆ F_W` and `tokens(new) ⊆ F_W`. If `F_W ∩ D = ∅` then no token
of the old or new version is in `D`, neither of them is relevant, and the set of relevant rows is
the same before and after. `TABLE(R) ∈ tokens(r)` makes `F_W ∩ {TABLE(R)} ≠ ∅` for every write
to `R`. ∎
Obligations per predicate form: canonical equality ⇔ SQL equality for the allowed types; `IN`
list; constant propagated through an inner join; range covered by prefixes (`v ∈ [a,b]` ⇒ some
emitted prefix of `v` is in the cover of `[a,b]`).

### Lossy touch table
Vector of `m` slots, `j` hash functions, each slot keeps the maximum; a query returns the minimum
of its `j` slots. (a) Never underestimates `touch(x)`, hence the no-stale-read guarantee holds.
(b) With a rate `λ` of touched tokens per second, an entry certified `A` seconds ago is rejected
needlessly with probability ≈ `(1 − e^{−jλA/m})^j`. With recertification, `A` is the time since
the last hit. Example: `m = 2²⁶`, `j = 2`, `λ = 200k/s`, `A = 10 s` ⇒ 0.3 %.

### Epoch fence
(Zombie Gate or Sequencer.) Epoch `e+1` only emits `HB` after, in a control session: (1) writing
`pressagio.epoch.current = e+1`; (2) terminating every backend holding `session_lock_key(e)`;
(3) obtaining `pg_advisory_lock(session_lock_key(e))` exclusively. Then every transaction of
epoch `e` is already visible or aborted, and no backend of epoch `e` comes back.

*Proof.* A backend of `e` that exists after (3) took the shared lock after the exclusive one was
released; but session setup checks the epoch after taking the lock, and (1) was already written,
so it closes itself. All the others were holding the lock and vanished before (3); by PostgreSQL
ordering (b) their transactions finished. ∎
The database is the arbiter: no consensus service is needed while there is a single primary.

### Backpack safety
The entry invariant talks about history and `(V, T, c)`, not about who holds the entry. Hence an
entry sealed by one Edge still satisfies it in any other Edge of the same epoch; if `c ≥ floor`
of the receiver, the serve rule holds unchanged (no-stale-read guarantee). An old or replayed
backpack only fails condition 3. Another user's backpack does not leak data: the entry is only
used when the application itself issues the same key. AEAD prevents forging `V`.

### Draft consistency
If the Edge answers reads `R₁…R_n` with uncertified entries and, before any external effect,
obtains from a certifier (a level with `closed ≥ tick(U(t_v))`) that `touch(x) ≤ c_i` for every
`x ∈ T_i`, then the observable execution is identical to one in which all reads were done on the
primary at `t_v` (the no-stale-read guarantee applied at `t_v`). If the verification fails,
nothing went out and the request is re-executed. "Every read" includes reads answered by fills
during the draft (their entries are verified too) and excludes nothing: a read answered by the
database without an entry cannot be verified and fails the draft (drafts rule). "External
effect" includes every statement forwarded to the database (automatic barrier) and whatever the
application does after `ok` from `barrier`/`commit`.

### Quorum of announcers (optional)
Three announcers, each with its own range and clock. The Gate only forwards the `COMMIT` with a
`RELEASE` from two; the Edge only serves with `closed ≥ target` in two ranges, and keeps
`c` and `touch` per range. Two sets of two ranges always intersect, and in the common range the
proof of the no-stale-read guarantee holds. Only enters code after being verified in the
model, including an announcer change.

*(The rules as implemented, including the announcer change the text above leaves open, are in
section 5.3; why the text above is not enough is in
[quorum of announcers: lane restarts and member replacement](DESIGN-DECISIONS.md#quorum-of-announcers-lane-restarts-and-member-replacement).)*

## 5. Extensions (normative)

These sections add rules for features the original design describes only in outline (regions,
the in-process Edge, the quorum of announcers). Each rule has a model property and a mutation
that breaks it (`docs/PROOFS.md`); the problem found on the way is
[quorum of announcers: lane restarts and member replacement](DESIGN-DECISIONS.md#quorum-of-announcers-lane-restarts-and-member-replacement).

### 5.1 Regions

- **Bounded wall clock** (hypothesis, optional; replaces the clock-rate hypothesis for far
  Edges). A wall clock that returns an interval `[earliest, latest]` guaranteed to contain true
  time (ClockBound-style), with a declared error `latest − earliest`, or reports that it is
  unsynchronized. The Sequencer clock and the wall clock may differ by any amount; only their
  *rates* are bounded by `ρ` (the clock-rate hypothesis between the Sequencer's monotonic clock
  and true time).
- **Wall stamp (Sequencer).** A wall-stamped heartbeat reads the wall clock before reading
  `g` and carries `earliest` of that reading. No stamp if the wall clock is unsynchronized or its
  declared error exceeds `max_error`.
- **Wall anchor (Edge).** On every heartbeat with a stamp `(g_a, earliest_a)` the Edge reads its
  local clock `s` first, then its wall clock `latest`, and installs the anchor
  `G = g_a + ⌈max(0, latest − earliest_a)(1+ρ)⌉` at `s` (the ping time bound then ages it as
  usual). The anchor is dropped — and the Edge is fenced unless a ping anchor is valid — if the
  local wall clock is unsynchronized, its declared error exceeds `max_error`, the stamp is older
  than `max_stamp_age`, or no stamp arrived. With both sources the smaller valid upper bound is
  used.
- **Regional Relay.** A Relay that serves a far region applies the stream to its own Edge core
  (touch table, marks, time bound from pings and/or wall anchors) and answers pings from its own
  upper bound ([ping replies through a Relay](DESIGN-DECISIONS.md#ping-replies-through-a-relay)).
  It may serve "validate since `c`" (certifier rule) as a certifier: it runs the serve rule at
  its own reading taken after the request arrived.
- **Nearest certifier.** An Edge with several certifiers measures their round trip (an empty
  `Validate` every second) and asks the nearest first; a transport failure moves to the next,
  a `false` answer is final (fail closed). The Sequencer is never a certifier.
- **Long-lead classes.** A class whose lead satisfies `L·τ ≥ δ_WAN + h + ε + 2τ` (stream delay
  to the far region, heartbeat period, the far Edge's bound error) is read in the far region
  without waiting (read/write trade-off); writes to it pay up to `L·τ`.

### 5.2 In-process Edge

`pressagio-node` (napi-rs) runs the Edge core inside a Node.js process; the protocol rules are
the Edge's (`pressagio-edge` library: frame application, ping time bound, serve rule, fill rule,
joining the stream, resynchronization and the fill path are the same code). The `pg` driver
wrapper (`sdk/node/src/inprocess.js`) adds session rules: a statement is answered locally only
on an idle session (`ReadyForQuery` `I`, no statement of the application pending), whose session
state was probed (search path, user, isolation, encoding, date/time/float/bytea settings, server
version) and is not opaque (no temporary schema, no non-default isolation); any statement the
wrapper does not recognize as read-only forces a re-probe. A fill takes its ticket (fill rule)
before the query is sent and keeps the result only if the session is still idle and clean when
the result arrives; cached rows are frozen.

### 5.3 Quorum of announcers

An odd number `n ≥ 3` of announcers; each is a lane with its own Sequencer, clock, stream,
epochs and lease (`pressagio.lane_epoch`). Every base rule holds inside every lane. In addition:

- **Quorum Gate rule.** A session takes, in session setup, the session lock of the current epoch
  of every lane it can reach (`lane_lock_key(lane, e)`) and then checks that lane's committed
  epoch. It registers an omen only at lanes whose lock it holds for the lane's current epoch (a
  registration answered with another epoch is resolved and not counted), forwards the `COMMIT`
  only with `RELEASE` from a majority of the lanes of every configuration of its view, and
  resolves at every lane where it registered. It stops waiting for registrations as soon as the
  lanes that answered form such a majority; a lane that answers later joins the omen, or is
  resolved at once if the omen already was.
- **Quorum serve rule.** The Edge keeps `touch`, marks and time bound per lane; an entry keeps
  `c` (and epoch, catalog, generation) per lane, every ticket read before the query is sent. It
  serves only if the serve rule holds in a majority of lanes of the newest configuration it
  applied.
- **Membership change (joint quorum).** Replacing member `C` by a new lane `C′`
  (configuration `V−1 → V`): (1) every Gate switches to the joint view (registers at `C′` too;
  releases only with a majority of `V−1` and of `V`) and acknowledges — no session may
  still release under `V−1` alone an omen registered after the drain's snapshot (a fence of the
  older views,
  [fencing older views during a membership change](DESIGN-DECISIONS.md#fencing-older-views-during-a-membership-change));
  (2) drain: wait until every omen pending, at that moment, at a lane of `V−1 ∩ V` is
  resolved; (3) register at every lane of `V` the omen `CFG(V)` with footprint `{ALL}`,
  immediately followed in that lane's stream by the frame `Config(V, members, k)`; (4) once
  `CFG(V)` is released at a majority of `V−1`, Gates may use `V` alone. The Edge takes the
  newest `Config` it applied in any lane as `V`; a quorum `Q ⊆ V` is accepted if it is also a
  majority of `V−1`, or if it holds a lane of `V−1` and every lane of `V−1` in `Q` has `CFG(V)`
  due (`k_j(CFG) ≤ target_j`).
- **Lane restart.** An announcer that comes back keeps its lane: it waits as a standby for the
  lane's lease to lapse, bumps the lane's epoch, runs the epoch fence for that lane's session
  locks only (terminate the holders of older epochs of the lane, then take each lock
  exclusively), waits the sequencer lease, and only then emits. Edges resubscribe to the lane
  (resynchronization). A new incarnation (or a new epoch) of a lane announces `V` with `k = 0`
  only if the drain of the change to `V` was complete before its first heartbeat; otherwise it
  announces `V−1` and `CFG(V)` is registered in it again
  ([what a restarting lane announces during a membership change](DESIGN-DECISIONS.md#what-a-restarting-lane-announces-during-a-membership-change)).

Safety of the quorum. Under these four rules every locally served read is current
(no-stale-read guarantee). A visible `W` was released by a majority `R` of some configuration; a
served entry passed the serve rule in a majority `Q`. Within one configuration `R ∩ Q ≠ ∅` and in
a common lane `j` the base proof applies (lane restart makes "the same lane" survive restarts:
the epoch fence in `j`). Across a change, the drain and `CFG(V)` (`ALL`, due at the old lanes of
`Q`) order every `COMMIT` decided under `V−1` alone before the entry's snapshot. Proof and
checks: `docs/PROOFS.md`, "Quorum of announcers".

The implementation (`PRESSAGIO_ANNOUNCERS=quorum`) runs these four rules. Settings: announcer
`PRESSAGIO_ROLE=sequencer PRESSAGIO_ANNOUNCERS=quorum PRESSAGIO_LANE=<i>` (its epoch row is
`pressagio.lane_epoch` row `i`, created if missing); Gate `PRESSAGIO_ROLE=gate
PRESSAGIO_ANNOUNCERS=quorum PRESSAGIO_SEQUENCER="a0;a1;a2"` (`;` separates lanes, `,` the hosts
of one lane); Edge `PRESSAGIO_ANNOUNCERS=quorum PRESSAGIO_STREAM="s0;s1;s2"`. An odd number ≥ 3
of lanes is required (lane ids `0..15`). Announcers must run without the tripwire, Edges must be
standalone; any other combination refuses to start.

*Membership changes.* The membership is durable: `pressagio.lane_config(version, members)`
(every configuration, `version` grows by one per change), `pressagio.announcer(lane, addrs)`
(where a lane added by a change is reached) and the single row `pressagio.lane_membership(seq,
version, phase)`: `V` = `version`, `phase` ∈ `stable` (Gates release against `V`), `joint`,
`cfg` (both against `V−1` and `V`); `seq` grows at every phase change. Configuration 1 is lanes
`0..n−1` (`pressagio announcers init N`, default 3). The coordinator is `pressagio announcers
replace OLD NEW=HOST:PORT` (`resume` continues an interrupted change), with the core's
`quorum::Coordinator`:

1. commit `joint`; then fence the older views: every Gate session holds, from session setup,
   the shared session lock of the membership `seq` its view comes from
   (`membership_lock_key(seq)`, taken before it reads the committed `seq`; a session whose `seq`
   is stale lets it go and takes the new one before its next statement); after a grace period
   (`--grace-ms`, default 2000) the coordinator terminates the holders of every older key and
   takes each exclusively (as the epoch fence). This is the Gates' acknowledgement of step (1)
   ([fencing older views during a membership change](DESIGN-DECISIONS.md#fencing-older-views-during-a-membership-change));
2. drain: every lane of `V−1 ∩ V` answers `DRAIN` once every omen pending in it when asked is
   resolved, or its epoch changed (the epoch fence in the lane ended them);
3. commit `cfg`, then register `CFG(V)` at every lane of `V` (`REGISTER_CONFIG`: footprint
   `{ALL}`, the lane appends `Config(V, members, previous, k)` right after its omen); each is
   resolved (without catalog bump: it commits nothing) as soon as it is released; a
   registration lost to a lane's new epoch is made again;
4. once `CFG(V)` was released at a majority of `V−1`, commit `stable`.

A lane announces its configuration to every new subscriber right after `WELCOME`
(`LANE_CONFIG`: the newest `Config` it appended; Relays forward and keep it). A new
incarnation of a lane (lane restart) reads the membership before its first heartbeat and
announces, with `k = 0`, `V` if the phase is `cfg` or `stable` and `V−1` if it is `joint` (phase
`cfg` is committed only after the drain, so its first heartbeat follows every `COMMIT` decided
under `V−1` alone; announcing `V` earlier breaks the no-stale-read guarantee,
[what a restarting lane announces during a membership change](DESIGN-DECISIONS.md#what-a-restarting-lane-announces-during-a-membership-change));
an epoch change inside a lane sets the `k` of what it announced to 0 for the same reason. The
Edge counts a lane only once the lane's announcement of the current subscription arrived,
subscribes to the lanes it learns from announcements, takes fill tickets from every lane it
counts (a majority of `V` is needed to keep the entry), and decides with the per-lane checks
first and the configurations and `k_j(CFG)` read after them (a lane whose check passed past its
`CFG(V)` had applied the `Config` that follows it). Gates follow the membership (polled every
`PRESSAGIO_MEMBERSHIP_POLL_MS`, default 50) and link to the lanes of their view (addresses from
`PRESSAGIO_SEQUENCER`, else `pressagio.announcer`).

*Drafts, certifiers, backpacks, bounded wall clocks.* Allowed in quorum mode. The Edge's time
bound (pings or bounded wall clocks) is per lane; a draft is answered when the quorum rule
(quorum serve rule, membership change) accepts the lanes whose serve rule holds or would hold by
waiting (conditions 1 and 3), and is verified by the same rule at one local reading `t₀` taken
when verification starts, every lane's entry treated as imported (`c_j ≥ floor_j`, backpack
safety). A remote certifier receives per-lane certificates `(lane, epoch, c, catalog)`
(`VALIDATE` items) and must itself be a quorum Edge (a Relay or a single-Sequencer Edge refuses
them: fail closed). Backpacks (format version 2) carry the same per-lane certificates per item
and are sealed for epoch 0; an item is imported only by an Edge of the same kind (quorum or not).
