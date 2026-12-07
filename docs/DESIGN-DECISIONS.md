# Design decisions

This document records the design problems found while implementing the specification
([`SPEC.md`](SPEC.md)) and how each was resolved. Every fix is a pure strengthening: it removes
behaviors and never adds any. Code that implements a decision cites it by title, for example
`(docs/DESIGN-DECISIONS.md, "Wait-or-go")`. Each entry gives the problem, its impact (stale read,
liveness or cost), the decision as implemented, and the test, model mutation or preset that fails
if the decision is undone. Model counterexamples print with `PRESSAGIO_PRINT_TRACES=1`:

    cargo test --release -p pressagio-model --features mutations -- --nocapture <test>

## Horizon when the lead decreases

- Problem: section 3.1 defines `horizon = tick(g) + L_max`, and a joining Edge takes it as its
  floor. The join-coverage lemma assumes `L_max` never decreases, but the lead is tuned
  automatically. An omen registered under the old lead can have `k` above the new horizon, so the
  Edge joins without it.
- Impact: the Edge certifies an entry below that omen and serves the old value after the commit is
  visible: a stale read.
- Decision: `horizon = max(tick(g) + L_max, largest k registered in this epoch)`, implemented in
  `Sequencer::heartbeat`. It only raises the floor.
- Guarded by: mutation `LiteralHorizon` (`literal_horizon_with_lead_drop_serves_stale_read` and
  the two `..._breaks_join_coverage` tests); presets `lead_change` and `class_lead_change`.

## Resets discard fills in flight; serving checks the join floor

- Problem: the resynchronization rule says "zero everything" on a gap, but a fill already in flight
  keeps a ticket taken against the old floor. After resubscribing, the touch table no longer holds
  the omens between the two subscriptions.
- Impact: the late fill is stored below the new floor and served stale.
- Decision: every fill carries the Edge generation and epoch, and `Edge::complete_fill` drops it if
  either changed. Serve-rule condition 1 also requires `c ≥ floor` (`Edge::check_serve`), which is
  the assumption the recertification lemma already makes and what imported backpack entries need.
- Guarded by: mutation `LiteralResetFills` in `literal_reset_fills_serve_stale_read`.

## Touch-table slot overflow

- Problem: the shared touch table stores 4-byte ticks. At `τ = 250 µs` an absolute tick passes `2³²`
  after about 12.4 days, and nothing forces a new epoch before then.
- Impact: a wrapped slot underestimates `touch(x)`, which breaks part (a) of the lossy-touch-table
  theorem and allows a stale read.
- Decision: ticks are stored relative to the epoch start and saturate at `u32::MAX`, read as `+∞`,
  so the token refuses every entry until the next epoch (fail closed).
- Guarded by: unit test `sketch_saturates_to_infinity` in `touch::MaxSketch`.

## Zombie Sequencer after a Sequencer change: the sequencer lease

- Problem: the epoch fence stops the old epoch's writers but not the old Sequencer's stream. A
  deposed Sequencer can keep sending heartbeats to Edges that have not switched, while commits of
  the new epoch are announced only in the new stream.
- Impact: those Edges keep a valid `closed` and a valid ping and serve stale values.
- Decision: the sequencer lease. A Sequencer emits heartbeats, answers pings and releases omens only
  while it holds a lease. A new Sequencer, after the fence, waits `(lease + (L_max + 1)·τ)·(1 + ρ)`
  from the last renewal it observed before emitting anything.
- Guarded by: `zombie_sequencer_stream_serves_stale_read_without_lease` (counterexample without the
  lease) and `zombie_sequencer_with_lease_is_safe` (exhaustive, ignored by default), both in
  `tests/design_decisions.rs`.

## The new epoch must be committed before the fence terminates backends

- Problem: epoch-fence step (1) says "write the new epoch". If it is written inside an open
  transaction, a zombie's new backend still reads the old epoch in its session-setup check.
- Impact: the zombie session survives the fence and can commit unannounced writes.
- Decision: step (1) is an autocommit statement completed before step (2) (`FenceStep::CommitEpoch`).
- Guarded by: mutation `FenceEpochLast` in `fence_epoch_last_breaks_epoch_fence`.

## A registration carries the backend identity

- Problem: the resolution rule resolves an omen once the registering Gate's backend is gone, but the
  specification never says what a registration contains. When the Gate is unreachable only the
  Sequencer can check.
- Impact: without the identity no one can confirm the backend is gone, so the omen can never be
  resolved safely.
- Decision: a registration carries `(gate, pid, backend_start)` (`Owner` in `Sequencer::register`).
  A separate Sequencer process therefore keeps a database control session.
- Guarded by: mutation `ResolveBeforeBackendGone` in
  `resolve_before_backend_gone_breaks_applied_through`.

## A ping reply is paired with its own send instant

- Problem: `U_E(t) = G + (t − s)(1 + ρ)` is an upper bound only if `G` was read after `s`. With
  several pings in flight, pairing a reply with a newer ping's send instant gives a bound below the
  Sequencer clock.
- Impact: an underestimated clock lowers `target` and allows a stale read.
- Decision: each ping carries a nonce; a reply is accepted only for its own ping
  (`TimeBound::on_pong`).
- Guarded by: unit test `several_pings_in_flight` in `crates/pressagio-core/src/time_bound.rs`.

## One closed per stream versus per-class serving

- Problem: serve-rule condition 2 speaks of "every class the entry depends on", while the heartbeat
  rule defines one `closed`. A per-class `closed_c` alone is unsafe: a transaction of a smaller-lead
  class can get `k ≤ closed_c` for another class's tokens (a stale read).
- Decision and guards: see [Per-class closed](#per-class-closed), which adds the missing
  registration-rule change.

## Registration at tick zero

- Problem: with `L_min = 0` and `g < τ`, `closed` and `applied_through` would be `−1`.
- Impact: unsigned ticks would wrap.
- Decision: the core returns `ClockTooEarly` instead of emitting a heartbeat; the model starts
  at `g = τ`.
- Guarded by: the `SeqError::ClockTooEarly` check in `pressagio-core::sequencer`; no dedicated test.

## Write budget when the Gate is not next to PostgreSQL

- Problem: the lead-sweep budget allowed a write `Lτ + 0.3 ms` over direct, but an autocommit write
  needs two flights to PostgreSQL: the `COMMIT` waits for the `RELEASE` of a footprint known only
  after the seal.
- Impact: cost only; the budget is unattainable when the Gate↔PostgreSQL round trip exceeds 0.3 ms.
- Decision: the budget is `Lτ + RTT_gd + 0.3 ms`. No protocol change.
- Guarded by: documentation only; measurements in docs/BENCH.md, "Write cost".

## Arm check: a write misclassified as a read

- Problem: mandatory passage relies on the classifier to decide which statements are sealed. A view,
  a function found through `search_path`, or a builtin with side effects can make a `SELECT` write,
  and every session through the Gate carries the mark the trigger checks.
- Impact: a misclassified write commits with no omen, and Edges serve the old value.
- Decision: the footprint trigger refuses a tracked write the Gate did not arm
  (`pressagio.armed`, `sql/install.sql`). The Gate arms only statements it seals, so a
  misclassified write fails with 42501. Functions outside
  `crates/pressagio-sql/src/read_functions.txt` count as writes.
- Guarded by: mutation `NoArmCheck` in `no_arm_check_serves_stale_read`.

## Protecting pressagio.* settings from SET clauses

- Problem: PostgreSQL applies settings from `CREATE FUNCTION … SET`, `ALTER ROLE/DATABASE … SET` and
  `ALTER SYSTEM`. A function with `SET pressagio.fp = ''` restores the old footprint on return,
  discarding the tokens it wrote. A role-level setting gives the Gate's mark to direct connections.
- Impact: the seal reads an incomplete footprint (footprint correctness fails), so the commit is not
  announced for those rows: a stale read.
- Decision: the classifier refuses any statement with a `SET` or `RESET` of a `pressagio…` setting
  anywhere in its parse tree; the Gate refuses startup parameters naming `pressagio`; a bound
  `set_config($1, …)` name is checked at `Bind`. The startup check ignores case and backslashes:
  PostgreSQL compares setting names without case and unescapes `\` in `options`, so
  `-c PRESSAGIO.full_<id>=1` and `-c pr\essagio.full_<id>=1` both set `pressagio.full_<id>`, which
  switches the capture trigger off for the session (its writes commit with no footprint).
- Guarded by: classifier tests in `crates/pressagio-sql/src/lib.rs` (`set pressagio.fp`,
  `reset pressagio.gate`, `set_config('pressagio.fp', …)`); `startup_parameters_naming_pressagio`
  in `crates/pressagio-gate/src/session.rs`; `crates/pressagio-edge/tests/simple_protocol.rs`
  (both spellings refused at startup; accepted before, and a write of such a session was served
  stale); listed in docs/COMPATIBILITY.md.

## A coarse group that ends the transaction

- Problem: the coarse path adds `ALL` at the commit of the surrounding transaction. A coarse group
  such as `UPDATE …; COMMIT` ends that transaction itself, so the Gate never sees a commit to attach
  `ALL` to.
- Impact: the group commits with no seal and no omen: a stale read.
- Decision: a coarse group that contains transaction control is handled as if outside a transaction:
  register `ALL`, wait for `RELEASE`, forward, resolve at `ReadyForQuery('I')`.
- Guarded by: `crates/pressagio-gate/tests/tripwire.rs`, which runs multi-statement groups ending in
  `COMMIT` and expects every commit to be covered by an omen.

## Autocommit writes in a pipeline without Sync

- Problem: the autocommit-write rule sends the statement and the seal together, but an extended-
  protocol client may send a write, `Flush`, wait for the result, and only then send `Sync`.
- Impact: the specification gave no rule, and waiting for `Sync` before forwarding would deadlock
  pipelining drivers.
- Decision: the Gate injects `BEGIN` and the arm before the first segment with the write, forwards
  segments as they come, and sends the seal with the client's `Sync`. Transaction control later in
  the same pipeline is refused with 0A000.
- Guarded by: the driver suites in docs/COMPATIBILITY.md; the refusal is listed there.

## Per-class closed

- Problem: lead classes let hot tables use `L = 0` while others keep a lead. With one
  `closed = tick(g) + L_min − 1` per stream, a single `L = 0` table makes every read in the fleet
  wait for the next heartbeat.
- Impact: cost only; the `L = 0` class defeats the lead of every other class.
- Decision: per-class promises in the registration rule. A footprint pays the largest lead among its
  tables' classes (`ALL` pays `L_max`) and `k > promised_closed_c` for every class it touches. Each
  heartbeat carries `closed_c` per class and `closed = min`. Serve-rule condition 2 takes the
  minimum over the entry's classes; an unknown class is a miss. The class map changes only under the
  Sequencer lock together with a catalog bump.
- Guarded by: preset `classes`; mutation `FpClassMinLead` in
  `fp_class_min_lead_breaks_class_closed_complete` and `fp_class_min_lead_serves_stale_read`;
  mutation `EdgeMaxClassClosed` in `edge_max_class_closed_serves_stale_read`.

## Exceptions with finite blocks

- Problem: the exceptions rule as first written blocked tokens with `touch = ∞` and lowered them to
  `applied_through + 1` on resolution. Lossy and shared-memory touch tables are max-only, so a slot
  cannot go down without lowering unrelated tokens. Exceptions also make the applied-through lemma
  false by design.
- Impact: the rule was not implementable, and the lowering step would allow stale reads.
- Decision: `EXC(id, b, F)` carries a finite block `b = closed + 1 + B`, applied as an ordinary max
  update. The Sequencer renews the block before `closed` reaches `b − B/2` and emits `EXC` before
  the heartbeat. `horizon` includes the largest block. `RES` is informational. The applied-through
  lemma is replaced by the applied-through lemma with exceptions.
- Guarded by: presets `stuck_commit` and `stuck_commit_join`; mutation `NoExceptions` in
  `no_exceptions_stalls_stuck_commit`; `ExcNoBlock` in `exc_no_block_serves_stale_read`;
  `HorizonIgnoresBlocks` in `horizon_ignores_blocks_serves_stale_read`.

## What a draft verifies

- Problem: draft consistency did not say which reads a draft verifies or what counts as an external
  effect. Verifying only the uncertified answers lets a hit certified at one tick be combined with a
  draft verified at another.
- Impact: the request would observe a combination of values that never existed at one instant.
- Decision: verify every entry answered in draft mode, including hits and the session's own fills,
  at one `t_v`. A read answered by the database without an entry breaks the draft. Before any
  statement is forwarded in draft mode the Edge verifies (automatic barrier); on failure the client
  gets `40001` and nothing is sent.
- Guarded by: preset `draft`; mutation `DraftEffectBeforeVerify` in
  `draft_effect_before_verify_breaks_draft_consistency`.

## Backpacks and a freshly started Edge

- Problem: backpacks were expected to warm a cold start. A freshly started standalone Edge joins
  with a floor above the `c` of every sealed entry, so serve-rule condition 1 rejects them all.
- Impact: expectation only; the rejection is correct.
- Decision: backpacks serve a running Edge that lacks a user's keys, or a new pod of a node agent,
  which inherits the agent's floor. No rule change.
- Guarded by: the backpack warm-start benchmark (`fresh-standalone-process` variant,
  `bench/results/local-backpack-warm-start/`; docs/BENCH.md, "Backpack on a cold cache").

## First-touch announcement

- Problem: the Gate may register an explicit transaction's footprint as soon as its first write
  completes, so the omen is often due by `COMMIT`. Two natural variants are wrong: letting the early
  omen cover the whole transaction, and resolving it at its release.
- Impact: the first misses later writes; the second lets `applied_through` pass an open transaction.
  Both allow stale reads.
- Decision: at `COMMIT` the Gate registers only the remainder of the footprint and waits for the
  release of every omen of the transaction. The early omen is resolved with the commit omen, at the
  end of the transaction.
- When the transaction is already open, the footprint is read behind the write in the write's
  own flight, and the client's `ReadyForQuery` waits for it. That costs the client the read's
  execution, not a round trip, and the omen is registered one round trip earlier. A read in a
  separate flight, after the client already had its `ReadyForQuery`, delayed the client's next
  statement by that round trip. Measured locally (PostgreSQL 18, pgbench, 4 clients, `BEGIN;
  UPDATE kv …; \sleep 1 ms; COMMIT`, prepared protocol, two runs each): transaction latency
  3.11 → 2.86 ms, `COMMIT` 1.29 → 1.04 ms, release wait 722–736 → 461 µs, the `UPDATE`
  unchanged at 0.34 ms. A group that opens the transaction itself (`BEGIN; UPDATE …` in one
  simple query) still has its footprint read in a separate flight. A separate-flight read is
  never prepared, since it must not fail after the client already has its `ReadyForQuery`.
- Guarded by: presets `first_touch` and `first_touch_exc`; mutation `FirstTouchNoRemainder` in
  `first_touch_no_remainder_serves_stale_read`; `FirstTouchResolveAtRelease` in
  `first_touch_resolve_at_release_breaks_applied_through` and
  `first_touch_resolve_at_release_serves_stale_read`. Latency effect:
  `bench/results/local-first-touch`.

## Tripwire for writes that bypass the Gate

- Problem: mandatory passage is enforced by the database, but a superuser can forge the Gate's mark
  and arm.
- Impact: such writes are never announced; safety assumes they do not happen.
- Decision: an optional detector (`PRESSAGIO_TRIPWIRE=on`, needs `wal_level = logical`) decodes the
  WAL and checks that every commit to a tracked table is covered by an announced omen (`TABLE(R)` or
  `ALL`). An uncovered commit raises `pressagio_gate_tripwire_alarms` and forces a new epoch. It
  bounds the exposure; it is not part of the safety argument.
- Guarded by: `crates/pressagio-gate/tests/tripwire.rs`.

## Ping replies through a Relay

- Problem: behind a Relay, an Edge's ping reaches a process with no Sequencer clock. The natural
  reply, the `g` of the newest forwarded heartbeat, is a lower bound.
- Impact: the Edge's `target` falls behind real time and it serves before an omen in flight arrives:
  a stale read.
- Decision: a Relay answers with its own upper bound `U_R(t)` at reception, only while it is valid
  and only for the one stream it forwards. It cuts every subscriber when its upstream changes. An
  Edge clears its time bound on every resubscription.
- Guarded by: mutation `RelayPongForwardedG` in `relay_pong_with_forwarded_g_serves_stale_read`.

## Separate Sequencer with standbys

- Problem: the sequencer lease and the epoch fence describe a takeover but not who decides to take
  over when the Sequencer runs as its own process with standbys.
- Impact: liveness; a wrong takeover must not affect safety.
- Decision: the lease is the epoch row, renewed every `lease/4`. A standby that sees no renewal for
  `lease·(1 + ρ) + lease/4` bumps the epoch conditionally, so one standby wins. The winner runs the
  epoch fence and the full sequencer-lease wait. A deposed Sequencer exits when its renewal is
  refused. When a Gate's link drops, its omens are resolved only after its backends are gone.
- Guarded by: presets `handover` and `handover3`; mutation `HandoverNoLeaseWait` in
  `handover_without_lease_wait_serves_stale_read` and `handover_presets_catch_handover_mutations`;
  the failover chaos topology described in docs/BENCH.md, "Other topologies".

## Quorum of announcers: lane restarts and member replacement

- Problem: the quorum argument needs a released commit and a served entry to share a lane with one
  history. The specification gives no rule for restarting a lane or replacing a member; a lane
  restarted without a fence, or a member swapped without a joint quorum, breaks that.
- Impact: a stale read in both cases.
- Decision (SPEC.md, section 5.3): a lane restarts only through the epoch fence inside the lane
  (own epoch row `pressagio.lane_epoch`, lock namespace `lane_lock_key`, sequencer-lease wait). A
  membership change moves Gates to a joint view that releases only with a majority of both
  configurations, runs the drain, registers `CFG(V)` with footprint `{ALL}` at every new lane, and
  lets Gates use `V` alone only after `CFG(V)` is released at a majority of `V−1`. An Edge accepts
  a quorum with new lanes only if every old lane in it has `CFG(V)` due. Each step is necessary.
- Guarded by: `replacement_and_restart_counterexamples` replays one trace per quorum mutation
  (`QuorumNoDrain`, `QuorumCfgNoAll`, `QuorumEdgeNoCfgDue`, `QuorumEarlyStable`,
  `QuorumReplaceWithoutJoint`, `QuorumRestartNoFence`, `QuorumGateReleaseOnOne`,
  `QuorumEdgeServeOnOne`, `QuorumRestartEarlyCfg`, `QuorumNoViewFence`);
  `coordinator_refines_membership_model`; the live replacement run
  (`bench/results/local-quorum-replace/`, docs/BENCH.md, "Quorum of announcers").

## What a restarting lane announces during a membership change

- Problem: a restarted lane has a new stream without the old `Config` frames, so an Edge no longer
  knows when `CFG(V)` was due there and can never again combine that lane with a new one. The
  obvious fix, announcing `V` with `k = 0`, is unsafe while the drain is still running.
- Impact: liveness without a fix; a stale read with the obvious fix (a commit decided under `V−1`
  alone may not be visible yet).
- Decision: a new incarnation reads the membership before its first heartbeat and announces `V` with
  `k = 0` only if phase `cfg` or `stable` is committed, otherwise `V−1`. Phase `cfg` is committed
  only after the drain. An epoch change inside a running lane resets the announced `k` to 0 for the
  same reason.
- Guarded by: mutation `QuorumRestartEarlyCfg` (replayed trace); scenario `replace_restart` in
  `quorum_replace_restart_bounded`.

## Fencing older views during a membership change

- Problem: the membership change requires every Gate to switch to the joint view and acknowledge. A
  Gate has many sessions, and a session inside a transaction keeps using the view it read. With a
  live member being replaced, such a session can release under `V−1` alone after the drain's
  snapshot.
- Impact: a stale read.
- Decision: the acknowledgement is a fence. Each Gate session holds the shared lock of the
  membership `seq` its view comes from. After committing `joint`, the coordinator waits a grace
  period, terminates the holders of older locks and takes them exclusively; the drain's snapshot
  follows.
- Guarded by: mutation `QuorumNoViewFence` (replayed trace); scenario `replace_live` in
  `quorum_replace_live_bounded`.

## Wait-or-go

- Problem: serve-rule condition 2 lets a read wait up to `w_max` for `closed`, unrelated to the
  cost of going to the database. Re-reading the clock at each re-check moves `target` with
  `closed`, so a short read waits the full `w_max` and then misses anyway.
- Impact: cost: reads at short leads become slower than direct (lead sweep,
  `bench/results/aws-official/run-20261204T020842Z/summary.md`). Letting a coalesced read reuse its
  leader's clock reading would be a stale read.
- Decision: one clock reading `t₀` per read, after its arrival. The read waits only while the
  expected wait fits before `arrival + min(w_max, M̂)`, where `M̂` estimates the cost of a fill, and
  goes to the database at once when condition 3 already fails for good.
- Guarded by: mutation `StaleWaitTarget` in `stale_wait_target_serves_stale_read`.

## Refresh-ahead

- Problem: the Edge may refill a hot entry on its own after a write touches it. Certifying the
  refill at the tick of the omen that scheduled it is tempting, but the omen is applied before the
  write commits.
- Impact: a refill sent before the commit, certified at the omen's tick, is served after the commit:
  a stale read.
- Decision: the refill is an ordinary fill: the ticket `applied_through` is read before the query is
  sent and the entry is stored with `c = ticket`. Refills start once `applied_through ≥ k`, take the
  key's single flight, and run at most `PRESSAGIO_REFRESH_MAX` at a time.
- Guarded by: preset `refresh`; mutation `RefreshCertifiedAtOmen` in
  `refresh_certified_at_omen_serves_stale_read`.

## Automatic lead and the lead floor

- Problem: the lead was a fixed setting. Below the delivery bound reads lose their hits; above it
  writes pay lead nobody uses. At `L = 0` a commit still waited for the next heartbeat.
- Impact: cost only; any lead is safe.
- Decision: automatic lead tuning is on by default and picks, per class, the lead of least total
  cost (writes × `Lτ` plus each read's `min(shortfall, miss cost)`) from the Edges' slack reports;
  it raises only after two consecutive rounds. A fixed lead below the measured delivery bound is
  raised or reported (`PRESSAGIO_LEAD_FLOOR`). An omen already due at registration is released at
  once.
- Guarded by: `cheapest_lead_weighs_writes_against_reads` and `slack_quantile_is_the_lower_tail`
  in `crates/pressagio-gate/src/state.rs`.

## Literal statements share the analysis of their shape

- Problem: the Edge resolved a cacheable query's relations (`ANALYZE` through the Gate: relation
  kinds, row-level security, partitions, the generic plan's nodes, tracked columns, classes) once
  per statement text. A prepared statement has one text for all its parameter values, but the
  simple query protocol sends the values as literals (`psql`, sysbench `--db-ps-mode=disable`,
  many drivers): every literal value was a new text and a new `ANALYZE`, several queries on the
  Gate's single control connection, one at a time. Separately, `character(n)` result columns
  (sysbench `c`, `pad`) were not in the list of result types whose text form depends only on
  reported parameters, so their fills were all rejected.
- Impact: cost only. Measured on Aurora PostgreSQL 17 with sysbench `oltp_read_only`: 120 548 of
  123 191 cold misses had their fill rejected, and the miss path ran at ~2 ms per miss, serialized
  across all sessions (~520 QPS at 1 to 32 threads; 9 165 QPS with prepared statements).
- Decision: the Edge analyzes a statement with constants through its literal shape
  (`pressagio_sql::literal_shape`: the libpg_query normalization, every constant replaced by a
  `$n` parameter), shared by every statement that differs only in its constants, exactly as a
  prepared statement's text is analyzed once for all its parameter values. The shape must
  recognize as a cacheable query with the same tables as the statement; a shape the Gate cannot
  analyze (an untyped `$n` in the target list, `date $1`) falls back to the statement itself.
  Only the analysis is shared: the cache key and the tokens `T(q)` are still computed from the
  statement with its literal values, and the serve and fill rules are unchanged. What the shape's
  generic plan validates is what the prepared path validates for any parameter values: custom
  plans for particular values read the same relations or fewer (partition pruning) and are not
  re-checked on that path either. Sessions that miss the same statement at once share one
  `ANALYZE` request (single flight per catalog, search path and text). `bpchar` (1042) joins the
  result types: its text and binary forms are the stored characters in the client encoding, like
  `text` and `varchar`.
- Guarded by: `literal_shapes` in `crates/pressagio-sql/src/lib.rs` (shapes keep tables and
  ordinals); `simple_protocol_literal_reads_fill_and_hit` in
  `crates/pressagio-edge/tests/simple_protocol.rs` (simple-protocol literal reads fill, share one
  analysis per shape, hit, and see a write through the Gate); counters `fill_rejected_<reason>`,
  `analyze_by_shape` and `analyze_shape_failed` on the Edge's metrics endpoint.

## Row description of a statement described from the cache

- Problem: the Edge caches a result only when it knows the result's column types (determinism:
  output over allowed types), from the reply's `RowDescription` or, for an execution without
  `Describe`, the one last seen for the statement. pgjdbc past `prepareThreshold` sends
  `Parse S_n`, `Bind`, `Describe` (portal), `Execute` once, then `Bind`/`Execute` only. That first
  group has the same key as the unnamed executions before it, so it is often a hit; the Edge then
  recorded the statement without a row description, and every later miss of the statement on
  that connection had its fill rejected (`fill_rejected_types`) for the life of the connection.
- Impact: cost only. Measured on Aurora PostgreSQL 17 with BenchBase YCSB-C (pgjdbc 42.x,
  default `prepareThreshold=5`): 581 695 of 3 148 829 cold misses (18 %) had their fill rejected.
  Locally, pgjdbc sessions whose first named execution was a hit: 14 332 of 15 391 misses
  rejected before, 0 after.
- Decision: a hit records on its bound statement the `RowDescription` of the entry's reply,
  tagged with the entry's catalog: it is the server's description of the same text and parameter
  types (both part of the key) under that catalog. A fill uses a description taken from an entry
  only when the fill's ticket has that catalog (a fill that crosses a DDL with a ticket of the old
  catalog is never served: the DDL's `ALL` footprint touches every token after the ticket, as for
  any such fill). A description the server sent for the statement it still holds is used as
  before (PostgreSQL fails an execution whose result type would change), but not once the hidden
  prefix must re-create the statement. A candidate group may describe only the statement it
  binds, and a forwarded group's description is kept for a statement only when every `Describe`
  of the group (of the statement or of a portal bound to it) names that one statement: a
  description is never attached to a statement it does not describe. A fill with no usable
  description is rejected as `fill_rejected_types_unknown` (a known description with a type
  outside the list stays `fill_rejected_types`).
  Since [the result type of a statement the Edge re-creates](#result-type-of-a-statement-the-edge-re-creates)
  is checked when the statement is re-created, the server describes such a statement before any
  fill of it; the catalog condition remains as a second line of defense.
- Guarded by: `named_statement_described_once_fills_and_hits` in
  `crates/pressagio-edge/tests/named_statements.rs` (the driver's message sequence with binary
  parameters and per-column result formats: misses after a hit fill, then hit, results equal
  direct).

## Result type of a statement the Edge re-creates

- Problem: a statement the client prepares in a group answered from the cache exists only in
  the Edge; the hidden prefix creates it on the server when a later group needs it there. If a
  DDL changed the type of a selected column in between, that copy has the new result type, and
  the client, which does not describe the statement again, received the new type's values under
  the `RowDescription` it was given. PostgreSQL directly fails every `Bind` (and statement
  `Describe`) of a prepared statement whose result type changed (`ERROR 0A000 cached plan must
  not change result type`, routine `RevalidateCachedQuery`), until the statement is closed or the
  type changes back; a failed transaction stays failed. pgjdbc relies on that error: on that
  routine it re-prepares and, outside a transaction, retries transparently. The same divergence
  existed on hits: a statement prepared before the change (held by the server, or only by the
  Edge) could hit an entry filled after the change by another session.
- Impact: protocol divergence (values under the wrong column types; a binary-format client
  misdecodes them). Not a stale read: the values are current.
- Decision: the result type of a client statement is the row type (column count, names, type
  OIDs and type modifiers: what PostgreSQL compares; format codes belong to each `Bind`) of the
  description recorded for it: the server's, or the cache entry's that answered the group that
  prepared it. Before a group that binds or describes such a statement goes to the server
  (a fill or a forward), the Edge re-creates it on its own (`Parse` + statement `Describe` +
  `Flush`, no `Sync`, so an open pipeline segment stays open) and compares. Same row type: the
  statement is the server's from then on, and the group proceeds (a fill's group with nothing
  before that statement fills as before; otherwise the group is forwarded, split at that
  statement). Changed: the client gets PostgreSQL's error in place of the response to that
  message (a statement `Describe` sends the server's `ParameterDescription` first), the copy is
  closed again, the server is brought to PostgreSQL's state (a hidden `Bind` of a statement that
  does not exist fails the implicit transaction or the explicit one; a lazy `BEGIN` opens the real
  transaction and fails it), and the client's messages up to its `Sync` are skipped. Every later
  use is checked again, so it fails until the client closes the statement, and works again if the
  type changes back, as on PostgreSQL. A re-creation the server refuses (the statement no longer
  analyzes) is reported with the server's error the same way. On hits, an entry answers a group
  that binds a statement it does not parse only if the entry's row description (stored with the
  entry: the one its fill was checked against) has the statement's row type; otherwise the read
  goes to the server (`miss_result_type`), where the held statement fails or the check runs. The
  refresh-ahead never replays on a session whose statement would need that check. Nothing of a
  failing execution is cached: no fill is made. The serve and fill rules are unchanged: the
  freshness of what is served is the same, only the hits that PostgreSQL would answer with an
  error are refused.
- Cost: one extra round trip the first time a statement prepared on a hit goes to the server
  (once per statement and connection); none on hits.
- Not covered: the copy is created under the current catalog, so parameter types the client
  left unspecified (`0`) are inferred again, while PostgreSQL keeps those of the original `Parse`;
  the error's source line is PostgreSQL 18's; a statement that no longer analyzes, when
  described, gets the error without the `ParameterDescription` PostgreSQL sends first.
- Guarded by: `statement_prepared_before_a_result_type_change_fails_as_on_postgres` in
  `crates/pressagio-edge/tests/named_statements.rs` (a statement prepared on a hit and one held
  by the server, a selected column changed with `ALTER TABLE … TYPE`: every execution fails with
  the error PostgreSQL gives directly, also inside a transaction, which stays failed, and on a hit
  of an entry with the new type; statement `Describe` gets the same messages; nothing is cached or
  served; re-prepared, the statement returns what PostgreSQL returns); counters
  `result_type_checks`, `result_type_changed`, `miss_result_type`.

## An error inside a lazy BEGIN

- Problem: inside a lazy `BEGIN` the Edge sends a cacheable read that misses to the server
  outside any transaction. When the server answered it with an error (for example the `0A000`
  of a statement it holds whose result type changed), the Edge still reported the transaction as
  open (`ReadyForQuery` `T`), while on PostgreSQL the error fails it (`E`, and every statement
  gets `25P02` until `ROLLBACK`). pgjdbc, seeing `T`, retried inside the transaction.
- Impact: protocol divergence: statements after the error ran in a transaction PostgreSQL would
  have failed.
- Decision: after an error in a fill made inside a lazy `BEGIN` (or an error the Edge raises
  there, see the previous entry), the Edge opens the real transaction and fails it (hidden
  `BEGIN` and a `Bind` that the server refuses, then `Sync`); the client gets `E`, and the
  session continues as on PostgreSQL.
- Guarded by: `statement_prepared_before_a_result_type_change_fails_as_on_postgres` (the
  statement held by the server, executed inside `BEGIN`: `E`, then `25P02`, as directly); counter
  `lazy_opened`.

## Lone Sync answered by the Edge

- Problem: pgjdbc with `prepareThreshold=-1` sends a `Sync` alone before each execution. The
  Edge forwarded it like any group: one round trip to PostgreSQL per execution, for a
  `ReadyForQuery` whose only content is the transaction status.
- Impact: cost only (one round trip per execution, also for executions served from the cache).
- Decision: a group that is only `Sync` is answered by the Edge with `ReadyForQuery` of the
  session's virtual transaction status when nothing of the session is on the server: no pipeline
  segment open, no response owed, no error to clear, and no real transaction (status `I`; inside
  a lazy `BEGIN` the answer is `T`, as PostgreSQL would answer inside that `BEGIN`). On the
  server such a `Sync` changes nothing: no command is in progress, so there is nothing to commit
  or roll back. Otherwise it goes to the server as before (an open segment, an error, a real or
  failed transaction). Like a cache hit, it does not reach the server's idle timers.
- Guarded by: `lone_sync_is_answered_without_the_server_when_nothing_is_pending` in
  `crates/pressagio-edge/tests/named_statements.rs` (idle and lazy-`BEGIN` `Sync` get the same
  `ReadyForQuery` as directly with no message at the Gate; inside a real or a failed transaction,
  after an open pipeline segment and after an error in one they go to the server); counter
  `lone_sync_local`.

## Class map load after a tracking change

- Problem: the Gate loads the class map from `pressagio.tracked` in a poller (every 200 ms after
  the catalog moves, and every 2 s). A changed map is installed with a catalog bump, so a table
  tracked by a DDL transaction moves the catalog twice: at the DDL's resolution, then again at
  the next poll. A fill whose `ANALYZE` answer and ticket fall on the two sides of the second bump
  is rejected by the catalog check (`fill_rejected_catalog`), as it must be: its classes come
  from another map than its ticket's. The poller also marked a load as done for the catalog read
  *after* its query, so a tracking change resolved while the query ran was taken as loaded and
  waited for the 2 s reload.
- Impact: cost only. The map is constant per catalog either way; a fill rejected across the bump
  is a miss, and a late map leaves the new table in class 0 on both the write and the read side
  for up to 2 s. Tests that waited only for the Edge's subscription after tracking a table could
  see one such rejection (`named_statement_described_once_fills_and_hits`, under CPU load).
- Decision: a load counts for the catalog read before its query, so any tracking change resolved
  during the query is loaded again at the next poll. The Gate reports
  `pressagio_gate_class_map_current` (1: the map was loaded at the current catalog, no install is
  pending) and the Edge `pressagio_edge_catalog`. The serve and fill rules are unchanged.
- Guarded by: the Edge integration tests (`named_statements.rs`, `simple_protocol.rs`) wait for
  that readiness (class map current, the Edge at the Gate's catalog, `applied_through ≥ floor`)
  before their first read and assert that no fill is rejected.

## Cost of the capture trigger

- Problem: every written row of a tracked table runs `pressagio.capture()`. Its token helpers
  were SQL functions carrying the `SET search_path` that protects Pressagio's functions from the
  caller's `search_path`; a `SET` clause forbids inlining and saves and restores the
  configuration on every call, so each token cost a full function call (about 3–5 µs), six or more
  per updated row, plus two nested PL/pgSQL calls (`row_tokens`, `append_footprint`) with the same
  clause. An UPDATE that changed neither the key nor a tracked column also appended every token
  twice (old and new row versions).
- Impact: cost only. A single-row UPDATE on a table tracked on one column spent about 30–55 µs in
  the trigger on a local PostgreSQL 18, more than the UPDATE itself.
- Decision: the token helpers qualify every name (`pg_catalog.*`, `OPERATOR(pg_catalog.||)`,
  `pg_catalog.text`), carry no `SET` clause and are STABLE (their `convert_to` is STABLE, and an
  IMMUTABLE function with a STABLE body is never inlined), so the planner inlines them into the
  trigger's expressions; `capture()` is one PL/pgSQL body with the checks of `append_footprint`
  repeated, and appends the tokens of a row version only when they differ from the previous
  version's. The trigger costs about half (interleaved runs: 30 → 15 µs and 55 → 30 µs per row).
  Tokens are unchanged.
- Guarded by: `sql/test.sql` (the pinned token vectors shared with `pressagio_core::token`; the
  footprint of an UPDATE that leaves the key and the tracked columns unchanged; no token helper
  with a `SET` clause or declared IMMUTABLE).

## Coarsened footprint of the capture trigger

- Problem: past 64 rows of one table in a transaction, the capture trigger stops naming rows and
  recorded only `TABLE(R)`; `TRUNCATE` recorded only `TABLE(R)` as well. A read pinned by
  primary key or column value carries `PK(R, v)` or `COL(R, c, v)` instead of `TABLE(R)`, so
  that footprint did not intersect it.
- Impact: stale read. An `UPDATE` of more than 64 rows through the Gate left the cached result of
  `SELECT … WHERE id = v` served from the old row for every `v` past the cap. A `TRUNCATE` sent by
  the client is on the coarse path (`ALL`) and was not affected; one run by a function or a
  trigger inside a write was.
- Decision: a coarsened footprint is `{TABLE(R), ALL}`, as the trigger's fail-closed branch and the
  coarse path already are. It invalidates every entry, on every table, like `COPY … FROM` and
  DDL. The fix is in `sql/install.sql` alone, so re-running it protects every Edge and Gate
  already deployed.
- Not taken (yet): a token per table that only coarsened footprints emit, carried by every pinned
  read of the table, would confine the invalidation to `R` at one more token per entry. It
  changes what the Edge computes for a read, so an Edge older than the trigger would stay stale
  until upgraded; worth it if large writes through the Gate turn out frequent.
- Guarded by: `sql/test.sql` (`ALL` past the cap; the exact footprint of `TRUNCATE`);
  `crates/pressagio-edge/tests/simple_protocol.rs`: a 160-row `UPDATE` through the Gate, and a
  `TRUNCATE` run by a function, are each seen by the next read of every entry pinned by primary
  key (both served stale before).

## Rows of one statement past the trigger's cap

- Problem: the capture trigger's `WHEN` clause reads the `pressagio.full_<id>` marker to stop
  calling the trigger past the cap. PostgreSQL evaluates the `WHEN` of an `AFTER` row trigger
  when the row is queued, and a statement queues all its rows before any of its trigger calls
  run. The clause therefore skips the rows of later statements only: every row of the statement
  that crosses the cap still called the trigger, and each one appended the coarse tokens again
  and copied the whole `pressagio.fp` setting.
- Impact: a bulk statement cost time quadratic in its row count, and the Gate read the grown
  footprint at the seal. Measured locally on PostgreSQL 18, one `UPDATE` of 20,000 rows took
  2.1 s and built a 321,024-character footprint (4.0 s and 640,000 characters once the coarse
  footprint included `ALL`); the same statement on an untracked table took 28 ms.
- Decision: the trigger returns at once when the marker is already set, and the row that crosses
  the cap appends `TABLE(R)` and `ALL` once, together with the marker. Both are set with
  `set_config(…, true)` in the same (sub)transaction, so a rollback to a savepoint removes both,
  and a set marker always means the coarse tokens are in the footprint. The rows after it return
  before they read `pressagio.tracked`. The same `UPDATE` takes 54 ms, with a 2,080-character
  footprint, and one of 100,000 rows 257 ms (149 ms untracked), against 54 s before.
  `capture_truncate` appends both tokens in one call.
- Guarded by: `sql/test.sql` (a 201-row statement leaves exactly one `ALL` and 65 `TABLE(R)`
  in the footprint; a bulk statement rolled back to a savepoint takes the marker and the coarse
  tokens with it; a later statement adds nothing), run by CI on a scratch database.

## Cost of the Gate's own statements

- Problem: the Gate wraps every autocommit write in statements of its own (`BEGIN`, the arm, the
  seal, `COMMIT`), and runs the seal before every client `COMMIT`. Each was created, run and
  closed in its flight (Close, Parse, Bind, Execute, Close: seven messages), so PostgreSQL parsed
  and planned all of them on every write. The seal was two statements (`SET CONSTRAINTS ALL
  IMMEDIATE`, then a `SELECT` of the footprint and the transaction id).
- Impact: cost only. In PostgreSQL alone, the wrapped sequence of one single-row UPDATE took
  1.18–1.26 ms with every statement parsed and 0.86–0.98 ms prepared; one seal statement instead
  of two took 0.171 ms against 0.186 ms.
- Decision: the session setup prepares the statements of every write once (`__prs_o_*`, visible
  in `pg_prepared_statements`), and each run is Close, Bind, Execute, Close of the Gate's portal.
  A client group that may drop prepared statements (`DISCARD`, `DEALLOCATE ALL`) makes the
  session use one-flight statements for that group, since the Gate's statements after it in the
  same flight would find nothing, and the next session setup prepares them again; `DEALLOCATE`
  of a `__prs_` name is already refused. A function or trigger can still run `DEALLOCATE ALL`
  during a write. The seal or the `COMMIT` then fails with `26000` on a `__prs_` name, the
  transaction is rolled back and the client gets `40001` (retry), and the session stops using
  the prepared statements until its next setup. `ROLLBACK` is never prepared, so the rollback
  does not depend on them. The first-touch read in a separate flight is never prepared either,
  since its failure would abort a transaction whose client already has its `ReadyForQuery`. The seal is one function, `pressagio.seal()`, which
  runs `SET CONSTRAINTS ALL IMMEDIATE` and returns the footprint and the transaction id. It
  carries no `SET search_path`: the client's deferred triggers run inside it and must resolve
  names as they would at `COMMIT`, so every name in its body is qualified instead. A database
  whose `install.sql` predates the function refuses the session setup, with the server's message.
- Guarded by: `crates/pressagio-gate/tests/prepared_statements.rs` (`DEALLOCATE ALL` and
  `DISCARD ALL` alone, in the flight of an autocommit write, inside a transaction and in the
  flight of its `COMMIT`; a function running `DEALLOCATE ALL` in an autocommit write and in an
  explicit transaction); `sql/test.sql` (a deferred constraint trigger with an unqualified
  table name writes a row, and the seal's footprint holds it).

## Quorum registration waited for every lane

- Problem: in quorum mode the Gate registered an omen at every lane it holds and waited for all
  of them to answer before waiting for the releases, though the release only needs a majority
  of each configuration of its view. One slow or paused announcer held every write for as long
  as it was away (up to the release timeout).
- Impact: liveness and latency, not safety: the omen was on a majority either way. Locally, with
  one of three announcers paused for 1 s every 4 s (16 connections, 1 500 ops/s, 20 % writes),
  write p99 was 972 ms, the longest gap between acknowledged writes 1 009 ms, and the load
  generator dropped about 3 250 operations per 30 s run.
- Decision: the Gate returns from registration as soon as the lanes that answered form a quorum
  of the view. Registrations still in flight are collected in the background: each joins the
  omen, or is resolved at once at its lane if the omen was already resolved, so no omen stays
  behind at any lane. Same runs: write p99 500 ms and 5.5 ms, longest gap 647 ms and 30 ms, no
  operation dropped, 0 stale reads, and no pending omen at any lane after the run. The release
  still waits for a majority of the lanes the omen was registered at when the wait started, so
  a lane paused after registering can still delay it.
- Not waiting for a lane also stops bounding what is queued for it. An announcer that stops
  reading without closing its connection would make the Gate buffer every message for it.
  The link closes once 16 MiB are queued, so its omens go to the announcer's cleanup on
  disconnect, as on any drop. A `RELEASE` is kept only for a registration that was handed to a
  session and is not resolved yet; one arriving after the resolution is dropped. A reply that
  no session takes any more (its wait timed out at either end of the hand-over) is resolved at
  once.
- Guarded by: the quorum rule in `SPEC.md` (release from a majority of every configuration of
  the view; resolution at every lane registered); the quorum model, where a transaction may
  decide with registrations missing and a registration may land after the decision or the
  abort, then is resolved; unit tests in `crates/pressagio-gate/src/link.rs`
  (`a_sequencer_that_stops_reading_closes_the_link`, `a_release_after_the_resolution_is_dropped`,
  `a_reply_nobody_waits_for_is_resolved`).

## Time bound from the latest ping only

- Problem: the Edge's `U_E` was anchored on the latest answered ping. A ping answered late
  (queueing at either end, a scheduler pause) gives a loose bound, `G` well above the Sequencer
  clock at `s`, and it replaced an earlier, tighter one.
- Impact: cost only. A looser `U_E` raises the read's `target`; reads wait or miss more often,
  and the lead tuning, which measures the slack with each Edge's real `U_E`, raises the lead
  every write of the class pays.
- Decision: the Edge keeps the recent answered pings (at most 8) and `U_E` is the smallest of
  their valid bounds. Each is an upper bound on its own, so the smallest is too. Bounds of
  different pings grow at the same rate, so their order never changes; a ping at least as tight
  as an older one replaces it, and what stays is tighter the older it is (it also expires first,
  at `P_max`). With exact clocks, as in the model, a single anchor stays, as before. A ping
  sent after the instant asked about does not apply to it. Any applicable ping that sees the
  clock go backwards or the host suspended fails the bound, even if an older ping does not:
  each ping detects a suspension from its own sample of the two clocks, a late sample can hide
  the jump, and falling back to an older ping would undo the check the latest ping makes. The
  measured `ε` is the round trip of the ping that gives the bound now, never one past `P_max`.
- Guarded by: unit tests `smallest_bound_of_recent_pings`,
  `a_newer_ping_that_sees_a_suspension_fails_the_bound` and
  `time_bound_upper_bounds_sequencer_clock` in `pressagio_core::time_bound`; the model, which
  uses the same `TimeBound`.

## Tick length

- Problem: a write waits until `g ≥ k·τ`, and `k` is at least the next tick plus the lead, which
  must cover the heartbeat period and `ε`. With `τ = h = 250 µs` that wait alone was about
  0.6 ms of every registered write.
- Impact: cost only; safety does not depend on `τ`, `h` or `L`.
- Measured: local PostgreSQL 18, Gate and Edge on one machine, 1 000 ops/s, 20 % writes, Zipf
  0.99 over 20 000 keys, automatic lead, two interleaved runs per value:

  | `τ = h` | release wait (mean) | write p50 | Gate CPU, loaded / idle | Edge CPU idle | forced epoch change |
  |---|---|---|---|---|---|
  | 250 µs | 572–633 µs | 1.14–1.39 ms | 9 % / 9 % of a core | 4.5 % | every ~12 days |
  | 100 µs | 197–239 µs | 0.78–0.85 ms | 15 % / 14 % | 5.1 % | every ~5 days |
  | 50 µs | 132–134 µs | 0.84 ms | 25 % / 24 % | 9.1 % | every ~2.5 days |
  | 25 µs | 87–96 µs | 0.80–0.82 ms | 48 % / — | — | every ~1.2 days |

  At 25 µs the write p999 rose to 47–67 ms (the heartbeat thread competes for the CPU).
- Decision: the default stays `τ = 250 µs`. Ticks are stored relative to the epoch start in 4
  bytes (see [touch-table slot overflow](#touch-table-slot-overflow)), so a shorter tick brings
  the forced epoch change, which drops every session through the Gate, proportionally closer.
  Deployments where write latency matters more than that and the heartbeat CPU can set
  `PRESSAGIO_TAU_US=100`. The settings counted in ticks (lead, maximum lead, exception block,
  heartbeat period) default to durations, so changing `τ` alone keeps them the same in time.
- Guarded by: `crates/pressagio-gate/src/config.rs` (defaults derived from `τ`).

## Predicted announcement of autocommit writes

- Problem: an autocommit write registered its omen only after it ran (the seal reads the
  footprint) and then waited about a lead for the release. The statement's execution and the
  lead ran one after the other.
- Impact: cost only. The release wait was about half of the Gate's extra cost per write.
- Decision: the Gate learns, per prepared statement, which bound parameter is the key it writes.
  It renders each parameter as the capture trigger renders a key and finds the one that matches
  the footprint's `PK` token. From then on, before sending the write it registers
  `{TABLE(R), PK(R, v)}` plus the last footprint seen for that key, which carries its
  tracked-column tokens. The registration and the statement proceed together. At the seal it
  registers only `F \ P` and waits for both omens, the first-touch rule with an early footprint
  chosen before the statement. No parsing and no catalog lookups. A statement with no key
  parameter after 8 writes, or whose predicted key goes unwritten in more than one prediction in
  20, stops predicting. Statements sent with literals (simple protocol) are not predicted.
  `PRESSAGIO_PREDICT=off` turns it off. It is also off with the tripwire, which matches commits to
  omens by transaction id, and a prediction is registered before there is one.
- Measured: same setup as [tick length](#tick-length) (`τ = 250 µs`), two interleaved runs:

  | prediction | release wait (mean) | write p50 | write p99 | covered / partial / missed |
  |---|---|---|---|---|
  | off | 628–629 µs | 1.39–1.47 ms | 2.25–3.10 ms | — |
  | on | 236–243 µs | 1.09–1.10 ms | 1.96–1.98 ms | 58 % / 42 % / 0 |

  Partial predictions are first writes of a key, whose tracked-column tokens are not yet known.
  Their remainder pays the full wait.
- Guarded by: preset `predicted` (early omen with any set of keys) and
  `predicted_no_remainder_serves_stale_read`; unit tests in `crates/pressagio-gate/src/predict.rs`;
  the online checker and `pressagio-bench chaos`, whose writes are prepared.

## Write-path options measured and not taken

Options for the write path that were evaluated against the measurements above and not
implemented, with the reason, so that they are not reopened without new data.

- One-flight `COMMIT` behind a database guard. After the seal, the Gate would send `COMMIT` as
  soon as the predicted omen is released, without waiting for the seal's answer, behind a
  function that aborts the transaction unless the footprint is inside the prediction. The
  second flight is still a large part of the remaining cost (locally, a round trip of 191 µs
  out of ~810 µs over a direct write). But the `COMMIT` can only leave after the release. The
  gain is the time by which the release precedes the seal's answer, capped at one round trip.
  With the automatic lead at 2 ticks the release comes 500–750 µs after the registration, while
  the statement and the seal answer in ~470 µs. Covered predictions still wait ~150 µs after the
  seal on average, so the gain is about zero. The cost would be holding every response until the
  commit, and re-running the client's statement when the guard fails, which is visible through
  sequences and anything non-transactional. Not taken.
- Release by acknowledgement. The Sequencer would release an omen when every subscribed Edge has
  acknowledged applying it, or at `k·τ`, whichever comes first. That is never later than today,
  but write time then depends on the Edges, which the writer-independence theorem excludes, and
  the join and lead lemmas would need new proofs. The acknowledgement is one Edge-to-Sequencer
  round trip, which is what the measured `ε` already is, and it must wait for the slowest
  subscribed Edge, the one the lead is tuned for. The gain is at most the tick rounding of the
  lead (up to `τ`), which a shorter `τ` also gives. Not taken.
- An announcer as a synchronous standby. With a PostgreSQL the operator controls, an announcer
  could be a synchronous logical replication subscriber. It would decode each commit's changes
  into tokens, register the omen, and acknowledge the commit record after the release. A
  committing backend becomes visible only after that wait, so writes would need no Gate. Two
  facts rule it out as a replacement. A canceled wait, or a restart of the primary, makes the
  transaction visible without the acknowledgement, which would be a stale read the system cannot
  prevent. And Aurora, RDS and Supabase do not let the user name a synchronous standby. It
  remains a possible mode for self-managed PostgreSQL, if the cancel and restart cases can be
  fenced.

## Not issues

- Epoch-fence liveness: a backend that locks during the fence sees the new epoch and exits.
- Termination inside a commit: resolution waits for the backend to be gone, not for termination
  to be requested (mutation `ResolveBeforeBackendGone`).
- Two-tick table: serving when `t1(x) > target` and `t2(x) ≤ c` is sound by the
  visible-only-after-release lemma (preset `two_ticks`, mutation `TwoTickIgnoreSecond`).
- Catch-up delivery in the model is a sound reduction while the clock-rate hypothesis holds
  (mutation `ClockRateViolation`).
