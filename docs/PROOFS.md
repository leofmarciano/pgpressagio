# Pressagio — proofs

This document explains why the rules of [`SPEC.md`](SPEC.md) guarantee that no read served from
an Edge is stale, and gives for each argument the evidence that checks it: the model property,
the mutation that must break it, and the tests. Where a rule was strengthened while it was
implemented, the proof is written against the strengthened rule and links to the entry of
[`DESIGN-DECISIONS.md`](DESIGN-DECISIONS.md) that explains the change.

## How the arguments are checked

`pressagio-model` is a model of the protocol written against the `pressagio-core` code (the
Sequencer, Edge and quorum logic are the same functions). Its properties are checked in every
reachable state of a preset, so a property about something that must never happen fails in the
first state where it happened. Each property also has at least one mutation: a deliberate break
of one rule, compiled with `--features mutations`, that the checker must turn into a
counterexample. A mutation that produced no counterexample would show the property or the
preset to be too weak.

Commands:

- presets: `cargo run --release -p pressagio-model --bin pressagio-check -- <preset> [budget]`;
- exhaustive preset tests: `cargo test --release -p pressagio-model --test properties -- --ignored`;
- mutations: `cargo test --release -p pressagio-model --features mutations` (`tests/mutations.rs`,
  `tests/quorum.rs`).

Notation: `W` ranges over transactions with a non-empty footprint `F_W`; `k_W` is the tick of its
omen; `Vis(t)` is the set of transactions visible on the primary at real instant `t`; `g(t)` is
the Sequencer clock. For a cache entry `(V, T, c)`, `S_V = Vis(t_snap)` is the database state
that produced `V`. "`W` crosses `T`" means `F_W ∩ (T ∪ {ALL}) ≠ ∅`.

## Visible only after release

`W ∈ Vis(t) ⇒ k_W·τ ≤ g(t)`.

*Proof.* By the mandatory-passage hypothesis, `W` becomes visible only through a `COMMIT` that a
Gate forwarded. By the registered-commit rule and the coarse path, the Gate forwards it only
after `RELEASE(W)`. By the release rule, the Sequencer sends `RELEASE(W)` only at an instant
`t_r` with `g(t_r) ≥ k_W·τ`. By the PostgreSQL ordering hypothesis, the transaction becomes
visible after the server receives the `COMMIT`, so at `t ≥ t_r`, and `g` never decreases. ∎

*Evidence.* Property "visible only after release" (`props::visible_only_after_release`), checked
at the step that makes `W` visible (`DbVisible`); a visible transaction without a registration is
also a violation.

## Time bound

`U_E(t) ≥ g(t)`.

*Proof.* The reply `G` to a ping sent at local instant `s` was produced by the Sequencer reading
its clock at a real instant after the send, so `G ≥ g(s)`. By the clock-rate hypothesis the
Sequencer clock advances at most `(1+ρ)` times the local clock, so
`g(t) ≤ G + (t − s)(1+ρ) = U_E(t)`. The reply must be paired with the `s` of its own ping (the code
uses a nonce); pairing an older `G` with a newer `s` breaks the first inequality
([A ping reply is paired with its own send instant](DESIGN-DECISIONS.md#a-ping-reply-is-paired-with-its-own-send-instant)).
The argument composes over several levels (Relay, NodeAgent). ∎

*Evidence.* In the model, Edge clocks advance 3 to 5 units while the Sequencer advances 4
(`ρ = 1/3`) and pings are answered with the tightest admissible `G = g(now)`; preset
`clock_drift` lets each Edge pick its rate at every step. Property "no stale read" in that preset;
unit test `time_bound::time_bound_upper_bounds_sequencer_clock`. Mutation `ClockRateViolation`
(an Edge advancing 2 per 4) breaks "no stale read" (`clock_rate_violation_serves_stale_read`), so
the clock-rate hypothesis is necessary.

## Closed completeness

If an Edge applied `HB(closed = C)` in its current view (same subscription and epoch), it has
applied every `FP` of that view with `floor < k ≤ C`.

*Proof.* Take `FP(k)` with `floor < k ≤ C`. If it precedes the `HB` in the stream and was emitted
after the Edge subscribed, the channel hypothesis and the frame-application rule (frames are
applied in order) put it before the `HB`. If it was emitted before the subscription, join
coverage gives `k ≤ floor`, a contradiction. If it follows the `HB`, the atomic-append rule
makes its registration read the clock and append inside one critical section after the `HB`,
so `promised_closed ≥ C` at that point and the registration rule gives `k ≥ C + 1`, a
contradiction. ∎

*Evidence.* Property "closed complete" (`props::closed_complete`): every omen of the Edge's view
with `floor < k ≤ closed` sits at a log index already consumed. Mutation `SplitClockAndAppend`
(the clock is read for `k`, a heartbeat is appended, then the omen) breaks it in 6 steps (BFS,
`split_clock_and_append_breaks_closed_complete`) and breaks "no stale read"
(`split_clock_and_append_serves_stale_read`).

## Per-class closed completeness

([Per-class closed](DESIGN-DECISIONS.md#per-class-closed).) If an Edge applied an `HB` with
`closed_c = C` for class `c`, it applied every `FP` with `floor < k ≤ C` that has `c` among its
classes.

*Proof.* Let `FP(W)` be appended after the `HB`. By the registration rule, `k_W ≥ promised_c + 1`
for every class `c` of `W` (`ALL` stands for every class), and by the heartbeat rule
`promised_c ≥ closed_c = C` once the `HB` was emitted, so `k_W > C`. Omens appended before the
`HB` are applied before it, except those at or below `floor` (join coverage). ∎

The step that matters is that `k` uses the promise of every class of the footprint and the
largest lead. With the smallest lead, a write touching class 0 (`L = 0`) and class 1 (`L = 2`)
gets `k = tick(g)` and falls at or below an already announced `closed_1`.

Condition 2 of the serve rule, `min_{c ∈ classes(entry)} closed_c ≥ target`, then gives what the
no-stale-read proof needs: a `W` crossing `T` crosses `TABLE(R)` of some relation read, so one of
the entry's classes is among `W`'s classes, and `k_W ≤ target ≤ closed_c` for that class implies
that `FP(W)` was applied. The class map is constant per catalog and condition 1 checks the
catalog, so the classes stored with the entry are the ones its omens were registered with.

*Evidence.* Preset `classes` (leads `[0, 2]`, keys in different classes, a transaction writing
both, `TxnKind::Pair`); property "class closed complete" (`props::class_closed_complete`), checked
for every Edge after every step. Mutation `FpClassMinLead` breaks it
(`fp_class_min_lead_breaks_class_closed_complete`) and breaks "no stale read"
(`fp_class_min_lead_serves_stale_read`); `EdgeMaxClassClosed` (condition 2 with `max`) breaks
"no stale read" (`edge_max_class_closed_serves_stale_read`).

## Applied-through completeness

If `HB(applied_through = a)` was emitted at `t_h`, every `W` with `k_W ≤ a` that is ever visible
is in `Vis(t_h)`.

*Proof.* By the heartbeat rule, every omen with tick `≤ a` in the stream at `t_h` is resolved. By
the resolution rule an omen is resolved only in two cases. Either the Gate reported the end of
the `COMMIT`: the reply arrived, so by the PostgreSQL ordering hypothesis the transaction was
visible before `t_h`; or the Gate never forwarded a `COMMIT` and never will, because it rolled
back. Or the backend that could forward it was confirmed gone: a gone backend runs nothing more,
so `W` became visible before it vanished or never will. Omens appended after `t_h` have
`k > promised_closed ≥ a` (registration rule). ∎

*Evidence.* Property "applied through complete" (`props::applied_through_complete`, excepting
omens stuck at emission): no transaction becomes visible after a heartbeat of the same instance
and epoch covered its omen. Mutation `ResolveBeforeBackendGone` (resolve a zombie Gate's omen as
soon as `pg_terminate_backend` was requested, while the backend is still inside its commit) breaks
it (`resolve_before_backend_gone_breaks_applied_through`).

## Exceptions

([Exceptions with finite blocks](DESIGN-DECISIONS.md#exceptions-with-finite-blocks).)

A stuck commit never stalls unrelated inserts: every `HB` emitted with `applied_through = a` has
`a ≥ min(closed, min{k − 1 : W pending and g < k·τ + t_exc})`. Only omens less than `t_exc` past
their tick may hold `applied_through` back. *Proof.* The heartbeat rule ignores excepted omens,
and the exceptions rule excepts every omen older than `t_exc` at the same heartbeat. ∎

With exceptions, the applied-through lemma holds for omens not excepted at `t_h`. An excepted `W`
with `k_W ≤ a` may become visible after `t_h`; but then every token of `F_W` holds, in every Edge
that applied this `HB`, a block `b > closed ≥ a`, because the exceptions rule emits and renews
blocks before the `HB` in one critical section and frame application applies them in order. The
entry invariant (below) for an entry filled with `c ≤ a` therefore takes three forms: `W ∈ S_V`,
or `k_W > c`, or some token of `F_W ∩ T` has `touch ≥ b > c`. The third fails condition 3 of the
serve rule directly. Recertification cannot raise `c` past `b`, because condition 3 fails first;
and a heartbeat with `closed ≥ b` is emitted only after `W` resolved (otherwise the block would
have been renewed above `closed`), so a fill with `c ≥ b` has `W ∈ S_V` by the ordinary lemma. ∎

*Evidence.* Presets `stuck_commit` and `stuck_commit_join`. Property "stuck commit does not stall"
(`props::stuck_commit_does_not_stall`); the excepted set used by "applied through complete" comes
from an oracle over the pending omens and `t_exc` at emission (`LogEntry::stuck`), not from the
Sequencer's own bookkeeping. Mutation `NoExceptions` breaks the property
(`no_exceptions_stalls_stuck_commit`); `ExcNoBlock` and `HorizonIgnoresBlocks` break "no stale
read" (`exc_no_block_serves_stale_read`, `horizon_ignores_blocks_serves_stale_read`).

## Join coverage

([Horizon when the lead decreases](DESIGN-DECISIONS.md#horizon-when-the-lead-decreases).) Every
`FP` emitted in the Edge's epoch before the first `HB` the Edge received has
`k ≤ horizon = floor`.

*Proof.* The strengthened `horizon = max(tick(g_h) + L_max(t_h), largest k registered in the
epoch)` makes this immediate: every `FP` emitted before the `HB` was registered before it, so its
`k` is at most the second term. ∎

The literal `horizon = tick(g_h) + L_max` is sound only while `L_max` (and `L_min`, through
`closed`) never decreases within an epoch. Automatic lead tuning lowers it, and the decrease
breaks join coverage and then the no-stale-read guarantee; the trace is in the design decision.

*Evidence.* Property "join coverage" (`props::join_coverage`), checked for every Edge from its
first heartbeat. Preset `lead_change` lowers the lead from 3 to 1. Mutation `LiteralHorizon`
breaks join coverage (`literal_horizon_with_lead_drop_breaks_join_coverage`, and per class
`literal_horizon_with_class_lead_drop_breaks_join_coverage`) and "no stale read"
(`literal_horizon_with_lead_drop_serves_stale_read`).

## Entry invariant

For every `W` that is ever visible and crosses `T`: `W ∈ S_V` or `k_W > c`.

### A fill establishes the invariant

The fill rule reads `a = applied_through` before sending the `Query` or `Bind`; the heartbeat
carrying `a` was emitted at some `t_h` before that read. By the PostgreSQL ordering hypothesis and
fill on the primary, the snapshot is taken on the primary after the send, so `t_snap > t_h` and
`Vis(t_h) ⊆ S_V` (visibility is monotone within an epoch). By the applied-through lemma every `W`
with `k_W ≤ a` that is ever visible is in `Vis(t_h)`, so `c = a` satisfies the invariant. The join
floor requires `a ≥ floor`, which gives `c ≥ floor`.

If the Edge resynchronized or changed epoch between the send and the reception, the fill is
discarded: the entry would carry a `c` relative to a floor that no longer exists
([Resets discard fills in flight; serving checks the join floor](DESIGN-DECISIONS.md#resets-discard-fills-in-flight-serving-checks-the-join-floor)). ∎

### Recertification preserves the invariant

Suppose the invariant holds for `(V, T, c)` with `c ≥ floor`, and the serve rule passes with
`closed = C`. Let `W` cross `T` with `c < k_W ≤ C`. Since `k_W > floor`, closed completeness says
`FP(W)` was applied, so `touch(x) ≥ k_W > c` for some `x ∈ T ∪ {ALL}`, and condition 3 would have
failed. Hence every crossing `W` with `k_W ≤ C` has `k_W ≤ c` and is in `S_V`, and the invariant
holds for `c' = C`. (`C ≥ c` because `closed` never regresses.) ∎

Recertification relies on one `closed` value and a touch table that already contains every omen
up to it. A multi-threaded Edge must therefore read `closed` (acquire) before the touch slots,
and frame application must publish `closed` (release) after applying the preceding omens.
`pressagio_core::edge::Edge` is single-threaded; the shared-memory touch table must keep this
order.

*Evidence.* Both steps run on every hit, since every hit recertifies; they are checked through
"no stale read". Mutations that break it: `FillTicketAfterSend` (the ticket is read on reception,
`fill_ticket_after_send_serves_stale_read`), `NoJoinFloor` (fills and serves with `c < floor`,
`no_join_floor_serves_stale_read`), `LiteralResetFills` (a fill in flight survives a resync,
`literal_reset_fills_serve_stale_read`).

## No-stale-read guarantee

If the serve rule serves `V` for a request that arrived at `t_a` and left at `t₁`, then
`V = q(Vis(t*))` for some `t* ∈ [t_a, t₁]`.

*Proof.* Let `t₀ ∈ [t_a, t₁]` be the instant the Edge read its clock. If `t_snap ≥ t₀`, take
`t* = t_snap`: the entry was filled while the request waited. Otherwise take `t* = t₀` and
suppose `W ∈ Vis(t₀) ∖ S_V` crosses `T`. By the visible-only-after-release and time-bound lemmas,
`k_W·τ ≤ g(t₀) ≤ U_E(t₀)`, so `k_W ≤ tick(U_E(t₀)) = target ≤ closed` (condition 2, with the
`closed` observed when serving). If `k_W ≤ floor`, the invariant forces `k_W > c ≥ floor`, a
contradiction. So `k_W > floor`, closed completeness says `FP(W)` was applied, and
`touch(x) ≥ k_W > c` for some `x ∈ T ∪ {ALL}`, contradicting condition 3. Hence no transaction
of `Vis(t₀) ∖ S_V` crosses `T`, `S_V ⊆ Vis(t₀)` within the epoch, and footprint correctness
applied to each transaction of the difference gives `q(Vis(t₀)) = q(S_V) = V`. ∎

The proof uses neither `L`, `τ`, `δ`, `h` nor any acknowledgement from an Edge. It holds within an
epoch and assumes that every transaction visible at `t₀` was announced in the stream the Edge
follows; across a Sequencer change that assumption needs the
[sequencer lease](DESIGN-DECISIONS.md#zombie-sequencer-after-a-sequencer-change-the-sequencer-lease).

*Evidence.* Property "no stale read" (`props::reads_are_current`): after every answer, local hit
or fill, the value is compared with the database history between the arrival and the answer.
Checked in every preset and in the seeded random simulation (`pressagio-check sim`).

## Two largest ticks

Condition 3 of the serve rule also accepts `t1(x) > target` with `t2(x) ≤ c`. This is sound: the
omen with tick `t1 > target ≥ tick(g(t₀))` belongs to a transaction not visible at `t₀`
(visible-only-after-release and time-bound lemmas), and every other omen of `x` has tick
`≤ t2 ≤ c` and is in `S_V` by the invariant. Recertification then sets `c ← min(closed, t1 − 1)`,
so the invariant still holds.

*Evidence.* Preset `two_ticks`; unit test `edge::two_ticks_serve_through_one_future_omen`.
Mutation `TwoTickIgnoreSecond` (serve on `t1 > target` alone) breaks "no stale read"
(`two_tick_ignore_second_serves_stale_read`).

## Wait-or-go

([Wait-or-go](DESIGN-DECISIONS.md#wait-or-go).) Wait-or-go only chooses between serving later,
with the same `t₀` read after the request arrived, and going to the database. It never serves an
entry the serve rule rejects: waiting only raises `closed` and the touch ticks, and conditions 2
and 3 are checked again when serving. The early miss ("condition 3 already fails for good": some
`x` with `c < t1(x) ≤ target`, or with `t2(x) > c`) is a miss, which is always safe, and exact,
since touch ticks never decrease and `target` is fixed.

What must not happen is a `t₀` read before the arrival, for instance a coalesced read reusing the
clock reading of the read whose fill it waits for. Its `target` may then be below the tick of a
transaction visible at the arrival, and the first step of the no-stale-read proof fails.

*Evidence.* The model's `EdgeRequest` reads the clock on arrival and every `EdgeServe` uses that
reading; the implementation is `pressagio_core::edge::Edge::check_serve` (early miss included).
Mutation `StaleWaitTarget` (a read keeps the previous read's reading) breaks "no stale read"
(`stale_wait_target_serves_stale_read`); unit tests `edge::*`.

## Refresh-ahead

([Refresh-ahead](DESIGN-DECISIONS.md#refresh-ahead).) A refill is the fill rule with no client
waiting: the ticket is read before the query is sent, the primary takes the snapshot after
receiving the query, and the entry gets `c = ticket`. "A fill establishes the invariant" applies
verbatim, including the join floor and the discard on reset. Which entries are refreshed, and
when, does not matter to the invariant. Holding the key's single flight during the refill only
changes who waits: a read that waited evaluates the serve rule afresh, with its own `t₀`.

Certifying the refill at the tick `k` of the omen that scheduled it is not a fill. The Edge
applies the omen long before the write becomes visible, so a refill sent in between misses the
write while `c = k` claims to include it, and a later read with `target ≥ k` serves the old
value.

*Evidence.* Preset `refresh`: action `EdgeRefresh` starts a fill with no request at any moment, a
superset of the implementation's schedule, and its answer only replaces the cache entry. Mutation
`RefreshCertifiedAtOmen` (certify at the largest touch tick of the entry's tokens) breaks "no stale
read" (`refresh_certified_at_omen_serves_stale_read`); unit test
`refresh::scheduled_at_omen_ready_once_applied`.

## Footprint correctness

The proof in SPEC.md (cacheable query class) stands. The model does not parse SQL: it uses
`T(q) = {PK(R, key)}` for a point query and `{TABLE(R)}` for the whole-table query, with footprints
`{TABLE(R), PK(R, key)}` for a row write and `{ALL}` for DDL, the shape footprint correctness
prescribes.

*Evidence.* `pressagio_sql::footprint_check` checks the recognized cacheable queries against
random rows (`footprint_holds_for_full_cacheable_class`). Its mutations
`RangeCoverDropsUpperBound`, `InListFirstOnly` and `JoinWithoutPropagation` must each produce a
relevant row without a token (`range_cover_without_upper_bound_breaks_footprint`,
`in_list_first_value_only_breaks_footprint`, `join_without_propagation_breaks_footprint`).
`token` unit tests and the trigger tests (`sql/test.sql`) check that the Rust token derivation
and the SQL trigger agree byte for byte.

The trigger's coarsened footprint (`TRUNCATE`, more than 64 rows of a table in a transaction) is
outside both the model and `footprint_check`, whose tokens are abstract and whose writes name
every row. It must contain `ALL` (SPEC.md §4); `sql/test.sql` checks the trigger emits it, and
`crates/pressagio-edge/tests/simple_protocol.rs` checks end to end that a write past the cap
invalidates entries pinned by primary key.

## Lossy touch table

The lossy table never underestimates `touch(x)`. A slot holds the maximum tick of every token
hashed to it, so each of the `j` slots of `x` is `≥ touch(x)`, and so is their minimum; a
saturated slot reads as `+∞`. Clearing on reset keeps it an over-approximation of the exact
table, also cleared. The no-stale-read proof only uses `touch(x) ≥ k_W`, which an
over-approximation preserves. ∎ Its false-miss rate is a cost, not checked.

*Evidence.* Preset `sketch` uses 2 slots for 3 tokens, so every token collides; property "no stale
read". Unit test `touch::sketch_never_underestimates` compares against the exact table on random
workloads.

## Writer independence

By construction: in `pressagio-core`, `Sequencer` has no field or parameter that refers to an
Edge; `register`, `heartbeat`, `releases` and `resolve` take only the clock, the footprint and the
owner, and the Gate path (`gate::commit_path`, the fence) likewise. A subscriber that falls behind
more than the window is disconnected by the stream layer, never waited for.

*Evidence.* Property "writer independence" (`props::writer_independent_of_edges`), in presets with
`check_writer_independence`: in every state, the set of enabled Sequencer, Gate and database
actions is computed with the real Edges and with every Edge replaced by a fresh one, and the two
must be equal. Lagging Edges are disconnected (`EdgeDisconnect`).

## Epoch fence

The proof in SPEC.md holds with two precisions the model made necessary. Step (1) must be
committed before step (2), because the session-setup check reads it in READ COMMITTED
([The new epoch must be committed before the fence terminates backends](DESIGN-DECISIONS.md#the-new-epoch-must-be-committed-before-the-fence-terminates-backends)).
Step (3) is what waits for the terminated backends: `pg_terminate_backend` only signals, and a
backend inside its commit critical section finishes the commit before exiting. Step (3) is
granted only when no backend holds the shared lock of `e`, that is, when every backend of `e` has
exited, and a backend releases its session locks at exit, after its last transaction became
visible or aborted. A backend of `e` that takes the shared lock later checks the epoch afterwards
(session setup) and sees `e+1`. ∎

*Evidence.* Property "epoch fence" (`props::epoch_fence`): once the newest epoch has emitted its
first heartbeat, no transaction of an older epoch becomes visible and no established backend of an
older epoch is alive. Mutations `FenceNoWait` (skip step 3), `FenceEpochLast` (step 1 after
step 3) and `SessionCheckBeforeLock` break it (`fence_without_waiting_breaks_epoch_fence`,
`fence_epoch_last_breaks_epoch_fence`, `session_check_before_lock_breaks_epoch_fence`);
`FenceNoWait` also breaks "no stale read" (`fence_without_waiting_serves_stale_read`). The last
two need a backend opened during the fence, which the model produces with `GateRecycle`
(connection-pool recycling) and an embedded zombie Sequencer, since a zombie Gate cut off from the
only Sequencer can never get a `RELEASE`.

## Backpack safety

A backpack entry is `(key, V, T, classes, c, catalog)` sealed with an AEAD whose associated data is
the epoch and the application. The receiver imports it under its own epoch only, without a fill
generation, and serves it through the serve rule unchanged, including `c ≥ floor` and the catalog
check. The entry invariant speaks about the history and `(V, T, c)`, not about which process holds
the entry, so the no-stale-read proof applies verbatim. Tampering fails the AEAD, another epoch or
application fails the associated data, and a replayed or old backpack only carries a smaller `c`,
which fails condition 3 if anything crossing `T` happened since, or condition 1 if `c < floor`.
`pressagio_seal()` recertifies through the serve rule before sealing, so it never claims more than
the sealing Edge could serve.

*Evidence.* No separate model property (imported entries are ordinary entries). The
`pressagio-backpack` tests cover tampering, replay, cross-epoch, cross-application and key
rotation; the Edge end-to-end tests (`sdk/node/test/edge-e2e.test.js`) check that a stale backpack
entry is not served and a tampered cookie imports nothing.

## Draft consistency

([What a draft verifies](DESIGN-DECISIONS.md#what-a-draft-verifies).) Let `t_v` be the
certifier's clock reading after `Validate` arrived, and let every entry `(V_i, T_i, c_i)` the
session answered from in draft mode pass the serve rule there, treated as imported. The
no-stale-read guarantee at the certifier gives `V_i = q_i(Vis(t*))` for a single `t*`: the check is
atomic in the certifier's state for one `t_v`, the witness is `t₀ = t_v` when `t_snap < t_v`, and
no entry has `t_snap ≥ t_v`, since every entry was answered before the request was sent. The
request's reads are exactly those values: the drafts rule keeps every entry answered, and a read
answered without an entry breaks the draft, so verification returns `retry`. No statement reached
the database before verification (automatic barrier), and the application releases nothing before
`ok`. The observable execution therefore equals one in which every read ran at `t*`. ∎

*Evidence.* Preset `draft`: the last Edge is the certifier and certifies atomically at its clock.
Property "drafts verified" (`props::drafts_verified`) compares each released effect with the
queries over the database state at verification. Mutation `DraftEffectBeforeVerify` breaks it
(`draft_effect_before_verify_breaks_draft_consistency`); the Edge end-to-end tests run drafts
through a real certifier.

## Relays and the time bound

([Ping replies through a Relay](DESIGN-DECISIONS.md#ping-replies-through-a-relay).) A Relay
answers a ping at local time `r ≥ s` with its own bound `U_R(r) ≥ g(r)`. Then
`U_E(t) = U_R(r) + (t − s)(1 + ρ) ≥ g(r) + (t − r)(1 + ρ) ≥ g(t)` by the clock-rate hypothesis.
Only bounds of the clock of the stream being applied are combined: a Relay clears its anchor and
cuts its subscribers when its upstream changes, and an Edge clears its time bound on every
subscription and merges only upstreams with one `stream_id`. Frames are forwarded unchanged and in
order, and each hop checks gaplessness, so frame application and resynchronization see exactly the
Sequencer's stream. ∎

*Evidence.* Mutation `RelayPongForwardedG` (the Relay answers with the newest forwarded `g`) breaks
"no stale read" (`relay_pong_with_forwarded_g_serves_stale_read`).

## Time bound from a bounded wall clock

(SPEC section 5.1.) With an anchor from the wall stamp and the wall anchor, `U_E(t) ≥ g(t)`.

*Proof.* The stamped heartbeat carries `g_a` and the wall reading `earliest_a`, taken before `g_a`
at real instant `t_1`, so `earliest_a ≤ t_1` and `g(t_1) ≤ g_a`. The Edge reads `s` at real `t_2`
and then its wall clock `latest`, so `t_2 ≤ latest`. Between `t_1` and `t_2` the Sequencer clock
advances at most `(t_2 − t_1)(1+ρ) ≤ max(0, latest − earliest_a)(1+ρ)` (clock-rate hypothesis
against true time). Hence `g(t_2) ≤ g_a + ⌈max(0, latest − earliest_a)(1+ρ)⌉ = G`, an anchor at
`s`, which the ping time bound ages to every later `t`. ∎

The order of the reads matters on both sides: stamping after reading `g`, or reading the wall
clock before `s`, loses the inequality. If the declared error is not checked, the interval need
not contain true time and the bound fails.

*Evidence.* Preset `far_edge`: 2 keys, leads `[0, 3]`, the Edge on wall anchors only, wall errors
4 and offsets ±4 chosen per initial state; property "time bound" (`props::time_bound`, `U_E ≥ g`
in every state) and "no stale read". Exhaustive (`far_edge_exhaustive`): 8 259 412 unique states,
complete, no violation, 0.47 GB. Mutation `WallIgnoreErrorBound` (both sides use the midpoint)
breaks "time bound" in 3 894 states (`wall_ignore_error_bound_breaks_time_bound`) and "no stale
read" in 856 303 states with one key and `L = 1`, where the underestimate must exceed the lead's
slack (`wall_ignore_error_bound_serves_stale_read`). Unit tests
`wall::wall_anchor_upper_bounds_sequencer_clock`, `wall::limits_fail_closed`,
`edge::far_edge_wall_bound`.

## First touch

([First-touch announcement](DESIGN-DECISIONS.md#first-touch-announcement).) With first touch,
every token a committed transaction wrote is in one of its omens, and the lemmas hold for every
omen.

*Proof.* Coverage: the commit's seal reads the whole footprint `F`; the early omen holds `F₁`, the
footprint after the first statement, and the commit registers `F \ F₁`. Visible only after
release: the `COMMIT` is forwarded only after every omen of the transaction was released. Closed
completeness is per omen and does not depend on when an omen is released or resolved.
Applied-through: each omen is resolved only after the end of the transaction's `COMMIT` (or its
rollback, or after its backend is gone), as the single commit omen is. The no-stale-read argument
then applies to each token with the omen that holds it. ∎

The argument never uses `F₁ ⊆ F`. It holds for any early omen, registered at any time before the
`COMMIT` is forwarded, holding any set `P`. That covers the predicted announcement of autocommit
writes ([Predicted announcement of autocommit
writes](DESIGN-DECISIONS.md#predicted-announcement-of-autocommit-writes)): `P` is registered
before the write is sent, and the seal registers `F \ P`. When `F` is empty the `COMMIT` makes
nothing tracked visible, so it needs no release, and `P` is still resolved only after it.

*Evidence.* Presets `first_touch` and `first_touch_exc` (`GatePhase::FirstWritten`: registered
early, not waited for). Mutations `FirstTouchNoRemainder` (coverage,
`first_touch_no_remainder_serves_stale_read`) and `FirstTouchResolveAtRelease`
(`first_touch_resolve_at_release_breaks_applied_through`,
`first_touch_resolve_at_release_serves_stale_read`). Preset `predicted`: the early omen holds any
non-empty set of keys (right, partial, larger or disjoint); `FirstTouchNoRemainder` also fails
there (`predicted_no_remainder_serves_stale_read`).

## Sequencer handover with stateless Gates

([Separate Sequencer with standbys](DESIGN-DECISIONS.md#separate-sequencer-with-standbys).) A
takeover is the epoch fence plus the sequencer lease and keeps their proofs: emission starts only
`lease·(1+ρ) + (L_max+1)·τ` after the committed epoch bump, so the deposed Sequencer's lease has
lapsed and every omen it promised is due. Which standby bumps, and when, affects only liveness,
since the bump is conditional on the row the standby saw. A Gate's link carries the registration,
release and resolution rules unchanged. Losing the link fails every wait, since no `COMMIT` is
forwarded without a release, and the Sequencer resolves the link's omens only after their backends
are gone.

*Evidence.* Presets `handover` (2 Gates) and `handover3` (3 Gates): Gate 0 stays with the deposed
Sequencer and the others move to the new one; lease 8, one Edge subscribed to the deposed
Sequencer, 2 reads, 1 transaction and 1 reopen per Gate. The Edge never joins again, so it never
sees the new epoch; the coverage target "local hit in the new epoch" applies only to presets where
an Edge can reach it, such as `epoch_zombie`.

The exhaustive check (`handover_exhaustive`, `presets::handover_exhaustive(2)`) uses
`t_max = 32`, the shortest horizon that holds a whole takeover: the change begins at 8 at the
earliest, the fence finishes at 24 once the deposed lease and lead lapse, the new epoch emits at 28
and its first commit becomes visible at 32, while the deposed Sequencer, Gate 0 and the Edge keep
running. It covers every run of that configuration with the change beginning at any instant from 8
to 32, or not at all, and nothing longer. `handover3_exhaustive` does not finish on a laptop (see
"Results").

Mutations on the reduced, case-split model (`handover_presets_catch_handover_mutations`):
`HandoverNoLeaseWait` breaks "no stale read" with 2 Gates at `t_max = 32` (and in the 1-Gate
preset, `handover_without_lease_wait_serves_stale_read`); `FenceNoWait`, `FenceEpochLast` and
`SessionCheckBeforeLock` break "epoch fence" with 2 and with 3 Gates.

## Quorum of announcers

(SPEC section 5.3; [Quorum of announcers: lane restarts and member replacement](DESIGN-DECISIONS.md#quorum-of-announcers-lane-restarts-and-member-replacement).)

Within one configuration. A visible `W` was forwarded by a Gate holding `RELEASE` from a majority
`R` (quorum Gate rule), and by the visible-only-after-release lemma `k_W^j ≤ tick(g_j(t))` at every
`j ∈ R`. An entry served at `t₀` passed the serve rule in a majority `Q` (quorum serve rule), each
lane with its own `c_j`, touch table and marks. Some `j` is in `R ∩ Q`; `W` was registered at `j`,
so the base proof in lane `j` shows that the entry's snapshot includes `W` or the serve rule fails
in `j`. Lanes outside `R` say nothing about `W`, which is why `c` and `touch` must be kept per lane.
The Gate may decide before every registration of `W` answered; one that lands later, even after
`W` is visible, only adds an omen to its lane, and the argument uses none of them.

Lane restart. "Registered at `j`" must survive restarts of `j`. A `W` registered at epoch `e` of
`j` either becomes visible before epoch `e+1` of `j` emits, because the lane's epoch fence waits
for its backend to be gone, or never does; an entry with a lane-`j` ticket of epoch `e+1` has its
snapshot after that.

Membership change, from `V−1` to `V`. A `COMMIT` decided under the joint view has a majority of
`V` and intersects any `V`-quorum. A `COMMIT` decided under `V−1` alone was pending at a lane of
`V−1 ∩ V` when the Gates acknowledged the joint view (it has a majority of `V−1`, and only the
replaced lane is outside `V`), so the drain step waits for it: it is visible or aborted before
`CFG(V)` is registered. An entry served by a quorum with a new lane has `CFG(V)` due at every old
lane `j` of the quorum, so the serve rule at `j`, with the `ALL` omen, forced `c_j ≥ k_j(CFG)`:
its snapshot follows the drain. A quorum without new lanes is also a majority of `V−1`, and the
first case applies. An Edge that has applied no `Config` uses `V−1`; Gates use `V` alone only
after `CFG(V)` was released at a majority of `V−1`, after which every `V−1`-quorum contains a lane
whose serve rule requires having applied that lane's stream past `CFG(V)`, and so its `Config`.

The joint-view acknowledgement with sessions
([Fencing older views during a membership change](DESIGN-DECISIONS.md#fencing-older-views-during-a-membership-change)).
The argument needs every `COMMIT` decided under `V−1` alone to be pending at a lane of `V−1 ∩ V`
at the drain's snapshot. A Gate session releases under the view of the membership `seq` whose
shared lock it holds, and the coordinator takes the drain's snapshot only after holding every
older `seq` lock exclusively (holders terminated, as in the epoch fence). So every session that
could still decide under `V−1` alone either registered its omen before the snapshot, and kept it
pending at a lane of `V−1 ∩ V`, or is gone. A session that moves to the joint view
mid-transaction registers only under the joint view afterwards.

Restarts during a change
([What a restarting lane announces during a membership change](DESIGN-DECISIONS.md#what-a-restarting-lane-announces-during-a-membership-change)).
A new incarnation of an old lane `j` announces `Config(V, k = 0)` only if phase `cfg` was
committed before its first heartbeat. Phase `cfg` is committed after the drain, so every `COMMIT`
decided under `V−1` alone is visible before that heartbeat, hence before any fill ticket of the
new stream. An entry certified by the new incarnation therefore has its snapshot after it, which
is what "`CFG(V)` due at `j`" provides above. The same holds after an epoch change inside a lane,
which announces `k = 0` for what it announced. ∎

Order at the Edge. `k_j(CFG)` and the configurations are read after the per-lane checks of a read,
each check at its own clock reading and target. If lane `j`'s check passed with a target
`≥ k_j(CFG(V))`, lane `j` had applied `CFG(V)` and the `Config` frame right after it (frames are
applied in order and every serving prefix ends at a heartbeat), so the later read of the
configurations sees `V`: the decision never uses an older `V` than the checks justify. A lane
counts only once the announcement of its current subscription arrived.

*Evidence.* The quorum model (`crates/pressagio-model/src/quorum.rs`, `pressagio-check quorum
<scenario> <budget>`): lanes 0–2 form configuration 1 and lane 3 is the spare; each lane is a
`pressagio-core` `Sequencer`, and the Edge keeps one `pressagio-core` `Edge` per lane; one Gate,
one key, exact clocks; faults are kill, cut from the Gate (a zombie that keeps streaming) and lane
restart; the coordinator runs the membership change step by step. Registration, release, the
decision and visibility are separate steps, and the quorum rules are the functions of
`pressagio_core::quorum` that the Edge and Gate call. Bounded DFS runs, no violation, every
coverage property reached; none is exhaustive (the 400 M run stopped at its budget):

| Scenario | Budget (states) | Unique states | Max RSS |
|---|---|---|---|
| `base` (lead 2, kill + cut, replacement), `t_max` 20 | 400 M | 84 898 853 | 1.93 GB |
| `base`, `t_max` 32 (test `quorum_bounded`) | 3 M | 1 375 930 | 0.07 GB |
| `small` (lead 1, Edge applies every lane before time advances) | 3 M | 1 190 304 | 0.10 GB |
| `restart` (kill + restart in the lane, 2 fills) | 20 M | 8 983 159 | 0.34 GB |
| `replace_live` (live member replaced, no fault), `t_max` 20 | 30 M | 11 024 047 | 0.29 GB |
| `replace_restart` (zombie replaced, lane 0 restarts at any moment), `t_max` 20 | 30 M | 8 301 607 | 0.31 GB |

Each rule has a mutation that breaks "no stale read" (`tests/quorum.rs`):
`QuorumGateReleaseOnOne` and `QuorumEdgeServeOnOne` are searched on every run;
`QuorumReplaceWithoutJoint`, `QuorumNoDrain`, `QuorumEarlyStable`, `QuorumCfgNoAll`,
`QuorumEdgeNoCfgDue`, `QuorumRestartNoFence`, `QuorumRestartEarlyCfg` and `QuorumNoViewFence` are
replayed from recorded traces (`replacement_and_restart_counterexamples`). The search that found
the traces (`replacement_and_restart_search`: BFS 1.5 M states, then DFS 60 M, restricted to the
lanes each trace needs) and the states each needed are in the design decision.

`crates/pressagio-model/tests/quorum_refinement.rs` (`coordinator_refines_membership_model`) runs
12 000 random walks of the model (scenarios `base`, `small`, `replace_restart`, `replace_live`) in
which each coordinator step of the model happens only when `pressagio_core::quorum::Coordinator`,
the code `pressagio announcers` runs, takes the matching step: joint commit and fence ↔
`StartReplacement`, `DRAIN` answered ↔ the drained omens resolved at that lane, `CFG(V)` registered
↔ `RegisterCfg`, released ↔ `CfgRelease`, `stable` commit ↔ `FinishReplacement`, a registration
lost to a restart ↔ `CfgLost`. It asserts that each step is enabled in the model, that the Gate
views agree and that "no stale read" holds. Unit tests `quorum::*`; integration and chaos runs
with kills, pauses and membership changes: docs/BENCH.md, "Quorum of announcers"
(`bench/results/local-quorum-*`).

## Reductions

The checker deduplicates states by hash, so two states that differ only in data that no guard and
no property reads are explored twice, with everything that follows them. Without the reductions
below, `handover` with 2 Gates at `t_max = 40` exceeds 128 GB
(`bench/results/aws-modelcheck/`). Each reduction is exact: it maps every reachable state to a
state with the same enabled actions, the same successors up to the same mapping and the same value
of every property, so the set of property values over all reachable states is unchanged. None of
them bounds anything. They are applied after every transition (`PressagioModel::canonicalize`), in
every configuration including the mutation suite, where every mutation still produces its
counterexample.

### Properties checked at the event

"stuck commit does not stall" concerns a heartbeat and the omens pending when it is emitted, so it
is evaluated once, at emission, rather than by scanning every heartbeat in every state. "applied
through complete" says that no transaction becomes visible after a heartbeat of the same instance
and epoch covered one of its omens that was not stuck at that heartbeat. The flag
`applied_covered` is set when such a heartbeat is emitted after the omen, or, for a heartbeat
emitted before the omen, at the omen's registration (`max_applied` of the instance and epoch is
the largest `applied_through` such a heartbeat carried; an omen registered later is not stuck at
those heartbeats). The property fails when a flagged transaction becomes visible. The first half
of "epoch fence" fails when a transaction of an older epoch becomes visible after the first
heartbeat of the newest epoch. Each failure sets a flag in `State::violated` that is never
cleared, so the first violating state and every later one violate the property exactly as a scan
would. The streams therefore need no history.

### Stream prefixes no Edge can read

An Edge reads its stream from its position `pos` onwards, and a joining Edge starts at the end.
"closed complete" and "class closed complete" read only `log[pos..]`: an omen not yet applied with
`floor < k ≤ closed` can only be in the unread suffix, up to the next `NewEpoch`, and an Edge that
lost a `NewEpoch` of its view is reset by the next delivery, so nothing after the lost frame is
checked (`skipped_epoch`). "join coverage" keeps, per frame, the largest omen tick of the epoch
segment before it (`seg_max_k`, copied to the Edge when it applies the first heartbeat of a view).
No guard or property reads a frame before the smallest `pos` of the Edges following an instance,
so that prefix is dropped and the positions rebased (`trim_logs`). The exception is the mutation
`RelayPongForwardedG`, whose Relay answers pings from frames the Edge already passed; there the
prefix is kept.

### Finished transactions and dead backends

A transaction that no Gate and no in-flight `COMMIT` refers to can no longer become visible or be
released, and its properties were checked when it became visible ("visible only after release" and
the coverage targets through `just_visible`, the applied-through and epoch-fence properties through
the flags above); it is dropped (`gc_txns`). A backend that is gone, has no `COMMIT` in flight and
is referenced by no Gate and no pending omen is dropped likewise (`gc_backends`). The remaining
records are renumbered in a canonical order (by Gate, then by the old number); indices are only
compared, never interpreted.

### Names and sequence numbers

Registration ids are names, only compared, and stream sequence numbers only carry gaplessness and
identity. Per instance, the pending omens are renamed `0, 1, …` in order
(`Sequencer::renumber_ids`; an id no longer pending maps to a name no omen will get), and all
sequence numbers are shifted so that the oldest still needed is 0 (`Sequencer::shift_seq`,
`Edge::shift_seq`). Both are skipped while the mutation `SplitClockAndAppend` holds a registration
between its clock read and its append.

### Dropped and saturated bookkeeping

Fields that only served scans are absent (per frame: epoch, commit count, exception oracle, stuck
set; per Edge: start of the view, first heartbeat; per instance: heartbeat count; the commit index
of a fill snapshot). Coverage counters compared only with 0 or 1 saturate at 1
(`fenced_resolutions`, `verified`); `hits` and `resyncs` are counted only where a coverage target
needs them; step markers (`just_visible`, `just_aw_passed_stuck`) replace counters used only for a
before/after comparison. No guard reads any of these.

### Gate symmetry

In `handover3`, Gate 0 stays with the deposed Sequencer and Gates `1..n` move to the new one;
nothing else distinguishes them, and no guard or property mentions a Gate by number. Renaming
Gates `1..n` is therefore an automorphism of the transition system that preserves every property.
The checker deduplicates states by a representative of their class
(`PressagioModel::gate_representative`: Gates `1..n` sorted by their full state, transaction,
backend and pending omens, with references renamed to match), which is sound for safety properties
invariant under the renaming; Stateright's `symmetry_fn` continues from the original state, so
traces stay real. It is enabled for 3 or more Gates. It at most halves the state space of
`handover3`, which is not enough for its exhaustive check to fit a laptop.

### Case split by the instant of the epoch change

This reduces peak memory, not work. A configuration with an epoch change is checked as one run per
instant `t` at which the first change may begin (`presets::epoch_cases`,
`ModelCfg::epoch_begin_at`): in case `t`, `EpochBegin` is enabled only at `now = t`, and time does
not pass `t` before the change began. A state of the unsplit configuration in which the change has
not begun by `t` is reachable in every case `t' ≥ t`; one in which it began at `t` is reachable in
case `t`; a run without a change is a run of the last case. Every reachable state is thus explored
by some case, and a coverage target counts as reached if some case reached it.

## Results

Every row is a check of one preset; none reported a violation. "Complete" means the reachable
state space was exhausted. `pressagio-check` runs are DFS with 10 threads; the ignored tests of
`tests/properties.rs` (`<preset>_exhaustive`) are BFS. All ran on a 24 GiB Apple Silicon laptop.

| Preset | What it adds | Unique states | Complete | Source |
|---|---|---|---|---|
| `core` | 1 Gate, 1 Edge, one-by-one frame delivery | 3,450,161 | yes | `pressagio-check core` |
| `join_and_loss` | Edge joins mid-commit, frame loss, resync | 22,499,123 | yes | `pressagio-check join_and_loss` |
| `ddl` | DDL as `ALL` | 29,389,066 | yes | `pressagio-check ddl` |
| `sketch` | 2-slot lossy touch table | 8,138,071 | yes | `pressagio-check sketch` |
| `clock_drift` | Edge clock rate 3–5 per 4 (ρ = 1/3), chosen per step | 61,258,220 | yes | `pressagio-check clock_drift` |
| `lead_change` | lead 3 → 1 during the run | 105,349,325 | yes | `pressagio-check lead_change` |
| `epoch_zombie` | epoch change, zombie Gate, fence, session setup, resolution (1 Gate) | 197,631,737 | yes | `pressagio-check epoch_zombie` |
| `zombie_sequencer_lease` | zombie Sequencer with the sequencer lease (1 Gate, lease 8) | 80,749,998 | yes | `pressagio-check zombie_sequencer_lease` |
| `two_gates` | 2 Gates, 1 Edge, 2 keys | 242,313,420 | yes | `pressagio-check two_gates` |
| `two_by_two` | 2 Gates × 2 Edges, table query, writer independence | 118 M (budget 400 M) | no | `pressagio-check two_by_two 400000000` |
| `two_ticks` | exact touch table with two ticks, lead 2, 2 transactions | 739,411 | yes | `two_ticks_exhaustive` |
| `classes` | leads `[0, 2]`, keys in two classes, a transaction writing both | 1,913,052 | yes | `classes_exhaustive` |
| `stuck_commit` | exceptions, `t_exc` 8, a commit that may never finish, 2 keys | 24,574,985 | yes | `stuck_commit_exhaustive` |
| `stuck_commit_join` | as above, an Edge joining during the exception | 9,115,192 | yes | `stuck_commit_join_exhaustive` |
| `draft` | 2 Edges (one certifier), drafts and verification | 247,203,926 | yes | `draft_exhaustive` |
| `class_lead_change` | leads per class, class 1's lead dropped during the run | 214,520,588 | yes | `class_lead_change_exhaustive` |
| `first_touch` | first-touch omen + remainder, 2 keys | 5,309,582 | yes | `first_touch_exhaustive` |
| `first_touch_exc` | as above with exceptions | 21,701,688 | yes | `first_touch_exc_exhaustive` |
| `predicted` | early omen with any set of keys + remainder, 2 keys | 5,809,803 | yes | `predicted_exhaustive` |
| `far_edge` | wall anchors only, leads `[0, 3]` | 8,259,412 | yes | `far_edge_exhaustive` |
| `handover`, `handover3` | deposed Sequencer still running, 2/3 Gates, `t_max = 40` | 3 M each (budget) | no | `handover_bounded`, `handover3_bounded` |
| `handover`, `t_max = 32` | 2 Gates, all 7 cases of the case split | 967,889,370 (largest case 217,841,402) | yes | `handover_exhaustive` (DFS) |
| `full` | everything | random simulation only | no | `pressagio-check sim full <seed> <runs> <steps>` |

`handover_exhaustive` takes 17 min 2 s wall with a peak resident set of 3.50 GB. Unique states per
case, by the instant at which the epoch change begins: 8: 42,601,612; 12: 58,471,541;
16: 126,956,480; 20: 161,240,340; 24: 217,841,402; 28: 195,557,312; 32: 165,220,683; maximum depth
52. Without the reductions, `handover_exhaustive` at `t_max = 40` is killed by the kernel at 128 GB
after 1 h 45 min on an AWS r7g.4xlarge, and `handover3_exhaustive` after 1 h 50 min
(`bench/results/aws-modelcheck/`). With them, `t_max = 40` still does not fit the laptop: the case
"change at 8" finishes (86,621,188 states, 1.9 GB) but "change at 36" exceeds 10 GB within 55
minutes. `handover3` with Gate symmetry does not finish one case at `t_max = 20` (change at 16)
within 52 CPU-minutes at 2.4 GB, where the same case with 2 Gates takes 9 s and 9,087,824 states,
so its check at `t_max = 32` is not attempted.

`two_by_two` and `full` are covered by bounded runs and the seeded random simulation. Checking one
Edge at a time is justified by writer independence: Edges never influence the writer or each
other.

## Rules to code

Where each rule of `docs/SPEC.md` lives in `pressagio-core`:

| Rule | Code |
|---|---|
| Sequencer rules (atomic append, registration, heartbeat, release, resolution) | `pressagio_core::sequencer::Sequencer` |
| Frame application, join floor, resynchronization | `pressagio_core::edge::Edge::on_frame`, `pressagio_core::edge::Edge::reset` |
| Ping time bound | `pressagio_core::time_bound::TimeBound` |
| Serve rule | `pressagio_core::edge::Edge::check_serve` (early miss: `pressagio_core::edge::certainly_touched`); wait-or-go in `pressagio-edge` `session::serve_cached` / `inproc::wait` |
| Refresh-ahead | `pressagio-edge` `refresh::Refresh`, `session::refresh` |
| Fill rule | `pressagio_core::edge::Edge::begin_fill` / `pressagio_core::edge::Edge::complete_fill` |
| Commit path (empty-footprint rule, registered commit, coarse path) | `pressagio_core::gate::commit_path` |
| Footprint tokens | `pressagio_core::token` |
| Lossy touch table | `pressagio_core::touch::MaxSketch` |
| Epoch fence | `pressagio_core::fence` |
| Quorum of announcers (quorum Gate rule, quorum serve rule, membership change) | `pressagio_core::quorum` |
| Bounded wall clock (wall stamp, wall anchor) | `pressagio_core::wall`, `pressagio_core::sequencer::Sequencer::heartbeat_stamped`, `pressagio_core::edge::Edge::refresh_wall` |
