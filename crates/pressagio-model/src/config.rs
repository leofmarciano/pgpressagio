//! Model configuration and scenario presets.

/// Deliberately broken rule variants (feature `mutations`). Each must yield a counterexample.
#[cfg(feature = "mutations")]
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Mutation {
    /// Fill with any `applied_through`, ignoring the join floor.
    NoJoinFloor,
    /// The fill reads `applied_through` after the query was sent (at reception) instead of
    /// before.
    FillTicketAfterSend,
    /// Break the Sequencer's atomic clock-read-and-append: a heartbeat can be appended between
    /// the clock read of a registration and the append of its omen.
    SplitClockAndAppend,
    /// Epoch fence without its last step: the new epoch starts right after asking the backends
    /// to terminate, without waiting until they are gone.
    FenceNoWait,
    /// Epoch fence with the epoch write moved last (epoch committed after the exclusive lock
    /// was obtained and released). Needs the embedded (zombie) Sequencer variant.
    FenceEpochLast,
    /// A Gate session checks the epoch *before* taking the shared session lock. Needs the
    /// zombie Sequencer variant.
    SessionCheckBeforeLock,
    /// Resolve a fenced Gate's omen as soon as termination was asked, without waiting for its
    /// backend to be gone.
    ResolveBeforeBackendGone,
    /// Literal `horizon = tick(g) + L_max` while the lead can be lowered.
    LiteralHorizon,
    /// Literal reset rule: fills in flight survive a reset, and serving does not check
    /// `c >= floor`.
    LiteralResetFills,
    /// Violate the clock-rate hypothesis (not a rule): one Edge clock runs slower than
    /// `1/(1+rho)`.
    ClockRateViolation,
    /// No arm check: the database accepts a tracked write in a statement the Gate did not arm
    /// (classified as a pure read, forwarded unsealed).
    NoArmCheck,
    /// Per-class leads, Gate side: a footprint is registered with only the smallest-lead class
    /// of the tables it writes instead of all of them.
    FpClassMinLead,
    /// Per-class leads, Edge side: the `closed >= target` serving condition uses the largest
    /// `closed_c` of the stream instead of the smallest over the entry's classes.
    EdgeMaxClassClosed,
    /// Exceptions off in the Sequencer: a stuck omen holds `applied_through`.
    NoExceptions,
    /// Exceptions broken on the Edge: `EXC` frames do not block the tokens.
    ExcNoBlock,
    /// The horizon ignores exception blocks (an Edge joining after an `EXC` misses it).
    HorizonIgnoresBlocks,
    /// Two-tick touch table without the second tick: a token is current whenever its largest
    /// tick is in the future.
    TwoTickIgnoreSecond,
    /// Release the external effect of a draft without verifying it.
    DraftEffectBeforeVerify,
    /// A Relay answers a ping with the newest heartbeat `g` it forwarded (a lower bound of the
    /// Sequencer's clock) instead of its own upper bound.
    RelayPongForwardedG,
    /// Sequencer handover: the standby starts its epoch as soon as the epoch fence is done,
    /// without waiting for the deposed Sequencer's lease and lead to lapse.
    HandoverNoLeaseWait,
    /// First touch: the commit-time registration skips the footprint the transaction
    /// wrote after its first statement (only the first-touch omen covers the commit).
    FirstTouchNoRemainder,
    /// First touch: the first-touch omen is resolved as soon as it is released, while
    /// its transaction is still open.
    FirstTouchResolveAtRelease,
    /// Bounded wall clocks: the error bound is ignored — the Sequencer stamps the midpoint of
    /// its reading and the far Edge uses the midpoint of its own.
    WallIgnoreErrorBound,
    /// Quorum: the Gate forwards the `COMMIT` with one `RELEASE` instead of a majority.
    QuorumGateReleaseOnOne,
    /// Quorum: the Edge serves when the serving check holds in one lane instead of a majority.
    QuorumEdgeServeOnOne,
    /// Membership change: the Gate counts the new lane at once (no joint view).
    QuorumReplaceWithoutJoint,
    /// Membership change: `CFG` is registered without first draining the omens pending at the
    /// lanes shared by the old and new configuration.
    QuorumNoDrain,
    /// Membership change: the Gate switches to the new configuration before `CFG` is released
    /// at a majority of the old one.
    QuorumEarlyStable,
    /// Membership change: the `CFG` omen does not carry `ALL`.
    QuorumCfgNoAll,
    /// Membership change at the Edge: a quorum with the new lane is accepted without `CFG` due
    /// at its old lanes.
    QuorumEdgeNoCfgDue,
    /// A lane restarts without the epoch fence of the backends that registered at the old
    /// incarnation.
    QuorumRestartNoFence,
    /// A lane of `V−1 ∩ V` that restarts during a change announces `V` with `k = 0` before the
    /// drain of pending omens completed (the implementation announces `V` at start only once
    /// phase `cfg` is committed, i.e. after the drain).
    QuorumRestartEarlyCfg,
    /// Membership change: a Gate session that began under `V−1` keeps registering and releasing
    /// under it after the joint view was committed (no fence of the older views).
    QuorumNoViewFence,
    /// Wait-or-go: a read keeps the clock reading of an earlier read (a coalesced follower
    /// reusing its leader's `t0`) instead of reading the clock after its own arrival.
    StaleWaitTarget,
    /// Refresh-ahead: the refill is certified at the tick of the omen that scheduled it
    /// (the largest touch of its tokens) instead of the ticket read before the query is sent.
    RefreshCertifiedAtOmen,
}

/// Every Edge is a far Edge that bounds the Sequencer clock with wall clocks of declared error
/// instead of pings. The true time is the model's `now` (the Sequencer clock).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct WallModel {
    /// Declared error of the Sequencer's wall clock.
    pub seq_err: u64,
    /// Declared error of the Edges' wall clock.
    pub edge_err: u64,
    /// Actual offsets of the Sequencer's wall clock (one initial state per combination); the
    /// wall clock is within its bound when `|offset| ≤ declared error`.
    pub seq_offsets: Vec<i64>,
    pub edge_offsets: Vec<i64>,
    /// `WallConfig::max_stamp_age`.
    pub max_stamp_age: u64,
}

/// How Edge clocks advance when real time advances by `step`.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum ClockMode {
    /// Each Edge has a fixed rate (units per step).
    Fixed(Vec<u64>),
    /// Each step, each Edge independently picks any rate from the set (all within rho).
    Nondet(Vec<u64>),
}

/// Model configuration. All times are in model units; the Sequencer clock *is* real time.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct ModelCfg {
    pub name: &'static str,
    pub n_gates: usize,
    pub n_edges: usize,
    pub n_keys: usize,
    /// Also offer the `TABLE(R)` query (all keys at once).
    pub table_query: bool,
    /// Tick length.
    pub tau: u64,
    /// Real time advanced per `Advance` step.
    pub step: u64,
    /// Upper bound of real time (inclusive).
    pub t_max: u64,
    /// Lead of the single class.
    pub lead: u64,
    /// Lead values the class may be switched to (auto-tuning), at most `lead_changes` times.
    pub lead_options: Vec<u64>,
    pub lead_changes: u8,
    /// Class whose lead `LeadChange` sets.
    pub lead_change_class: u16,
    /// rho = rho_num / rho_den.
    pub rho_num: u64,
    pub rho_den: u64,
    pub clock: ClockMode,
    /// P_max, in Edge-local units.
    pub p_max: u64,
    /// Pings: `Some(i)` = automatic ping at the start of an instant when the last one is at
    /// least `i` local units old (periodic, deterministic); `None` = free (any instant).
    pub ping_interval: Option<u64>,
    /// Transactions per Gate.
    pub txns_per_gate: u8,
    /// Also allow DDL transactions (footprint {ALL}).
    pub ddl: bool,
    /// Read requests per Edge.
    pub reads_per_edge: u8,
    /// Refresh-ahead: refills of a cached entry the Edge may start on its own.
    pub refreshes_per_edge: u8,
    /// Lost frames per Edge.
    pub losses_per_edge: u8,
    /// Joins per Edge (first join + resubscriptions).
    pub joins_per_edge: u8,
    /// Edges already subscribed at time 0 (the others join later, mid-stream).
    pub edges_joined_at_start: usize,
    /// `EdgeDeliver` applies every frame available (true) or exactly one (false). Catch-up is
    /// a sound reduction: every log prefix was the whole log right after its last frame was
    /// appended, and an Edge's state after a prefix does not depend on when the frames
    /// arrived (except for the heartbeat clock check, which can only reset the Edge).
    pub catch_up_delivery: bool,
    /// Subscriber window: an Edge lagging more than this many frames is disconnected, never
    /// waited for.
    pub window: usize,
    /// Gates that may become zombies (partitioned from the Sequencer, still connected to DB).
    pub zombies: u8,
    /// Epoch changes.
    pub epoch_changes: u8,
    /// Backends a Gate may open over the run (beyond the initial one).
    pub reopens_per_gate: u8,
    /// Model a Sequencer change as a new process while the old one keeps running (with Gate 0
    /// embedded in it), instead of the same Sequencer announcing EPOCH in its own stream.
    pub zombie_sequencer: bool,
    /// Sequencer lease, in real-time units, or None. Without it a deposed Sequencer can keep
    /// an Edge serving stale data.
    pub lease: Option<u64>,
    /// Use the lossy touch table with this many slots and 2 hash functions.
    pub sketch_slots: Option<usize>,
    /// Check in every state that Gate actions do not depend on Edge state — costs two extra
    /// action enumerations per state.
    pub check_writer_independence: bool,
    /// A Gate may misclassify one write as a pure read (a view, an operator or a
    /// function shadowing a builtin) and forward its commit without seal or registration.
    pub misclassified: bool,
    /// Leads of every class; empty = one class with `lead`. `LeadChange` changes class 0.
    pub class_leads: Vec<u64>,
    /// Class of the table of each key (key `k` lives in table `ROOT + key_class[k]`); empty =
    /// every key in class 0.
    pub key_class: Vec<u16>,
    /// Also offer a transaction writing keys 0 and 1 (two tables when their classes differ).
    pub pair: bool,
    /// Exceptions: except omens still unresolved `t_exc` after their tick.
    pub t_exc: Option<u64>,
    /// Exception block distance above `closed`, in ticks.
    pub block_ahead: u64,
    /// Draft reads: Edge 0 may answer drafts; the last Edge is the certifier.
    pub draft: bool,
    /// First-touch announcement: a write transaction may register the footprint of its first
    /// statement before running the rest.
    pub first_touch: bool,
    /// Predicted announcement (with `first_touch`): the early omen carries a predicted
    /// footprint, any non-empty set of keys, right or wrong, instead of the first statement's.
    pub predicted: bool,
    /// Far Edges with bounded wall clocks instead of pings.
    pub wall: Option<WallModel>,
    /// Case split of an exhaustive check (`None` = no split): the first epoch change begins at
    /// exactly this instant. Before it `EpochBegin` is disabled, and time does not advance past
    /// it until the change began. The cases with the first change at each instant from the
    /// start to `t_max` together reach every state of the unsplit configuration
    /// ([`presets::epoch_cases`]).
    pub epoch_begin_at: Option<u64>,
    #[cfg(feature = "mutations")]
    pub mutation: Option<Mutation>,
}

impl ModelCfg {
    /// Common base: tau = 8, step = 4 (two steps per tick), rho = 1/3 so that Edge rates
    /// {3, 4, 5} per step of 4 respect the clock-rate bound (4 <= 3 * 4/3).
    pub fn base(name: &'static str) -> Self {
        ModelCfg {
            name,
            n_gates: 1,
            n_edges: 1,
            n_keys: 1,
            table_query: false,
            tau: 8,
            step: 4,
            t_max: 8 * 6,
            lead: 1,
            lead_options: vec![],
            lead_changes: 0,
            lead_change_class: 0,
            rho_num: 1,
            rho_den: 3,
            clock: ClockMode::Fixed(vec![3, 4]),
            p_max: 24,
            ping_interval: Some(12),
            txns_per_gate: 1,
            ddl: false,
            reads_per_edge: 2,
            refreshes_per_edge: 0,
            losses_per_edge: 0,
            joins_per_edge: 1,
            edges_joined_at_start: 1,
            catch_up_delivery: true,
            window: 64,
            zombies: 0,
            epoch_changes: 0,
            reopens_per_gate: 0,
            zombie_sequencer: false,
            lease: None,
            sketch_slots: None,
            check_writer_independence: false,
            misclassified: false,
            class_leads: vec![],
            key_class: vec![],
            pair: false,
            t_exc: None,
            block_ahead: 2,
            draft: false,
            first_touch: false,
            predicted: false,
            wall: None,
            epoch_begin_at: None,
            #[cfg(feature = "mutations")]
            mutation: None,
        }
    }

    /// Class of key `k`.
    pub fn class_of_key(&self, k: usize) -> u16 {
        self.key_class.get(k).copied().unwrap_or(0)
    }

    #[cfg(feature = "mutations")]
    pub fn with_mutation(mut self, m: Mutation) -> Self {
        self.mutation = Some(m);
        self
    }

    #[cfg(feature = "mutations")]
    pub fn mutated(&self, m: Mutation) -> bool {
        self.mutation == Some(m)
    }
}

/// `mutated!(cfg, Variant)`: true iff the mutation is active; always false without the
/// `mutations` feature (the variant name is not even resolved then).
#[cfg(feature = "mutations")]
macro_rules! mutated {
    ($cfg:expr, $m:ident) => {
        $cfg.mutated($crate::config::Mutation::$m)
    };
}
#[cfg(not(feature = "mutations"))]
macro_rules! mutated {
    ($cfg:expr, $m:ident) => {{
        let _ = &$cfg;
        // Always false (a variant name is never empty); spelled per variant so that
        // `if mutated!(A) {..} else if mutated!(B) {..}` are distinct conditions.
        stringify!($m).is_empty()
    }};
}

/// Scenario presets used by the tests and by `pressagio-model` binaries.
pub mod presets {
    use super::*;

    /// One Gate, one Edge, one key: write/read races, fills, recertification, waits.
    pub fn core() -> ModelCfg {
        ModelCfg {
            reads_per_edge: 3,
            catch_up_delivery: false,
            ..ModelCfg::base("core")
        }
    }

    /// Refresh-ahead: the Edge refills a cached entry on its own between reads.
    pub fn refresh() -> ModelCfg {
        ModelCfg {
            reads_per_edge: 2,
            refreshes_per_edge: 1,
            ..ModelCfg::base("refresh")
        }
    }

    /// Edge joining mid-commit (join floor) and a lost frame forcing a resync.
    pub fn join_and_loss() -> ModelCfg {
        ModelCfg {
            edges_joined_at_start: 0,
            joins_per_edge: 2,
            losses_per_edge: 1,
            reads_per_edge: 2,
            ..ModelCfg::base("join_and_loss")
        }
    }

    /// Two Gates, one Edge, two keys. (Edges never interact with each other nor with the
    /// writer, so a second Edge only multiplies interleavings; the two-Edge configuration with
    /// the table query is `two_by_two`, checked bounded and by simulation.)
    pub fn two_gates() -> ModelCfg {
        ModelCfg {
            n_gates: 2,
            n_keys: 2,
            reads_per_edge: 2,
            t_max: 8 * 4,
            ..ModelCfg::base("two_gates")
        }
    }

    /// Two Gates, two Edges, two keys, plus the table query; writer independence from the
    /// Edges is checked in every state.
    pub fn two_by_two() -> ModelCfg {
        ModelCfg {
            n_gates: 2,
            n_edges: 2,
            n_keys: 2,
            table_query: true,
            reads_per_edge: 2,
            edges_joined_at_start: 2,
            t_max: 8 * 4,
            check_writer_independence: true,
            ..ModelCfg::base("two_by_two")
        }
    }

    /// DDL as an `ALL` token alongside a key write.
    pub fn ddl() -> ModelCfg {
        ModelCfg {
            ddl: true,
            txns_per_gate: 2,
            reads_per_edge: 2,
            t_max: 8 * 5,
            ..ModelCfg::base("ddl")
        }
    }

    /// Epoch change with a zombie Gate and fencing of its omen.
    pub fn epoch_zombie() -> ModelCfg {
        ModelCfg {
            n_gates: 1,
            zombies: 1,
            epoch_changes: 1,
            reopens_per_gate: 1,
            reads_per_edge: 2,
            t_max: 8 * 5,
            ..ModelCfg::base("epoch_zombie")
        }
    }

    /// Nondeterministic Edge clock rates within rho.
    pub fn clock_drift() -> ModelCfg {
        ModelCfg {
            clock: ClockMode::Nondet(vec![3, 4, 5]),
            reads_per_edge: 2,
            t_max: 8 * 5,
            ..ModelCfg::base("clock_drift")
        }
    }

    /// Lead auto-tuning: the lead may drop from 3 to 1 (the horizon must still cover omens
    /// registered under the old lead).
    pub fn lead_change() -> ModelCfg {
        ModelCfg {
            lead: 3,
            lead_options: vec![1],
            lead_changes: 1,
            edges_joined_at_start: 0,
            joins_per_edge: 1,
            reads_per_edge: 2,
            t_max: 8 * 7,
            ..ModelCfg::base("lead_change")
        }
    }

    /// Per-class lead tuning: class 1's lead drops from 3 to 1 while class 0 stays at 0; an
    /// Edge joins after the drop, so the horizon must cover the old lead per class.
    pub fn class_lead_change() -> ModelCfg {
        ModelCfg {
            n_keys: 2,
            class_leads: vec![0, 3],
            key_class: vec![0, 1],
            lead_options: vec![1],
            lead_changes: 1,
            lead_change_class: 1,
            edges_joined_at_start: 0,
            joins_per_edge: 1,
            reads_per_edge: 2,
            t_max: 8 * 6,
            ..ModelCfg::base("class_lead_change")
        }
    }

    /// Lossy touch table with heavy collisions.
    pub fn sketch() -> ModelCfg {
        ModelCfg {
            n_keys: 2,
            sketch_slots: Some(2),
            reads_per_edge: 2,
            ..ModelCfg::base("sketch")
        }
    }

    /// Sequencer replaced by a new process while the old one (with Gate 0 embedded) keeps
    /// running and streaming. `lease` is the Sequencer lease that keeps the old one from
    /// serving Edges stale data.
    pub fn zombie_sequencer(lease: Option<u64>) -> ModelCfg {
        ModelCfg {
            n_gates: 2,
            epoch_changes: 1,
            reopens_per_gate: 1,
            zombie_sequencer: true,
            lease,
            reads_per_edge: 2,
            t_max: 8 * 6,
            ..ModelCfg::base("zombie_sequencer")
        }
    }

    /// Sequencer handover with N stateless Gates: a standby Sequencer takes over (epoch fence
    /// plus lease wait) while the deposed one keeps running with its lease; Gate 0 stays linked
    /// to the deposed Sequencer (partitioned from the standby), the others move to the new one.
    pub fn handover(n_gates: usize) -> ModelCfg {
        ModelCfg {
            name: "handover",
            n_gates,
            t_max: 8 * 5,
            ..zombie_sequencer(Some(8))
        }
    }

    /// [`handover`] with the horizon of its exhaustive check: `t_max = 32`, the shortest in
    /// which the whole handover fits (epoch change at 8, fence done at 24 after the deposed
    /// Sequencer's lease and lead, the new epoch's first heartbeat at 28, a commit of the new
    /// epoch visible at 32).
    pub fn handover_exhaustive(n_gates: usize) -> ModelCfg {
        ModelCfg {
            t_max: 8 * 4,
            ..handover(n_gates)
        }
    }

    /// The case split of an exhaustive check of `cfg` by the instant its first epoch change
    /// begins (see [`ModelCfg::epoch_begin_at`]): one configuration per instant from the start
    /// to `t_max`. Every reachable state of `cfg` is reachable in one of them (a state before
    /// the change, at instant `t`, in the case of any instant `>= t`; a run without change ends
    /// in the last case), so exploring each completely explores `cfg` completely, with the peak
    /// memory of the largest case instead of the whole.
    pub fn epoch_cases(cfg: &ModelCfg) -> Vec<ModelCfg> {
        if cfg.epoch_changes == 0 {
            return vec![cfg.clone()];
        }
        (0..)
            .map(|i| cfg.tau + i * cfg.step) // from the initial instant
            .take_while(|t| *t <= cfg.t_max)
            .map(|t| ModelCfg {
                epoch_begin_at: Some(t),
                ..cfg.clone()
            })
            .collect()
    }

    /// Two lead classes (leads 0 and 2), one key in each, and a transaction
    /// writing both tables. Entries of the `L = 2` class are served without waiting for the
    /// `L = 0` class.
    pub fn classes() -> ModelCfg {
        ModelCfg {
            n_keys: 2,
            class_leads: vec![0, 2],
            key_class: vec![0, 1],
            pair: true,
            reads_per_edge: 2,
            t_max: 8 * 5,
            ..ModelCfg::base("classes")
        }
    }

    /// Exceptions: a commit may stay stuck after its release; after
    /// `t_exc` it is excepted and `applied_through` moves past it.
    pub fn stuck_commit() -> ModelCfg {
        ModelCfg {
            n_keys: 2,
            t_exc: Some(8),
            block_ahead: 2,
            reads_per_edge: 3,
            t_max: 8 * 6,
            ..ModelCfg::base("stuck_commit")
        }
    }

    /// Exceptions with an Edge joining mid-stream (after an `EXC`): the floor covers the block.
    pub fn stuck_commit_join() -> ModelCfg {
        ModelCfg {
            t_exc: Some(8),
            block_ahead: 2,
            edges_joined_at_start: 0,
            reads_per_edge: 2,
            t_max: 8 * 6,
            ..ModelCfg::base("stuck_commit_join")
        }
    }

    /// Two-tick touch table: two writes to the same key; an entry may be served while one omen
    /// is in the future, never while two are newer than it.
    pub fn two_ticks() -> ModelCfg {
        ModelCfg {
            txns_per_gate: 2,
            lead: 2,
            reads_per_edge: 2,
            t_max: 8 * 5,
            ..ModelCfg::base("two_ticks")
        }
    }

    /// First-touch announcement: a transaction writing keys 0 then 1 (or one key) may
    /// register its first statement's footprint early; the commit registers the rest and waits
    /// for both releases.
    pub fn first_touch() -> ModelCfg {
        ModelCfg {
            n_keys: 2,
            pair: true,
            first_touch: true,
            lead: 2,
            reads_per_edge: 2,
            t_max: 8 * 5,
            ..ModelCfg::base("first_touch")
        }
    }

    /// Predicted announcement: the Gate registers a predicted footprint before the write runs
    /// (any set of keys: right, partial, larger or disjoint); the commit registers what it
    /// does not cover and waits for both releases.
    pub fn predicted() -> ModelCfg {
        ModelCfg {
            name: "predicted",
            predicted: true,
            ..first_touch()
        }
    }

    /// First touch with exceptions: the first-touch omen of a long transaction is excepted.
    pub fn first_touch_exc() -> ModelCfg {
        ModelCfg {
            name: "first_touch_exc",
            t_exc: Some(8),
            block_ahead: 2,
            t_max: 8 * 6,
            ..first_touch()
        }
    }

    /// Draft reads: Edge 0 answers from its cache before `closed` reaches the target;
    /// Edge 1 certifies the drafts before the effect is released.
    pub fn draft() -> ModelCfg {
        ModelCfg {
            n_edges: 2,
            edges_joined_at_start: 2,
            draft: true,
            reads_per_edge: 2,
            lead: 2,
            clock: ClockMode::Fixed(vec![4, 4]),
            t_max: 8 * 5,
            ..ModelCfg::base("draft")
        }
    }

    /// One far Edge whose time bound comes from wall clocks with declared error
    /// (no pings); two lead classes, `L = 0` and a long-lead class `L = 3` (the consistency
    /// radius); a transaction may write both. The wall clocks err by up to their declared
    /// bound either way (one initial state per pair of offsets).
    pub fn far_edge() -> ModelCfg {
        ModelCfg {
            n_keys: 2,
            class_leads: vec![0, 3],
            key_class: vec![0, 1],
            pair: true,
            reads_per_edge: 3,
            ping_interval: None,
            t_max: 8 * 5,
            wall: Some(WallModel {
                seq_err: 4,
                edge_err: 4,
                seq_offsets: vec![-4, 4],
                edge_offsets: vec![-4, 4],
                max_stamp_age: 40,
            }),
            ..ModelCfg::base("far_edge")
        }
    }

    /// Every base-protocol feature in one configuration: 2 Gates, 2 Edges, 2 keys, DDL,
    /// zombie, epoch change, loss, mid-stream join, drift. Too large to exhaust; used with a
    /// depth bound and by the random simulation.
    pub fn full() -> ModelCfg {
        ModelCfg {
            n_gates: 2,
            n_edges: 2,
            n_keys: 2,
            table_query: true,
            ddl: true,
            txns_per_gate: 2,
            reads_per_edge: 3,
            losses_per_edge: 1,
            joins_per_edge: 2,
            edges_joined_at_start: 1,
            zombies: 1,
            epoch_changes: 1,
            reopens_per_gate: 1,
            clock: ClockMode::Nondet(vec![3, 4, 5]),
            t_max: 8 * 10,
            window: 12,
            check_writer_independence: true,
            ..ModelCfg::base("full")
        }
    }
}
