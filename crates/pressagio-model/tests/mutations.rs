//! Mutation tests (`cargo test -p pressagio-model --features mutations`).
//!
//! Each normative rule removed or reordered must produce a counterexample. For every mutation
//! the same configuration without the mutation is also explored (bounded) and must be clean,
//! so that the counterexample is attributable to the mutation alone.
//!
//! Set `PRESSAGIO_PRINT_TRACES=1` to print the counterexamples.

#![cfg(feature = "mutations")]

use pressagio_model::config::Mutation;
use pressagio_model::{ModelCfg, Stop, check, presets};

/// Budget for the search of a counterexample (BFS, stops at the first one).
const FIND_BUDGET: usize = 10_000_000;
/// Budget for counterexamples too deep for the BFS budget (DFS, ~25 bytes per state).
const DEEP_BUDGET: usize = 200_000_000;
/// Budget for the clean control run (DFS).
const CONTROL_BUDGET: usize = 5_000_000;

fn expect_counterexample(cfg: ModelCfg, m: Mutation, property: &'static str) {
    expect_counterexample_with(cfg, m, property, Stop::On(property), FIND_BUDGET)
}

/// Same, searching depth-first (the trace is then not the shortest one).
fn expect_deep_counterexample(cfg: ModelCfg, m: Mutation, property: &'static str) {
    expect_counterexample_with(cfg, m, property, Stop::OnDeep(property), DEEP_BUDGET)
}

fn expect_counterexample_with(
    cfg: ModelCfg,
    m: Mutation,
    property: &'static str,
    stop: Stop,
    budget: usize,
) {
    let r = check(cfg.clone().with_mutation(m), Some(budget), stop);
    let found = r.violations.iter().find(|(p, _)| *p == property);
    if std::env::var_os("PRESSAGIO_PRINT_TRACES").is_some()
        && let Some((p, t)) = found
    {
        println!("=== {m:?} -> {p} ({} states)\n{t}", r.unique_states);
    }
    assert!(
        found.is_some(),
        "mutation {m:?} produced no {property} counterexample: {r}"
    );
    let control = check(cfg, Some(CONTROL_BUDGET), Stop::Never);
    assert!(
        control.violations.is_empty(),
        "control run without {m:?} is not clean: {control}"
    );
}

/// Without the join floor, an Edge joining mid-commit fills with `c < floor` and later serves
/// stale data.
#[test]
fn no_join_floor_serves_stale_read() {
    let cfg = ModelCfg {
        edges_joined_at_start: 0,
        joins_per_edge: 1,
        reads_per_edge: 2,
        ..ModelCfg::base("no_join_floor")
    };
    expect_counterexample(cfg, Mutation::NoJoinFloor, "no stale read");
}

/// Fill in the wrong order: `applied_through` read after the query was sent.
#[test]
fn fill_ticket_after_send_serves_stale_read() {
    let cfg = ModelCfg {
        reads_per_edge: 2,
        ..ModelCfg::base("fill_ticket_order")
    };
    expect_counterexample(cfg, Mutation::FillTicketAfterSend, "no stale read");
}

/// Break the Sequencer's atomic clock-read-and-append: a heartbeat overtakes a registration,
/// so `closed` covers an omen the Edge has not applied (and stale reads follow).
#[test]
fn split_clock_and_append_breaks_closed_complete() {
    let cfg = ModelCfg {
        reads_per_edge: 2,
        ..ModelCfg::base("split_clock_and_append")
    };
    expect_counterexample(
        cfg.clone(),
        Mutation::SplitClockAndAppend,
        "closed complete",
    );
}

#[test]
fn split_clock_and_append_serves_stale_read() {
    let cfg = ModelCfg {
        reads_per_edge: 3,
        ..ModelCfg::base("split_clock_and_append_stale")
    };
    expect_counterexample(cfg, Mutation::SplitClockAndAppend, "no stale read");
}

/// Epoch fence without waiting for terminated backends: one still finishes its commit after the
/// new epoch began.
#[test]
fn fence_without_waiting_breaks_epoch_fence() {
    let cfg = ModelCfg {
        epoch_changes: 1,
        reopens_per_gate: 1,
        reads_per_edge: 1,
        t_max: 8 * 4,
        ..ModelCfg::base("fence_no_wait")
    };
    expect_counterexample(cfg, Mutation::FenceNoWait, "epoch fence");
}

/// The same mutation also yields a stale read: an Edge of the new epoch caches a value that a
/// late commit of the old epoch invalidates without any omen in the new stream.
#[test]
fn fence_without_waiting_serves_stale_read() {
    let cfg = ModelCfg {
        epoch_changes: 1,
        reopens_per_gate: 1,
        reads_per_edge: 2,
        t_max: 8 * 5,
        ..ModelCfg::base("fence_no_wait_stale")
    };
    expect_deep_counterexample(cfg, Mutation::FenceNoWait, "no stale read");
}

/// Epoch fence with the epoch write last, with the Sequencer embedded in a Gate (Gate 0 embeds
/// the old Sequencer and keeps running): a zombie backend opened between the exclusive lock and
/// the epoch write passes the session-open epoch check. No Edges (so a zombie Sequencer's
/// stream cannot interfere) and no lease (a lease would also stop the zombie Sequencer from
/// releasing, hiding the fence ordering under test).
#[test]
fn fence_epoch_last_breaks_epoch_fence() {
    let cfg = ModelCfg {
        lease: None,
        reads_per_edge: 0,
        n_edges: 0,
        edges_joined_at_start: 0,
        reopens_per_gate: 2,
        ..presets::zombie_sequencer(None)
    };
    expect_counterexample(cfg, Mutation::FenceEpochLast, "epoch fence");
}

/// A Gate session checking the epoch before taking the shared lock.
#[test]
fn session_check_before_lock_breaks_epoch_fence() {
    let cfg = ModelCfg {
        reads_per_edge: 0,
        n_edges: 0,
        edges_joined_at_start: 0,
        reopens_per_gate: 2,
        ..presets::zombie_sequencer(None)
    };
    expect_counterexample(cfg, Mutation::SessionCheckBeforeLock, "epoch fence");
}

/// Resolving a zombie's omen as soon as termination was requested (backend still
/// committing): `applied_through` passes an omen that becomes visible afterwards.
#[test]
fn resolve_before_backend_gone_breaks_applied_through() {
    let cfg = ModelCfg {
        zombies: 1,
        reads_per_edge: 0,
        t_max: 8 * 4,
        ..ModelCfg::base("resolve_before_backend_gone")
    };
    expect_counterexample(
        cfg,
        Mutation::ResolveBeforeBackendGone,
        "applied through complete",
    );
}

/// Literal horizon plus lowering the lead: an omen registered under the old lead is not
/// covered by a joining Edge's floor (and stale reads follow).
#[test]
fn literal_horizon_with_lead_drop_breaks_join_coverage() {
    expect_counterexample(
        presets::lead_change(),
        Mutation::LiteralHorizon,
        "join coverage",
    );
}

#[test]
fn literal_horizon_with_lead_drop_serves_stale_read() {
    let cfg = ModelCfg {
        t_max: 8 * 5,
        ..presets::lead_change()
    };
    expect_counterexample(cfg, Mutation::LiteralHorizon, "no stale read");
}

/// Per-class tuning: lowering one class's lead needs the horizon over every class.
#[test]
fn literal_horizon_with_class_lead_drop_breaks_join_coverage() {
    expect_counterexample(
        presets::class_lead_change(),
        Mutation::LiteralHorizon,
        "join coverage",
    );
}

/// A fill in flight across a resync (literal reset rule) serves stale data.
#[test]
fn literal_reset_fills_serve_stale_read() {
    let cfg = ModelCfg {
        losses_per_edge: 1,
        joins_per_edge: 2,
        reads_per_edge: 2,
        t_max: 8 * 6,
        ..ModelCfg::base("literal_reset")
    };
    expect_deep_counterexample(cfg, Mutation::LiteralResetFills, "no stale read");
}

/// Without the arm check, a write the Gate classified as a pure read commits
/// without an omen and an Edge serves the old value.
#[test]
fn no_arm_check_serves_stale_read() {
    let cfg = ModelCfg {
        misclassified: true,
        txns_per_gate: 1,
        reads_per_edge: 2,
        t_max: 8 * 5,
        ..ModelCfg::base("no_arm_check")
    };
    expect_counterexample(cfg, Mutation::NoArmCheck, "no stale read");
}

/// The clock-rate hypothesis is necessary: an Edge clock slower than allowed yields stale reads
/// (the heartbeat clock check cannot always detect it).
#[test]
fn clock_rate_violation_serves_stale_read() {
    // Single-frame delivery: catch-up delivery is only a sound reduction while the clock-rate
    // bound holds (it would always deliver the newest heartbeat, which the Edge rejects here).
    let cfg = ModelCfg {
        reads_per_edge: 2,
        t_max: 8 * 6,
        ping_interval: Some(24),
        p_max: 40,
        catch_up_delivery: false,
        ..ModelCfg::base("clock_rate_violation")
    };
    expect_counterexample(cfg, Mutation::ClockRateViolation, "no stale read");
}

/// Footprint token rules: each broken rule must let a relevant row version escape `T(q)`.
/// The checker itself must pass without mutation (as in the `pressagio-sql` unit test,
/// repeated here with the same seed).
fn expect_footprint_counterexample(m: pressagio_sql::footprint_check::Mutation) {
    use pressagio_sql::footprint_check::{check, with_mutation};
    check(11, 3_000, 200).expect("clean control run");
    let r = with_mutation(m, || check(11, 3_000, 200));
    match r {
        Err(trace) => {
            if std::env::var_os("PRESSAGIO_PRINT_TRACES").is_some() {
                eprintln!("{m:?}: {trace}");
            }
        }
        Ok(()) => panic!("{m:?}: no footprint counterexample"),
    }
}

#[test]
fn range_cover_without_upper_bound_breaks_footprint() {
    expect_footprint_counterexample(
        pressagio_sql::footprint_check::Mutation::RangeCoverDropsUpperBound,
    );
}

#[test]
fn in_list_first_value_only_breaks_footprint() {
    expect_footprint_counterexample(pressagio_sql::footprint_check::Mutation::InListFirstOnly);
}

#[test]
fn join_without_propagation_breaks_footprint() {
    expect_footprint_counterexample(
        pressagio_sql::footprint_check::Mutation::JoinWithoutPropagation,
    );
}

/// Node agent shared memory: the reset rule across processes. A pod that skips the reset
/// sequence check combines the marks of one generation with the cleared slots of the next and
/// serves a stale entry; with the check it does not.
#[test]
fn shm_pod_without_reset_check_serves_stale() {
    let dir = std::env::temp_dir();
    let p = |n: &str| dir.join(format!("pressagio-mutation-shm-{}-{n}", std::process::id()));
    assert!(
        !pressagio_shm::reset_race_serves_stale(&p("clean"), false),
        "clean control run served a stale entry"
    );
    assert!(
        pressagio_shm::reset_race_serves_stale(&p("mutated"), true),
        "skipping the reset check: no stale hit"
    );
}

/// Per-class leads, Gate side: registering a two-table footprint with only its smallest-lead
/// class lets its tick fall at or below a `closed_c` already promised for the other class.
#[test]
fn fp_class_min_lead_breaks_class_closed_complete() {
    expect_counterexample(
        presets::classes(),
        Mutation::FpClassMinLead,
        "class closed complete",
    );
}

/// Same mutation: the per-class promise is broken, so a read of the `L = 2` class is stale.
#[test]
fn fp_class_min_lead_serves_stale_read() {
    expect_counterexample(
        presets::classes(),
        Mutation::FpClassMinLead,
        "no stale read",
    );
}

/// Per-class leads, Edge side: the `closed >= target` condition with another class's
/// `closed`.
#[test]
fn edge_max_class_closed_serves_stale_read() {
    expect_counterexample(
        presets::classes(),
        Mutation::EdgeMaxClassClosed,
        "no stale read",
    );
}

/// Exceptions off: a stuck commit holds `applied_through` for every fill.
#[test]
fn no_exceptions_stalls_stuck_commit() {
    expect_counterexample(
        presets::stuck_commit(),
        Mutation::NoExceptions,
        "stuck commit does not stall",
    );
}

/// Exceptions without the Edge-side block: a fill after `applied_through` passed the stuck omen
/// is served stale once the stuck commit becomes visible.
#[test]
fn exc_no_block_serves_stale_read() {
    expect_counterexample(
        presets::stuck_commit(),
        Mutation::ExcNoBlock,
        "no stale read",
    );
}

/// Exceptions with a horizon that ignores blocks: an Edge joining after the `EXC` fills past it.
#[test]
fn horizon_ignores_blocks_serves_stale_read() {
    expect_counterexample(
        presets::stuck_commit_join(),
        Mutation::HorizonIgnoresBlocks,
        "no stale read",
    );
}

/// Two-tick touch table without the second tick: a newer, already visible write is ignored.
#[test]
fn two_tick_ignore_second_serves_stale_read() {
    expect_counterexample(
        presets::two_ticks(),
        Mutation::TwoTickIgnoreSecond,
        "no stale read",
    );
}

/// Releasing a draft's effect before (without) verification exposes a stale value.
#[test]
fn draft_effect_before_verify_breaks_draft_consistency() {
    expect_deep_counterexample(
        presets::draft(),
        Mutation::DraftEffectBeforeVerify,
        "drafts verified",
    );
}

/// First touch: the commit must also register (and wait for) the footprint written after
/// the first statement; the first-touch omen alone does not cover it.
#[test]
fn first_touch_no_remainder_serves_stale_read() {
    expect_counterexample(
        presets::first_touch(),
        Mutation::FirstTouchNoRemainder,
        "no stale read",
    );
}

/// Predicted announcement: a prediction can miss part of the footprint, so the commit must
/// register what it does not cover. Depth-first: with every prediction to choose from, the
/// counterexample sits at the edge of the breadth-first budget.
#[test]
fn predicted_no_remainder_serves_stale_read() {
    expect_deep_counterexample(
        presets::predicted(),
        Mutation::FirstTouchNoRemainder,
        "no stale read",
    );
}

/// First touch: the first-touch omen is resolved only when its transaction ends.
#[test]
fn first_touch_resolve_at_release_breaks_applied_through() {
    expect_counterexample(
        presets::first_touch(),
        Mutation::FirstTouchResolveAtRelease,
        "applied through complete",
    );
}

#[test]
fn first_touch_resolve_at_release_serves_stale_read() {
    expect_deep_counterexample(
        presets::first_touch(),
        Mutation::FirstTouchResolveAtRelease,
        "no stale read",
    );
}

/// A standby Sequencer that starts emitting right after the epoch fence, without waiting for
/// the deposed Sequencer's lease to lapse, lets an Edge still following the deposed Sequencer
/// serve a value a commit of the new epoch overwrote. (One Gate, which moves to the new
/// Sequencer: the smallest configuration; the N-Gate presets are checked clean in
/// `properties.rs`.)
#[test]
fn handover_without_lease_wait_serves_stale_read() {
    expect_deep_counterexample(
        presets::handover(1),
        Mutation::HandoverNoLeaseWait,
        "no stale read",
    );
}

/// The handover mutations against the exhaustive handover presets themselves, with every
/// reduction of their exhaustive check in force (stream trimming, record collection,
/// renumbering, Gate symmetry for 3 Gates, the case split by the instant of the epoch change;
/// `docs/PROOFS.md`, "Reductions"): some case must produce the counterexample. (The clean
/// control is `handover_exhaustive`/`handover3_exhaustive` in `properties.rs`.)
fn expect_counterexample_in_some_case(cfg: ModelCfg, m: Mutation, property: &'static str) {
    for case in presets::epoch_cases(&cfg.with_mutation(m)) {
        let at = case.epoch_begin_at;
        let r = check(case, None, Stop::OnDeep(property));
        if let Some((p, t)) = r.violations.iter().find(|(p, _)| *p == property) {
            if std::env::var_os("PRESSAGIO_PRINT_TRACES").is_some() {
                println!(
                    "=== {m:?} -> {p} (epoch change at {at:?}, {} states)\n{t}",
                    r.unique_states
                );
            }
            return;
        }
    }
    panic!("mutation {m:?} produced no {property} counterexample in any case");
}

#[test]
#[ignore = "minutes"]
fn handover_presets_catch_handover_mutations() {
    expect_counterexample_in_some_case(
        presets::handover_exhaustive(2),
        Mutation::HandoverNoLeaseWait,
        "no stale read",
    );
    for n in [2, 3] {
        for m in [
            Mutation::FenceNoWait,
            Mutation::FenceEpochLast,
            Mutation::SessionCheckBeforeLock,
        ] {
            expect_counterexample_in_some_case(presets::handover_exhaustive(n), m, "epoch fence");
        }
    }
}

/// A Relay must answer pings with its own upper bound of the Sequencer's
/// clock. Answering with the newest heartbeat `g` it forwarded (a lower bound: frames are in
/// flight behind the Sequencer) makes `U_E` too small, and a read is served below a write that
/// was already released and committed.
#[test]
fn relay_pong_with_forwarded_g_serves_stale_read() {
    let cfg = ModelCfg {
        reads_per_edge: 2,
        t_max: 8 * 6,
        ping_interval: Some(8),
        p_max: 40,
        catch_up_delivery: false,
        ..ModelCfg::base("relay_pong")
    };
    expect_counterexample(cfg, Mutation::RelayPongForwardedG, "no stale read");
}

/// A far Edge whose time bound ignores the declared wall-clock error underestimates the
/// Sequencer clock ...
#[test]
fn wall_ignore_error_bound_breaks_time_bound() {
    expect_counterexample(
        presets::far_edge(),
        Mutation::WallIgnoreErrorBound,
        "time bound",
    );
}

/// ... and serves a stale value: its target lags the Sequencer, so a released omen not yet
/// delivered is not waited for.
/// (One class with `L = 1`: the underestimate, at most the two declared errors, must exceed
/// the lead's slack for a stale read.)
#[test]
fn wall_ignore_error_bound_serves_stale_read() {
    let cfg = ModelCfg {
        name: "far_edge_stale",
        n_keys: 1,
        class_leads: vec![],
        key_class: vec![],
        lead: 1,
        pair: false,
        reads_per_edge: 2,
        ..presets::far_edge()
    };
    expect_counterexample(cfg, Mutation::WallIgnoreErrorBound, "no stale read");
}

/// Wait-or-go keeps one clock reading per read, taken after the request arrived. A read that
/// reuses an earlier reading (a coalesced follower taking its leader's `t0`) aims at a target
/// below what it must wait for, and serves a value a commit visible at its arrival replaced.
#[test]
fn stale_wait_target_serves_stale_read() {
    let cfg = ModelCfg {
        reads_per_edge: 2,
        ..ModelCfg::base("stale_wait_target")
    };
    expect_counterexample(cfg, Mutation::StaleWaitTarget, "no stale read");
}

/// Refresh-ahead is an ordinary fill (fill rule). Certifying the refill at the tick of the omen that
/// scheduled it, rather than at the ticket read before the query is sent, certifies a
/// snapshot taken before that write committed, and the next read serves it.
#[test]
fn refresh_certified_at_omen_serves_stale_read() {
    expect_counterexample(
        presets::refresh(),
        Mutation::RefreshCertifiedAtOmen,
        "no stale read",
    );
}
