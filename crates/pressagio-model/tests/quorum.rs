//! The quorum model is clean, covers its scenarios, and every quorum rule has a mutation that
//! yields a stale-read counterexample.

use pressagio_model::quorum::{QuorumCfg, check_quorum, check_quorum_with};

/// States explored by the bounded run (DFS).
const BUDGET: usize = 3_000_000;
/// Budget of the search for a scenario the bounded run did not reach (DFS, fingerprints only).
const COVER_BUDGET: usize = 30_000_000;
/// BFS budget when looking for a counterexample (shortest trace; ~1.5 KB per state).
#[cfg(feature = "mutations")]
const FIND_BUDGET: usize = 1_500_000;
/// Then DFS (fingerprints only).
#[cfg(feature = "mutations")]
const DEEP_BUDGET: usize = 60_000_000;

/// A bounded run is clean and reaches every scenario. Where a depth-first run stops at its
/// budget depends on how many threads explored it, so a scenario it missed is looked for again
/// by a search that stops as soon as it reaches that scenario.
fn bounded(cfg: QuorumCfg) {
    let r = check_quorum(cfg.clone(), Some(BUDGET), None);
    assert!(r.violations.is_empty(), "{r}");
    for p in &r.uncovered {
        let b = check_quorum_with(cfg.clone(), Some(COVER_BUDGET), Some(p), true);
        assert!(b.violations.is_empty(), "{b}");
        assert!(
            !b.uncovered.contains(p),
            "{r}\nnot reached by a search for it: {b}"
        );
    }
}

#[test]
fn quorum_bounded() {
    bounded(QuorumCfg::base());
}

#[test]
fn quorum_small_bounded() {
    bounded(QuorumCfg::small());
}

/// A live, reachable member is replaced.
#[test]
fn quorum_replace_live_bounded() {
    let cfg = QuorumCfg {
        t_max: 20,
        ..QuorumCfg::replace_live()
    };
    bounded(cfg);
}

/// A member of `V−1 ∩ V` crashes and comes back before, during or after the change.
#[test]
fn quorum_replace_restart_bounded() {
    bounded(QuorumCfg::replace_restart());
}

#[test]
fn quorum_restart_bounded() {
    bounded(QuorumCfg::restart());
}

/// Exhaustive (DFS): `cargo test --release -p pressagio-model --test quorum -- --ignored`.
#[test]
#[ignore]
fn quorum_exhaustive() {
    let r = check_quorum(QuorumCfg::base(), None, None);
    println!("{r}");
    assert!(r.violations.is_empty(), "{r}");
    assert!(r.complete, "{r}");
}

#[cfg(feature = "mutations")]
mod mutations {
    use super::*;
    use pressagio_model::config::Mutation;
    use pressagio_model::quorum::{QAction, QAction::*, QState, QuorumModel, reads_are_current};
    use stateright::Model;
    use std::sync::Mutex;

    /// One search at a time (each takes up to ~2.5 GB): keeps the run within the memory budget.
    static SEARCH: Mutex<()> = Mutex::new(());

    fn expect_stale_read(cfg: QuorumCfg, m: Mutation) {
        let _one = SEARCH.lock().unwrap_or_else(|e| e.into_inner());
        let mut r = check_quorum(
            cfg.clone().with_mutation(m),
            Some(FIND_BUDGET),
            Some("no stale read"),
        );
        if r.violations.is_empty() {
            r = check_quorum_with(
                cfg.with_mutation(m),
                Some(DEEP_BUDGET),
                Some("no stale read"),
                true,
            );
        }
        let found = r.violations.iter().find(|(p, _)| *p == "no stale read");
        if std::env::var_os("PRESSAGIO_PRINT_TRACES").is_some()
            && let Some((p, t)) = found
        {
            println!("=== {m:?} -> {p} ({} states)\n{t}", r.unique_states);
        }
        assert!(
            found.is_some(),
            "mutation {m:?} produced no stale-read counterexample: {r}"
        );
    }

    /// Runs `trace` from the initial state; `None` if some step is not enabled.
    fn run(cfg: QuorumCfg, trace: &[QAction]) -> Option<(QuorumModel, QState)> {
        let model = QuorumModel::new(cfg);
        let mut s = model.init_states().remove(0);
        for a in trace {
            let mut enabled = Vec::new();
            model.actions(&s, &mut enabled);
            if !enabled.contains(a) {
                return None;
            }
            s = model.next_state(&s, a.clone())?;
        }
        Some((model, s))
    }

    /// Deterministic check of a counterexample found by the (multi-threaded, so
    /// nondeterministic) search: under the mutation `trace` is an execution of the model that
    /// ends with a stale read; under the protocol it is not an execution, or the read is current
    /// at its end.
    fn replay(cfg: QuorumCfg, m: Mutation, trace: &[QAction]) {
        let (model, end) = run(cfg.clone().with_mutation(m), trace)
            .unwrap_or_else(|| panic!("{m:?}: the trace is not an execution of the model"));
        assert!(
            !reads_are_current(&model, &end),
            "{m:?}: the trace does not serve a stale read"
        );
        if let Some((model, end)) = run(cfg, trace) {
            assert!(
                reads_are_current(&model, &end),
                "the trace serves a stale read without {m:?}"
            );
        }
    }

    /// No faults needed: a COMMIT released by one lane, read through the two others.
    fn no_faults() -> QuorumCfg {
        QuorumCfg {
            kills: 0,
            cuts: 0,
            replace: false,
            ..QuorumCfg::base()
        }
    }

    #[test]
    fn gate_release_on_one() {
        expect_stale_read(no_faults(), Mutation::QuorumGateReleaseOnOne);
    }

    #[test]
    fn edge_serve_on_one() {
        expect_stale_read(no_faults(), Mutation::QuorumEdgeServeOnOne);
    }

    /// Replacement scenarios: the victim lane is cut from the Gate (a zombie that keeps
    /// streaming), the Gate registers only at `lanes` (restriction of the search, not of the
    /// protocol: every trace found is a trace of the unrestricted model).
    fn replacement(lanes: [usize; 2], t_max: u64, max_lag: usize) -> QuorumCfg {
        QuorumCfg {
            reg_lanes: Some(lanes.to_vec()),
            t_max,
            max_lag,
            ..QuorumCfg::small()
        }
    }

    fn restart() -> QuorumCfg {
        QuorumCfg {
            reg_lanes: Some(vec![0, 2]),
            t_max: 24,
            ..QuorumCfg::restart()
        }
    }

    /// The victim is a zombie; lane 0 restarts during the change.
    fn replace_restart() -> QuorumCfg {
        QuorumCfg {
            reg_lanes: Some(vec![1, 2]),
            t_max: 20,
            max_lag: 1,
            ..QuorumCfg::replace_restart()
        }
    }

    /// A live member is replaced.
    fn replace_live() -> QuorumCfg {
        QuorumCfg {
            t_max: 20,
            max_lag: 1,
            ..QuorumCfg::replace_live()
        }
    }

    fn cases() -> [(QuorumCfg, Mutation, &'static [QAction]); 8] {
        [
            (
                replacement([1, 3], 16, 1),
                Mutation::QuorumReplaceWithoutJoint,
                REPLACE_WITHOUT_JOINT,
            ),
            (
                replacement([0, 2], 20, 1),
                Mutation::QuorumNoDrain,
                NO_DRAIN,
            ),
            // The Edge must lag on the lane that carries `CFG` while time advances.
            (
                replacement([1, 3], 16, 2),
                Mutation::QuorumEarlyStable,
                EARLY_STABLE,
            ),
            (
                replacement([0, 2], 20, 1),
                Mutation::QuorumCfgNoAll,
                CFG_WITHOUT_ALL,
            ),
            (
                replacement([0, 2], 20, 1),
                Mutation::QuorumEdgeNoCfgDue,
                EDGE_NO_CFG_DUE,
            ),
            (
                restart(),
                Mutation::QuorumRestartNoFence,
                RESTART_WITHOUT_FENCE,
            ),
            (
                replace_restart(),
                Mutation::QuorumRestartEarlyCfg,
                RESTART_EARLY_CFG,
            ),
            (replace_live(), Mutation::QuorumNoViewFence, NO_VIEW_FENCE),
        ]
    }

    /// Membership change and lane restart: each step's mutation has a stale-read
    /// counterexample (replayed).
    #[test]
    fn replacement_and_restart_counterexamples() {
        for (cfg, m, trace) in cases() {
            replay(cfg, m, trace);
        }
    }

    /// The searches that found the traces above (BFS 1.5 M states, then DFS 60 M; 4.8 M to
    /// 9.9 M unique states each; the DFS is multi-threaded, so a run may miss a counterexample
    /// that another run finds — `QuorumEarlyStable` was missed once in 60 M states):
    /// `cargo test --release -p pressagio-model --features mutations --test quorum --
    /// --ignored --test-threads 1`. The last two cases (`QuorumRestartEarlyCfg`,
    /// `QuorumNoViewFence`) were built by hand: the search did not reach
    /// them within its bound, so they are only replayed.
    #[test]
    #[ignore = "minutes; nondeterministic depth-first search"]
    fn replacement_and_restart_search() {
        let all = cases();
        let searched = all.len() - 2;
        for (cfg, m, _) in all.into_iter().take(searched) {
            expect_stale_read(cfg, m);
        }
    }

    /// Found by the search above (`QuorumReplaceWithoutJoint`), replayed step by step.
    const REPLACE_WITHOUT_JOINT: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Cut(2),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        FillStart,
        FillDone,
        StartReplacement(2),
        Deliver(3),
        RegisterCfg(3),
        RegisterCfg(1),
        Register(0, 1),
        Register(0, 3),
        Advance,
        Deliver(2),
        Deliver(0),
        Release(0, 3),
        Release(0, 1),
        Decide(0),
        Visible(0),
        Resolve(0, 1),
        Resolve(0, 3),
        Serve,
    ];

    /// Found by the search above (`QuorumNoDrain`), replayed step by step.
    const NO_DRAIN: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Register(0, 0),
        Register(0, 2),
        Deliver(2),
        Deliver(0),
        Deliver(0),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Release(0, 2),
        Cut(2),
        Release(0, 0),
        Decide(0),
        StartReplacement(2),
        Deliver(3),
        RegisterCfg(3),
        Deliver(3),
        RegisterCfg(1),
        Deliver(1),
        RegisterCfg(0),
        Deliver(0),
        Advance,
        Deliver(3),
        Deliver(2),
        Deliver(1),
        Deliver(0),
        CfgRelease(0),
        CfgRelease(1),
        CfgRelease(3),
        Advance,
        Deliver(3),
        Deliver(1),
        FillStart,
        FillDone,
        Visible(0),
        Resolve(0, 0),
        Serve,
    ];

    /// Found by the search above (`QuorumEarlyStable`), replayed step by step.
    const EARLY_STABLE: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Cut(2),
        StartReplacement(2),
        Register(0, 1),
        Deliver(1),
        Deliver(3),
        RegisterCfg(3),
        FinishReplacement,
        Register(0, 3),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        FillStart,
        FillDone,
        Release(0, 3),
        Release(0, 1),
        Decide(0),
        Visible(0),
        Advance,
        Deliver(2),
        Deliver(0),
        Resolve(0, 1),
        Resolve(0, 3),
        Serve,
    ];

    /// Found by the search above (`QuorumCfgNoAll`), replayed step by step.
    const CFG_WITHOUT_ALL: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Register(0, 0),
        Register(0, 2),
        Deliver(2),
        Deliver(0),
        Deliver(0),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Release(0, 2),
        Cut(2),
        Release(0, 0),
        Decide(0),
        StartReplacement(2),
        Deliver(3),
        Advance,
        Deliver(3),
        FillStart,
        FillDone,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Visible(0),
        Resolve(0, 0),
        RegisterCfg(3),
        Deliver(3),
        RegisterCfg(1),
        Deliver(1),
        Advance,
        Deliver(3),
        Deliver(2),
        Deliver(1),
        Serve,
    ];

    /// Found by the search above (`QuorumEdgeNoCfgDue`), replayed step by step.
    const EDGE_NO_CFG_DUE: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Register(0, 0),
        Register(0, 2),
        Deliver(2),
        Deliver(0),
        Deliver(0),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Release(0, 2),
        Cut(2),
        Release(0, 0),
        Decide(0),
        StartReplacement(2),
        Deliver(3),
        Advance,
        Deliver(3),
        FillStart,
        FillDone,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Visible(0),
        Resolve(0, 0),
        RegisterCfg(3),
        Deliver(3),
        RegisterCfg(1),
        RegisterCfg(0),
        Deliver(0),
        Serve,
    ];

    /// Built by hand (`QuorumNoViewFence`): the live lane 2 is replaced by lane 3; a session
    /// that registered at lane 2 before the joint view keeps the old view (mutated), registers
    /// at lane 1 after the drain's snapshot and is decided by `{1, 2}` alone; `CFG(V)` is
    /// released at 0, 1, 3 meanwhile, and an entry filled before the `COMMIT` is visible passes
    /// at `{0, 3}`.
    const NO_VIEW_FENCE: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Register(0, 2),
        Deliver(2),
        StartReplacement(2),
        Register(0, 1),
        Deliver(1),
        Deliver(3),
        RegisterCfg(0),
        Deliver(0),
        RegisterCfg(1),
        Deliver(1),
        RegisterCfg(3),
        Deliver(3),
        Advance,
        Deliver(0),
        Deliver(1),
        Deliver(2),
        Deliver(3),
        Release(0, 1),
        Release(0, 2),
        Decide(0),
        CfgRelease(0),
        CfgRelease(1),
        CfgRelease(3),
        Advance,
        Deliver(0),
        Deliver(1),
        Deliver(2),
        Deliver(3),
        FillStart,
        FillDone,
        Visible(0),
        Serve,
    ];

    /// Built by hand (`QuorumRestartEarlyCfg`; the bounded BFS of 3 M states did not reach it):
    /// `W` is released at lanes 1 and 2 under `V−1` and decided; lane 2 is cut and replaced by
    /// lane 3; lane 0 restarts while the drain still waits for `W` at lane 1 and (mutated)
    /// announces `V` with `k = 0`; an entry filled before `W` is visible passes at `{0, 3}`.
    const RESTART_EARLY_CFG: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Register(0, 1),
        Register(0, 2),
        Deliver(1),
        Deliver(2),
        Advance,
        Deliver(0),
        Deliver(1),
        Deliver(2),
        Release(0, 1),
        Release(0, 2),
        Decide(0),
        Cut(2),
        StartReplacement(2),
        RestartMember(0),
        Resubscribe(0),
        Deliver(0),
        Deliver(3),
        Advance,
        Deliver(0),
        Deliver(1),
        Deliver(2),
        Deliver(3),
        FillStart,
        FillDone,
        Visible(0),
        Serve,
    ];

    /// Found by the search above (`QuorumRestartNoFence`), replayed step by step.
    const RESTART_WITHOUT_FENCE: &[QAction] = &[
        Deliver(2),
        Deliver(1),
        Register(0, 2),
        Deliver(2),
        Deliver(0),
        Register(0, 0),
        Deliver(0),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Advance,
        Deliver(2),
        Deliver(1),
        Deliver(0),
        Release(0, 0),
        Release(0, 2),
        Kill(2),
        Restart(2),
        Resubscribe(2),
        Deliver(2),
        Decide(0),
        Advance,
        Deliver(2),
        FillStart,
        FillDone,
        Deliver(0),
        Visible(0),
        Resolve(0, 0),
        Advance,
        Deliver(2),
        FillStart,
        Deliver(1),
        Deliver(0),
        Serve,
    ];
}
