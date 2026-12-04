//! Explicit-time model of Pressagio over `pressagio-core`.
//!
//! * [`PressagioModel`] implements `stateright::Model`; [`check`] explores it exhaustively
//!   (BFS with state fingerprints), optionally bounded by a state budget.
//! * [`sim`] runs seeded random walks over the very same transition function, for long runs
//!   with larger budgets.
//!
//! Properties are listed in [`props`]; their names are the ones reported by the checker.

#[macro_use]
pub mod config;
pub mod model;
pub mod props;
pub mod quorum;
pub mod sim;
pub mod state;

use stateright::{Checker, HasDiscoveries, Model, Property};

pub use config::{ClockMode, ModelCfg, presets};
pub use model::{Action, PressagioModel};
pub use state::State;

/// Names of the safety properties (each must never be violated).
pub const SAFETY: &[&str] = &[
    "no stale read",
    "visible only after release",
    "closed complete",
    "class closed complete",
    "applied through complete",
    "join coverage",
    "time bound",
    "epoch fence",
    "writer independence",
    "stuck commit does not stall",
    "drafts verified",
];

impl Model for PressagioModel {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        self.init_states_all()
    }

    fn actions(&self, state: &State, actions: &mut Vec<Action>) {
        self.enabled(state, actions)
    }

    fn next_state(&self, last: &State, action: Action) -> Option<State> {
        self.apply(last, action)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let c = &self.cfg;
        let mut p = vec![
            Property::always("no stale read", props::reads_are_current),
            Property::always(
                "visible only after release",
                props::visible_only_after_release,
            ),
            Property::always("closed complete", props::closed_complete),
            Property::always("applied through complete", props::applied_through_complete),
            Property::always("join coverage", props::join_coverage),
            Property::always("epoch fence", props::epoch_fence),
            Property::always("writer independence", props::writer_independent_of_edges),
            Property::always("class closed complete", props::class_closed_complete),
            Property::always(
                "stuck commit does not stall",
                props::stuck_commit_does_not_stall,
            ),
            Property::always("drafts verified", props::drafts_verified),
            Property::always("time bound", props::time_bound),
            Property::sometimes("cover: local hit", props::sometimes_local_hit),
            Property::sometimes(
                "cover: local hit of a written value",
                props::sometimes_hit_of_written_value,
            ),
        ];
        if c.reads_per_edge > 2 {
            p.push(Property::sometimes(
                "cover: two local hits",
                props::sometimes_two_hits,
            ));
        }
        if c.losses_per_edge > 0 {
            p.push(Property::sometimes(
                "cover: hit after resync",
                props::sometimes_hit_after_resync,
            ));
        }
        if c.epoch_changes > 0 {
            p.push(Property::sometimes(
                "cover: epoch changed",
                props::sometimes_epoch_changed,
            ));
            // With a separate Sequencer process, an Edge subscribed from the start and without
            // a second join keeps following the deposed Sequencer (that is the scenario): it
            // never reaches the new epoch.
            let edge_reaches_new_epoch =
                !c.zombie_sequencer || c.edges_joined_at_start < c.n_edges || c.joins_per_edge > 1;
            if edge_reaches_new_epoch {
                p.push(Property::sometimes(
                    "cover: local hit in the new epoch",
                    props::sometimes_hit_on_new_epoch,
                ));
            }
        }
        if c.zombies > 0 {
            p.push(Property::sometimes(
                "cover: zombie omen fenced",
                props::sometimes_zombie_fenced,
            ));
        }
        if c.ddl {
            p.push(Property::sometimes(
                "cover: DDL visible",
                props::sometimes_ddl_visible,
            ));
        }
        if c.first_touch {
            p.push(Property::sometimes(
                "cover: first-touch transaction visible",
                props::sometimes_first_touch_visible,
            ));
        }
        if c.wall.is_some() {
            p.push(Property::sometimes(
                "cover: far Edge hit of the long-lead class",
                props::sometimes_far_long_lead_hit,
            ));
        }
        if c.draft {
            p.push(Property::sometimes(
                "cover: draft verified",
                props::sometimes_draft_verified,
            ));
        }
        if c.t_exc.is_some() {
            p.push(Property::sometimes(
                "cover: applied_through passed a stuck omen",
                props::sometimes_aw_passed_stuck,
            ));
        }
        p
    }
}

/// Result of an exhaustive (or state-bounded) check.
#[derive(Debug)]
pub struct CheckReport {
    pub name: &'static str,
    pub unique_states: usize,
    pub states: usize,
    pub max_depth: usize,
    /// True when the whole reachable state space was explored.
    pub complete: bool,
    /// Violated safety properties with their counterexample traces.
    pub violations: Vec<(&'static str, String)>,
    /// Coverage properties that were never reached.
    pub uncovered: Vec<&'static str>,
}

impl std::fmt::Display for CheckReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(
            f,
            "[{}] unique states: {}, states: {}, max depth: {}, complete: {}",
            self.name, self.unique_states, self.states, self.max_depth, self.complete
        )?;
        for (n, _) in &self.violations {
            writeln!(f, "  VIOLATED: {n}")?;
        }
        for n in &self.uncovered {
            writeln!(f, "  not covered: {n}")?;
        }
        Ok(())
    }
}

/// When to stop exploring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// Explore everything (up to the state budget). Uses DFS (low memory).
    Never,
    /// Stop at the first violated safety property. Uses BFS (shortest counterexample).
    AnyFailure,
    /// Stop when this property is violated. Uses BFS.
    On(&'static str),
    /// Stop when this property is violated. Uses DFS (low memory, long traces).
    OnDeep(&'static str),
}

/// Explore `cfg`. `max_states` bounds the exploration (None = until exhausted).
pub fn check(cfg: ModelCfg, max_states: Option<usize>, stop: Stop) -> CheckReport {
    let stop_at_first_failure = stop != Stop::Never;
    let name = cfg.name;
    let model = PressagioModel::new(cfg);
    let props = model.properties();
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get());
    // Gates 1..n are interchangeable: explore one state per renaming class.
    let symmetric = model.cfg.n_gates >= 3;
    let mut b = model.checker().threads(threads);
    if symmetric {
        b = b.symmetry_fn(PressagioModel::gate_representative);
    }
    if let Some(n) = max_states {
        b = b.target_state_count(n);
    }
    match stop {
        Stop::Never => {}
        Stop::AnyFailure => b = b.finish_when(HasDiscoveries::AnyFailures),
        Stop::On(p) | Stop::OnDeep(p) => {
            b = b.finish_when(HasDiscoveries::AnyOf([p].into_iter().collect()))
        }
    }
    // DFS keeps only fingerprints and the current path (~25 bytes per state instead of ~700
    // for the BFS frontier); BFS gives shortest counterexamples, so mutation tests use it.
    let dfs = matches!(stop, Stop::OnDeep(_))
        || (std::env::var_os("PRESSAGIO_BFS").is_none() && !stop_at_first_failure);
    if dfs {
        report(
            name,
            &props,
            b.spawn_dfs().join(),
            max_states,
            stop_at_first_failure,
        )
    } else {
        report(
            name,
            &props,
            b.spawn_bfs().join(),
            max_states,
            stop_at_first_failure,
        )
    }
}

fn report<C: Checker<PressagioModel>>(
    name: &'static str,
    props: &[Property<PressagioModel>],
    checker: C,
    max_states: Option<usize>,
    stop_at_first_failure: bool,
) -> CheckReport {
    let unique = checker.unique_state_count();
    let mut violations = Vec::new();
    let mut uncovered = Vec::new();
    for p in props {
        let d = checker.discovery(p.name);
        if p.expectation.discovery_is_failure() {
            if let Some(path) = d {
                violations.push((p.name, format_trace(checker.model(), path)));
            }
        } else if d.is_none() {
            uncovered.push(p.name);
        }
    }
    CheckReport {
        name,
        unique_states: unique,
        states: checker.state_count(),
        max_depth: checker.max_depth(),
        complete: max_states.is_none_or(|n| checker.state_count() < n) && !stop_at_first_failure,
        violations,
        uncovered,
    }
}

/// Human-readable trace: one line per action with the real time.
pub fn format_trace(m: &PressagioModel, path: stateright::Path<State, Action>) -> String {
    let mut out = String::new();
    for (st, act) in path.into_vec() {
        match act {
            Some(a) => out.push_str(&format!("  now={:>3}  {a:?}\n", st.now)),
            None => {
                out.push_str(&format!("  final now={}\n", st.now));
                out.push_str(&summarize(m, &st));
            }
        }
    }
    out
}

/// Short summary of a state (end of traces).
pub fn summarize(_m: &PressagioModel, s: &State) -> String {
    let mut out = String::new();
    out.push_str(&format!("    db history: {:?}\n", s.db.history));
    for (i, e) in s.edges.iter().enumerate() {
        out.push_str(&format!(
            "    edge{i}: joined={:?} epoch={:?} floor={:?} closed={:?} aw={:?} last_served={:?}\n",
            e.joined,
            e.core.epoch(),
            e.core.floor(),
            e.core.closed(),
            e.core.applied_through(),
            e.last_served
        ));
    }
    for (i, t) in s.txns.iter().enumerate() {
        out.push_str(&format!(
            "    txn{i}: gate={} epoch={:?} {:?} reg={:?} visible={:?}\n",
            t.gate, t.epoch, t.kind, t.reg, t.visible
        ));
    }
    out
}
