//! Seeded random simulation over the model's transition function.
//!
//! Each run starts from the initial state and repeatedly picks a uniformly random enabled
//! action (deterministic given the seed), checking every safety property after each step.
//! Runs are independent, so a failing `(seed, run)` pair reproduces exactly.

use crate::model::{Action, PressagioModel};
use crate::props;
use crate::state::State;

/// SplitMix64: tiny, deterministic, good enough to drive a scheduler.
#[derive(Clone, Debug)]
pub struct SplitMix64(pub u64);

impl SplitMix64 {
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

/// A safety violation found by simulation.
#[derive(Debug)]
pub struct SimFailure {
    pub property: &'static str,
    pub seed: u64,
    pub run: u64,
    pub trace: Vec<(u64, Action)>,
}

/// Aggregate statistics.
#[derive(Debug, Default, Clone)]
pub struct SimStats {
    pub runs: u64,
    pub steps: u64,
    pub local_hits: u64,
    pub served: u64,
    pub epoch_changes: u64,
}

type Prop = fn(&PressagioModel, &State) -> bool;

const CHECKS: &[(&str, Prop)] = &[
    ("no stale read", props::reads_are_current),
    (
        "visible only after release",
        props::visible_only_after_release,
    ),
    ("closed complete", props::closed_complete),
    ("applied through complete", props::applied_through_complete),
    ("join coverage", props::join_coverage),
    ("epoch fence", props::epoch_fence),
    ("writer independence", props::writer_independent_of_edges),
    ("class closed complete", props::class_closed_complete),
    (
        "stuck commit does not stall",
        props::stuck_commit_does_not_stall,
    ),
    ("drafts verified", props::drafts_verified),
    ("time bound", props::time_bound),
];

/// Run `runs` random executions of at most `max_steps` steps each.
pub fn simulate(
    m: &PressagioModel,
    seed: u64,
    runs: u64,
    max_steps: usize,
) -> Result<SimStats, Box<SimFailure>> {
    let mut stats = SimStats::default();
    let mut acts = Vec::new();
    for run in 0..runs {
        let mut rng = SplitMix64(seed ^ run.wrapping_mul(0xA24B_AED4_963E_E407));
        let mut s = m.init_state();
        let mut trace = Vec::new();
        for _ in 0..max_steps {
            acts.clear();
            m.enabled(&s, &mut acts);
            let mut next = None;
            while !acts.is_empty() {
                let i = rng.below(acts.len());
                let a = acts.swap_remove(i);
                if let Some(n) = m.apply(&s, a.clone()) {
                    next = Some((a, n));
                    break;
                }
            }
            let Some((a, n)) = next else { break };
            let served_now = matches!(a, Action::EdgeServe(_) | Action::EdgeFillRecv(_));
            trace.push((s.now, a));
            s = n;
            stats.steps += 1;
            if served_now {
                stats.served += 1;
            }
            stats.local_hits += s
                .edges
                .iter()
                .filter(|e| e.last_served.as_ref().is_some_and(|sv| sv.local))
                .count() as u64;
            for (name, p) in CHECKS {
                if !p(m, &s) {
                    return Err(Box::new(SimFailure {
                        property: name,
                        seed,
                        run,
                        trace,
                    }));
                }
            }
        }
        if s.first_hb_new_epoch.is_some() {
            stats.epoch_changes += 1;
        }
        stats.runs += 1;
    }
    Ok(stats)
}
