//! Safety properties over every scenario preset (no mutations).
//!
//! `cargo test` explores each preset up to a state budget (DFS); the `#[ignore]`d tests
//! explore them completely (run with `cargo test --release -- --ignored`, minutes).

use pressagio_model::{ModelCfg, PressagioModel, Stop, check, presets, sim};
use stateright::Model;
use std::collections::BTreeMap;

const BUDGET: usize = 3_000_000;

fn clean(cfg: ModelCfg, budget: Option<usize>) {
    let r = check(cfg, budget, Stop::Never);
    println!("{r}");
    for (p, t) in &r.violations {
        println!("--- counterexample for {p}:\n{t}");
    }
    assert!(r.violations.is_empty(), "{r}");
    if budget.is_none() {
        assert!(r.complete);
        assert!(
            r.uncovered.is_empty(),
            "scenario does not reach: {:?}",
            r.uncovered
        );
    }
}

/// Exhaustive check split into cases by the instant the epoch change begins
/// (`presets::epoch_cases`): each case is explored completely and must be clean; a coverage
/// target must be reached in at least one case.
fn clean_split(cfg: ModelCfg) {
    // Coverage target -> reached in some case.
    let mut covered: BTreeMap<&'static str, bool> = BTreeMap::new();
    let (mut unique, mut max_depth) = (0, 0);
    for case in presets::epoch_cases(&cfg) {
        let at = case.epoch_begin_at;
        let targets: Vec<&'static str> = PressagioModel::new(case.clone())
            .properties()
            .into_iter()
            .filter(|p| !p.expectation.discovery_is_failure())
            .map(|p| p.name)
            .collect();
        let r = check(case, None, Stop::Never);
        print!("case epoch_begin_at={at:?}: {r}");
        for (p, t) in &r.violations {
            println!("--- counterexample for {p}:\n{t}");
        }
        assert!(r.violations.is_empty(), "{r}");
        assert!(r.complete);
        unique += r.unique_states;
        max_depth = max_depth.max(r.max_depth);
        for name in targets {
            *covered.entry(name).or_insert(false) |= !r.uncovered.contains(&name);
        }
    }
    println!(
        "[{}] all cases: unique states summed over cases {unique}, max depth {max_depth}",
        cfg.name
    );
    let uncovered: Vec<_> = covered
        .iter()
        .filter(|(_, c)| !**c)
        .map(|(n, _)| *n)
        .collect();
    assert!(
        uncovered.is_empty(),
        "scenario does not reach: {uncovered:?}"
    );
}

macro_rules! preset_tests {
    ($($name:ident, $full:ident => $cfg:expr;)*) => {$(
        #[test]
        fn $name() {
            clean($cfg, Some(BUDGET));
        }
        #[test]
        #[ignore = "exhaustive; minutes"]
        fn $full() {
            clean($cfg, None);
        }
    )*};
}

preset_tests! {
    core_bounded, core_exhaustive => presets::core();
    join_and_loss_bounded, join_and_loss_exhaustive => presets::join_and_loss();
    two_gates_bounded, two_gates_exhaustive => presets::two_gates();
    two_by_two_bounded, two_by_two_exhaustive => presets::two_by_two();
    ddl_bounded, ddl_exhaustive => presets::ddl();
    epoch_zombie_bounded, epoch_zombie_exhaustive => presets::epoch_zombie();
    clock_drift_bounded, clock_drift_exhaustive => presets::clock_drift();
    lead_change_bounded, lead_change_exhaustive => presets::lead_change();
    class_lead_change_bounded, class_lead_change_exhaustive => presets::class_lead_change();
    sketch_bounded, sketch_exhaustive => presets::sketch();
    zombie_sequencer_lease_bounded, zombie_sequencer_lease_exhaustive => presets::zombie_sequencer(Some(24));
    classes_bounded, classes_exhaustive => presets::classes();
    stuck_commit_bounded, stuck_commit_exhaustive => presets::stuck_commit();
    stuck_commit_join_bounded, stuck_commit_join_exhaustive => presets::stuck_commit_join();
    two_ticks_bounded, two_ticks_exhaustive => presets::two_ticks();
    draft_bounded, draft_exhaustive => presets::draft();
    first_touch_bounded, first_touch_exhaustive => presets::first_touch();
    first_touch_exc_bounded, first_touch_exc_exhaustive => presets::first_touch_exc();
    predicted_bounded, predicted_exhaustive => presets::predicted();
    far_edge_bounded, far_edge_exhaustive => presets::far_edge();
    refresh_bounded, refresh_exhaustive => presets::refresh();
}

#[test]
fn handover_bounded() {
    clean(presets::handover(2), Some(BUDGET));
}

#[test]
fn handover3_bounded() {
    clean(presets::handover(3), Some(BUDGET));
}

/// Sequencer handover with 2 Gates, complete up to `t_max = 32` (the shortest horizon in
/// which the whole story fits: change at 8, fence done at 24, the new epoch's first heartbeat
/// at 28, its first commit visible at 32), split by the instant of the epoch change; see
/// `docs/PROOFS.md`, "Reductions". About 17 minutes and 3.5 GB on a 10-core laptop.
#[test]
#[ignore = "exhaustive; ~17 minutes"]
fn handover_exhaustive() {
    clean_split(presets::handover_exhaustive(2));
}

/// The same with 3 Gates (Gates 1 and 2 symmetric). Does not finish on a 24 GiB laptop: a
/// single case is more than 20 times the size of the 2-Gate one.
#[test]
#[ignore = "exhaustive; does not finish on a laptop"]
fn handover3_exhaustive() {
    clean_split(presets::handover_exhaustive(3));
}

/// The full scenario, explored up to a larger budget.
#[test]
#[ignore = "large bounded run; minutes"]
fn full_bounded_large() {
    clean(presets::full(), Some(200_000_000));
}

/// Seeded random simulation of the full scenario. `PRESSAGIO_SIM_RUNS` overrides the number
/// of runs (nightly: 1_000_000); `PRESSAGIO_SIM_SEED` the seed.
#[test]
fn full_random_simulation() {
    let runs = std::env::var("PRESSAGIO_SIM_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2_000);
    let seed = std::env::var("PRESSAGIO_SIM_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x5eed);
    let m = PressagioModel::new(presets::full());
    match sim::simulate(&m, seed, runs, 400) {
        Ok(st) => {
            println!("{st:?}");
            assert_eq!(st.runs, runs);
            assert!(st.local_hits > 0, "simulation never served locally");
        }
        Err(f) => {
            for (t, a) in &f.trace {
                println!("  now={t:>3} {a:?}");
            }
            panic!("{} violated at seed {} run {}", f.property, f.seed, f.run);
        }
    }
}
