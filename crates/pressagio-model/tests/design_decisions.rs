//! Counterexamples to the specification *as written* (see `docs/DESIGN-DECISIONS.md`), and the
//! check that the proposed fix closes them. These run without the `mutations` feature: they
//! exercise configurations the spec allows, not broken rules.

use pressagio_model::{Stop, check, presets};

/// After a Sequencer change, the old Sequencer (still running, with an Edge still subscribed
/// to it) keeps emitting heartbeats; the Edge keeps serving an entry that a commit of the new
/// epoch made stale. Nothing in the Sequencer, Gate, Edge or epoch-fence rules forbids it.
#[test]
fn zombie_sequencer_stream_serves_stale_read_without_lease() {
    let cfg = pressagio_model::ModelCfg {
        n_gates: 1,
        t_max: 8 * 5,
        ..presets::zombie_sequencer(None)
    };
    let r = check(cfg, Some(200_000_000), Stop::OnDeep("no stale read"));
    let found = r.violations.iter().find(|(p, _)| *p == "no stale read");
    if let Some((_, t)) = found {
        println!("{t}");
    }
    assert!(found.is_some(), "expected a stale-read counterexample: {r}");
}

/// The proposed fix (Sequencer lease + new epoch waits for the lease to lapse) closes it:
/// same configuration, explored up to a budget (the complete run is the ignored test below).
#[test]
fn zombie_sequencer_with_lease_is_safe_bounded() {
    let cfg = pressagio_model::ModelCfg {
        n_gates: 1,
        t_max: 8 * 5,
        ..presets::zombie_sequencer(Some(8))
    };
    let r = check(cfg, Some(10_000_000), Stop::Never);
    assert!(r.violations.is_empty(), "{r}");
}

/// Complete exploration (~81M states, ~2 min on 10 cores).
#[test]
#[ignore = "exhaustive; minutes"]
fn zombie_sequencer_with_lease_is_safe() {
    let cfg = pressagio_model::ModelCfg {
        n_gates: 1,
        t_max: 8 * 5,
        ..presets::zombie_sequencer(Some(8))
    };
    let r = check(cfg, None, Stop::Never);
    println!("{r}");
    assert!(r.violations.is_empty(), "{r}");
    assert!(r.complete);
}
