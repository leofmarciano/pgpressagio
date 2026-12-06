//! Command-line driver: `pressagio-check <preset|all> [max_states]` runs the BFS checker;
//! `pressagio-check sim <preset> <seed> <runs> <max_steps>` runs the random simulation;
//! `pressagio-check quorum [max_states] [txns] [t_max]` checks the quorum-of-announcers model
//! (`PRESSAGIO_QUORUM_PRESET=restart|small|replace_live|replace_restart` for the lane-restart,
//! short-lead, live-replacement and restart-during-replacement scenarios).

use pressagio_model::{ModelCfg, PressagioModel, Stop, check, presets, sim};

fn preset(name: &str) -> Option<ModelCfg> {
    Some(match name {
        "core" => presets::core(),
        "join_and_loss" => presets::join_and_loss(),
        "two_gates" => presets::two_gates(),
        "two_by_two" => presets::two_by_two(),
        "ddl" => presets::ddl(),
        "epoch_zombie" => presets::epoch_zombie(),
        "clock_drift" => presets::clock_drift(),
        "lead_change" => presets::lead_change(),
        "sketch" => presets::sketch(),
        "zombie_sequencer_lease" => presets::zombie_sequencer(Some(8 * 3)),
        "class_lead_change" => presets::class_lead_change(),
        "classes" => presets::classes(),
        "handover" => presets::handover(2),
        "handover3" => presets::handover(3),
        "stuck_commit" => presets::stuck_commit(),
        "stuck_commit_join" => presets::stuck_commit_join(),
        "two_ticks" => presets::two_ticks(),
        "draft" => presets::draft(),
        "first_touch" => presets::first_touch(),
        "first_touch_exc" => presets::first_touch_exc(),
        "predicted" => presets::predicted(),
        "far_edge" => presets::far_edge(),
        "full" => presets::full(),
        _ => return None,
    })
}

const ALL: &[&str] = &[
    "core",
    "join_and_loss",
    "two_gates",
    "ddl",
    "epoch_zombie",
    "clock_drift",
    "lead_change",
    "sketch",
    "zombie_sequencer_lease",
];

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("sim") {
        let cfg = preset(&args[1]).expect("unknown preset");
        let seed: u64 = args[2].parse().unwrap();
        let runs: u64 = args[3].parse().unwrap();
        let steps: usize = args[4].parse().unwrap();
        let m = PressagioModel::new(cfg);
        match sim::simulate(&m, seed, runs, steps) {
            Ok(st) => println!("[sim {}] seed {seed}: {st:?}", args[1]),
            Err(f) => {
                println!(
                    "[sim {}] VIOLATION {} at seed {} run {}",
                    args[1], f.property, f.seed, f.run
                );
                for (t, a) in &f.trace {
                    println!("  now={t:>3} {a:?}");
                }
                std::process::exit(1);
            }
        }
        return;
    }
    let max: Option<usize> = args.get(1).and_then(|s| s.parse().ok());
    if args.first().map(String::as_str) == Some("quorum") {
        let mut cfg = match std::env::var("PRESSAGIO_QUORUM_PRESET").as_deref() {
            Ok("restart") => pressagio_model::quorum::QuorumCfg::restart(),
            Ok("small") => pressagio_model::quorum::QuorumCfg::small(),
            Ok("replace_live") => pressagio_model::quorum::QuorumCfg::replace_live(),
            Ok("replace_restart") => pressagio_model::quorum::QuorumCfg::replace_restart(),
            _ => pressagio_model::quorum::QuorumCfg::base(),
        };
        if let Some(t) = args.get(2).and_then(|s| s.parse().ok()) {
            cfg.txns = t;
        }
        if let Some(t) = args.get(3).and_then(|s| s.parse().ok()) {
            cfg.t_max = t;
        }
        let r = pressagio_model::quorum::check_quorum(cfg, max, None);
        print!("{r}");
        if !r.violations.is_empty() {
            std::process::exit(1);
        }
        return;
    }
    let names: Vec<&str> = match args.first().map(String::as_str) {
        None | Some("all") => ALL.to_vec(),
        Some(n) => vec![n],
    };
    let mut failed = false;
    for n in names {
        let r = check(preset(n).expect("unknown preset"), max, Stop::Never);
        print!("{r}");
        for (p, t) in &r.violations {
            println!("--- counterexample for {p}:\n{t}");
            failed = true;
        }
    }
    if failed {
        std::process::exit(1);
    }
}
