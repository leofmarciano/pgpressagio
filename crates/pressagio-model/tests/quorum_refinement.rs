//! The coordinator the implementation runs (`pressagio_core::quorum::Coordinator`, driven by
//! `pressagio announcers replace`) refines the model's membership-change steps.
//!
//! Random walks of the quorum model where the model's coordinator actions are never chosen
//! directly: they happen only when the implementation's coordinator performs the matching step,
//! and every such step must then be enabled in the model:
//!
//! | implementation | model |
//! |---|---|
//! | `Commit(joint)` + `FenceViewsBefore` (Gates acknowledged) | `StartReplacement(old)` |
//! | `Drain(l)` answered | the drained omens at `l` resolved (no model action) |
//! | `Commit(cfg)` | none (the drain is complete in the model) |
//! | `RegisterCfg(l)` | `RegisterCfg(l)` |
//! | `AwaitCfgRelease(l)` answered | `CfgRelease(l)` |
//! | `Commit(stable)` | `FinishReplacement` |
//!
//! The Gate view of each committed membership must equal the model's, and every read must be
//! current in every state reached.

use pressagio_core::quorum::{CoordAction, CoordEvent, Coordinator, LaneId, Membership, Phase};
use pressagio_model::quorum::{
    Coord, QAction, QState, QuorumCfg, QuorumModel, SPARE, reads_are_current,
};
use stateright::Model;

/// xorshift64* (deterministic walks, no dependency).
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 33) as usize % n
    }
}

fn is_coord(a: &QAction) -> bool {
    matches!(
        a,
        QAction::StartReplacement(_)
            | QAction::RegisterCfg(_)
            | QAction::CfgRelease(_)
            | QAction::FinishReplacement
    )
}

/// One step the implementation's coordinator can take now, with the model action it maps to.
enum Step {
    Start(usize),
    Drained(LaneId),
    CommitCfg,
    Register(LaneId),
    Released(LaneId),
    CommitStable,
}

/// Can the coordinator reach lane `l` (a Gate link): alive and not cut.
fn reachable(s: &QState, l: LaneId) -> bool {
    let l = &s.lanes[l as usize];
    l.alive && l.gate_link
}

fn steps(coord: &Option<Coordinator>, s: &QState, en: &[QAction]) -> Vec<Step> {
    let Some(c) = coord else {
        // The operator replaces a member the model lets the coordinator replace.
        return en
            .iter()
            .filter_map(|a| match a {
                QAction::StartReplacement(j) => Some(Step::Start(*j)),
                _ => None,
            })
            .collect();
    };
    let mut out = Vec::new();
    for a in c.actions() {
        match a {
            CoordAction::Commit(m) if m.phase == Phase::Cfg => out.push(Step::CommitCfg),
            CoordAction::Commit(m) if m.phase == Phase::Stable => out.push(Step::CommitStable),
            CoordAction::Commit(_) | CoordAction::FenceViewsBefore(_) => {
                unreachable!("the joint commit and the fence are one step (Start)")
            }
            CoordAction::Drain(l) => {
                // The lane answers once every omen of the snapshot is resolved there (or its
                // incarnation is gone: the new one's epoch fence ended them).
                let Coord::Joint { drain } = &s.coord else {
                    panic!("implementation draining, model coordinator {:?}", s.coord)
                };
                let pending = drain
                    .iter()
                    .any(|(j, id)| *j == l as usize && s.lanes[*j].core.pending().contains_key(id));
                if reachable(s, l) && !pending {
                    out.push(Step::Drained(l));
                }
            }
            CoordAction::RegisterCfg(l) => {
                if reachable(s, l) {
                    out.push(Step::Register(l));
                }
            }
            CoordAction::AwaitCfgRelease(l) => {
                if en.contains(&QAction::CfgRelease(l as usize)) {
                    out.push(Step::Released(l));
                }
            }
        }
    }
    out
}

fn expect(model: &QuorumModel, s: &QState, a: QAction, what: &str) -> QState {
    let mut en = Vec::new();
    model.actions(s, &mut en);
    assert!(
        en.contains(&a),
        "{what}: the implementation's step maps to {a:?}, not enabled in the model (now {}, \
         coordinator {:?}); enabled: {en:?}",
        s.now,
        s.coord
    );
    model.next_state(s, a).expect("enabled")
}

fn walk(cfg: QuorumCfg, seed: u64, stats: &mut [u64; 4]) {
    let model = QuorumModel::new(cfg);
    let mut rng = Rng(seed | 1);
    let mut s = model.init_states().remove(0);
    let mut coord: Option<Coordinator> = None;
    let mut registered: Vec<LaneId> = Vec::new();
    for _ in 0..400 {
        let mut en = Vec::new();
        model.actions(&s, &mut en);
        // The model stops once its read was served (nothing after it changes the outcome).
        if en.is_empty() {
            break;
        }
        let env: Vec<QAction> = en.iter().filter(|a| !is_coord(a)).cloned().collect();
        let mut imp = steps(&coord, &s, &en);
        if env.is_empty() && imp.is_empty() {
            break;
        }
        let pick = rng.below(env.len() + imp.len());
        if pick < env.len() {
            s = model.next_state(&s, env[pick].clone()).expect("enabled");
            // A lane whose incarnation changed lost the coordinator's `CFG` (the link sees the
            // new epoch): the implementation's `CfgLost`.
            if let (Some(c), Coord::Cfg { regs, released }) = (coord.as_mut(), &s.coord) {
                for l in registered.clone() {
                    let j = l as usize;
                    if !released.contains(&j) && !regs.iter().any(|(r, _)| *r == j) {
                        c.on(CoordEvent::CfgLost(l));
                        registered.retain(|r| *r != l);
                    }
                }
            }
        } else {
            let c = coord.get_or_insert_with(|| {
                let Step::Start(j) = imp[pick - env.len()] else {
                    unreachable!()
                };
                Coordinator::replace(&Membership::initial(3), j as LaneId, SPARE as LaneId)
                    .expect("a member")
            });
            match imp.swap_remove(pick - env.len()) {
                Step::Start(j) => {
                    let Some(CoordAction::Commit(m)) = c.actions().pop() else {
                        panic!("the coordinator starts with the joint commit")
                    };
                    c.on(CoordEvent::Committed);
                    assert!(matches!(
                        c.actions()[..],
                        [CoordAction::FenceViewsBefore(_)]
                    ));
                    c.on(CoordEvent::Fenced);
                    s = expect(&model, &s, QAction::StartReplacement(j), "joint view");
                    assert_eq!(s.gate, m.gate_view(), "joint view");
                    assert_eq!(s.new_cfg.as_ref(), Some(&m.config));
                }
                Step::Drained(l) => c.on(CoordEvent::Drained(l)),
                Step::CommitCfg => {
                    let Coord::Joint { drain } = &s.coord else {
                        panic!("phase cfg committed with model coordinator {:?}", s.coord)
                    };
                    assert!(
                        drain
                            .iter()
                            .all(|(j, id)| !s.lanes[*j].core.pending().contains_key(id)),
                        "phase cfg committed before the drain"
                    );
                    assert_eq!(s.gate, c.membership().gate_view(), "phase cfg");
                    c.on(CoordEvent::Committed);
                }
                Step::Register(l) => {
                    s = expect(&model, &s, QAction::RegisterCfg(l as usize), "CFG(V)");
                    registered.push(l);
                    c.on(CoordEvent::CfgRegistered(l));
                }
                Step::Released(l) => {
                    s = expect(&model, &s, QAction::CfgRelease(l as usize), "CFG released");
                    c.on(CoordEvent::CfgReleased(l));
                }
                Step::CommitStable => {
                    s = expect(&model, &s, QAction::FinishReplacement, "stable view");
                    assert_eq!(s.gate, c.membership().gate_view(), "stable view");
                    c.on(CoordEvent::Committed);
                    assert!(c.is_done());
                    stats[1] += 1;
                }
            }
        }
        assert!(
            reads_are_current(&model, &s),
            "stale read (seed {seed}): {s:?}"
        );
        if let Some((_, _, q)) = &s.served {
            stats[2] += 1;
            if q.contains(&SPARE) {
                stats[3] += 1;
            }
        }
    }
    stats[0] += 1;
}

#[test]
fn coordinator_refines_membership_model() {
    // [walks, changes completed, serves, serves through the new lane]
    let mut stats = [0u64; 4];
    for (i, cfg) in [
        QuorumCfg::base(),
        QuorumCfg::small(),
        QuorumCfg::replace_restart(),
        QuorumCfg::replace_live(),
    ]
    .into_iter()
    .enumerate()
    {
        for seed in 0..3_000u64 {
            walk(
                cfg.clone(),
                seed.wrapping_mul(0x9e37_79b9_7f4a_7c15)
                    .wrapping_add(i as u64 + 1),
                &mut stats,
            );
        }
    }
    println!(
        "walks {}, changes completed {}, serves {}, through the new lane {}",
        stats[0], stats[1], stats[2], stats[3]
    );
    assert!(stats[1] > 0, "no walk completed a change: {stats:?}");
    assert!(stats[3] > 0, "no serve through the new lane: {stats:?}");
}
