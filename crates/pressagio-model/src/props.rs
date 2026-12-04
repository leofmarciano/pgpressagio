//! Properties checked in every reachable state. Each one is a lemma or theorem of
//! `docs/PROOFS.md`; the names are stable and used by the tests.

use pressagio_core::frame::Frame;

use crate::model::PressagioModel;
use crate::state::*;

/// Every value returned to the application (locally served or filled) equals the query over
/// `Vis(t*)` for some `t*` in the request interval `[t0, t1]`.
pub fn reads_are_current(m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().all(|e| match &e.last_served {
        None => true,
        Some(sv) => (sv.j0..=sv.j1).any(|j| m.query(sv.q, &s.db.history[j]) == sv.value),
    })
}

/// `W in Vis(t) => k_W * tau <= g(t)`. Checked at the instant `W` became visible; every
/// visible transaction must have been registered.
pub fn visible_only_after_release(m: &PressagioModel, s: &State) -> bool {
    match s.just_visible {
        None => true,
        Some(t) => {
            // Every omen of the transaction (first-touch and commit-time) is due, and it has
            // at least one.
            let regs: Vec<_> = s.txns[t].early.into_iter().chain(s.txns[t].reg).collect();
            !regs.is_empty() && regs.iter().all(|(_, _, k)| k.start(m.cfg.tau) <= s.now)
        }
    }
}

/// If an Edge applied a heartbeat with `closed = C`, it applied every omen with
/// `floor < k <= C` of its current view. (Only frames the Edge has not applied yet can break
/// it: the ones from `pos` on, up to the next `NewEpoch`. A `NewEpoch` of the view the Edge
/// skipped by losing it ends the view: nothing after it is checked.)
pub fn closed_complete(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().all(|e| {
        let (Some(si), Some(c), Some(f)) = (e.joined, e.core.closed(), e.core.floor()) else {
            return true;
        };
        if e.skipped_epoch {
            return true;
        }
        for le in &s.seqs[si].log[e.pos..] {
            match le.frame {
                Frame::NewEpoch { .. } => break,
                Frame::Omen { k, .. } if k <= c && k > f => return false,
                _ => {}
            }
        }
        true
    })
}

/// Per class: if an Edge applied a heartbeat with `closed_c = C`, it
/// applied every omen of its view with `floor < k <= C` that writes a table of class `c`
/// (classes from the tables of the footprint, not from the frame).
pub fn class_closed_complete(m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().all(|e| {
        let (Some(si), Some(f)) = (e.joined, e.core.floor()) else {
            return true;
        };
        let cc = e.core.class_closed();
        for le in &s.seqs[si].log[e.pos..] {
            if let Frame::NewEpoch { .. } = le.frame {
                break;
            }
            if let Frame::Omen { k, footprint, .. } = &le.frame
                && *k > f
                && m.true_classes(footprint)
                    .iter()
                    .any(|c| cc.get(c.0 as usize).is_some_and(|cl| *k <= *cl))
            {
                return false;
            }
        }
        true
    })
}

/// A stuck commit never stalls unrelated fills — every heartbeat's
/// `applied_through` reaches `min(closed, k - 1)` over the omens that were pending and not
/// yet stuck (`g < k·τ + t_exc`) when it was emitted. (Checked when each heartbeat is
/// emitted.)
pub fn stuck_commit_does_not_stall(_m: &PressagioModel, s: &State) -> bool {
    !s.violated.exception_oracle
}

/// The external effect of a draft request is released only with values that are all
/// the query over one state of the primary within the verification (here: the current one,
/// the certifier checks atomically).
pub fn drafts_verified(m: &PressagioModel, s: &State) -> bool {
    let cur = s.db.current();
    s.edges.iter().all(|e| match &e.effect {
        None => true,
        Some(v) => v.iter().all(|(q, val)| m.query(*q, cur) == *val),
    })
}

/// Every Edge's upper bound of the Sequencer clock, when it has one (from pings or from bounded
/// wall clocks), is at least the Sequencer clock (`now` in the model).
pub fn time_bound(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().all(|e| {
        !e.core
            .time()
            .upper(pressagio_core::clock::ClockReading::raw(e.clock))
            .is_ok_and(|u| u < s.now)
    })
}

/// Coverage: a far Edge served a key of the long-lead class (class 1) from its cache.
pub fn sometimes_far_long_lead_hit(m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().any(|e| {
        e.last_served.as_ref().is_some_and(|sv| {
            sv.local && (sv.q as usize) < m.cfg.n_keys && m.cfg.class_of_key(sv.q as usize) == 1
        })
    })
}

/// First-touch coverage: a transaction whose first-touch omen was registered became visible.
pub fn sometimes_first_touch_visible(_m: &PressagioModel, s: &State) -> bool {
    s.just_visible.is_some_and(|t| s.txns[t].early.is_some())
}

pub fn sometimes_draft_verified(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().any(|e| e.verified > 0)
}

/// Coverage: some heartbeat's `applied_through` passed a pending (excepted) omen (seen at
/// the heartbeat's emission).
pub fn sometimes_aw_passed_stuck(_m: &PressagioModel, s: &State) -> bool {
    s.just_aw_passed_stuck
}

/// If `HB(applied_through = a)` was emitted at `t_h`, every `W` with `k_W <= a` that ever
/// becomes visible is in `Vis(t_h)` — except a `W` whose omen was stuck (excepted) at `t_h`:
/// its tokens are blocked above `a` instead. (Each heartbeat marks the omens it covers when
/// it is emitted, a registration is checked against the heartbeats before it, and the mark is
/// checked when `W` becomes visible.)
pub fn applied_through_complete(_m: &PressagioModel, s: &State) -> bool {
    !s.violated.applied_through
}

/// Every omen emitted (in the Edge's epoch) before the first heartbeat the Edge received
/// has `k <= horizon = floor`. (The largest such `k` is recorded when that heartbeat is
/// applied.)
pub fn join_coverage(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().all(|e| {
        let (Some(_), Some(pre), Some(f)) = (e.joined, e.pre_hb_max_k, e.core.floor()) else {
            return true;
        };
        pre.is_none_or(|k| k <= f)
    })
}

/// Once epoch `e+1` emitted its first heartbeat, every transaction of an older epoch is
/// already visible or will never be (checked when a transaction becomes visible), and no
/// established backend of an older epoch is alive.
pub fn epoch_fence(_m: &PressagioModel, s: &State) -> bool {
    let Some(ep) = s.first_hb_new_epoch else {
        return true;
    };
    let zombie_backend = s.gates.iter().any(|g| {
        g.backend.is_some_and(|b| {
            let be = &s.db.backends[b];
            be.alive && !be.dying && be.epoch < ep && g.setup_locked && g.setup_checked
        })
    });
    !s.violated.fence_late_commit && !zombie_backend
}

/// The enabled Sequencer, Gate and database actions do not depend on Edge state.
pub fn writer_independent_of_edges(m: &PressagioModel, s: &State) -> bool {
    if !m.cfg.check_writer_independence {
        return true;
    }
    let mut a = Vec::new();
    m.enabled(s, &mut a);
    a.retain(|x| !x.is_edge_action());
    let mut other = s.clone();
    for (i, e) in other.edges.iter_mut().enumerate() {
        *e = m.new_edge(i);
    }
    let mut b = Vec::new();
    m.enabled(&other, &mut b);
    b.retain(|x| !x.is_edge_action());
    a == b
}

// ---- Coverage ("sometimes") properties: the scenario really exercises the interesting paths.

pub fn sometimes_local_hit(_m: &PressagioModel, s: &State) -> bool {
    s.edges
        .iter()
        .any(|e| e.hits > 0 || e.last_served.as_ref().is_some_and(|sv| sv.local))
}

pub fn sometimes_hit_of_written_value(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().any(|e| {
        e.last_served
            .as_ref()
            .is_some_and(|sv| sv.local && sv.value.iter().any(|v| *v > 0))
    })
}

pub fn sometimes_two_hits(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().any(|e| e.hits > 1)
}

pub fn sometimes_hit_after_resync(_m: &PressagioModel, s: &State) -> bool {
    s.edges.iter().any(|e| e.resyncs > 0 && e.hits > 0)
}

pub fn sometimes_epoch_changed(_m: &PressagioModel, s: &State) -> bool {
    s.first_hb_new_epoch.is_some()
}

pub fn sometimes_zombie_fenced(_m: &PressagioModel, s: &State) -> bool {
    s.fenced_resolutions > 0
}

pub fn sometimes_ddl_visible(_m: &PressagioModel, s: &State) -> bool {
    s.just_visible
        .is_some_and(|t| s.txns[t].kind == TxnKind::Ddl)
}

pub fn sometimes_hit_on_new_epoch(_m: &PressagioModel, s: &State) -> bool {
    s.first_hb_new_epoch.is_some()
        && s.edges.iter().any(|e| {
            e.core.epoch().is_some_and(|ep| ep.0 > 1)
                && e.last_served.as_ref().is_some_and(|sv| sv.local)
        })
}
