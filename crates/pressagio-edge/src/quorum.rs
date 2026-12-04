//! The Edge with a quorum of announcers (`PRESSAGIO_ANNOUNCERS=quorum`).
//!
//! Every lane is a full [`EdgeState`] of its own (subscription, touch table, marks, time
//! bound); the Edge's own core is unused. Fills take a ticket in every lane and a read is
//! served when the serve rule holds in a quorum of lanes accepted by the joint-quorum rule
//! ([`pressagio_core::quorum::edge_decide_membership`]).
//!
//! Membership change: every lane announces its configuration (`LANE_CONFIG` right after
//! `WELCOME`, `Config` frames after `CFG(V)`). A lane counts only once its announcement of the
//! current subscription arrived; the Edge takes the newest configuration any lane announced
//! as `V` and subscribes to the lanes it learns about (their addresses travel with the
//! configuration). The configuration and the `k` of `CFG(V)` per lane are read **after** the
//! per-lane checks: a lane whose check passed with a target past its `CFG(V)` had applied the
//! `Config` frame that follows it, so the Edge already knew `V`.

use std::collections::BTreeMap;
use std::sync::Arc;

use pressagio_core::edge::{DraftDecision, Entry, FillTicket, MissReason, ServeDecision};
use pressagio_core::quorum::{ConfigNotice, LaneConfig, LaneId, LaneOutcome, MAX_LANES};
use pressagio_core::token::Token;
use pressagio_core::types::{ClassSet, Epoch, Tick};

use crate::state::EdgeState;

/// What one lane announced in its current subscription.
#[derive(Default, Debug)]
pub struct LaneNotices {
    /// The lane's `LANE_CONFIG` (or a `Config` frame) arrived since the last resubscription:
    /// only then does the lane count.
    pub known: bool,
    /// `k` of `CFG(V)` in this lane, per version `V` (the smallest announced).
    pub cfg_k: BTreeMap<u64, Tick>,
}

impl EdgeState {
    /// The lanes with a state, by id.
    pub fn lane_states(&self) -> Vec<(usize, Arc<EdgeState>)> {
        self.lanes
            .iter()
            .enumerate()
            .filter_map(|(i, l)| l.get().map(|l| (i, l.clone())))
            .collect()
    }

    /// The newest configuration any lane announced, and the one before it.
    pub fn newest_config(&self) -> Option<(LaneConfig, Option<LaneConfig>)> {
        let configs = self.configs.lock().expect("configs");
        let (_, n) = configs.iter().next_back()?;
        Some((n.config(), n.previous_config()))
    }

    /// A lane (its own state) received `notice`: record it (in stream order, before any later
    /// frame of the lane is applied) and tell the Edge.
    pub(crate) fn on_lane_notice(&self, notice: &ConfigNotice) {
        {
            let mut n = self.notices.lock().expect("notices");
            n.known = true;
            let k = n.cfg_k.entry(notice.version).or_insert(notice.k);
            *k = (*k).min(notice.k);
        }
        if let Some(top) = self.parent.get().and_then(|p| p.upgrade()) {
            top.learn(notice);
        }
    }

    /// A lane changed epoch (`EPOCH` frame): every omen of the old epoch is
    /// over, `CFG` included, so every later fill ticket of the lane follows it (`k = 0`).
    pub(crate) fn on_lane_epoch(&self) {
        for k in self.notices.lock().expect("notices").cfg_k.values_mut() {
            *k = Tick(0);
        }
    }

    /// A lane resubscribes: it counts again once it announced its configuration.
    pub(crate) fn forget_lane_notices(&self) {
        *self.notices.lock().expect("notices") = LaneNotices::default();
    }

    /// The Edge learns a configuration: keep it, and subscribe to its lanes not followed yet.
    fn learn(self: Arc<Self>, notice: &ConfigNotice) {
        {
            let mut configs = self.configs.lock().expect("configs");
            let e = configs
                .entry(notice.version)
                .or_insert_with(|| notice.clone());
            if e.previous.is_empty() && !notice.previous.is_empty() {
                e.previous = notice.previous.clone();
            }
            for m in &notice.members {
                if let Some(x) = e.members.iter_mut().find(|x| x.lane == m.lane)
                    && x.addrs.is_empty()
                {
                    x.addrs = m.addrs.clone();
                }
            }
        }
        for m in &notice.members {
            let i = m.lane as usize;
            if i >= MAX_LANES || self.lanes[i].get().is_some() || m.addrs.is_empty() {
                continue;
            }
            let mut c = self.cfg.clone();
            c.quorum = false;
            c.stream = m.addrs.clone();
            c.cache_bytes = 1 << 16;
            let lane = EdgeState::new(c);
            if self.lanes[i].set(lane).is_ok() {
                eprintln!(
                    "pressagio-edge: lane {i} joins (configuration {}), stream {}",
                    notice.version, m.addrs
                );
                self.adopt_lane(i);
                self.spawn_lane(i);
            }
        }
    }

    /// Tie lane `i`'s state to this Edge.
    pub(crate) fn adopt_lane(self: &Arc<Self>, i: usize) {
        if let Some(l) = self.lanes[i].get() {
            let _ = l.parent.set(Arc::downgrade(self));
            l.set_lane_id(i);
        }
    }

    /// Start lane `i`'s subscription (once) and forward its heartbeats to the reads waiting
    /// here.
    pub(crate) fn spawn_lane(self: &Arc<Self>, i: usize) {
        let Some(l) = self.lanes[i].get().cloned() else {
            return;
        };
        {
            let mut s = self.lane_spawned.lock().expect("spawned");
            if s[i] {
                return;
            }
            s[i] = true;
        }
        tokio::spawn(crate::state::subscription_lane(l.clone()));
        let top = self.clone();
        tokio::spawn(async move {
            loop {
                l.heartbeat.notified().await;
                top.heartbeat.notify_waiters();
            }
        });
    }

    /// The lane that answers `ANALYZE` and whose catalog keys the cache: the first lane of the
    /// newest configuration (else any lane) with a subscription. Its catalog is tagged with
    /// the lane (`(lane + 1) << 48`) so that catalogs of different lanes never compare equal.
    pub(crate) fn primary_lane(&self) -> Option<(usize, Epoch, u64)> {
        let newest = self.newest_config().map(|(n, _)| n);
        let lanes = self.lane_states();
        let tag = |i: usize, l: &EdgeState| {
            let (e, cat) = l.epoch_catalog()?;
            Some((i, e, ((i as u64 + 1) << 48) | (cat & ((1 << 48) - 1))))
        };
        lanes
            .iter()
            .filter(|(i, _)| newest.as_ref().is_some_and(|n| n.contains(*i as LaneId)))
            .chain(lanes.iter())
            .find_map(|(i, l)| tag(*i, l))
    }

    fn lane_known(l: &EdgeState) -> bool {
        l.notices.lock().expect("notices").known
    }

    /// A fill ticket in every lane that counts (each read before the query is sent); a majority
    /// of the newest configuration is needed for the entry to be servable at all.
    pub(crate) fn quorum_begin_fill(&self) -> Option<FillTicket> {
        let (_, _, catalog) = self.primary_lane()?;
        let (newest, _) = self.newest_config()?;
        let mut tickets: Vec<Option<FillTicket>> = vec![None; MAX_LANES];
        for (i, l) in self.lane_states() {
            if Self::lane_known(&l) {
                tickets[i] = l.begin_fill();
            }
        }
        let have: Vec<LaneId> = (0..MAX_LANES)
            .filter(|i| tickets[*i].is_some())
            .map(|i| i as LaneId)
            .collect();
        if !newest.is_majority(&have) {
            return None;
        }
        Some(FillTicket {
            c: Tick(0),
            epoch: Epoch(0),
            catalog,
            generation: 0,
            lanes: Some(tickets.into()),
        })
    }

    pub(crate) fn quorum_complete_fill(
        &self,
        t: FillTicket,
        tokens: Vec<Token>,
        classes: ClassSet,
    ) -> Option<Entry> {
        let tickets = t.lanes.clone()?;
        let mut entries: Vec<Option<Entry>> = vec![None; MAX_LANES];
        for (i, l) in self.lane_states() {
            if let Some(Some(t)) = tickets.get(i) {
                entries[i] = l.complete_fill(t.clone(), tokens.clone(), classes);
            }
        }
        let have: Vec<LaneId> = (0..MAX_LANES)
            .filter(|i| entries[*i].is_some())
            .map(|i| i as LaneId)
            .collect();
        let (newest, _) = self.newest_config()?;
        if !newest.is_majority(&have) {
            return None;
        }
        let mut tokens = tokens;
        tokens.sort_unstable();
        tokens.dedup();
        Some(Entry {
            tokens,
            classes,
            c: Tick(0),
            epoch: Epoch(0),
            catalog: t.catalog,
            generation: Some(0),
            lanes: Some(entries.into()),
        })
    }

    /// The serve rule in every lane that counts with the lane's own entry (each at its own
    /// reading taken now, with the lane's target at that reading), then the configuration and
    /// the `k` of `CFG(V)` per lane (read after the checks), then the quorum rule.
    pub(crate) fn quorum_outcomes(
        &self,
        e: &Entry,
        check: impl Fn(&EdgeState, &Entry) -> (ServeDecision, Option<Tick>),
    ) -> Option<(LaneConfig, Option<LaneConfig>, Vec<LaneOutcome>)> {
        let entries = e.lanes.as_ref()?;
        let mut outcomes: Vec<LaneOutcome> = Vec::new();
        let lanes = self.lane_states();
        for (i, l) in &lanes {
            let (decision, target) = match entries.get(*i).cloned().flatten() {
                Some(en) if Self::lane_known(l) => {
                    let (d, t) = check(l, &en);
                    (Some(d), t)
                }
                _ => (None, None),
            };
            outcomes.push(LaneOutcome {
                lane: *i as LaneId,
                decision,
                target,
                cfg_k: None,
            });
        }
        let (newest, previous) = self.newest_config()?;
        for (o, (_, l)) in outcomes.iter_mut().zip(&lanes) {
            o.cfg_k = l
                .notices
                .lock()
                .expect("notices")
                .cfg_k
                .get(&newest.version)
                .copied();
        }
        Some((newest, previous, outcomes))
    }

    /// The serve rule in every lane, then the quorum.
    pub(crate) fn quorum_check(&self, e: &Entry) -> ServeDecision {
        self.quorum_check_at(e, pressagio_core::clock::Clock::read(&self.clock))
    }

    /// [`Self::quorum_check`] at one local reading `t0` for every lane (a read that waits keeps
    /// the reading taken when it arrived).
    pub(crate) fn quorum_check_at(
        &self,
        e: &Entry,
        t0: pressagio_core::clock::ClockReading,
    ) -> ServeDecision {
        match self.quorum_outcomes(e, |l, en| l.check_at(en, t0)) {
            Some((newest, previous, outcomes)) => pressagio_core::quorum::edge_decide_membership(
                &newest,
                previous.as_ref(),
                &outcomes,
            ),
            None => ServeDecision::Miss(MissReason::Context),
        }
    }

    /// Quorum mode: may `e` be answered as a draft? A hit if the quorum passes now; a draft if
    /// a quorum could pass by waiting (only `closed` is short in its lanes). Every
    /// draft is verified later ([`Self::quorum_certify`]).
    pub(crate) fn quorum_check_draft(&self, e: &Entry) -> DraftDecision {
        let Some((newest, previous, outcomes)) =
            self.quorum_outcomes(e, |l, en| l.check_with_target(en))
        else {
            return DraftDecision::Miss(MissReason::Context);
        };
        match pressagio_core::quorum::edge_decide_membership(&newest, previous.as_ref(), &outcomes)
        {
            ServeDecision::Hit { .. } => return DraftDecision::Hit,
            ServeDecision::Miss(r) => return DraftDecision::Miss(r),
            ServeDecision::Wait { .. } => {}
        }
        // The lanes that wait must not have a token touched after `c` (checked against the
        // current table), as for one Sequencer.
        let entries = e.lanes.as_ref().expect("checked");
        let drafts: Vec<LaneOutcome> = self
            .lane_states()
            .into_iter()
            .zip(outcomes)
            .map(|((i, l), mut o)| {
                if let Some(Some(en)) = entries.get(i)
                    && matches!(o.decision, Some(ServeDecision::Wait { .. }))
                    && l.check_draft(en) != DraftDecision::Draft
                {
                    o.decision = Some(ServeDecision::Miss(MissReason::Touched));
                }
                o
            })
            .collect();
        match pressagio_core::quorum::edge_decide_membership(&newest, previous.as_ref(), &drafts) {
            ServeDecision::Wait { .. } | ServeDecision::Hit { .. } => DraftDecision::Draft,
            ServeDecision::Miss(r) => DraftDecision::Miss(r),
        }
    }

    /// Draft verification in quorum mode, at the local reading `t0` (taken when the
    /// verification started): every entry must pass the serve rule at `t0` in a quorum accepted
    /// by the joint-quorum rule.
    /// `None`: not yet decidable (some lane must still reach its target).
    pub(crate) fn quorum_certify(
        &self,
        entries: &[Entry],
        t0: pressagio_core::clock::ClockReading,
    ) -> pressagio_core::edge::Certify {
        use pressagio_core::edge::Certify;
        let mut wait = false;
        for e in entries {
            let Some((newest, previous, outcomes)) = self.quorum_outcomes(e, |l, en| {
                // Validation of an entry possibly filled elsewhere: `c >= floor` alone.
                let mut en = en.clone();
                en.generation = None;
                l.check_at(&en, t0)
            }) else {
                return Certify::Fail;
            };
            match pressagio_core::quorum::edge_decide_membership(
                &newest,
                previous.as_ref(),
                &outcomes,
            ) {
                ServeDecision::Hit { .. } => {}
                ServeDecision::Wait { .. } => wait = true,
                ServeDecision::Miss(_) => return Certify::Fail,
            }
        }
        if wait { Certify::Wait } else { Certify::Ok }
    }
}
