//! The durable lane membership (`pressagio.lane_membership`, `pressagio.lane_config`,
//! `pressagio.announcer`), read by the announcers (the configuration they announce) and by the
//! Gates (the view their sessions release against). The coordinator that changes it is
//! `pressagio announcers replace` (`pressagio-cli`).

use std::collections::HashMap;

use pressagio_core::quorum::{ConfigNotice, LaneConfig, LaneId, LaneMember, Membership, Phase};
use pressagio_core::types::Tick;
use tokio_postgres::Client;

pub fn members(v: &[i32]) -> Vec<LaneId> {
    v.iter().map(|l| *l as LaneId).collect()
}

/// The current membership.
pub async fn load(c: &Client) -> Result<Membership, String> {
    let r = c
        .query_one(
            "SELECT m.seq, m.version, m.phase, c.members, p.members \
             FROM pressagio.lane_membership m \
             JOIN pressagio.lane_config c ON c.version = m.version \
             LEFT JOIN pressagio.lane_config p ON p.version = m.version - 1",
            &[],
        )
        .await
        .map_err(|e| format!("pressagio.lane_membership: {e}"))?;
    let version = r.get::<_, i64>(1) as u64;
    let phase: String = r.get(2);
    let phase = Phase::parse(&phase).ok_or_else(|| format!("unknown phase {phase:?}"))?;
    let previous = r
        .get::<_, Option<Vec<i32>>>(4)
        .map(|p| LaneConfig::new(version - 1, members(&p)));
    Ok(Membership {
        seq: r.get::<_, i64>(0) as u64,
        config: LaneConfig::new(version, members(&r.get::<_, Vec<i32>>(3))),
        previous,
        phase,
    })
}

/// The committed `seq` of the membership row (session setup reads it after taking the session
/// lock).
pub async fn seq(c: &Client) -> Result<u64, tokio_postgres::Error> {
    Ok(
        c.query_one("SELECT seq FROM pressagio.lane_membership", &[])
            .await?
            .get::<_, i64>(0) as u64,
    )
}

/// Where the lanes added by a change are reached (`pressagio.announcer`).
pub async fn addrs(c: &Client) -> Result<HashMap<LaneId, String>, tokio_postgres::Error> {
    Ok(c.query("SELECT lane, addrs FROM pressagio.announcer", &[])
        .await?
        .iter()
        .map(|r| (r.get::<_, i32>(0) as LaneId, r.get::<_, String>(1)))
        .collect())
}

/// The notice a lane incarnation that starts now announces (`k = 0`): the configuration of
/// [`Membership::announced_version`] and the one before it. Must be read before the
/// incarnation's first heartbeat.
pub async fn startup_notice(c: &Client) -> Result<ConfigNotice, String> {
    let m = load(c).await?;
    let v = m.announced_version();
    let rows = c
        .query(
            "SELECT version, members FROM pressagio.lane_config WHERE version IN ($1, $2)",
            &[&(v as i64), &(v as i64 - 1)],
        )
        .await
        .map_err(|e| format!("pressagio.lane_config: {e}"))?;
    let by_version: HashMap<u64, Vec<LaneId>> = rows
        .iter()
        .map(|r| (r.get::<_, i64>(0) as u64, members(&r.get::<_, Vec<i32>>(1))))
        .collect();
    let cfg = by_version
        .get(&v)
        .ok_or_else(|| format!("configuration {v} missing"))?;
    let addrs = addrs(c).await.map_err(|e| e.to_string())?;
    Ok(ConfigNotice {
        version: v,
        members: cfg
            .iter()
            .map(|l| LaneMember {
                lane: *l,
                addrs: addrs.get(l).cloned().unwrap_or_default(),
            })
            .collect(),
        previous: by_version
            .get(&(v.wrapping_sub(1)))
            .cloned()
            .unwrap_or_default(),
        k: Tick(0),
    })
}
