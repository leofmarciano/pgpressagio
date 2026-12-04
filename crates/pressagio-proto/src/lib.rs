//! Wire encoding of the Sequencer stream and of the control messages around it.
//!
//! A frame on the wire: `u32 length` (of everything after it) · `u8 kind` · fields (big-endian)
//! · `u32 crc32` (IEEE, over kind and fields). A frame with a bad length, kind or checksum is a
//! decoding error, which the subscriber treats exactly like a gap (reset and resubscribe).
//! Sequence numbers are carried inside every frame; gap detection is in
//! `pressagio_core::edge::Edge::on_frame`.

use pressagio_core::edge::{Entry, lane_certs, lane_entries};
use pressagio_core::frame::Frame;
use pressagio_core::quorum::{ConfigNotice, LaneMember};
use pressagio_core::token::Token;
use pressagio_core::types::{BackendId, ClassSet, Epoch, MAX_CLASSES, RegId, Tick};

const KIND_OMEN: u8 = 1;
const KIND_HEARTBEAT: u8 = 2;
const KIND_EPOCH: u8 = 3;
const KIND_EXCEPTION: u8 = 4;
const KIND_RESOLVED: u8 = 5;
const KIND_CONFIG: u8 = 6;

/// Most members of a configuration carried by a `Config` frame.
pub const MAX_LANE_MEMBERS: usize = pressagio_core::quorum::MAX_LANES;
/// Longest address list of one member.
pub const MAX_LANE_ADDRS: usize = 1024;

/// Largest footprint carried by one omen (the seal caps footprints far below this).
pub const MAX_TOKENS: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    BadLength,
    BadKind(u8),
    BadChecksum,
    TooManyTokens,
}

/// Append the encoding of `f` to `out`.
pub fn encode(f: &Frame, out: &mut Vec<u8>) {
    let start = out.len();
    out.extend_from_slice(&[0; 4]);
    match f {
        Frame::Omen {
            seq,
            id,
            k,
            classes,
            footprint,
        } => {
            out.push(KIND_OMEN);
            out.extend_from_slice(&seq.to_be_bytes());
            out.extend_from_slice(&id.0.to_be_bytes());
            out.extend_from_slice(&k.0.to_be_bytes());
            out.extend_from_slice(&classes.0.to_be_bytes());
            out.extend_from_slice(&(footprint.len() as u32).to_be_bytes());
            for t in footprint {
                out.extend_from_slice(&t.0.to_be_bytes());
            }
        }
        Frame::Heartbeat {
            seq,
            g,
            closed,
            class_closed,
            applied_through,
            horizon,
            catalog,
            wall,
        } => {
            out.push(KIND_HEARTBEAT);
            for v in [*seq, *g, closed.0, applied_through.0, horizon.0, *catalog] {
                out.extend_from_slice(&v.to_be_bytes());
            }
            out.extend_from_slice(&(class_closed.len() as u16).to_be_bytes());
            for c in class_closed {
                out.extend_from_slice(&c.0.to_be_bytes());
            }
            // Wall stamp (protocol v5): flag byte, then the stamp.
            match wall {
                None => out.push(0),
                Some(w) => {
                    out.push(1);
                    out.extend_from_slice(&w.to_be_bytes());
                }
            }
        }
        Frame::Exception {
            seq,
            id,
            block,
            footprint,
        } => {
            out.push(KIND_EXCEPTION);
            for v in [*seq, id.0, block.0] {
                out.extend_from_slice(&v.to_be_bytes());
            }
            out.extend_from_slice(&(footprint.len() as u32).to_be_bytes());
            for t in footprint {
                out.extend_from_slice(&t.0.to_be_bytes());
            }
        }
        Frame::Resolved { seq, id } => {
            out.push(KIND_RESOLVED);
            out.extend_from_slice(&seq.to_be_bytes());
            out.extend_from_slice(&id.0.to_be_bytes());
        }
        Frame::NewEpoch { seq, epoch } => {
            out.push(KIND_EPOCH);
            out.extend_from_slice(&seq.to_be_bytes());
            out.extend_from_slice(&epoch.0.to_be_bytes());
        }
        Frame::Config { seq, notice } => {
            out.push(KIND_CONFIG);
            out.extend_from_slice(&seq.to_be_bytes());
            put_notice(out, notice);
        }
    }
    let crc = crc32fast::hash(&out[start + 4..]);
    out.extend_from_slice(&crc.to_be_bytes());
    let len = (out.len() - start - 4) as u32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

/// `version · k · members (lane, addresses) · previous`.
fn put_notice(out: &mut Vec<u8>, n: &ConfigNotice) {
    out.extend_from_slice(&n.version.to_be_bytes());
    out.extend_from_slice(&n.k.0.to_be_bytes());
    out.extend_from_slice(&(n.members.len() as u16).to_be_bytes());
    for m in &n.members {
        out.extend_from_slice(&m.lane.to_be_bytes());
        put_str(out, &m.addrs);
    }
    out.extend_from_slice(&(n.previous.len() as u16).to_be_bytes());
    for l in &n.previous {
        out.extend_from_slice(&l.to_be_bytes());
    }
}

struct Cursor<'a>(&'a [u8]);

impl Cursor<'_> {
    fn u64(&mut self) -> Result<u64, DecodeError> {
        let (h, t) = self.0.split_at_checked(8).ok_or(DecodeError::BadLength)?;
        self.0 = t;
        Ok(u64::from_be_bytes(h.try_into().expect("8 bytes")))
    }
    fn u32(&mut self) -> Result<u32, DecodeError> {
        let (h, t) = self.0.split_at_checked(4).ok_or(DecodeError::BadLength)?;
        self.0 = t;
        Ok(u32::from_be_bytes(h.try_into().expect("4 bytes")))
    }
    fn u16(&mut self) -> Result<u16, DecodeError> {
        let (h, t) = self.0.split_at_checked(2).ok_or(DecodeError::BadLength)?;
        self.0 = t;
        Ok(u16::from_be_bytes(h.try_into().expect("2 bytes")))
    }
    fn tokens(&mut self) -> Result<Vec<Token>, DecodeError> {
        let n = self.u32()? as usize;
        if n > MAX_TOKENS {
            return Err(DecodeError::TooManyTokens);
        }
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(Token(self.u64()?));
        }
        Ok(v)
    }
}

/// Decode one frame from the front of `buf`. `Ok(None)`: incomplete, read more.
/// On success returns the frame and the number of bytes consumed.
pub fn decode(buf: &[u8]) -> Result<Option<(Frame, usize)>, DecodeError> {
    let Some(len) = buf.get(..4) else {
        return Ok(None);
    };
    let len = u32::from_be_bytes(len.try_into().expect("4 bytes")) as usize;
    if !(1 + 4..=1 + 5 * 8 + 6 + 8 * MAX_TOKENS + 4 + 2 + 8 * MAX_CLASSES).contains(&len) {
        return Err(DecodeError::BadLength);
    }
    let Some(body) = buf.get(4..4 + len) else {
        return Ok(None);
    };
    let (payload, crc) = body.split_at(len - 4);
    if crc32fast::hash(payload) != u32::from_be_bytes(crc.try_into().expect("4 bytes")) {
        return Err(DecodeError::BadChecksum);
    }
    let kind = payload[0];
    let mut c = Cursor(&payload[1..]);
    let f = match kind {
        KIND_OMEN => {
            let seq = c.u64()?;
            let id = RegId(c.u64()?);
            let k = Tick(c.u64()?);
            let classes = ClassSet(c.u16()?);
            let footprint = c.tokens()?;
            Frame::Omen {
                seq,
                id,
                k,
                classes,
                footprint,
            }
        }
        KIND_HEARTBEAT => {
            let seq = c.u64()?;
            let g = c.u64()?;
            let closed = Tick(c.u64()?);
            let applied_through = Tick(c.u64()?);
            let horizon = Tick(c.u64()?);
            let catalog = c.u64()?;
            let n = c.u16()? as usize;
            if n > MAX_CLASSES {
                return Err(DecodeError::BadLength);
            }
            let mut class_closed = Vec::with_capacity(n);
            for _ in 0..n {
                class_closed.push(Tick(c.u64()?));
            }
            let wall = match c.u8()? {
                0 => None,
                1 => Some(c.u64()?),
                _ => return Err(DecodeError::BadLength),
            };
            Frame::Heartbeat {
                seq,
                g,
                closed,
                class_closed,
                applied_through,
                horizon,
                catalog,
                wall,
            }
        }
        KIND_EXCEPTION => Frame::Exception {
            seq: c.u64()?,
            id: RegId(c.u64()?),
            block: Tick(c.u64()?),
            footprint: c.tokens()?,
        },
        KIND_RESOLVED => Frame::Resolved {
            seq: c.u64()?,
            id: RegId(c.u64()?),
        },
        KIND_EPOCH => Frame::NewEpoch {
            seq: c.u64()?,
            epoch: Epoch(c.u64()?),
        },
        KIND_CONFIG => Frame::Config {
            seq: c.u64()?,
            notice: c.notice()?,
        },
        k => return Err(DecodeError::BadKind(k)),
    };
    if !c.0.is_empty() {
        return Err(DecodeError::BadLength);
    }
    Ok(Some((f, 4 + len)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples() -> Vec<Frame> {
        vec![
            Frame::Omen {
                seq: 1,
                id: RegId(9),
                k: Tick(1234),
                classes: ClassSet(0b101),
                footprint: vec![Token::all(), Token::table(3)],
            },
            Frame::Heartbeat {
                seq: 2,
                g: 99_000,
                closed: Tick(10),
                applied_through: Tick(9),
                horizon: Tick(14),
                catalog: 3,
                class_closed: vec![Tick(10), Tick(20)],
                wall: None,
            },
            Frame::Heartbeat {
                seq: 6,
                g: 99_500,
                closed: Tick(10),
                applied_through: Tick(9),
                horizon: Tick(14),
                catalog: 3,
                class_closed: vec![Tick(10)],
                wall: Some(1_764_000_000_123_456_789),
            },
            Frame::Exception {
                seq: 4,
                id: RegId(9),
                block: Tick(99),
                footprint: vec![Token::table(1)],
            },
            Frame::Resolved {
                seq: 5,
                id: RegId(9),
            },
            Frame::NewEpoch {
                seq: 3,
                epoch: Epoch(7),
            },
            Frame::Config {
                seq: 6,
                notice: ConfigNotice {
                    version: 3,
                    members: vec![LaneMember {
                        lane: 4,
                        addrs: "a:1".into(),
                    }],
                    previous: vec![1, 2, 4],
                    k: Tick(9),
                },
            },
        ]
    }

    #[test]
    fn roundtrip_and_partial() {
        let mut buf = Vec::new();
        for f in samples() {
            encode(&f, &mut buf);
        }
        let mut at = 0;
        for f in samples() {
            for cut in at..at + 4 {
                assert_eq!(decode(&buf[at..cut]), Ok(None));
            }
            let (g, n) = decode(&buf[at..]).unwrap().unwrap();
            assert_eq!(g, f);
            at += n;
        }
        assert_eq!(at, buf.len());
    }

    #[test]
    fn corruption_is_detected() {
        let mut buf = Vec::new();
        encode(&samples()[0], &mut buf);
        for i in 4..buf.len() {
            let mut b = buf.clone();
            b[i] ^= 0x01;
            assert!(decode(&b).is_err(), "flip at byte {i} went unnoticed");
        }
    }
}

/// Messages of the stream connection besides frames: handshake, time pings and the
/// `ANALYZE` RPC. Same envelope and checksum as frames.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Msg {
    Frame(Frame),
    /// Edge → Gate: subscribe.
    Hello {
        version: u32,
    },
    /// Pod of a node agent → Gate: no frames (the agent has them), only pings, `ANALYZE`
    /// and slack reports. No `Welcome` follows.
    HelloControl {
        version: u32,
    },
    /// Sequencer (or Relay) → subscriber: the first frame sent after this has sequence number
    /// `next_seq`. `stream_id` identifies the Sequencer stream (random per Sequencer process):
    /// sequence numbers of two subscriptions are comparable only within one stream id, and
    /// every hop forwards the same frames with the same numbers.
    Welcome {
        epoch: Epoch,
        next_seq: u64,
        tau: u64,
        gate_id: u32,
        stream_id: u64,
    },
    /// Edge → Gate: time ping.
    Ping {
        nonce: u64,
    },
    /// Gate → Edge: `g` was read after the ping arrived.
    Pong {
        nonce: u64,
        g: u64,
    },
    /// Edge → Gate.
    Analyze {
        id: u64,
        sql: String,
        param_types: Vec<u32>,
        search_path: String,
    },
    /// Gate → Edge: one relation per table of the query, in `FROM` order. `Err` carries the
    /// reason the query is not cacheable.
    AnalyzeReply {
        id: u64,
        result: Result<Vec<Relation>, String>,
    },
    /// Edge → Gate: slack `closed_c − target` (ticks) of the reads of entries of lead
    /// class `class` checked since the last report; `counts[i]` reads had slack
    /// `i − SLACK_RANGE` (clamped at both ends). `eps_ns` is the round trip of the ping the
    /// Edge's time bound is anchored on: `U_E − g ≤ eps_ns·(1 + ρ)` right after it, the
    /// measured `ε` (0 when unknown).
    Slack {
        class: u16,
        eps_ns: u64,
        counts: Vec<u64>,
    },
    /// Draft Edge → certifier ("validate since `c`"): are these entries still current at the
    /// certifier's clock reading after arrival? Never sent to a Gate.
    Validate {
        id: u64,
        epoch: Epoch,
        items: Vec<ValidateItem>,
    },
    /// Certifier → draft Edge.
    ValidateReply {
        id: u64,
        ok: bool,
    },
    /// Gate → Sequencer (separate Sequencer): open the registration link.
    GateHello {
        version: u32,
    },
    /// Sequencer → Gate: accepted; `gate_id` is the owner id of this link's omens and `epoch`
    /// the Sequencer's epoch. Not sent by a standby.
    GateWelcome {
        epoch: Epoch,
        gate_id: u32,
    },
    /// Gate → Sequencer: register one footprint. `xid` = transaction id for the tripwire
    /// (0 = none).
    Register {
        req: u64,
        backend: BackendId,
        xid: u64,
        footprint: Vec<Token>,
    },
    /// Sequencer → Gate: `Ok((epoch, id))` or the error (`SeqError` as text).
    Registered {
        req: u64,
        result: Result<(Epoch, RegId), String>,
    },
    /// Sequencer → Gate: the omen may be committed.
    Release {
        epoch: Epoch,
        id: RegId,
    },
    /// Gate → Sequencer: the commit ended (or its backend is gone). `all`: the footprint was
    /// `{ALL}` (the catalog counter rises).
    Resolve {
        epoch: Epoch,
        id: RegId,
        all: bool,
    },
    /// Gate → Sequencer: tripwire window of a coarse group (WAL position after its release).
    CoarseOpen {
        key: u64,
        lsn: u64,
    },
    /// Sequencer → Gate: the epoch changed (forced epoch change); registrations of older
    /// epochs are gone.
    GateEpoch {
        epoch: Epoch,
    },
    /// Announcer → subscriber, right after `WELCOME`: the newest configuration the lane
    /// announced before the subscriber's first frame (`k = 0`: announced since this
    /// incarnation started, after the drain of that configuration).
    LaneConfig {
        notice: ConfigNotice,
    },
    /// Coordinator → announcer (replacement step 3, on a Gate link): register `CFG(V)` (`{ALL}`)
    /// and append `Config(V, members, k)` right after it. Answered with `REGISTERED`, then
    /// `RELEASE`, like `REGISTER`; `notice.k` is ignored.
    RegisterConfig {
        req: u64,
        notice: ConfigNotice,
    },
    /// Coordinator → announcer (replacement step 2, the drain): answer `DRAINED` once every
    /// omen pending when this arrived is resolved (or its epoch is over: the epoch fence in the
    /// lane ended them).
    Drain {
        req: u64,
    },
    Drained {
        req: u64,
    },
}

/// One draft read to validate: the entry's certificate `(T, c)` and its context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidateItem {
    pub c: Tick,
    pub catalog: u64,
    pub classes: ClassSet,
    pub tokens: Vec<Token>,
    /// With a quorum of announcers: the certificate of each lane (`c` and `catalog` above are
    /// then unused). Empty with one Sequencer.
    pub lanes: Vec<LaneCert>,
}

/// One lane's certificate of a draft read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneCert {
    pub lane: u64,
    pub epoch: Epoch,
    pub c: Tick,
    pub catalog: u64,
}

impl ValidateItem {
    /// The certificate of `e`.
    pub fn of(e: &Entry) -> ValidateItem {
        ValidateItem {
            c: e.c,
            catalog: e.catalog,
            classes: e.classes,
            tokens: e.tokens.clone(),
            lanes: lane_certs(e)
                .into_iter()
                .map(|(lane, epoch, c, catalog)| LaneCert {
                    lane,
                    epoch,
                    c,
                    catalog,
                })
                .collect(),
        }
    }

    /// The entry this certificate stands for, in `epoch` (imported: no generation).
    pub fn entry(&self, epoch: Epoch) -> Entry {
        Entry {
            tokens: self.tokens.clone(),
            classes: self.classes,
            c: self.c,
            epoch,
            catalog: self.catalog,
            generation: None,
            lanes: lane_entries(
                &self.tokens,
                self.classes,
                self.lanes.iter().map(|l| (l.lane, l.epoch, l.c, l.catalog)),
            ),
        }
    }
}

/// Most items in one `Validate`.
pub const MAX_VALIDATE_ITEMS: usize = 4096;

/// Slack histograms cover `-SLACK_RANGE..=SLACK_RANGE` ticks.
pub const SLACK_RANGE: i64 = 64;
pub const SLACK_BUCKETS: usize = 2 * SLACK_RANGE as usize + 1;

pub fn slack_bucket(slack: i64) -> usize {
    (slack.clamp(-SLACK_RANGE, SLACK_RANGE) + SLACK_RANGE) as usize
}

/// The relation of a cacheable query, as resolved by the Gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub root_id: u32,
    pub catalog: u64,
    /// Lead class of the table in the Gate's class map of `catalog`.
    pub class: u16,
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    pub is_pk: bool,
    pub tracked: bool,
    pub deterministic: bool,
    /// Range column (dyadic tokens).
    pub range: bool,
}

/// 2: several relations per `ANALYZE` reply, range columns, slack reports.
/// 3: per-class `closed`, `EXC`/`RES` (exceptions), relation classes, validation.
/// 5: heartbeats carry the wall-clock stamp.
/// 6: lane configurations: `Config` frames, `LANE_CONFIG`, `REGISTER_CONFIG`, `DRAIN`.
pub const PROTOCOL_VERSION: u32 = 6;

const KIND_HELLO: u8 = 10;
const KIND_WELCOME: u8 = 11;
const KIND_PING: u8 = 12;
const KIND_PONG: u8 = 13;
const KIND_ANALYZE: u8 = 14;
const KIND_ANALYZE_REPLY: u8 = 15;
const KIND_SLACK: u8 = 16;
const KIND_HELLO_CONTROL: u8 = 17;
const KIND_VALIDATE: u8 = 18;
const KIND_VALIDATE_REPLY: u8 = 19;
const KIND_GATE_HELLO: u8 = 20;
const KIND_GATE_WELCOME: u8 = 21;
const KIND_REGISTER: u8 = 22;
const KIND_REGISTERED: u8 = 23;
const KIND_RELEASE: u8 = 24;
const KIND_RESOLVE: u8 = 25;
const KIND_COARSE_OPEN: u8 = 26;
const KIND_GATE_EPOCH: u8 = 27;
const KIND_LANE_CONFIG: u8 = 28;
const KIND_REGISTER_CONFIG: u8 = 29;
const KIND_DRAIN: u8 = 30;
const KIND_DRAINED: u8 = 31;

pub const MAX_MSG: usize = 1 << 20;

fn put_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

/// Encode a message (frames use [`encode`]).
pub fn encode_msg(m: &Msg, out: &mut Vec<u8>) {
    if let Msg::Frame(f) = m {
        return encode(f, out);
    }
    let start = out.len();
    out.extend_from_slice(&[0; 4]);
    match m {
        Msg::Frame(_) => unreachable!(),
        Msg::Hello { version } => {
            out.push(KIND_HELLO);
            out.extend_from_slice(&version.to_be_bytes());
        }
        Msg::HelloControl { version } => {
            out.push(KIND_HELLO_CONTROL);
            out.extend_from_slice(&version.to_be_bytes());
        }
        Msg::Welcome {
            epoch,
            next_seq,
            tau,
            gate_id,
            stream_id,
        } => {
            out.push(KIND_WELCOME);
            for v in [epoch.0, *next_seq, *tau] {
                out.extend_from_slice(&v.to_be_bytes());
            }
            out.extend_from_slice(&gate_id.to_be_bytes());
            out.extend_from_slice(&stream_id.to_be_bytes());
        }
        Msg::GateHello { version } => {
            out.push(KIND_GATE_HELLO);
            out.extend_from_slice(&version.to_be_bytes());
        }
        Msg::GateWelcome { epoch, gate_id } => {
            out.push(KIND_GATE_WELCOME);
            out.extend_from_slice(&epoch.0.to_be_bytes());
            out.extend_from_slice(&gate_id.to_be_bytes());
        }
        Msg::Register {
            req,
            backend,
            xid,
            footprint,
        } => {
            out.push(KIND_REGISTER);
            out.extend_from_slice(&req.to_be_bytes());
            out.extend_from_slice(&backend.pid.to_be_bytes());
            out.extend_from_slice(&backend.backend_start.to_be_bytes());
            out.extend_from_slice(&xid.to_be_bytes());
            out.extend_from_slice(&(footprint.len() as u32).to_be_bytes());
            for t in footprint {
                out.extend_from_slice(&t.0.to_be_bytes());
            }
        }
        Msg::Registered { req, result } => {
            out.push(KIND_REGISTERED);
            out.extend_from_slice(&req.to_be_bytes());
            match result {
                Ok((e, id)) => {
                    out.push(1);
                    out.extend_from_slice(&e.0.to_be_bytes());
                    out.extend_from_slice(&id.0.to_be_bytes());
                }
                Err(why) => {
                    out.push(0);
                    put_str(out, why);
                }
            }
        }
        Msg::Release { epoch, id } => {
            out.push(KIND_RELEASE);
            out.extend_from_slice(&epoch.0.to_be_bytes());
            out.extend_from_slice(&id.0.to_be_bytes());
        }
        Msg::Resolve { epoch, id, all } => {
            out.push(KIND_RESOLVE);
            out.extend_from_slice(&epoch.0.to_be_bytes());
            out.extend_from_slice(&id.0.to_be_bytes());
            out.push(*all as u8);
        }
        Msg::CoarseOpen { key, lsn } => {
            out.push(KIND_COARSE_OPEN);
            out.extend_from_slice(&key.to_be_bytes());
            out.extend_from_slice(&lsn.to_be_bytes());
        }
        Msg::GateEpoch { epoch } => {
            out.push(KIND_GATE_EPOCH);
            out.extend_from_slice(&epoch.0.to_be_bytes());
        }
        Msg::LaneConfig { notice } => {
            out.push(KIND_LANE_CONFIG);
            put_notice(out, notice);
        }
        Msg::RegisterConfig { req, notice } => {
            out.push(KIND_REGISTER_CONFIG);
            out.extend_from_slice(&req.to_be_bytes());
            put_notice(out, notice);
        }
        Msg::Drain { req } => {
            out.push(KIND_DRAIN);
            out.extend_from_slice(&req.to_be_bytes());
        }
        Msg::Drained { req } => {
            out.push(KIND_DRAINED);
            out.extend_from_slice(&req.to_be_bytes());
        }
        Msg::Ping { nonce } => {
            out.push(KIND_PING);
            out.extend_from_slice(&nonce.to_be_bytes());
        }
        Msg::Pong { nonce, g } => {
            out.push(KIND_PONG);
            out.extend_from_slice(&nonce.to_be_bytes());
            out.extend_from_slice(&g.to_be_bytes());
        }
        Msg::Analyze {
            id,
            sql,
            param_types,
            search_path,
        } => {
            out.push(KIND_ANALYZE);
            out.extend_from_slice(&id.to_be_bytes());
            put_str(out, sql);
            out.extend_from_slice(&(param_types.len() as u32).to_be_bytes());
            for t in param_types {
                out.extend_from_slice(&t.to_be_bytes());
            }
            put_str(out, search_path);
        }
        Msg::Slack {
            class,
            eps_ns,
            counts,
        } => {
            out.push(KIND_SLACK);
            out.extend_from_slice(&class.to_be_bytes());
            out.extend_from_slice(&eps_ns.to_be_bytes());
            out.extend_from_slice(&(counts.len() as u32).to_be_bytes());
            for c in counts {
                out.extend_from_slice(&c.to_be_bytes());
            }
        }
        Msg::Validate { id, epoch, items } => {
            out.push(KIND_VALIDATE);
            out.extend_from_slice(&id.to_be_bytes());
            out.extend_from_slice(&epoch.0.to_be_bytes());
            out.extend_from_slice(&(items.len() as u32).to_be_bytes());
            for it in items {
                out.extend_from_slice(&it.c.0.to_be_bytes());
                out.extend_from_slice(&it.catalog.to_be_bytes());
                out.extend_from_slice(&it.classes.0.to_be_bytes());
                out.extend_from_slice(&(it.tokens.len() as u32).to_be_bytes());
                for t in &it.tokens {
                    out.extend_from_slice(&t.0.to_be_bytes());
                }
                out.push(it.lanes.len().min(MAX_LANE_MEMBERS) as u8);
                for l in it.lanes.iter().take(MAX_LANE_MEMBERS) {
                    out.extend_from_slice(&l.lane.to_be_bytes());
                    out.extend_from_slice(&l.epoch.0.to_be_bytes());
                    out.extend_from_slice(&l.c.0.to_be_bytes());
                    out.extend_from_slice(&l.catalog.to_be_bytes());
                }
            }
        }
        Msg::ValidateReply { id, ok } => {
            out.push(KIND_VALIDATE_REPLY);
            out.extend_from_slice(&id.to_be_bytes());
            out.push(*ok as u8);
        }
        Msg::AnalyzeReply { id, result } => {
            out.push(KIND_ANALYZE_REPLY);
            out.extend_from_slice(&id.to_be_bytes());
            match result {
                Err(e) => {
                    out.push(0);
                    put_str(out, e);
                }
                Ok(rels) => {
                    out.push(1);
                    out.extend_from_slice(&(rels.len() as u32).to_be_bytes());
                    for r in rels {
                        out.extend_from_slice(&r.root_id.to_be_bytes());
                        out.extend_from_slice(&r.catalog.to_be_bytes());
                        out.extend_from_slice(&r.class.to_be_bytes());
                        out.extend_from_slice(&(r.columns.len() as u32).to_be_bytes());
                        for c in &r.columns {
                            put_str(out, &c.name);
                            out.extend_from_slice(&c.type_oid.to_be_bytes());
                            out.push(
                                c.is_pk as u8
                                    | (c.tracked as u8) << 1
                                    | (c.deterministic as u8) << 2
                                    | (c.range as u8) << 3,
                            );
                        }
                    }
                }
            }
        }
    }
    let crc = crc32fast::hash(&out[start + 4..]);
    out.extend_from_slice(&crc.to_be_bytes());
    let len = (out.len() - start - 4) as u32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

impl Cursor<'_> {
    fn u8(&mut self) -> Result<u8, DecodeError> {
        let (h, t) = self.0.split_first().ok_or(DecodeError::BadLength)?;
        self.0 = t;
        Ok(*h)
    }
    fn string(&mut self) -> Result<String, DecodeError> {
        let n = self.u32()? as usize;
        let (h, t) = self.0.split_at_checked(n).ok_or(DecodeError::BadLength)?;
        self.0 = t;
        String::from_utf8(h.to_vec()).map_err(|_| DecodeError::BadLength)
    }
    fn notice(&mut self) -> Result<ConfigNotice, DecodeError> {
        let version = self.u64()?;
        let k = Tick(self.u64()?);
        let n = self.u16()? as usize;
        if n > MAX_LANE_MEMBERS {
            return Err(DecodeError::BadLength);
        }
        let mut members = Vec::with_capacity(n);
        for _ in 0..n {
            let lane = self.u64()?;
            let addrs = self.string()?;
            if addrs.len() > MAX_LANE_ADDRS {
                return Err(DecodeError::BadLength);
            }
            members.push(LaneMember { lane, addrs });
        }
        let n = self.u16()? as usize;
        if n > MAX_LANE_MEMBERS {
            return Err(DecodeError::BadLength);
        }
        let mut previous = Vec::with_capacity(n);
        for _ in 0..n {
            previous.push(self.u64()?);
        }
        Ok(ConfigNotice {
            version,
            members,
            previous,
            k,
        })
    }
}

/// Decode one message (frame or control) from the front of `buf`.
pub fn decode_msg(buf: &[u8]) -> Result<Option<(Msg, usize)>, DecodeError> {
    let Some(len) = buf.get(..4) else {
        return Ok(None);
    };
    let len = u32::from_be_bytes(len.try_into().expect("4 bytes")) as usize;
    let Some(&kind) = buf.get(4) else {
        return Ok(None);
    };
    if matches!(
        kind,
        KIND_OMEN | KIND_HEARTBEAT | KIND_EPOCH | KIND_EXCEPTION | KIND_RESOLVED | KIND_CONFIG
    ) {
        return Ok(decode(buf)?.map(|(f, n)| (Msg::Frame(f), n)));
    }
    if !(1 + 4..=MAX_MSG).contains(&len) {
        return Err(DecodeError::BadLength);
    }
    let Some(body) = buf.get(4..4 + len) else {
        return Ok(None);
    };
    let (payload, crc) = body.split_at(len - 4);
    if crc32fast::hash(payload) != u32::from_be_bytes(crc.try_into().expect("4 bytes")) {
        return Err(DecodeError::BadChecksum);
    }
    let mut c = Cursor(&payload[1..]);
    let m = match kind {
        KIND_HELLO => Msg::Hello { version: c.u32()? },
        KIND_HELLO_CONTROL => Msg::HelloControl { version: c.u32()? },
        KIND_WELCOME => Msg::Welcome {
            epoch: Epoch(c.u64()?),
            next_seq: c.u64()?,
            tau: c.u64()?,
            gate_id: c.u32()?,
            stream_id: c.u64()?,
        },
        KIND_GATE_HELLO => Msg::GateHello { version: c.u32()? },
        KIND_GATE_WELCOME => Msg::GateWelcome {
            epoch: Epoch(c.u64()?),
            gate_id: c.u32()?,
        },
        KIND_REGISTER => {
            let req = c.u64()?;
            let backend = BackendId {
                pid: c.u32()?,
                backend_start: c.u64()?,
            };
            let xid = c.u64()?;
            let n = c.u32()? as usize;
            if n > MAX_TOKENS {
                return Err(DecodeError::BadLength);
            }
            let mut footprint = Vec::with_capacity(n);
            for _ in 0..n {
                footprint.push(Token(c.u64()?));
            }
            Msg::Register {
                req,
                backend,
                xid,
                footprint,
            }
        }
        KIND_REGISTERED => {
            let req = c.u64()?;
            let result = match c.u8()? {
                1 => Ok((Epoch(c.u64()?), RegId(c.u64()?))),
                0 => Err(c.string()?),
                _ => return Err(DecodeError::BadLength),
            };
            Msg::Registered { req, result }
        }
        KIND_RELEASE => Msg::Release {
            epoch: Epoch(c.u64()?),
            id: RegId(c.u64()?),
        },
        KIND_RESOLVE => Msg::Resolve {
            epoch: Epoch(c.u64()?),
            id: RegId(c.u64()?),
            all: c.u8()? != 0,
        },
        KIND_COARSE_OPEN => Msg::CoarseOpen {
            key: c.u64()?,
            lsn: c.u64()?,
        },
        KIND_GATE_EPOCH => Msg::GateEpoch {
            epoch: Epoch(c.u64()?),
        },
        KIND_LANE_CONFIG => Msg::LaneConfig {
            notice: c.notice()?,
        },
        KIND_REGISTER_CONFIG => Msg::RegisterConfig {
            req: c.u64()?,
            notice: c.notice()?,
        },
        KIND_DRAIN => Msg::Drain { req: c.u64()? },
        KIND_DRAINED => Msg::Drained { req: c.u64()? },
        KIND_PING => Msg::Ping { nonce: c.u64()? },
        KIND_PONG => Msg::Pong {
            nonce: c.u64()?,
            g: c.u64()?,
        },
        KIND_ANALYZE => {
            let id = c.u64()?;
            let sql = c.string()?;
            let n = c.u32()? as usize;
            if n > 65535 {
                return Err(DecodeError::BadLength);
            }
            let mut param_types = Vec::with_capacity(n);
            for _ in 0..n {
                param_types.push(c.u32()?);
            }
            Msg::Analyze {
                id,
                sql,
                param_types,
                search_path: c.string()?,
            }
        }
        KIND_SLACK => {
            let class = c.u16()?;
            let eps_ns = c.u64()?;
            let n = c.u32()? as usize;
            if n != SLACK_BUCKETS {
                return Err(DecodeError::BadLength);
            }
            let mut counts = Vec::with_capacity(n);
            for _ in 0..n {
                counts.push(c.u64()?);
            }
            Msg::Slack {
                class,
                eps_ns,
                counts,
            }
        }
        KIND_VALIDATE => {
            let id = c.u64()?;
            let epoch = Epoch(c.u64()?);
            let n = c.u32()? as usize;
            if n > MAX_VALIDATE_ITEMS {
                return Err(DecodeError::BadLength);
            }
            let mut items = Vec::with_capacity(n.min(256));
            for _ in 0..n {
                let (tick, catalog, classes, tokens) =
                    (Tick(c.u64()?), c.u64()?, ClassSet(c.u16()?), c.tokens()?);
                let n_lanes = c.u8()? as usize;
                if n_lanes > MAX_LANE_MEMBERS {
                    return Err(DecodeError::BadLength);
                }
                let mut lanes = Vec::with_capacity(n_lanes);
                for _ in 0..n_lanes {
                    lanes.push(LaneCert {
                        lane: c.u64()?,
                        epoch: Epoch(c.u64()?),
                        c: Tick(c.u64()?),
                        catalog: c.u64()?,
                    });
                }
                items.push(ValidateItem {
                    c: tick,
                    catalog,
                    classes,
                    tokens,
                    lanes,
                });
            }
            Msg::Validate { id, epoch, items }
        }
        KIND_VALIDATE_REPLY => Msg::ValidateReply {
            id: c.u64()?,
            ok: c.u8()? != 0,
        },
        KIND_ANALYZE_REPLY => {
            let id = c.u64()?;
            let result = match c.u8()? {
                0 => Err(c.string()?),
                1 => {
                    let nrel = c.u32()? as usize;
                    if nrel > 64 {
                        return Err(DecodeError::BadLength);
                    }
                    let mut rels = Vec::with_capacity(nrel);
                    for _ in 0..nrel {
                        let root_id = c.u32()?;
                        let catalog = c.u64()?;
                        let class = c.u16()?;
                        let n = c.u32()? as usize;
                        if n > 1600 {
                            return Err(DecodeError::BadLength);
                        }
                        let mut columns = Vec::with_capacity(n);
                        for _ in 0..n {
                            let name = c.string()?;
                            let type_oid = c.u32()?;
                            let flags = c.u8()?;
                            columns.push(Column {
                                name,
                                type_oid,
                                is_pk: flags & 1 != 0,
                                tracked: flags & 2 != 0,
                                deterministic: flags & 4 != 0,
                                range: flags & 8 != 0,
                            });
                        }
                        rels.push(Relation {
                            root_id,
                            class,
                            catalog,
                            columns,
                        });
                    }
                    Ok(rels)
                }
                k => return Err(DecodeError::BadKind(k)),
            };
            Msg::AnalyzeReply { id, result }
        }
        k => return Err(DecodeError::BadKind(k)),
    };
    if !c.0.is_empty() {
        return Err(DecodeError::BadLength);
    }
    Ok(Some((m, 4 + len)))
}

#[cfg(test)]
mod msg_tests {
    use super::*;

    fn sample_notice() -> ConfigNotice {
        ConfigNotice {
            version: 2,
            members: vec![
                LaneMember {
                    lane: 0,
                    addrs: String::new(),
                },
                LaneMember {
                    lane: 3,
                    addrs: "127.0.0.1:7535,127.0.0.1:7536".into(),
                },
            ],
            previous: vec![0, 1, 2],
            k: Tick(77),
        }
    }

    #[test]
    fn control_roundtrip() {
        let msgs = vec![
            Msg::Hello { version: 1 },
            Msg::HelloControl { version: 2 },
            Msg::Welcome {
                epoch: Epoch(3),
                next_seq: 99,
                tau: 1_000_000,
                gate_id: 7,
                stream_id: 0xdead_beef,
            },
            Msg::GateHello { version: 4 },
            Msg::GateWelcome {
                epoch: Epoch(9),
                gate_id: 1001,
            },
            Msg::Register {
                req: 3,
                backend: BackendId {
                    pid: 42,
                    backend_start: 1_700_000_000_000_000,
                },
                xid: 77,
                footprint: vec![Token::all(), Token::table(5)],
            },
            Msg::Registered {
                req: 3,
                result: Ok((Epoch(9), RegId(11))),
            },
            Msg::Registered {
                req: 4,
                result: Err("LeaseExpired".into()),
            },
            Msg::Release {
                epoch: Epoch(9),
                id: RegId(11),
            },
            Msg::Resolve {
                epoch: Epoch(9),
                id: RegId(11),
                all: true,
            },
            Msg::CoarseOpen {
                key: 8,
                lsn: 0x16_B374_D848,
            },
            Msg::GateEpoch { epoch: Epoch(10) },
            Msg::Ping { nonce: 5 },
            Msg::Pong { nonce: 5, g: 123 },
            Msg::Analyze {
                id: 1,
                sql: "select 1".into(),
                param_types: vec![20, 25],
                search_path: "\"$user\", public".into(),
            },
            Msg::AnalyzeReply {
                id: 1,
                result: Err("not tracked".into()),
            },
            Msg::AnalyzeReply {
                id: 2,
                result: Ok(vec![
                    Relation {
                        root_id: 4,
                        class: 1,
                        catalog: 9,
                        columns: vec![Column {
                            name: "id".into(),
                            type_oid: 20,
                            is_pk: true,
                            tracked: false,
                            deterministic: true,
                            range: false,
                        }],
                    },
                    Relation {
                        root_id: 5,
                        class: 1,
                        catalog: 9,
                        columns: vec![Column {
                            name: "amount".into(),
                            type_oid: 20,
                            is_pk: false,
                            tracked: false,
                            deterministic: true,
                            range: true,
                        }],
                    },
                ]),
            },
            Msg::Frame(Frame::NewEpoch {
                seq: 1,
                epoch: Epoch(2),
            }),
            Msg::Slack {
                class: 3,
                eps_ns: 123_456,
                counts: (0..SLACK_BUCKETS as u64).collect(),
            },
            Msg::Validate {
                id: 5,
                epoch: Epoch(2),
                items: vec![ValidateItem {
                    c: Tick(40),
                    catalog: 3,
                    classes: ClassSet(0b10),
                    tokens: vec![Token::table(1), Token::pk(1, "7")],
                    lanes: vec![LaneCert {
                        lane: 3,
                        epoch: Epoch(2),
                        c: Tick(41),
                        catalog: 1,
                    }],
                }],
            },
            Msg::ValidateReply { id: 5, ok: true },
            Msg::LaneConfig {
                notice: sample_notice(),
            },
            Msg::RegisterConfig {
                req: 9,
                notice: sample_notice(),
            },
            Msg::Drain { req: 10 },
            Msg::Drained { req: 10 },
            Msg::Frame(Frame::Config {
                seq: 12,
                notice: sample_notice(),
            }),
        ];
        let mut buf = Vec::new();
        for m in &msgs {
            encode_msg(m, &mut buf);
        }
        let mut at = 0;
        for m in msgs {
            let (got, n) = decode_msg(&buf[at..]).unwrap().unwrap();
            assert_eq!(got, m);
            at += n;
        }
        assert_eq!(at, buf.len());
    }
}
