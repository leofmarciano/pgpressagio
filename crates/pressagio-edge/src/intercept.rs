//! Statements the Edge answers itself: `pressagio_draft()`, `pressagio_barrier()`,
//! `pressagio_commit()` (drafts), `pressagio_open($1)` and `pressagio_seal()` (backpack); and
//! the `/* prs_sid=… */` session mark, which is removed before keying.

use bytes::{BufMut, Bytes, BytesMut};
use pressagio_pgwire::Message;
use pressagio_pgwire::frontend::Frontend;
use pressagio_proxy::{Group, command_complete, ready};

/// Prefix of the session mark written by the SDK.
pub const SID_START: &str = "/* prs_sid=";
const SID_END: &str = " */";

/// `(sql without the leading session mark, the session id)`. Only a well-formed mark at the
/// very start counts (ids are `[A-Za-z0-9_-]{1,64}`); anything else is left untouched.
pub fn strip_sid(sql: &str) -> (&str, Option<&str>) {
    let Some(rest) = sql.strip_prefix(SID_START) else {
        return (sql, None);
    };
    let Some(end) = rest.find(SID_END) else {
        return (sql, None);
    };
    let id = &rest[..end];
    let ok = !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if !ok {
        return (sql, None);
    }
    let body = &rest[end + SID_END.len()..];
    (body.strip_prefix(' ').unwrap_or(body), Some(id))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Draft,
    Barrier,
    Commit,
    Open,
    Seal,
}

impl Command {
    pub fn column(self) -> &'static str {
        match self {
            Command::Draft => "pressagio_draft",
            Command::Barrier => "pressagio_barrier",
            Command::Commit => "pressagio_commit",
            Command::Open => "pressagio_open",
            Command::Seal => "pressagio_seal",
        }
    }
}

fn command_of(sql: &str) -> Option<(Command, usize)> {
    let s = sql.trim().trim_end_matches(';').trim_end();
    let lower = s.to_ascii_lowercase();
    let body = lower.strip_prefix("select")?;
    if !body.starts_with(char::is_whitespace) {
        return None;
    }
    let call: String = body.chars().filter(|c| !c.is_whitespace()).collect();
    Some(match call.as_str() {
        "pressagio_draft()" => (Command::Draft, 0),
        "pressagio_barrier()" => (Command::Barrier, 0),
        "pressagio_commit()" => (Command::Commit, 0),
        "pressagio_seal()" => (Command::Seal, 0),
        "pressagio_open($1)" => (Command::Open, 1),
        _ => return None,
    })
}

/// A necessary condition for [`command_of`] to match a statement whose text is inside `body`:
/// with whitespace removed and ASCII letters lowercased, the text contains `pressagio_`
/// (`command_of` lowercases, drops every whitespace character of the call and then needs one of
/// the `pressagio_*` calls). Bytes that are not UTF-8 pass (the decoder decides).
fn may_be_command(body: &[u8]) -> bool {
    const PAT: &[u8] = b"pressagio_";
    let Ok(s) = std::str::from_utf8(body) else {
        return true;
    };
    // `PAT` has no proper border (its only `p` is the first byte), so the naive scan that
    // restarts at the current character is exact.
    let mut i = 0;
    for c in s.chars().filter(|c| !c.is_whitespace()) {
        let c = c.to_ascii_lowercase();
        if c == PAT[i] as char {
            i += 1;
            if i == PAT.len() {
                return true;
            }
        } else {
            i = usize::from(c == 'p');
        }
    }
    false
}

/// An intercepted statement and how its reply must be shaped.
pub struct Intercepted {
    pub command: Command,
    pub sid: Option<String>,
    /// The text parameter of `pressagio_open($1)`.
    pub param: Option<Bytes>,
    /// Extended protocol: the frontend messages to answer one by one.
    msgs: Option<Vec<Frontend>>,
}

/// Is `g` one of the intercepted statements? Simple `Query`, or one `Parse`/`Bind`/
/// `Describe`/`Execute`/`Close` sequence ending with `Sync` (what drivers send for a
/// parameterized query).
pub fn intercepted(g: &Group) -> Option<Intercepted> {
    // Cheap rejection of ordinary statements (every one goes through here): an intercepted
    // statement is a simple `Query`, or an extended group with a `Parse`, whose SQL passes
    // [`may_be_command`].
    let maybe = match g {
        Group::Simple(m) => may_be_command(&m.body),
        Group::Extended { msgs, sync: true } => msgs
            .iter()
            .any(|m| m.tag == b'P' && may_be_command(&m.body)),
        _ => false,
    };
    if !maybe {
        return None;
    }
    match g {
        Group::Simple(m) => {
            let Ok(Frontend::Query { sql }) = Frontend::decode(m) else {
                return None;
            };
            let (body, sid) = strip_sid(&sql);
            let (command, nparams) = command_of(body)?;
            if nparams != 0 {
                return None;
            }
            Some(Intercepted {
                command,
                sid: sid.map(str::to_string),
                param: None,
                msgs: None,
            })
        }
        Group::Extended { msgs, sync: true } => {
            let mut decoded = Vec::with_capacity(msgs.len());
            let mut found: Option<(Command, Option<String>)> = None;
            let mut param = None;
            let mut executes = 0;
            for m in msgs {
                let f = Frontend::decode(m).ok()?;
                match &f {
                    Frontend::Parse { statement, sql, .. } => {
                        if !statement.is_empty() || found.is_some() {
                            return None;
                        }
                        let (body, sid) = strip_sid(sql);
                        let (c, n) = command_of(body)?;
                        found = Some((c, sid.map(str::to_string)));
                        if n == 0 {
                            param = Some(None);
                        }
                    }
                    Frontend::Bind {
                        portal,
                        statement,
                        param_formats,
                        params,
                        ..
                    } => {
                        if !portal.is_empty() || !statement.is_empty() {
                            return None;
                        }
                        let (c, _) = found.as_ref()?;
                        let want = usize::from(*c == Command::Open);
                        if params.len() != want || param_formats.iter().any(|f| *f != 0) {
                            return None;
                        }
                        param = Some(params.first().cloned().flatten());
                    }
                    Frontend::Describe { name, .. } if name.is_empty() => {}
                    Frontend::Execute { portal, .. } if portal.is_empty() => executes += 1,
                    Frontend::Close { name, .. } if name.is_empty() => {}
                    Frontend::Sync => {}
                    _ => return None,
                }
                decoded.push(f);
            }
            let (command, sid) = found?;
            if executes != 1 {
                return None;
            }
            Some(Intercepted {
                command,
                sid,
                param: param.flatten(),
                msgs: Some(decoded),
            })
        }
        _ => None,
    }
}

fn row_description(column: &str) -> Message {
    let mut b = BytesMut::new();
    b.put_i16(1);
    b.put_slice(column.as_bytes());
    b.put_u8(0);
    b.put_i32(0); // table oid
    b.put_i16(0); // attnum
    b.put_u32(25); // text
    b.put_i16(-1);
    b.put_i32(-1);
    b.put_i16(0); // text format
    Message::new(b'T', b.freeze())
}

fn data_row(value: &str) -> Message {
    let mut b = BytesMut::new();
    b.put_i16(1);
    b.put_i32(value.len() as i32);
    b.put_slice(value.as_bytes());
    Message::new(b'D', b.freeze())
}

impl Intercepted {
    /// The full reply: one row, one text column named after the function.
    pub fn reply(&self, value: &str, status: u8) -> Vec<Message> {
        let col = self.command.column();
        let mut out = Vec::new();
        match &self.msgs {
            None => {
                out.push(row_description(col));
                out.push(data_row(value));
                out.push(command_complete("SELECT 1"));
            }
            Some(msgs) => {
                for f in msgs {
                    match f {
                        Frontend::Parse { .. } => out.push(Message::new(b'1', Bytes::new())),
                        Frontend::Bind { .. } => out.push(Message::new(b'2', Bytes::new())),
                        Frontend::Describe { kind: b'S', .. } => {
                            let n = usize::from(self.command == Command::Open);
                            let mut b = BytesMut::new();
                            b.put_i16(n as i16);
                            for _ in 0..n {
                                b.put_u32(25);
                            }
                            out.push(Message::new(b't', b.freeze()));
                            out.push(row_description(col));
                        }
                        Frontend::Describe { .. } => out.push(row_description(col)),
                        Frontend::Execute { .. } => {
                            out.push(data_row(value));
                            out.push(command_complete("SELECT 1"));
                        }
                        Frontend::Close { .. } => out.push(Message::new(b'3', Bytes::new())),
                        _ => {}
                    }
                }
            }
        }
        out.push(ready(status));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sid_mark() {
        assert_eq!(
            strip_sid("/* prs_sid=ab_C-9 */ SELECT 1"),
            ("SELECT 1", Some("ab_C-9"))
        );
        assert_eq!(strip_sid("SELECT 1"), ("SELECT 1", None));
        // Malformed marks are not removed (the statement keys as written).
        assert_eq!(strip_sid("/* prs_sid=a b */ SELECT 1").1, None);
        assert_eq!(strip_sid("/* prs_sid= */ SELECT 1").1, None);
        assert_eq!(strip_sid("/* prs_sid=x").1, None);
        let long = format!("/* prs_sid={} */ SELECT 1", "a".repeat(65));
        assert_eq!(strip_sid(&long).1, None);
    }

    #[test]
    fn commands() {
        assert_eq!(
            command_of("SELECT pressagio_draft()"),
            Some((Command::Draft, 0))
        );
        assert_eq!(
            command_of(" select  pressagio_open( $1 ) ; "),
            Some((Command::Open, 1))
        );
        assert_eq!(command_of("SELECT pressagio_drafts()"), None);
        assert_eq!(command_of("SELECTpressagio_draft()"), None);
        assert_eq!(command_of("SELECT pressagio_draft(), 1"), None);
    }

    /// The cheap pre-check never rejects what `command_of` accepts.
    #[test]
    fn precheck_is_necessary() {
        for sql in [
            "SELECT pressagio_draft()",
            "select\tPRESSAGIO\n_Seal ( )",
            "SELECT pressa gio_barrier()",
            "SELECT\u{a0}ppressagio_commit()",
            " select  pressagio_open( $1 ) ; ",
            "/* prs_sid=ab */ SELECT pressagio_commit()",
        ] {
            let (body, _) = strip_sid(sql);
            if command_of(body).is_some() {
                assert!(may_be_command(sql.as_bytes()), "{sql}");
            }
        }
        assert!(may_be_command(b"SELECT pressagio _draft()"));
        assert!(!may_be_command(b"SELECT ver FROM kv WHERE id = $1"));
        assert!(!may_be_command(b"SELECT pressagio FROM t"));
    }
}
