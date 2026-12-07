//! Predicted footprints of autocommit writes.
//!
//! An autocommit write waits, after it ran, for the release of its omen: about the lead. If the
//! Gate registers a predicted footprint `P` before sending the statement, the lead elapses while
//! the statement runs; at the seal the Gate registers only `F \ P` and waits for both omens
//! (the first-touch rule, with an early footprint chosen before the statement instead of read
//! after it). A prediction is never trusted: a wrong one costs what an unpredicted write costs
//! today, plus the invalidation of the tokens it named.
//!
//! The prediction is learned by observation, per prepared statement, without parsing or
//! catalog lookups: after a write, the Gate checks which bound parameter, rendered as the
//! capture trigger renders a key (`Token::pk`), gives a `PK(R, v)` token of the footprint. From
//! then on the statement predicts `{TABLE(R), PK(R, v)}` from that parameter, plus the last
//! footprint seen for the same key (which carries its tracked-column tokens). A statement that
//! shows no such parameter after a few writes, or whose predicted key is not written in more
//! than one write in twenty, stops predicting.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use pressagio_core::token::Token;

/// Writes observed before a statement without a key parameter stops trying.
const LEARN_WRITES: u8 = 8;
/// Predictions before the miss rate is judged.
const JUDGE_AFTER: u32 = 64;
/// At most one prediction in this many may name a key the write did not write.
const MISS_ONE_IN: u32 = 20;
/// Keys remembered with their last footprint; the memory is cleared when full.
const MAX_KEYS: usize = 65_536;

/// How a key parameter is rendered as the trigger renders the key.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Form {
    /// A text parameter, as sent.
    Text,
    /// A binary `int2`/`int4`/`int8`, in decimal.
    BinaryInt,
    /// A binary `uuid`, lowercase with hyphens.
    BinaryUuid,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Shape {
    Learning {
        writes: u8,
    },
    Key {
        root: u32,
        param: usize,
        form: Form,
        uses: u32,
        misses: u32,
    },
    Off,
}

/// What the Gate learned about one statement (shared by every session that prepared it).
#[derive(Debug)]
pub struct Statement(Mutex<Shape>);

impl Default for Statement {
    fn default() -> Self {
        Statement(Mutex::new(Shape::Learning { writes: 0 }))
    }
}

/// A bound parameter: its bytes (`None` = NULL) and whether it is in binary format.
#[derive(Clone, Copy, Debug)]
pub struct Param<'a> {
    pub value: Option<&'a [u8]>,
    pub binary: bool,
}

/// The parameters of a `Bind`, with the format of each (no format codes: all text; one: it
/// applies to every parameter).
pub fn params<'a>(values: &'a [Option<bytes::Bytes>], formats: &[i16]) -> Vec<Param<'a>> {
    values
        .iter()
        .enumerate()
        .map(|(i, v)| Param {
            value: v.as_deref(),
            binary: match formats {
                [] => false,
                [f] => *f == 1,
                fs => fs.get(i).is_some_and(|f| *f == 1),
            },
        })
        .collect()
}

/// The result of comparing a prediction with the footprint.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Outcome {
    /// The footprint is inside the prediction: nothing is left to register.
    Covered,
    /// The predicted key was written, with tokens the prediction did not name.
    Partial,
    /// The predicted key was not written (no row, or another key).
    Missed,
}

/// The Gate's predictor: tracked roots, and the last footprint of recently written keys.
#[derive(Default)]
pub struct Predictor {
    roots: Mutex<HashMap<Token, u32>>,
    keys: Mutex<HashMap<Token, Arc<[Token]>>>,
}

impl Predictor {
    /// The tracked roots (from `pressagio.tracked`).
    pub fn set_roots(&self, ids: impl IntoIterator<Item = u32>) {
        *self.roots.lock().expect("roots") =
            ids.into_iter().map(|r| (Token::table(r), r)).collect();
    }

    /// The predicted footprint of a write of `st` with `params`, if the statement predicts.
    pub fn predict(&self, st: &Statement, params: &[Param]) -> Option<Vec<Token>> {
        let Shape::Key {
            root, param, form, ..
        } = *st.0.lock().expect("shape")
        else {
            return None;
        };
        let v = render(params.get(param)?, form)?;
        let pk = Token::pk(root, &v);
        let mut p = vec![Token::table(root), pk];
        if let Some(last) = self.keys.lock().expect("keys").get(&pk) {
            p.extend(last.iter().copied());
        }
        p.sort_unstable();
        p.dedup();
        Some(p)
    }

    /// Learn from a write of `st` with `params` whose footprint was `fp`, and judge the
    /// prediction it was given, if any.
    pub fn observe(
        &self,
        st: &Statement,
        params: &[Param],
        predicted: Option<&[Token]>,
        fp: &[Token],
    ) -> Option<Outcome> {
        if fp.contains(&Token::all()) {
            return None;
        }
        let mut shape = st.0.lock().expect("shape");
        let mut outcome = None;
        match *shape {
            Shape::Off => return None,
            Shape::Learning { writes } => {
                *shape = self
                    .learn(params, fp)
                    .unwrap_or(if writes + 1 >= LEARN_WRITES {
                        Shape::Off
                    } else {
                        Shape::Learning { writes: writes + 1 }
                    });
            }
            Shape::Key {
                root,
                param,
                form,
                uses,
                misses,
            } => {
                let pk = params
                    .get(param)
                    .and_then(|p| render(p, form))
                    .map(|v| Token::pk(root, &v));
                let written = pk.is_some_and(|pk| fp.contains(&pk));
                if let Some(p) = predicted {
                    let o = if !written {
                        Outcome::Missed
                    } else if fp.iter().all(|t| p.contains(t)) {
                        Outcome::Covered
                    } else {
                        Outcome::Partial
                    };
                    outcome = Some(o);
                    let (uses, misses) = (uses + 1, misses + (o == Outcome::Missed) as u32);
                    *shape = if uses >= JUDGE_AFTER && misses * MISS_ONE_IN > uses {
                        Shape::Off
                    } else {
                        Shape::Key {
                            root,
                            param,
                            form,
                            uses,
                            misses,
                        }
                    };
                }
                if let (Some(pk), true) = (pk, written) {
                    let mut keys = self.keys.lock().expect("keys");
                    if keys.len() >= MAX_KEYS {
                        keys.clear();
                    }
                    keys.insert(pk, fp.into());
                }
            }
        }
        outcome
    }

    /// The key parameter of a write, if one parameter renders to a `PK` token of `fp` of a
    /// table `fp` writes.
    fn learn(&self, params: &[Param], fp: &[Token]) -> Option<Shape> {
        let roots = self.roots.lock().expect("roots");
        let written: Vec<u32> = fp.iter().filter_map(|t| roots.get(t).copied()).collect();
        for root in written {
            for (i, p) in params.iter().enumerate() {
                for &form in forms(p) {
                    if let Some(v) = render(p, form)
                        && fp.contains(&Token::pk(root, &v))
                    {
                        return Some(Shape::Key {
                            root,
                            param: i,
                            form,
                            uses: 0,
                            misses: 0,
                        });
                    }
                }
            }
        }
        None
    }
}

/// The renderings worth trying for a parameter.
fn forms(p: &Param) -> &'static [Form] {
    match (p.binary, p.value.map(<[u8]>::len)) {
        (false, Some(_)) => &[Form::Text],
        (true, Some(2 | 4 | 8)) => &[Form::BinaryInt],
        (true, Some(16)) => &[Form::BinaryUuid],
        _ => &[],
    }
}

/// A parameter rendered as the capture trigger renders a key value.
fn render(p: &Param, form: Form) -> Option<String> {
    let v = p.value?;
    match (form, p.binary) {
        (Form::Text, false) => std::str::from_utf8(v).ok().map(str::to_string),
        (Form::BinaryInt, true) => match v.len() {
            2 => Some(i16::from_be_bytes(v.try_into().ok()?).to_string()),
            4 => Some(i32::from_be_bytes(v.try_into().ok()?).to_string()),
            8 => Some(i64::from_be_bytes(v.try_into().ok()?).to_string()),
            _ => None,
        },
        (Form::BinaryUuid, true) if v.len() == 16 => {
            let h: String = v.iter().map(|b| format!("{b:02x}")).collect();
            Some(format!(
                "{}-{}-{}-{}-{}",
                &h[0..8],
                &h[8..12],
                &h[12..16],
                &h[16..20],
                &h[20..32]
            ))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(v: &str) -> Param<'_> {
        Param {
            value: Some(v.as_bytes()),
            binary: false,
        }
    }

    fn fp(root: u32, key: &str, extra: &[Token]) -> Vec<Token> {
        let mut v = vec![Token::table(root), Token::pk(root, key)];
        v.extend_from_slice(extra);
        v
    }

    #[test]
    fn learns_the_key_parameter_and_predicts_from_it() {
        let p = Predictor::default();
        p.set_roots([7]);
        let st = Statement::default();
        let col = Token::col(7, "tenant_id", "3");
        // UPDATE kv SET v = $1 WHERE id = $2
        assert_eq!(p.predict(&st, &[text("x"), text("42")]), None);
        p.observe(&st, &[text("x"), text("42")], None, &fp(7, "42", &[col]));
        // Learned: parameter 2 is the key. A key not seen yet: TABLE and PK only.
        let mut want = fp(7, "9", &[]);
        want.sort_unstable();
        assert_eq!(p.predict(&st, &[text("y"), text("9")]), Some(want.clone()));
        // The prediction misses the tracked column of key 9; the next one has it.
        let got = p.observe(
            &st,
            &[text("y"), text("9")],
            Some(&want),
            &fp(7, "9", &[col]),
        );
        assert_eq!(got, Some(Outcome::Partial));
        let next = p.predict(&st, &[text("z"), text("9")]).unwrap();
        assert!(fp(7, "9", &[col]).iter().all(|t| next.contains(t)));
        assert_eq!(
            p.observe(
                &st,
                &[text("z"), text("9")],
                Some(&next),
                &fp(7, "9", &[col])
            ),
            Some(Outcome::Covered)
        );
    }

    #[test]
    fn binary_integer_and_uuid_keys() {
        let p = Predictor::default();
        p.set_roots([3]);
        let st = Statement::default();
        let k = 1234i64.to_be_bytes();
        let b = Param {
            value: Some(&k),
            binary: true,
        };
        p.observe(&st, &[b], None, &fp(3, "1234", &[]));
        assert!(
            p.predict(&st, &[b])
                .unwrap()
                .contains(&Token::pk(3, "1234"))
        );

        let st = Statement::default();
        let u = [
            0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38,
            0x0a, 0x11,
        ];
        let b = Param {
            value: Some(&u),
            binary: true,
        };
        let key = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
        p.observe(&st, &[b], None, &fp(3, key, &[]));
        assert!(p.predict(&st, &[b]).unwrap().contains(&Token::pk(3, key)));
    }

    #[test]
    fn stops_without_a_key_parameter_or_after_misses() {
        let p = Predictor::default();
        p.set_roots([5]);
        // No parameter is the key (UPDATE ... WHERE name = $1): off after a few writes.
        let st = Statement::default();
        for _ in 0..LEARN_WRITES {
            p.observe(&st, &[text("bob")], None, &fp(5, "1", &[]));
        }
        assert_eq!(*st.0.lock().unwrap(), Shape::Off);
        // A key parameter whose key is rarely written (most writes change no row).
        let st = Statement::default();
        p.observe(&st, &[text("1")], None, &fp(5, "1", &[]));
        for i in 0..JUDGE_AFTER {
            let params = [text("2")];
            let pred = p.predict(&st, &params);
            let wrote = if i % 2 == 0 {
                fp(5, "2", &[])
            } else {
                vec![Token::table(5)]
            };
            p.observe(&st, &params, pred.as_deref(), &wrote);
        }
        assert_eq!(*st.0.lock().unwrap(), Shape::Off);
        assert_eq!(p.predict(&st, &[text("2")]), None);
    }

    #[test]
    fn coarse_footprints_teach_nothing() {
        let p = Predictor::default();
        p.set_roots([5]);
        let st = Statement::default();
        p.observe(&st, &[text("1")], None, &[Token::all()]);
        assert_eq!(*st.0.lock().unwrap(), Shape::Learning { writes: 0 });
    }

    #[test]
    fn bind_formats() {
        let v = [Some(bytes::Bytes::from_static(b"1")), None];
        let all_text = params(&v, &[]);
        assert!(!all_text[0].binary && !all_text[1].binary);
        let all_binary = params(&v, &[1]);
        assert!(all_binary[0].binary && all_binary[1].binary);
        let mixed = params(&v, &[0, 1]);
        assert!(!mixed[0].binary && mixed[1].binary);
        assert_eq!(mixed[1].value, None);
    }
}
