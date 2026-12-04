//! Gate decisions that do not need I/O: how a `COMMIT` is forwarded.

use crate::token::Token;

/// What kind of transaction is about to commit.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum TxnShape {
    /// Proven read-only: no seal needed.
    ReadOnly,
    /// Ordinary transaction: seal, then decide by the footprint.
    Ordinary,
    /// Coarse path: `CALL`/`DO`, transaction control in the middle of a message, 2PC,
    /// `WITH HOLD` cursor, `RESET ALL`/`DISCARD` inside a transaction, `TRUNCATE`, any DDL.
    Coarse,
}

/// How the `COMMIT` must be forwarded.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum CommitPath {
    /// Empty footprint (or read-only): forward `COMMIT` now.
    Direct,
    /// Register `footprint`, wait for `RELEASE`, forward, report the end after the
    /// `CommandComplete` of the `COMMIT`.
    Register { footprint: Vec<Token> },
    /// Register `{ALL}`, wait for `RELEASE`, forward, report the end only at
    /// `ReadyForQuery`.
    Coarse,
}

/// Decide the commit path. `sealed` is the parsed `pressagio.fp` read by the seal:
/// `None` when it could not be parsed, which fails closed to `{ALL}`.
pub fn commit_path(shape: TxnShape, sealed: Option<Option<Vec<Token>>>) -> CommitPath {
    match shape {
        TxnShape::ReadOnly => CommitPath::Direct,
        TxnShape::Coarse => CommitPath::Coarse,
        TxnShape::Ordinary => match sealed {
            Some(Some(fp)) if fp.is_empty() => CommitPath::Direct,
            Some(Some(fp)) => CommitPath::Register { footprint: fp },
            // Seal not executed or unparsable: never guess.
            _ => CommitPath::Register {
                footprint: vec![Token::all()],
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fails_closed() {
        assert_eq!(
            commit_path(TxnShape::Ordinary, Some(None)),
            CommitPath::Register {
                footprint: vec![Token::all()]
            }
        );
        assert_eq!(
            commit_path(TxnShape::Ordinary, Some(Some(vec![]))),
            CommitPath::Direct
        );
        assert_eq!(commit_path(TxnShape::Coarse, None), CommitPath::Coarse);
    }
}
