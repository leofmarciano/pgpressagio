//! Configuration from environment variables, shared by every binary.

use std::sync::LazyLock;

/// `name`, or `default` when unset.
pub fn string(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

/// `name` as an integer, or `default` when unset or not a number.
pub fn u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// `name` parsed, or `default` when unset. Panics on a value that does not parse.
pub fn strict<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .map(|v| {
            v.parse()
                .unwrap_or_else(|_| panic!("{name}: cannot parse {v:?}"))
        })
        .unwrap_or(default)
}

/// `name` parsed with `parse`, or `default` when unset; panics with `what` on a bad value.
pub fn choice<T>(name: &str, default: &str, what: &str, parse: impl Fn(&str) -> Option<T>) -> T {
    let v = string(name, default);
    parse(&v).unwrap_or_else(|| panic!("{name}: unknown value {v:?} ({what})"))
}

/// A comma separated list, blanks dropped.
pub fn list(v: &str) -> Vec<String> {
    v.split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// `PRESSAGIO_ANNOUNCERS`: `single` (default, one Sequencer) or `quorum` (a quorum of
/// announcers).
pub fn quorum() -> bool {
    choice(
        "PRESSAGIO_ANNOUNCERS",
        "single",
        "single|quorum",
        |v| match v {
            "single" => Some(false),
            "quorum" => Some(true),
            _ => None,
        },
    )
}

/// `PRESSAGIO_DEBUG` is set: log the end of every session and stream connection.
pub fn debug() -> bool {
    static DEBUG: LazyLock<bool> = LazyLock::new(|| std::env::var_os("PRESSAGIO_DEBUG").is_some());
    *DEBUG
}
