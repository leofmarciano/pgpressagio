//! Wall-clock source from the environment, shared by the Sequencer, the Edge and the Relay.
//!
//! * `PRESSAGIO_WALL_CLOCK`: `off` (default) or `mock`: the system clock (`CLOCK_REALTIME`)
//!   with a declared error `PRESSAGIO_WALL_DECLARED_NS` (default 100 µs). A ClockBound
//!   shared-memory reader is not implemented; any other value refuses to start (fail closed).
//! * `PRESSAGIO_WALL_MAX_ERR_NS` (default 1 ms): a declared error above it fences the source.
//! * `PRESSAGIO_WALL_MAX_STAMP_AGE_MS` (default 1000): stamps older than this are not used.
//!
//! Fault injection, only with the `chaos` feature (a build without it refuses to start when
//! they are set):
//! * `PRESSAGIO_WALL_OFFSET_NS` (default 0): an error added to every reading.
//! * `PRESSAGIO_WALL_CTL`: a file polled every 100 ms with `<offset_ns> <declared_ns>`, to
//!   change the mock at run time (a negative declared error = unsynchronized).

use std::sync::Arc;

use pressagio_core::wall::{SystemWall, WallConfig};

use crate::env;

/// A configured wall clock and its limits.
#[derive(Clone, Debug)]
pub struct WallSource {
    pub clock: Arc<SystemWall>,
    pub cfg: WallConfig,
}

pub fn from_env() -> Option<WallSource> {
    let mock = env::choice("PRESSAGIO_WALL_CLOCK", "off", "off | mock", |v| match v {
        "off" | "" => Some(false),
        "mock" => Some(true),
        _ => None,
    });
    if !mock {
        return None;
    }
    let clock = Arc::new(SystemWall::new(
        offset_from_env(),
        env::strict::<i64>("PRESSAGIO_WALL_DECLARED_NS", 100_000),
    ));
    let cfg = WallConfig {
        max_error: env::strict::<i64>("PRESSAGIO_WALL_MAX_ERR_NS", 1_000_000).max(0) as u64,
        max_stamp_age: env::strict::<i64>("PRESSAGIO_WALL_MAX_STAMP_AGE_MS", 1000).max(0) as u64
            * 1_000_000,
    };
    if let Ok(path) = std::env::var("PRESSAGIO_WALL_CTL") {
        spawn_control(path, clock.clone());
    }
    Some(WallSource { clock, cfg })
}

#[cfg(feature = "chaos")]
fn offset_from_env() -> i64 {
    env::strict::<i64>("PRESSAGIO_WALL_OFFSET_NS", 0)
}

#[cfg(not(feature = "chaos"))]
fn offset_from_env() -> i64 {
    if env::strict::<i64>("PRESSAGIO_WALL_OFFSET_NS", 0) != 0 {
        panic!("PRESSAGIO_WALL_OFFSET_NS: fault injection needs a build with the `chaos` feature");
    }
    0
}

#[cfg(feature = "chaos")]
fn spawn_control(path: String, clock: Arc<SystemWall>) {
    std::thread::Builder::new()
        .name("pressagio-wall-ctl".into())
        .spawn(move || {
            let mut last = String::new();
            loop {
                if let Ok(s) = std::fs::read_to_string(&path)
                    && s != last
                {
                    let v: Vec<i64> = s
                        .split_whitespace()
                        .filter_map(|x| x.parse().ok())
                        .collect();
                    if let [off, decl] = v[..] {
                        clock.set(off, decl);
                        eprintln!("pressagio: wall clock offset {off} ns, declared {decl} ns");
                    }
                    last = s;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
        })
        .expect("wall control thread");
}

#[cfg(not(feature = "chaos"))]
fn spawn_control(_path: String, _clock: Arc<SystemWall>) {
    panic!("PRESSAGIO_WALL_CTL: fault injection needs a build with the `chaos` feature");
}
