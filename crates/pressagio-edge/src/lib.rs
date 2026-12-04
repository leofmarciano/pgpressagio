//! The Edge as a library: the proxy binary (`pressagio-edge`) and the in-process binding
//! (`pressagio-node`) share every protocol rule — stream application and the serve decision
//! through `pressagio-core`, the subscription, the time bound, ANALYZE and the fill rules
//! through [`state`].

pub mod certify;
pub mod config;
pub mod inproc;
pub mod intercept;
pub mod quorum;
pub mod refresh;
pub mod session;
pub mod state;
