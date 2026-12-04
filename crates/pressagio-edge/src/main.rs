//! `pressagio-edge`: the Edge. Serves cacheable reads from memory when the serve rule proves
//! them current and forwards everything else to the Gate.

use pressagio_edge::config::{Config, EdgeMode};
use pressagio_edge::state::EdgeState;
use pressagio_edge::{certify, session, state};
use tokio::net::TcpListener;

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

/// Profiling builds only (features `dhat-heap`, `tokio-console`; see docs/PROFILING.md).
fn profiling() {
    #[cfg(feature = "tokio-console")]
    console_subscriber::init();
    #[cfg(feature = "dhat-heap")]
    {
        let profiler = dhat::Profiler::new_heap();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            // Dropping the profiler writes dhat-heap.json.
            drop(profiler);
            std::process::exit(0);
        });
    }
}

#[tokio::main]
async fn main() {
    profiling();
    let cfg = Config::from_env();
    let st = EdgeState::new(cfg);
    match st.cfg.mode {
        EdgeMode::Standalone | EdgeMode::Agent => {
            tokio::spawn(state::subscription(st.clone()));
        }
        EdgeMode::Pod => {
            tokio::spawn(state::control(st.clone()));
            let st = st.clone();
            std::thread::Builder::new()
                .name("pressagio-pod-poller".into())
                .spawn(move || state::pod_poller(st, std::time::Duration::from_micros(100)))
                .expect("poller thread");
        }
    }
    {
        let st = st.clone();
        let addr = st.cfg.metrics_listen.clone();
        tokio::spawn(async move {
            let s = st.clone();
            let _ = pressagio_proxy::serve_metrics(addr, move || s.metrics()).await;
        });
    }
    if let Some(c) = &st.certifier {
        c.spawn_prober();
    }
    if let Some(addr) = st.cfg.certify_listen.clone() {
        assert!(
            st.cfg.mode != EdgeMode::Pod,
            "a certifier needs its own stream (standalone or agent mode)"
        );
        tokio::spawn(certify::serve(st.clone(), addr));
    }
    if st.cfg.mode == EdgeMode::Agent {
        // A node agent serves no client: it only keeps the node's shared memory current.
        eprintln!(
            "pressagio-edge: node agent (stream {}), shared memory {}",
            st.cfg.stream,
            st.cfg.shm_path.display()
        );
        std::future::pending::<()>().await;
    }
    let listener = TcpListener::bind(&st.cfg.listen).await.expect("bind");
    eprintln!(
        "pressagio-edge: serving on {} (gate {}, stream {})",
        st.cfg.listen, st.cfg.gate, st.cfg.stream
    );
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        tokio::spawn(session::handle(st.clone(), sock));
    }
}
