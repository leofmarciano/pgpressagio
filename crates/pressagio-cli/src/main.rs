//! `pressagio`: operator commands. `pressagio advise` applies the admission rule to the server's
//! own statistics and recommends, per table, whether to track it and in which lead class.
//! `pressagio announcers` changes the lanes of a quorum of announcers.

mod advise;
mod announcers;

const USAGE: &str = "usage: pressagio advise --url URL [--interval-s 10] [--rtt-ms 1.0] \
[--gate-rtt-ms 0.3] [--tau-us 250] [--lead 8] [--query-ms 0.2]

Samples pg_stat_user_tables (and pg_stat_statements when it is loaded) twice, --interval-s apart,
and prints one line per table: read and write rates, the saving and the cost of tracking it
(admission rule: track when reads x p x (RTT + query time) > writes x (L x tau + Gate-DB RTT)), and the
recommendation: track in the default class, track in the class L = 0, or do not track.";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("advise") => match advise::Options::parse(&args[1..]) {
            Ok(o) => {
                if let Err(e) = advise::run(&o).await {
                    eprintln!("pressagio advise: {e}");
                    std::process::exit(1);
                }
            }
            Err(e) => {
                eprintln!("{e}\n\n{USAGE}");
                std::process::exit(2);
            }
        },
        Some("announcers") => match announcers::Options::parse(&args[1..]) {
            Ok(o) => {
                if let Err(e) = announcers::run(&o).await {
                    eprintln!("pressagio announcers: {e}");
                    std::process::exit(1);
                }
            }
            Err(e) => {
                eprintln!("{e}\n\n{}", announcers::USAGE);
                std::process::exit(2);
            }
        },
        _ => {
            eprintln!("{USAGE}\n\n{}", announcers::USAGE);
            std::process::exit(2);
        }
    }
}
