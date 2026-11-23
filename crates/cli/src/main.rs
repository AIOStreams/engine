mod fetch;
mod logger;
mod scrape;
mod stream;
mod usage;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    logger::init();
    let result = match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        Some("stream") => stream::run(&args[1..]),
        Some("scrape") => scrape::run(&args[1..]),
        _ => {
            eprintln!(
                "usage: torrent fetch|stream <info hash | magnet | file.torrent> [--file N | --name NAME] [--source S]... (fetch: [--mib N] [--rate MIB_PER_S] [--status] [--stats]; stream: [--listen ADDR])
       torrent scrape <info hash | magnet>... [--source S]..."
            );
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("torrent: {e}");
            ExitCode::FAILURE
        }
    }
}
