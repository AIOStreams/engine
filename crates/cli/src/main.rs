mod fetch;
mod logger;
mod usage;

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    logger::init();
    let result = match args.first().map(String::as_str) {
        Some("fetch") => fetch::run(&args[1..]),
        _ => {
            eprintln!(
                "usage: torrent fetch <info hash | magnet | file.torrent> [--file N | --name NAME] [--mib N] [--source S]..."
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
