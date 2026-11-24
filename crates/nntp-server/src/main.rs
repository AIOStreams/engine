use nntp_server::{Args, USAGE, post, probe, serve};
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let command = args.next();
    let rest: Vec<String> = args.collect();
    let result = match command.as_deref() {
        Some("serve") => Args::parse(&rest).and_then(|a| serve::start(&a)).map(|_| loop {
            std::thread::park();
        }),
        Some("post") => Args::parse(&rest).and_then(|a| post::run(&a)),
        Some("probe") => Args::parse(&rest).and_then(|a| probe::run(&a)),
        _ => Err(USAGE.into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
