//! The program's commands, their help, and reading their arguments.

use std::error::Error;
use std::fmt;
use std::process::ExitCode;
use std::str::FromStr;

type Run = fn(&[String]) -> Result<(), Box<dyn Error>>;

struct Command {
    name: &'static str,
    summary: &'static str,
    help: &'static [&'static str],
    run: Run,
}

const COMMANDS: &[Command] = &[
    Command {
        name: "serve",
        summary: "Runs the engines for the AIOStreams server, which drives them over HTTP",
        help: &[crate::serve::HELP, ROUTE],
        run: crate::serve::run,
    },
    Command {
        name: "torrent fetch",
        summary: "Reads a file of a torrent as a player would, timing each step",
        help: &[crate::torrent::fetch::HELP, crate::torrent::ENVIRONMENT, ROUTE],
        run: crate::torrent::fetch::run,
    },
    Command {
        name: "torrent stream",
        summary: "Serves a file of a torrent over HTTP for a player",
        help: &[crate::torrent::stream::HELP, crate::torrent::ENVIRONMENT, ROUTE],
        run: crate::torrent::stream::run,
    },
    Command {
        name: "torrent download",
        summary: "Writes a torrent's files to a folder, carrying on from what it has",
        help: &[crate::torrent::download::HELP, crate::torrent::ENVIRONMENT, ROUTE],
        run: crate::torrent::download::run,
    },
    Command {
        name: "torrent scrape",
        summary: "Asks trackers for torrents' seeders and leechers",
        help: &[crate::torrent::scrape::HELP, crate::torrent::ENVIRONMENT, ROUTE],
        run: crate::torrent::scrape::run,
    },
    Command {
        name: "usenet fetch",
        summary: "Reads a posted file of an NZB, timing it and hashing its bytes",
        help: &[crate::usenet::fetch::HELP, crate::usenet::PROVIDERS, crate::usenet::ENVIRONMENT, ROUTE],
        run: crate::usenet::fetch::run,
    },
    Command {
        name: "usenet import",
        summary: "Imports an NZB and prints what the release holds, as JSON",
        help: &[crate::usenet::import::HELP, crate::usenet::PROVIDERS, crate::usenet::ENVIRONMENT, ROUTE],
        run: crate::usenet::import::run,
    },
    Command {
        name: "usenet stream",
        summary: "Serves a release's playable file over HTTP for a player",
        help: &[crate::usenet::stream::HELP, crate::usenet::PROVIDERS, crate::usenet::ENVIRONMENT, ROUTE],
        run: crate::usenet::stream::run,
    },
];

const ROUTE: &str = "
Route:
  ENGINE_BIND=NETWORK        Keeps traffic on one interface or address, such as a VPN's
  ENGINE_PROXY=URL           Sends it through socks5://[user:password@]host:port
  ENGINE_WIREGUARD=FILE      Sends it through the WireGuard tunnel a .conf file describes
  ENGINE_TORRENT_BIND, _PROXY and _WIREGUARD, and the same with ENGINE_USENET_, give one
  engine a route of its own.
";

pub fn main(args: &[String]) -> ExitCode {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    match words.as_slice() {
        [] => {
            eprint!("{}", overview());
            return ExitCode::from(2);
        }
        ["-h" | "--help" | "help"] => {
            print!("{}", overview());
            return ExitCode::SUCCESS;
        }
        ["-V" | "--version" | "version"] => {
            println!("aiostreams-engine {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        ["help", asked @ ..] => {
            return match find(asked) {
                Some((command, [])) => {
                    print!("{}", command.help.concat());
                    ExitCode::SUCCESS
                }
                _ => no_command(asked, true),
            };
        }
        _ => {}
    }
    let Some((command, rest)) = find(&words) else {
        return no_command(&words, words.iter().any(|a| is_help(a)));
    };
    if rest.iter().any(|a| is_help(a)) {
        print!("{}", command.help.concat());
        return ExitCode::SUCCESS;
    }
    match (command.run)(&args[args.len() - rest.len()..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) if e.is::<Usage>() => {
            eprintln!("aiostreams-engine {}: {e}", command.name);
            eprintln!("Run `aiostreams-engine {} --help` for its options.", command.name);
            ExitCode::from(2)
        }
        Err(e) => {
            eprintln!("aiostreams-engine: {e}");
            ExitCode::FAILURE
        }
    }
}

fn is_help(arg: &str) -> bool {
    matches!(arg, "-h" | "--help")
}

fn listing<'c>(commands: impl Iterator<Item = &'c Command>) -> String {
    let width = COMMANDS.iter().map(|c| c.name.len()).max().unwrap_or(0);
    commands.map(|c| format!("  {:width$}  {}\n", c.name, c.summary)).collect()
}

fn overview() -> String {
    let commands = listing(COMMANDS.iter());
    format!(
        "aiostreams-engine {}
Streams torrents and usenet releases for AIOStreams.

Usage: aiostreams-engine <command> [options]

Commands:
{commands}
Options:
  -h, --help     Prints this, or a command's help after the command
  -V, --version  Prints the version

Environment:
  ENGINE_LOG     error, warn (the default), info, debug or trace, on stderr

Run `aiostreams-engine <command> --help` for a command's options and settings.
More at https://github.com/AIOStreams/engine
",
        env!("CARGO_PKG_VERSION")
    )
}

/// The command the words start with, and the words after it.
fn find<'a, 'w>(words: &'a [&'w str]) -> Option<(&'static Command, &'a [&'w str])> {
    COMMANDS.iter().find_map(|c| {
        let len = c.name.split(' ').count();
        (words.len() >= len && words[..len].join(" ") == c.name).then(|| (c, &words[len..]))
    })
}

/// An unknown command, or a group such as `torrent` given alone, whose commands are listed:
/// on stdout when `asked` for help, else on stderr as a mistake.
fn no_command(words: &[&str], asked: bool) -> ExitCode {
    let first = words.first().copied().unwrap_or_default();
    let group = listing(COMMANDS.iter().filter(|c| c.name.split_once(' ').is_some_and(|(g, _)| g == first)));
    if group.is_empty() || !words.get(1..).unwrap_or(&[]).iter().all(|a| is_help(a)) {
        eprintln!("aiostreams-engine: no command `{}`", words.join(" "));
        eprintln!("Run `aiostreams-engine --help` for the commands.");
        return ExitCode::from(2);
    }
    let text = format!(
        "Usage: aiostreams-engine {first} <command> [options]\n\nCommands:\n{group}\nRun `aiostreams-engine {first} <command> --help` for a command's options and settings.\n"
    );
    match asked {
        true => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        false => {
            eprint!("{text}");
            ExitCode::from(2)
        }
    }
}

/// A mistake in how a command was given, answered with a pointer to its help.
#[derive(Debug)]
pub struct Usage(String);

impl fmt::Display for Usage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for Usage {}

pub fn usage(why: impl Into<String>) -> Box<dyn Error> {
    Box::new(Usage(why.into()))
}

pub struct Args<'a>(std::slice::Iter<'a, String>);

impl<'a> Args<'a> {
    pub fn new(args: &'a [String]) -> Args<'a> {
        Args(args.iter())
    }

    pub fn value(&mut self, option: &str) -> Result<&'a str, Box<dyn Error>> {
        self.next().ok_or_else(|| usage(format!("{option} needs a value")))
    }

    pub fn parse<T: FromStr>(&mut self, option: &str) -> Result<T, Box<dyn Error>>
    where
        T::Err: fmt::Display,
    {
        let value = self.value(option)?;
        value.parse().map_err(|e| usage(format!("{option} {value}: {e}")))
    }
}

impl<'a> Iterator for Args<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        self.0.next().map(String::as_str)
    }
}

/// An argument that isn't an option.
pub fn operand(arg: &str) -> Result<String, Box<dyn Error>> {
    match arg.len() > 1 && arg.starts_with('-') {
        true => Err(usage(format!("no option {arg}"))),
        false => Ok(arg.to_string()),
    }
}
