//! Runs the engines for an app: torrent and usenet streams opened under the app's own ids,
//! served on loopback to its player, with what happens to them sent back as messages. An
//! engine starts with its first stream and stops once none has been open for a while.

mod message;
mod pick;
mod probe;
mod usenet;
mod worker;

pub use message::{
    FileChoice, Held, Message, Network, Request, Scrape, Settings, TorrentSource,
    UsenetSource, Vpn,
};
pub use torrent_engine::torrent::Profile;

use std::io;
use std::path::PathBuf;
use std::sync::mpsc::{Sender, channel, sync_channel};
use std::time::Duration;

use worker::Input;

/// The engine's release.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub struct Host {
    worker: Sender<Input>,
}

impl Host {
    /// Keeps the engine's state and disk cache in `dir`; `emit` is called on the host's own
    /// threads.
    pub fn start(
        dir: PathBuf,
        profile: Profile,
        emit: impl Fn(Message) + Send + 'static,
    ) -> io::Result<Host> {
        let (tx, rx) = channel();
        worker::spawn(dir, profile, Box::new(emit), (tx.clone(), rx))?;
        Ok(Host { worker: tx })
    }

    pub fn send(&self, request: Request) {
        let _ = self.worker.send(Input::Request(request));
    }

    /// A request as JSON; false when it is none of the host's.
    pub fn send_json(&self, json: &str) -> bool {
        match serde_json::from_str(json) {
            Ok(request) => {
                self.send(request);
                true
            }
            Err(_) => false,
        }
    }

    /// Opens a file for the app itself rather than its page, such as for a download: a
    /// torrent's is served only as verified, and it stays open until `release` whatever the
    /// page sends. Waits up to `timeout` for the loopback address to read it at.
    pub fn hold(&self, key: &str, held: Held, timeout: Duration) -> Result<String, String> {
        let (answer, answered) = sync_channel(1);
        let hold = Input::Hold {
            key: key.to_string(),
            held,
            answer,
        };
        if self.worker.send(hold).is_err() {
            return Err("the engine host has stopped".into());
        }
        let result = answered
            .recv_timeout(timeout)
            .unwrap_or_else(|_| Err("the file wasn't ready in time".into()));
        if result.is_err() {
            self.release(key);
        }
        result
    }

    pub fn release(&self, key: &str) {
        let _ = self.worker.send(Input::Release(key.to_string()));
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.worker.send(Input::Quit);
    }
}

impl Message {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }
}
