//! Runs the engine for an app: streams opened under the app's own ids, served on loopback
//! to its player, with what happens to them sent back as messages. The engine starts with
//! the first stream and stops once none has been open for a while.

mod message;
mod worker;

pub use aiostreams_torrent_engine::torrent::Profile;
pub use message::{Message, Request, Scrape, Settings, TorrentSource};

use std::io;
use std::path::PathBuf;
use std::sync::mpsc::{Sender, channel};

use worker::Input;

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
