//! Sockets handed over on the IPC channel by the process that started this one, each
//! with a request it read and the engine path that answers it, so the bytes go straight
//! from here to the player. Its `{"type":"closed","id":...}` message says when one ends;
//! other news for the parent goes the same way.

use super::api::Api;
use super::channel::Channel;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::TcpStream;
use std::sync::{Arc, Mutex};
use std::thread;
use stream::Request;

/// What the parent sends with a socket.
#[derive(Deserialize)]
struct Handed {
    /// Its own name for the stream, given back when the connection ends.
    id: Value,
    /// The engine's path that answers it.
    path: String,
    /// The path the player asked for; later requests on the connection must ask for it.
    url: String,
    method: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
}

pub struct Handoff {
    channel: Channel,
    sending: Mutex<()>,
    /// Sockets open per server the parent took them from, as Node keeps count.
    servers: Mutex<HashMap<String, Server>>,
}

#[derive(Default)]
struct Server {
    open: usize,
    /// Node waits for all of them to close.
    closing: bool,
}

pub fn start(channel: Channel, api: Arc<Api>) -> io::Result<Arc<Handoff>> {
    let handoff = Arc::new(Handoff {
        channel,
        sending: Mutex::new(()),
        servers: Mutex::default(),
    });
    thread::Builder::new().name("engine-handoff".into()).spawn({
        let handoff = handoff.clone();
        move || handoff.run(&api)
    })?;
    Ok(handoff)
}

impl Handoff {
    fn run(self: Arc<Self>, api: &Arc<Api>) {
        let mut pending = Vec::new();
        let mut sockets = VecDeque::new();
        loop {
            let (bytes, got) = match self.channel.recv() {
                Ok(Some(received)) => received,
                Ok(None) => return,
                Err(e) => {
                    log::warn!("IPC channel failed: {e}");
                    return;
                }
            };
            pending.extend_from_slice(&bytes);
            sockets.extend(got);
            while let Some(at) = pending.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = pending.drain(..=at).collect();
                match serde_json::from_slice(&line) {
                    Ok(message) => self.message(message, &mut sockets, api),
                    Err(e) => log::warn!("unreadable IPC message: {e}"),
                }
            }
        }
    }

    fn message(self: &Arc<Self>, message: Value, sockets: &mut VecDeque<TcpStream>, api: &Arc<Api>) {
        let key = message["key"].as_str().map(str::to_string);
        match message["cmd"].as_str() {
            Some("NODE_HANDLE") => {
                let Some(socket) = sockets.pop_front() else {
                    log::warn!("a handed socket's message came without it");
                    return;
                };
                self.send(&json!({ "cmd": "NODE_HANDLE_ACK" }));
                let handed: Handed = match serde_json::from_value(message["msg"].clone()) {
                    Ok(handed) => handed,
                    Err(e) => {
                        log::warn!("a handed socket came with an unreadable message: {e}");
                        return;
                    }
                };
                if let Some(key) = &key {
                    self.servers.lock().unwrap().entry(key.clone()).or_default().open += 1;
                }
                let (handoff, api) = (self.clone(), api.clone());
                let spawned = thread::Builder::new().name("stream-handed".into()).spawn(move || {
                    let first = Request::new(&handed.method, &handed.url, handed.headers.clone());
                    let reply = api.answer(&Request::new(&handed.method, &handed.path, handed.headers));
                    if let Err(e) = stream::serve_handed(socket, first, reply) {
                        log::debug!("handed stream ended: {e}");
                    }
                    handoff.closed(handed.id, key);
                });
                if let Err(e) = spawned {
                    log::warn!("no thread for a handed socket: {e}");
                }
            }
            // Node's server closing, or counting its connections, asks about those handed over.
            Some("NODE_SOCKET_NOTIFY_CLOSE") => {
                let Some(key) = key else { return };
                let mut servers = self.servers.lock().unwrap();
                let server = servers.entry(key.clone()).or_default();
                if server.open == 0 {
                    servers.remove(&key);
                    drop(servers);
                    self.send(&json!({ "cmd": "NODE_SOCKET_ALL_CLOSED", "key": key }));
                } else {
                    server.closing = true;
                }
            }
            Some("NODE_SOCKET_GET_COUNT") => {
                let Some(key) = key else { return };
                let count = self.servers.lock().unwrap().get(&key).map_or(0, |s| s.open);
                self.send(&json!({ "cmd": "NODE_SOCKET_COUNT", "key": key, "count": count }));
            }
            _ => {}
        }
    }

    fn closed(&self, id: Value, key: Option<String>) {
        self.send(&json!({ "type": "closed", "id": id }));
        let Some(key) = key else { return };
        let mut servers = self.servers.lock().unwrap();
        let Some(server) = servers.get_mut(&key) else { return };
        server.open -= 1;
        if server.open == 0 && server.closing {
            servers.remove(&key);
            drop(servers);
            self.send(&json!({ "cmd": "NODE_SOCKET_ALL_CLOSED", "key": key }));
        }
    }

    pub fn send(&self, message: &Value) {
        let mut line = message.to_string();
        line.push('\n');
        let _held = self.sending.lock().unwrap();
        if let Err(e) = self.channel.send(line.as_bytes()) {
            log::warn!("IPC message not sent: {e}");
        }
    }
}
