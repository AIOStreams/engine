//! Sockets handed over on the IPC channel by the process that started this one, each
//! with a request it read and the engine path that answers it, so the bytes go straight
//! from here to the player; the connection closes after that one response. Each
//! stream's bytes sent go back as
//! `{"type":"progress","id":...}` while it runs and `{"type":"closed","id":...}` when it
//! ends; `{"type":"stop","id":...}` from the parent ends it. Other news for the parent
//! goes the same way.

use super::api::Api;
use super::channel::Channel;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{Shutdown, TcpStream};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use stream::{Progress, Request};

const REPORT_EVERY: Duration = Duration::from_secs(1);

/// What the parent sends with a socket.
#[derive(Deserialize)]
struct Handed {
    /// Its own name for the stream, given back in what is reported about it.
    id: Value,
    /// The engine's path that answers it.
    path: String,
    method: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
    /// Headers the response carries.
    #[serde(default)]
    extra: Vec<(String, String)>,
}

pub struct Handoff {
    channel: Channel,
    sending: Mutex<()>,
    /// Sockets open per server the parent took them from, as Node keeps count.
    servers: Mutex<HashMap<String, Server>>,
    /// Streams serving now, by the parent's id.
    live: Mutex<HashMap<String, Live>>,
}

#[derive(Default)]
struct Server {
    open: usize,
    /// Node waits for all of them to close.
    closing: bool,
}

struct Live {
    id: Value,
    progress: Arc<Progress>,
    reported: (u64, u64),
    /// For stopping it.
    socket: Option<TcpStream>,
}

pub fn start(channel: Channel, api: Arc<Api>) -> io::Result<Arc<Handoff>> {
    let handoff = Arc::new(Handoff {
        channel,
        sending: Mutex::new(()),
        servers: Mutex::default(),
        live: Mutex::default(),
    });
    thread::Builder::new().name("engine-handoff".into()).spawn({
        let handoff = handoff.clone();
        move || handoff.run(&api)
    })?;
    thread::Builder::new().name("engine-progress".into()).spawn({
        let handoff = Arc::downgrade(&handoff);
        move || {
            while let Some(handoff) = handoff.upgrade() {
                handoff.report();
                drop(handoff);
                thread::sleep(REPORT_EVERY);
            }
        }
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
        if message["type"] == "stop" {
            let live = self.live.lock().unwrap();
            if let Some(socket) = live.get(&message["id"].to_string()).and_then(|l| l.socket.as_ref()) {
                let _ = socket.shutdown(Shutdown::Both);
            }
            return;
        }
        // Node sends a stream without its socket once the player has hung up.
        if message["type"] == "stream" {
            self.send(&json!({ "type": "closed", "id": message["id"], "bytes": 0 }));
            return;
        }
        let key = message["key"].as_str().map(str::to_string);
        match message["cmd"].as_str() {
            Some("NODE_HANDLE") => {
                // Node holds back every later socket until this one is acknowledged.
                self.send(&json!({ "cmd": "NODE_HANDLE_ACK" }));
                let socket = sockets.pop_front();
                match (socket, serde_json::from_value::<Handed>(message["msg"].clone())) {
                    (Some(socket), Ok(handed)) => self.serve(socket, handed, key, api),
                    (socket, handed) => {
                        match handed {
                            Ok(_) => log::warn!("a handed socket's message came without it"),
                            Err(e) => log::warn!("a handed socket came with an unreadable message: {e}"),
                        }
                        drop(socket);
                        self.send(&json!({ "type": "closed", "id": message["msg"]["id"], "bytes": 0 }));
                    }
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

    /// Answers a handed socket's request on a thread of its own.
    fn serve(self: &Arc<Self>, socket: TcpStream, handed: Handed, key: Option<String>, api: &Arc<Api>) {
        if let Some(key) = &key {
            self.servers.lock().unwrap().entry(key.clone()).or_default().open += 1;
        }
        let progress = Arc::new(Progress::default());
        let name = handed.id.to_string();
        let id = handed.id.clone();
        self.live.lock().unwrap().insert(
            name.clone(),
            Live {
                id: id.clone(),
                progress: progress.clone(),
                reported: (0, 0),
                socket: socket.try_clone().ok(),
            },
        );
        let spawned = thread::Builder::new().name("stream-handed".into()).spawn({
            let (handoff, api, progress, name, key) = (self.clone(), api.clone(), progress.clone(), name.clone(), key.clone());
            move || {
                // Caught so the copy of the socket kept for stopping it is let go.
                let served = panic::catch_unwind(AssertUnwindSafe(|| {
                    let request = Request::new(&handed.method, &handed.path, handed.headers);
                    let reply = api.answer(&request);
                    stream::serve_handed(socket, request, reply, &handed.extra, &progress)
                }));
                match served {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => log::debug!("handed stream ended: {e}"),
                    Err(_) => log::warn!("a handed stream failed: {}", handed.path),
                }
                let (start, bytes) = (progress.start.load(Ordering::Relaxed), progress.bytes.load(Ordering::Relaxed));
                log::debug!("{} {}: {bytes} bytes from {start}", handed.method, handed.path);
                handoff.closed(&name, handed.id, &progress, key);
            }
        });
        if let Err(e) = spawned {
            log::warn!("no thread for a handed socket: {e}");
            self.closed(&name, id, &progress, key);
        }
    }

    /// Tells the parent what each stream that moved has sent.
    fn report(&self) {
        let mut moved = Vec::new();
        for live in self.live.lock().unwrap().values_mut() {
            let now = (live.progress.bytes.load(Ordering::Relaxed), live.progress.start.load(Ordering::Relaxed));
            if now != live.reported {
                live.reported = now;
                moved.push(json!({ "type": "progress", "id": live.id, "bytes": now.0, "start": now.1 }));
            }
        }
        for message in moved {
            self.send(&message);
        }
    }

    fn closed(&self, name: &str, id: Value, progress: &Progress, key: Option<String>) {
        self.live.lock().unwrap().remove(name);
        let bytes = progress.bytes.load(Ordering::Relaxed);
        self.send(&json!({ "type": "closed", "id": id, "bytes": bytes }));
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
