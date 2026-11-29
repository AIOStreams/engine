//! The torrent configuration the parent pushes, and the engine it starts.

use super::*;
use std::thread;
use torrent_engine::load_blocklist;
use torrent_engine::torrent::{Blocklist, Event, Identity, Profile};

/// How long a stopped engine may stay in use by requests still running on it.
const STOP_WAIT: Duration = Duration::from_secs(10);

/// What the engine takes when it starts; its folders and route come from the
/// environment.
#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Config {
    /// Bytes of pieces kept on disk.
    #[serde(default)]
    disk: u64,
    /// Bytes of pieces held in memory; the server profile's when not given.
    memory: Option<u64>,
    /// Bytes a second sent to peers; no cap when not given.
    upload_rate: Option<u64>,
    #[serde(default)]
    seed_ratio: f64,
    /// Seconds.
    #[serde(default)]
    seed_time: u64,
    /// Seed what is only cached, not just what is kept.
    #[serde(default)]
    seed_cached: bool,
    /// The port peers connect to us on; none when not given.
    listen: Option<u16>,
    /// Ask the router to forward `listen`, on a direct route.
    #[serde(default)]
    map_port: bool,
    /// A blocklist file or address.
    blocklist: Option<String>,
    /// AIOStreams' version.
    client_version: Option<String>,
}

impl Config {
    fn blocklist(&self) -> Option<Arc<Blocklist>> {
        let from = self.blocklist.as_deref()?;
        match load_blocklist(from) {
            Ok(list) => {
                log::info!("blocklist of {} ranges", list.len());
                Some(Arc::new(list))
            }
            Err(e) => {
                log::warn!("blocklist not loaded from {from}: {e}");
                None
            }
        }
    }

    fn start(&self, blocklist: Option<Arc<Blocklist>>) -> Result<Engine, Failure> {
        let internal = |e: std::io::Error| Failure(500, e.to_string());
        let mut options = crate::torrent::options().map_err(internal)?;
        options.map_port = self.map_port;
        let mut config = torrent::Config::new(Profile::Server);
        config.disk = self.disk;
        if let Some(memory) = self.memory {
            config.memory = memory;
        }
        config.upload_rate = self.upload_rate.unwrap_or(u64::MAX);
        config.seed_ratio = self.seed_ratio;
        config.seed_time = Duration::from_secs(self.seed_time);
        config.seed_cached = self.seed_cached;
        config.listen = self.listen;
        config.blocklist = blocklist;
        if let Some(version) = &self.client_version {
            config.identity = Identity::aiostreams(version);
        }
        Engine::start_with(config, options).map_err(internal)
    }
}

impl Torrents {
    /// Starts the engine, or starts it again for a changed configuration. Answers
    /// whether it started, which drops the torrents added before.
    pub(super) fn configure(&self, config: Config) -> Result<bool, Failure> {
        if self.running.lock().unwrap().as_ref().is_some_and(|r| r.config == config) {
            return Ok(false);
        }
        // Loaded before the engine stops: a list from an address takes a while.
        let blocklist = config.blocklist();
        let mut running = self.running.lock().unwrap();
        self.streams.clear();
        if let Some(before) = running.take() {
            stop(before.engine);
        }
        let engine = Arc::new(config.start(blocklist)?);
        match config.listen {
            Some(port) => log::info!("torrent engine started, peers connect on port {port}"),
            None => log::info!("torrent engine started"),
        }
        self.watch(&engine);
        *running = Some(Running { engine, config });
        Ok(true)
    }

    /// Wakes metadata waits until the engine stops, holding its events rather than it.
    fn watch(&self, engine: &Engine) {
        let (events, metadata) = (engine.take_events(), self.metadata.clone());
        let watching = thread::Builder::new().name("torrent-events".into()).spawn(move || {
            for event in events {
                match event {
                    Event::Metadata { .. } => metadata.arrived(),
                    Event::Completed { torrent } => log::info!("torrent {torrent} complete"),
                    _ => {}
                }
            }
        });
        if let Err(e) = watching {
            log::warn!("no thread for the torrent engine's events: {e}");
        }
    }
}

/// Stops an engine once whatever else uses it is done, so its port is free for the
/// next; past `STOP_WAIT` the last user stops it instead. Nothing may hold one for
/// long, or a new configuration waits that out.
pub(super) fn stop(mut engine: Arc<Engine>) {
    let deadline = Instant::now() + STOP_WAIT;
    loop {
        match Arc::try_unwrap(engine) {
            Ok(engine) => return drop(engine),
            Err(used) if Instant::now() < deadline => {
                engine = used;
                thread::sleep(Duration::from_millis(20));
            }
            Err(_) => return log::warn!("the torrent engine was still in use when it was stopped"),
        }
    }
}
