//! The usenet configuration the parent pushes, and the engine it starts.

use super::*;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Config {
    pub(super) providers: Vec<Provider>,
    /// Bytes for articles in flight and in memory.
    pub(super) memory: Option<usize>,
    /// Bytes of articles kept on disk; none when not given.
    pub(super) disk: Option<u64>,
    /// Articles a stream's read-ahead may keep in flight.
    pub(super) prefetch_segments: Option<u32>,
    /// Seconds a player may take no bytes before its connection is dropped, for every
    /// stream served; zero for never.
    pub(super) stream_idle_timeout: Option<u64>,
    /// Rewrite a Matroska file's lost bytes as Void elements; on when not given.
    pub(super) matroska_hole_fill: Option<bool>,
    /// `census` (the default) checks every import's articles; `sample` checks
    /// `verify_samples` of them, and all once it finds damage; `none` checks none.
    pub(super) verify_mode: Option<String>,
    pub(super) verify_samples: Option<u32>,
    /// Milliseconds an import waits past its end for its census.
    pub(super) verify_budget_ms: Option<u64>,
    /// Articles a census checks at a time once its import has ended.
    pub(super) census_shadow_concurrency: Option<usize>,
    /// Seconds a census may run; zero for no limit.
    pub(super) census_max_lifetime: Option<u64>,
    /// What imports list a Blu-ray or DVD as; its titles when not given.
    #[serde(default)]
    pub(super) discs: Discs,
    /// Rebuild what checks and playback find lost from the release's PAR2 set.
    #[serde(default)]
    pub(super) repair: bool,
    #[serde(flatten)]
    pub(super) fetching: Fetching,
}

/// How articles are fetched; the engine's defaults where not given. Times in seconds.
#[derive(Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct Fetching {
    /// Article downloads in flight across providers; zero for no cap beyond connections.
    max_downloads: Option<usize>,
    /// The share of contended turns playback gets over other work.
    streaming_priority: Option<f64>,
    /// Zero for no limit.
    article_timeout: Option<u64>,
    stall_timeout: Option<u64>,
    dial_timeout: Option<u64>,
    idle_timeout: Option<u64>,
    /// Failures in a row that rest a provider, and for how long.
    breaker_threshold: Option<u32>,
    breaker_cooldown: Option<u64>,
}

impl Fetching {
    fn apply(&self, options: &mut usenet_engine::usenet::fetch::Options) {
        let seconds = Duration::from_secs;
        if let Some(n) = self.max_downloads {
            options.max_downloads = n;
        }
        if let Some(share) = self.streaming_priority {
            options.streaming_priority = share;
        }
        if let Some(s) = self.article_timeout {
            options.article_timeout = seconds(s);
        }
        if let Some(s) = self.stall_timeout {
            options.stall_timeout = seconds(s);
        }
        if let Some(s) = self.dial_timeout {
            options.dial_timeout = seconds(s);
        }
        if let Some(s) = self.idle_timeout {
            options.idle_timeout = seconds(s);
        }
        if let Some(n) = self.breaker_threshold {
            options.breaker_threshold = n;
        }
        if let Some(s) = self.breaker_cooldown {
            options.breaker_cooldown = seconds(s);
        }
    }
}

/// Articles an import's spot check takes when the configuration names no number.
const SAMPLES: u32 = 1000;

impl Config {
    pub(super) fn spot_checks(&self) -> bool {
        self.verify_mode.as_deref() == Some("sample")
    }

    /// Whether moving to `next` changes what only a fresh engine takes up.
    pub(super) fn restarts_for(&self, next: &Config) -> bool {
        self.providers != next.providers
            || self.memory != next.memory
            || self.disk != next.disk
            || self.verify_mode != next.verify_mode
            || self.verify_samples != next.verify_samples
            || self.verify_budget_ms != next.verify_budget_ms
            || self.census_shadow_concurrency != next.census_shadow_concurrency
            || self.census_max_lifetime != next.census_max_lifetime
            || self.repair != next.repair
            || self.fetching != next.fetching
    }
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Provider {
    pub(super) id: String,
    pub(super) name: Option<String>,
    pub(super) host: String,
    pub(super) port: u16,
    #[serde(default)]
    pub(super) tls: bool,
    #[serde(default)]
    pub(super) tls_skip_verify: bool,
    pub(super) user: Option<String>,
    pub(super) pass: Option<String>,
    pub(super) connections: usize,
    /// Lower goes first; the list's order when not given.
    pub(super) priority: Option<i32>,
    #[serde(default)]
    pub(super) backup: bool,
    /// Commands in flight per connection.
    pub(super) pipeline: Option<usize>,
}

impl Provider {
    /// As the engine takes it; `place` in the list orders it when no priority is given.
    pub(super) fn engine_config(&self, place: usize) -> ProviderConfig {
        ProviderConfig {
            id: self.id.clone(),
            name: self.name.clone().filter(|n| !n.trim().is_empty()).unwrap_or_else(|| self.host.clone()),
            host: self.host.clone(),
            port: self.port,
            tls: self.tls,
            tls_skip_verify: self.tls_skip_verify,
            user: self.user.clone(),
            pass: self.pass.clone(),
            connections: self.connections,
            priority: self.priority.unwrap_or(place as i32),
            backup: self.backup,
            pipeline: self.pipeline.unwrap_or(1),
        }
    }
}

impl Usenet {
    pub(super) fn configure(&self, config: Config) -> Result<(), Failure> {
        if let Some(seconds) = config.stream_idle_timeout {
            stream::set_stall(Duration::from_secs(seconds));
        }
        self.auto_repair.store(config.repair, Ordering::Relaxed);
        let mut running = self.running.lock().unwrap();
        if let Some(running) = running.as_mut()
            && !running.config.restarts_for(&config)
        {
            // Releases in memory were imported for the other setting.
            if running.config.discs != config.discs {
                self.releases.lock().unwrap().clear();
            }
            running.config = config;
            return Ok(());
        }
        // A change restarts the engine: its pools can't be swapped in place yet.
        self.streams.clear();
        self.releases.lock().unwrap().clear();
        running.take();
        let providers = config.providers.iter().enumerate().map(|(i, p)| p.engine_config(i)).collect();
        let mut options = crate::usenet::options().map_err(|e| Failure(500, e.to_string()))?;
        if let Some(memory) = config.memory {
            options.memory = memory;
        }
        if let Some(disk) = config.disk {
            options.fetch.disk_cache = disk;
        }
        config.fetching.apply(&mut options.fetch);
        options.census.on = config.verify_mode.as_deref() != Some("none");
        if config.spot_checks() {
            options.census.samples = Some(config.verify_samples.unwrap_or(SAMPLES).max(1));
        }
        if let Some(ms) = config.verify_budget_ms {
            options.census.budget = Duration::from_millis(ms);
        }
        if let Some(width) = config.census_shadow_concurrency {
            options.census.shadow_width = width.max(1);
        }
        options.census.lifetime = config.census_max_lifetime.filter(|&s| s > 0).map(Duration::from_secs);
        options.census.repairs = config.repair;
        let engine = Arc::new(Engine::start(providers, options).map_err(|e| Failure(500, e.to_string()))?);
        let notify = self.notify.get().cloned();
        let repairs = Repairs::start(&engine, self.health.clone(), self.releases.clone(), self.streams.clone(), notify.clone())
            .map_err(|e| Failure(500, e.to_string()))?;
        if let Some(events) = engine.take_events() {
            let watcher = Watcher {
                releases: self.releases.clone(),
                health: self.health.clone(),
                engine: Arc::downgrade(&engine),
                notify,
                repairs: repairs.clone(),
                auto_repair: self.auto_repair.clone(),
            };
            let watching = thread::Builder::new().name("usenet-events".into()).spawn(move || watcher.watch(events));
            if let Err(e) = watching {
                log::warn!("no thread for the usenet engine's events: {e}");
            }
        }
        log::info!("usenet engine started with {} providers", config.providers.len());
        *running = Some(Running { engine, config, repairs });
        Ok(())
    }
}
