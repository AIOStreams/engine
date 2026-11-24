//! The usenet configuration the parent pushes, and the engine it starts.

use super::*;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Config {
    pub(super) providers: Vec<Provider>,
    /// Bytes for articles in flight and in memory.
    pub(super) memory: Option<usize>,
    /// Articles a stream's read-ahead may keep in flight.
    pub(super) prefetch_segments: Option<u32>,
    /// Seconds a player may take no bytes before its connection is dropped, for every
    /// stream served; zero for never.
    pub(super) stream_idle_timeout: Option<u64>,
    /// Rewrite a Matroska file's lost bytes as Void elements; on when not given.
    pub(super) matroska_hole_fill: Option<bool>,
    /// `census` (the default) checks every import's articles; `none` doesn't.
    pub(super) verify_mode: Option<String>,
    /// Milliseconds an import waits past its end for its census.
    pub(super) verify_budget_ms: Option<u64>,
    /// Articles a census checks at a time once its import has ended.
    pub(super) census_shadow_concurrency: Option<usize>,
}

impl Config {
    /// Whether moving to `next` changes what only a fresh engine takes up.
    pub(super) fn restarts_for(&self, next: &Config) -> bool {
        self.providers != next.providers
            || self.memory != next.memory
            || self.verify_mode != next.verify_mode
            || self.verify_budget_ms != next.verify_budget_ms
            || self.census_shadow_concurrency != next.census_shadow_concurrency
    }
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Provider {
    pub(super) id: String,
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

impl Usenet {
    pub(super) fn configure(&self, config: Config) -> Result<(), Failure> {
        if let Some(seconds) = config.stream_idle_timeout {
            stream::set_stall(Duration::from_secs(seconds));
        }
        let mut running = self.running.lock().unwrap();
        if let Some(running) = running.as_mut()
            && !running.config.restarts_for(&config)
        {
            running.config = config;
            return Ok(());
        }
        // A change restarts the engine: its pools can't be swapped in place yet.
        self.streams.clear();
        self.releases.lock().unwrap().clear();
        running.take();
        let providers = config
            .providers
            .iter()
            .enumerate()
            .map(|(i, p)| ProviderConfig {
                id: p.id.clone(),
                host: p.host.clone(),
                port: p.port,
                tls: p.tls,
                tls_skip_verify: p.tls_skip_verify,
                user: p.user.clone(),
                pass: p.pass.clone(),
                connections: p.connections,
                priority: p.priority.unwrap_or(i as i32),
                backup: p.backup,
                pipeline: p.pipeline.unwrap_or(1),
            })
            .collect();
        let mut options = crate::usenet::options().map_err(|e| Failure(500, e.to_string()))?;
        if let Some(memory) = config.memory {
            options.memory = memory;
        }
        options.census.on = config.verify_mode.as_deref() != Some("none");
        if let Some(ms) = config.verify_budget_ms {
            options.census.budget = Duration::from_millis(ms);
        }
        if let Some(width) = config.census_shadow_concurrency {
            options.census.shadow_width = width.max(1);
        }
        let engine = Arc::new(Engine::start(providers, options).map_err(|e| Failure(500, e.to_string()))?);
        if let Some(events) = engine.take_events() {
            let (releases, health, engine) = (self.releases.clone(), self.health.clone(), Arc::downgrade(&engine));
            let notify = self.notify.get().cloned();
            let watching = thread::Builder::new()
                .name("usenet-events".into())
                .spawn(move || watch(events, &releases, &health, &engine, notify));
            if let Err(e) = watching {
                log::warn!("no thread for the usenet engine's events: {e}");
            }
        }
        *running = Some(Running { engine, config });
        Ok(())
    }
}
