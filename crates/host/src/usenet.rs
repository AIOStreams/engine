//! Usenet releases for an app: the NZB fetched from its address, imported with the
//! stream's own servers as providers, and one of its files chosen to play.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use net::Route;
use torrent_engine::torrent::Profile;
use torrent_engine::torrent::url::percent_decode;
use usenet_engine::files::{self, File};
use usenet_engine::usenet::fetch::{self, ProviderConfig};
use usenet_engine::usenet::import::{Discs, Listing};
use usenet_engine::usenet::nzb::Nzb;
use usenet_engine::{CensusOptions, Engine, Opened, Options};

/// The largest NZB fetched: a season pack's runs to a few tens of MB.
const MAX_NZB: u64 = 150 << 20;
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Connections to a server whose address names none.
const CONNECTIONS: usize = 8;
const IDLE_TRIM: Duration = Duration::from_secs(60);

/// A release imported, with its file when one could be chosen without the page.
pub(crate) struct Imported {
    pub release: Arc<Opened>,
    pub listing: Listing,
    pub file: Option<File>,
}

pub(crate) struct Setup {
    /// Bytes of what was played kept on disk.
    pub cache: u64,
    pub route: Arc<Route>,
}

/// An engine fetching from `servers`. Without a census: a device pays for it in CPU, and the
/// release is played straight away.
pub(crate) fn start(dir: &Path, profile: Profile, servers: &[String], setup: &Setup) -> Result<Arc<Engine>, String> {
    let providers = servers
        .iter()
        .enumerate()
        .map(|(place, server)| provider(server, place))
        .collect::<Result<Vec<_>, _>>()?;
    if providers.is_empty() {
        return Err("the stream names no usenet server".into());
    }
    let defaults = Options::default();
    let options = Options {
        fetch: fetch::Options {
            idle_trim: IDLE_TRIM,
            disk_cache: setup.cache,
            ..defaults.fetch.clone()
        },
        memory: memory(profile),
        route: Some(setup.route.clone()),
        cache: Some(cache_dir(dir)),
        state: Some(dir.join("usenet")),
        census: CensusOptions {
            on: false,
            ..defaults.census.clone()
        },
        ..defaults
    };
    let engine = Engine::start(providers, options).map_err(|e| e.to_string())?;
    // Holes are padded as the stream plays; nothing here reports them.
    drop(engine.take_events());
    Ok(Arc::new(engine))
}

pub(crate) fn cache_dir(dir: &Path) -> PathBuf {
    dir.join("usenet-cache")
}

/// Read-ahead and recently played articles share this.
fn memory(profile: Profile) -> usize {
    match profile {
        Profile::Lite => 64 << 20,
        Profile::Tv => 96 << 20,
        Profile::Phone => 128 << 20,
        Profile::Desktop | Profile::Server => 256 << 20,
    }
}

/// A server as Stremio lists one: `nntps://user:password@host:port/connections`.
fn provider(text: &str, place: usize) -> Result<ProviderConfig, String> {
    let bad = || format!("not a usenet server: {}", text.split('@').next_back().unwrap_or(""));
    let (tls, rest) = match text.split_once("://") {
        Some(("nntps", rest)) => (true, rest),
        Some(("nntp", rest)) => (false, rest),
        _ => return Err(bad()),
    };
    let (rest, connections) = match rest.split_once('/') {
        Some((rest, n)) if !n.is_empty() => (rest, n.parse().map_err(|_| bad())?),
        Some((rest, _)) => (rest, CONNECTIONS),
        None => (rest, CONNECTIONS),
    };
    let (auth, address) = match rest.rsplit_once('@') {
        Some((auth, address)) => (Some(auth), address),
        None => (None, rest),
    };
    let decode = |s: &str| String::from_utf8_lossy(&percent_decode(s, false)).into_owned();
    let (user, pass) = match auth.map(|a| a.split_once(':').unwrap_or((a, ""))) {
        Some((user, pass)) => (Some(decode(user)), Some(decode(pass))),
        None => (None, None),
    };
    let (host, port) = match address.rsplit_once(':') {
        Some((host, port)) => (host, port.parse().map_err(|_| bad())?),
        None => (address, if tls { 563 } else { 119 }),
    };
    if host.is_empty() {
        return Err(bad());
    }
    Ok(ProviderConfig {
        id: format!("{host}:{port}"),
        name: host.to_string(),
        host: host.to_string(),
        port,
        tls,
        tls_skip_verify: false,
        user: user.filter(|u| !u.is_empty()),
        pass: pass.filter(|p| !p.is_empty()),
        connections: connections.max(1),
        priority: place as i32,
        backup: false,
        pipeline: 1,
    })
}

/// Fetches the NZB at `url` and imports it; the file is `filename` when given, else the
/// only playable one, else none and the page chooses.
pub(crate) fn import(
    engine: &Engine,
    route: &Route,
    url: &str,
    filename: Option<&str>,
    user_agent: Option<&str>,
) -> Result<Imported, String> {
    let user_agent = match user_agent.map(str::trim) {
        Some(given) if !given.is_empty() => given.to_string(),
        _ => format!("engine/{}", env!("CARGO_PKG_VERSION")),
    };
    let agent = route.http(user_agent, FETCH_TIMEOUT);
    let text = agent
        .get(url)
        .call()
        .map_err(|e| format!("the NZB could not be fetched: {e}"))?
        .body_mut()
        .with_config()
        .limit(MAX_NZB)
        .read_to_vec()
        .map_err(|e| format!("the NZB could not be read: {e}"))?;
    let nzb = Nzb::parse(&text).map_err(|e| e.to_string())?;
    let added = engine.add(nzb, &text, None, Discs::Titles).map_err(|e| e.to_string())?;
    let listing = added.listing;
    if !listing.streamable {
        let why = match (&listing.dead, &listing.unavailable) {
            (Some(_), _) => "the release is gone from the servers".to_string(),
            (_, Some(why)) => why.clone(),
            _ => "the release has nothing to play".to_string(),
        };
        return Err(why);
    }
    let release = engine.open(added.release);
    let file = match filename {
        Some(_) => files::named(&listing, &release, filename).map_err(|e| e.to_string())?,
        None => match files::sole(&listing) {
            Some(selector) => files::file(&listing, &release, &selector).map_err(|e| e.to_string())?,
            None => None,
        },
    };
    Ok(Imported { release, listing, file })
}

/// The file the page chose by its selector.
pub(crate) fn choose(release: &Opened, listing: &Listing, selector: &str) -> Result<File, String> {
    files::file(listing, release, selector)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "the release has no such file".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_stremio_servers() {
        let p = provider("nntps://me%40x:p%3Aw@news.example.com:443/12", 0).unwrap();
        assert_eq!((p.host.as_str(), p.port, p.tls, p.connections), ("news.example.com", 443, true, 12));
        assert_eq!((p.user.as_deref(), p.pass.as_deref()), (Some("me@x"), Some("p:w")));
        let plain = provider("nntp://news.example.com", 1).unwrap();
        assert_eq!((plain.port, plain.tls, plain.connections, plain.user), (119, false, CONNECTIONS, None));
    }
}
