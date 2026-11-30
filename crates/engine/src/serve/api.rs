use super::files::Files;
use super::torrent::Torrents;
use super::usenet::Usenet;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Instant;
use stream::{Handler, Reply, Request};
use torrent_engine::torrent::url::percent_decode;

/// The control API, for the process that started this one. Each engine starts with
/// the first configuration pushed to it, under `/usenet` and `/torrent`; `/files` serves
/// other clients' downloads.
pub struct Api {
    token: String,
    started: Instant,
    pub usenet: Usenet,
    pub torrents: Torrents,
    pub files: Files,
}

/// What this program is, for the host to show.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Info {
    version: &'static str,
    uptime_ms: u64,
    /// Resident bytes and CPU time used, where the platform reports them.
    #[serde(skip_serializing_if = "Option::is_none")]
    memory: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cpu_ms: Option<u64>,
}

impl Api {
    pub fn new(token: String) -> Api {
        Api {
            token,
            started: Instant::now(),
            usenet: Usenet::default(),
            torrents: Torrents::default(),
            files: Files::default(),
        }
    }

    fn authorised(&self, request: &Request) -> bool {
        let given = request
            .header("authorization")
            .and_then(|h| h.strip_prefix("Bearer "))
            .unwrap_or("");
        given.len() == self.token.len()
            && given
                .bytes()
                .zip(self.token.bytes())
                .fold(0, |d, (a, b)| d | (a ^ b))
                == 0
    }

    fn route(&self, request: &Request) -> Result<Reply, Failure> {
        let (path, query) = request.path.split_once('?').unwrap_or((&request.path, ""));
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        match (request.method.as_str(), parts.as_slice()) {
            ("GET", ["info"]) => {
                let usage = crate::usage::now();
                Ok(json(
                    200,
                    &Info {
                        version: env!("CARGO_PKG_VERSION"),
                        uptime_ms: self.started.elapsed().as_millis() as u64,
                        memory: usage.as_ref().map(|u| u.rss()),
                        cpu_ms: usage.as_ref().map(|u| u.cpu_ms()),
                    },
                ))
            }
            ("PUT", ["log"]) => {
                let name = param(query, "level").unwrap_or_default();
                let level = crate::logger::level(name).ok_or_else(|| Failure::bad("level is error, warn, info, debug or trace"))?;
                log::set_max_level(level);
                Ok(json(200, &BTreeMap::from([("level", name)])))
            }
            ("GET", ["route", "usenet"]) => Ok(json(200, &super::route::status("USENET"))),
            ("GET", ["route", "torrent"]) => Ok(json(200, &super::route::status("TORRENT"))),
            (_, ["usenet", rest @ ..]) => self.usenet.route(request, rest, query),
            (_, ["torrent", rest @ ..]) => self.torrents.route(request, rest, query),
            (_, ["files", rest @ ..]) => self.files.route(request, rest),
            _ => Err(Failure(404, "no such endpoint".into())),
        }
    }
}

impl Api {
    /// Answers a request that needs no token, such as one handed over with its socket.
    pub fn answer(&self, request: &Request) -> Reply {
        self.route(request).unwrap_or_else(|failure| {
            if failure.0 >= 500 {
                let path = request.path.split_once('?').map_or(request.path.as_str(), |(p, _)| p);
                log::warn!("{} {path} failed: {}", request.method, failure.1);
            }
            failure.reply()
        })
    }
}

impl Handler for Api {
    fn handle(&self, request: &Request) -> Reply {
        if !self.authorised(request) {
            return Failure(401, "wrong token".into()).reply();
        }
        self.answer(request)
    }
}

/// A status and why, answered as `{"error": why}`.
pub(super) struct Failure(pub(super) u16, pub(super) String);

impl Failure {
    pub(super) fn bad(why: &str) -> Failure {
        Failure(400, why.into())
    }

    fn reply(self) -> Reply {
        json(self.0, &BTreeMap::from([("error", self.1)]))
    }
}

pub(super) fn parse<'a, T: Deserialize<'a>>(body: &'a [u8]) -> Result<T, Failure> {
    serde_json::from_slice(body).map_err(|e| Failure(400, e.to_string()))
}

pub(super) fn param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
}

/// `plus` reads `+` as a space, as a query does and a path doesn't.
pub(super) fn decode(text: &str, plus: bool) -> String {
    String::from_utf8_lossy(&percent_decode(text, plus)).into_owned()
}

/// What an archive is named and dated: `name` and `time` (epoch seconds) when given.
pub(super) fn archive_params(query: &str, fallback: &str) -> (String, u64) {
    let name = param(query, "name").map(|n| decode(n, true)).filter(|n| !n.is_empty());
    let time = param(query, "time").and_then(|t| t.parse().ok()).unwrap_or(0);
    (name.unwrap_or_else(|| fallback.to_string()), time)
}

pub(super) fn json(status: u16, value: &impl Serialize) -> Reply {
    Reply::Body {
        status,
        content_type: "application/json",
        body: serde_json::to_vec(value).unwrap_or_default(),
    }
}
