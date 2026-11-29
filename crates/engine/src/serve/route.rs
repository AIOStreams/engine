//! How an engine's traffic is leaving now, for the host's status page.

use serde_json::{Value, json};

/// `null` while the engine has no route, as when it isn't running.
pub(super) fn status(engine: &str) -> Value {
    let Some(route) = crate::running_route(engine) else {
        return Value::Null;
    };
    let status = route.status();
    let failure = |f: Option<net::Failure>| f.map(|f| json!({ "at": f.at, "message": f.message }));
    json!({
        "bind": status.bind.map(|b| json!({ "name": b.name, "address": b.address })),
        "proxy": status.proxy.map(|p| json!({
            "address": p.address,
            "lastOk": p.last_ok,
            "lastError": failure(p.last_error),
        })),
        "tunnel": status.tunnel.map(|t| json!({
            "up": t.up,
            "since": t.since,
            "endpoint": t.endpoint,
            "addresses": t.addresses,
            "handshake": t.handshake,
            "received": t.received,
            "sent": t.sent,
            "lastError": failure(t.last_error),
        })),
    })
}
