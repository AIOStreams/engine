//! Whether an address serves its file yet: an addon's link answers only once the addon has
//! resolved it.

use std::collections::BTreeMap;
use std::io::Read;
use std::time::Duration;

/// As long as an addon may take to resolve a link.
const TIMEOUT: Duration = Duration::from_secs(90);

/// The status and the file's whole size once its first byte came, following redirects.
pub(crate) fn probe(url: &str, headers: &BTreeMap<String, String>) -> Result<(u16, Option<u64>), String> {
    let agent = net::Route::direct().http(format!("engine/{}", env!("CARGO_PKG_VERSION")), TIMEOUT);
    let mut request = agent.get(url).header("range", "bytes=0-0");
    for (name, value) in headers {
        request = request.header(name, value);
    }
    let mut response = match request.call() {
        Ok(response) => response,
        Err(ureq::Error::StatusCode(status)) => return Ok((status, None)),
        Err(e) => return Err(e.to_string()),
    };
    let header = |name: &str| response.headers().get(name).and_then(|v| v.to_str().ok()).map(str::to_string);
    let size = header("content-range")
        .and_then(|range| range.rsplit_once('/').and_then(|(_, total)| total.trim().parse().ok()))
        .or_else(|| header("content-length").and_then(|length| length.trim().parse().ok()));
    let status = response.status().as_u16();
    let mut first = [0u8; 1];
    response.body_mut().as_reader().read(&mut first).map_err(|e| e.to_string())?;
    Ok((status, size))
}
