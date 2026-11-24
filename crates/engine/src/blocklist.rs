use aiostreams_torrent::Blocklist;
use flate2::read::GzDecoder;
use std::io::{self, Read};
use std::time::Duration;

const FETCH_TIMEOUT: Duration = Duration::from_secs(60);
/// Larger than any list in use, which run to a few tens of megabytes unpacked.
const MAX_SIZE: u64 = 256 << 20;

/// A blocklist from a file or an `http(s)` address, gzipped or not.
pub fn load_blocklist(from: &str) -> io::Result<Blocklist> {
    let bytes = if from.starts_with("http://") || from.starts_with("https://") {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(FETCH_TIMEOUT))
            .build()
            .into();
        let mut body = Vec::new();
        agent
            .get(from)
            .call()
            .map_err(io::Error::other)?
            .into_body()
            .into_reader()
            .take(MAX_SIZE)
            .read_to_end(&mut body)?;
        body
    } else {
        std::fs::read(from)?
    };
    let text = if bytes.starts_with(&[0x1f, 0x8b]) {
        let mut text = String::new();
        GzDecoder::new(&bytes[..])
            .take(MAX_SIZE)
            .read_to_string(&mut text)?;
        text
    } else {
        String::from_utf8_lossy(&bytes).into_owned()
    };
    Ok(Blocklist::parse(&text))
}
