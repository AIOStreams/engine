use super::{AnnounceEvent, AnnounceReply, AnnounceRequest, Counts};
use crate::InfoHash;
use crate::bencode::{self, Value};
use crate::wire::pex::compact;

pub(crate) fn announce_url(base: &str, req: &AnnounceRequest) -> String {
    let mut url = String::from(base);
    url.push(if base.contains('?') { '&' } else { '?' });
    url.push_str(&format!(
        "info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&corrupt={}&key={:08X}",
        escape(req.info_hash.as_bytes()),
        escape(&req.peer_id),
        req.port.max(1),
        req.uploaded,
        req.downloaded,
        req.left,
        req.corrupt,
        req.key,
    ));
    match req.event {
        AnnounceEvent::None => {}
        AnnounceEvent::Started => url.push_str("&event=started"),
        AnnounceEvent::Completed => url.push_str("&event=completed"),
        AnnounceEvent::Stopped => url.push_str("&event=stopped"),
    }
    url.push_str(&format!(
        "&numwant={}&compact=1&no_peer_id=1&supportcrypto=1&redundant={}",
        req.numwant, req.redundant
    ));
    url
}

fn escape(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        if b.is_ascii_alphanumeric() || b"-_!.~*()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02x}"));
        }
    }
    out
}

/// BEP 48: the announce URL with `announce` in its last path part turned into `scrape`.
pub(crate) fn scrape_url(announce: &str, hashes: &[InfoHash]) -> Option<String> {
    let (path, query) = announce.split_once('?').unwrap_or((announce, ""));
    let (base, last) = path.rsplit_once('/')?;
    let rest = last.strip_prefix("announce")?;
    let mut url = format!("{base}/scrape{rest}");
    let mut sep = '?';
    if !query.is_empty() {
        url.push('?');
        url.push_str(query);
        sep = '&';
    }
    for hash in hashes {
        url.push(sep);
        url.push_str("info_hash=");
        url.push_str(&escape(hash.as_bytes()));
        sep = '&';
    }
    Some(url)
}

pub(crate) fn parse_scrape(body: &[u8]) -> Result<Vec<(InfoHash, Counts)>, String> {
    let value = bencode::decode(body).map_err(|e| e.to_string())?;
    let d = value
        .as_dict()
        .ok_or("tracker answer is not a dictionary")?;
    if let Some(reason) = d.bytes("failure reason") {
        return Err(String::from_utf8_lossy(reason).into_owned());
    }
    let files = d.dict("files").ok_or("no files in the scrape answer")?;
    let count = |f: &bencode::Dict<'_>, key: &str| {
        f.int(key).map_or(0, |v| v.clamp(0, u32::MAX as i64) as u32)
    };
    Ok(files
        .iter()
        .filter_map(|(hash, f)| {
            let hash = InfoHash::new(hash.try_into().ok()?);
            let f = f.as_dict()?;
            let counts = Counts {
                seeders: count(f, "complete"),
                leechers: count(f, "incomplete"),
            };
            Some((hash, counts))
        })
        .collect())
}

pub(crate) fn parse_announce(body: &[u8]) -> Result<AnnounceReply, String> {
    let value = bencode::decode(body).map_err(|e| e.to_string())?;
    let d = value
        .as_dict()
        .ok_or("tracker answer is not a dictionary")?;
    if let Some(reason) = d.bytes("failure reason") {
        return Err(String::from_utf8_lossy(reason).into_owned());
    }
    let count = |key: &str| {
        d.int(key)
            .filter(|v| *v >= 0)
            .map(|v| v.min(u32::MAX as i64) as u32)
    };
    let mut peers = Vec::new();
    match d.get("peers") {
        Some(Value::Bytes(b)) => {
            peers.extend(b.as_chunks::<6>().0.iter().filter_map(|c| compact(c)))
        }
        Some(Value::List(list)) => {
            for p in list.iter().filter_map(Value::as_dict) {
                let ip = p.str("ip").and_then(|ip| ip.parse().ok());
                let port = p.int("port").filter(|p| (1..=65535).contains(p));
                if let (Some(ip), Some(port)) = (ip, port) {
                    peers.push(std::net::SocketAddr::new(ip, port as u16));
                }
            }
        }
        _ => {}
    }
    if let Some(b) = d.bytes("peers6") {
        peers.extend(b.as_chunks::<18>().0.iter().filter_map(|c| compact(c)));
    }
    Ok(AnnounceReply {
        peers,
        interval: count("interval"),
        seeders: count("complete"),
        leechers: count("incomplete"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_the_query() {
        let mut hash = [0; 20];
        for (i, b) in hash.iter_mut().enumerate() {
            *b = u8::from_str_radix(&"36c49c07fa0bfbb3f99405bd4a8fe4c1e2f34525"[i * 2..i * 2 + 2], 16).unwrap();
        }
        let req = AnnounceRequest {
            info_hash: InfoHash::new(hash),
            peer_id: *b"-AS1000-KHUjT.TtYwH7",
            key: 0xce10_3642,
            downloaded: 0,
            uploaded: 0,
            left: 1_048_576,
            corrupt: 0,
            redundant: 0,
            event: AnnounceEvent::Started,
            numwant: 200,
            port: 6881,
        };
        // As libtorrent announces this torrent.
        assert_eq!(
            announce_url("http://t.example/announce", &req),
            "http://t.example/announce?info_hash=6%c4%9c%07%fa%0b%fb%b3%f9%94%05%bdJ%8f%e4%c1%e2%f3E%25&peer_id=-AS1000-KHUjT.TtYwH7&port=6881&uploaded=0&downloaded=0&left=1048576&corrupt=0&key=CE103642&event=started&numwant=200&compact=1&no_peer_id=1&supportcrypto=1&redundant=0"
        );
        let url = announce_url("https://t.example/announce?passkey=x", &req);
        assert!(url.starts_with("https://t.example/announce?passkey=x&info_hash=6%c4"));
    }

    #[test]
    fn reads_compact_and_dictionary_peers() {
        let compact =
            b"d8:completei5e10:incompletei2e8:intervali900e5:peers6:\x0a\x00\x00\x01\x1a\xe1e";
        let r = parse_announce(compact).unwrap();
        assert_eq!(
            (r.seeders, r.leechers, r.interval),
            (Some(5), Some(2), Some(900))
        );
        assert_eq!(r.peers, vec!["10.0.0.1:6881".parse().unwrap()]);
        let dicts = b"d5:peersld2:ip8:10.0.0.24:porti80eed2:ip3:bad4:porti1eeee";
        assert_eq!(
            parse_announce(dicts).unwrap().peers,
            vec!["10.0.0.2:80".parse().unwrap()]
        );
        assert_eq!(
            parse_announce(b"d14:failure reason4:nopee").unwrap_err(),
            "nope"
        );
    }

    #[test]
    fn scrapes_where_the_announce_url_allows() {
        let hashes = [InfoHash::new([0xab; 20])];
        let url = scrape_url("http://t.example/x/announce.php?k=1", &hashes).unwrap();
        assert!(url.starts_with("http://t.example/x/scrape.php?k=1&info_hash=%ab"));
        assert!(scrape_url("http://t.example/a", &hashes).is_none());
        let mut body = b"d5:filesd20:".to_vec();
        body.extend_from_slice(&[0xab; 20]);
        body.extend_from_slice(b"d8:completei7e10:incompletei3eeee");
        assert_eq!(
            parse_scrape(&body).unwrap(),
            [(
                hashes[0],
                Counts {
                    seeders: 7,
                    leechers: 3
                }
            )]
        );
    }
}
