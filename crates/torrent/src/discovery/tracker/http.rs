use super::{AnnounceEvent, AnnounceReply, AnnounceRequest, Counts};
use crate::InfoHash;
use crate::bencode::{self, Value};
use crate::url::percent_encode;
use crate::wire::pex::compact;

pub(crate) fn announce_url(
    base: &str,
    req: &AnnounceRequest,
    peer_id: &[u8; 20],
    key: u32,
) -> String {
    let mut url = String::from(base);
    url.push(if base.contains('?') { '&' } else { '?' });
    url.push_str("info_hash=");
    url.push_str(&percent_encode(req.info_hash.as_bytes()));
    url.push_str("&peer_id=");
    url.push_str(&percent_encode(peer_id));
    url.push_str(&format!(
        "&port={}&uploaded={}&downloaded={}&left={}&compact=1&no_peer_id=1&numwant={}&key={key:08x}",
        req.port.max(1),
        req.uploaded,
        req.downloaded,
        req.left,
        req.numwant
    ));
    match req.event {
        AnnounceEvent::None => {}
        AnnounceEvent::Started => url.push_str("&event=started"),
        AnnounceEvent::Stopped => url.push_str("&event=stopped"),
    }
    url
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
        url.push_str(&percent_encode(hash.as_bytes()));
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
        let req = AnnounceRequest {
            info_hash: InfoHash::new([0xab; 20]),
            downloaded: 1,
            uploaded: 2,
            left: 3,
            event: AnnounceEvent::Started,
            numwant: 50,
            port: 0,
        };
        let url = announce_url(
            "https://t.example/announce?passkey=x",
            &req,
            b"-AS0100-abcdefghijkl",
            1,
        );
        assert!(url.starts_with("https://t.example/announce?passkey=x&info_hash=%AB%AB"));
        assert!(
            url.contains("&peer_id=-AS0100-abcdefghijkl&port=1&uploaded=2&downloaded=1&left=3")
        );
        assert!(url.ends_with("&event=started"));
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
        assert!(url.starts_with("http://t.example/x/scrape.php?k=1&info_hash=%AB"));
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
