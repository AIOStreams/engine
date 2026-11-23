use crate::Error;
use crate::bencode::{self, Value};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Our ids for the extensions we speak; peers address us with these.
pub(crate) const UT_METADATA: u8 = 1;
pub(crate) const UT_PEX: u8 = 2;
pub(crate) const LT_DONTHAVE: u8 = 3;
pub(crate) const UT_HOLEPUNCH: u8 = 4;

/// A peer's BEP 10 handshake: its ids for each extension (0 = not spoken) and the rest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ExtHandshake {
    pub ut_metadata: u8,
    pub ut_pex: u8,
    pub ut_holepunch: u8,
    pub lt_donthave: u8,
    pub metadata_size: Option<u32>,
    pub reqq: Option<u32>,
    pub client: Option<String>,
    pub upload_only: bool,
    pub listen_port: Option<u16>,
    pub your_ip: Option<IpAddr>,
}

impl ExtHandshake {
    pub fn parse(payload: &[u8]) -> Result<ExtHandshake, Error> {
        let value = bencode::decode(payload)?;
        let d = value
            .as_dict()
            .ok_or(Error::Protocol("extension handshake is not a dictionary"))?;
        let id = |name: &str| {
            d.dict("m")
                .and_then(|m| m.int(name))
                .filter(|v| (1..=255).contains(v))
                .unwrap_or(0) as u8
        };
        let positive = |key: &str| {
            d.int(key)
                .filter(|v| *v > 0 && *v <= u32::MAX as i64)
                .map(|v| v as u32)
        };
        Ok(ExtHandshake {
            ut_metadata: id("ut_metadata"),
            ut_pex: id("ut_pex"),
            ut_holepunch: id("ut_holepunch"),
            lt_donthave: id("lt_donthave"),
            metadata_size: positive("metadata_size"),
            reqq: positive("reqq"),
            client: d
                .get("v")
                .and_then(Value::as_bytes)
                .map(|v| String::from_utf8_lossy(v).into_owned()),
            upload_only: d.int("upload_only").is_some_and(|v| v != 0),
            listen_port: d
                .int("p")
                .filter(|p| (1..=65535).contains(p))
                .map(|p| p as u16),
            your_ip: d.bytes("yourip").and_then(|b| match b.len() {
                4 => Some(IpAddr::V4(Ipv4Addr::from(<[u8; 4]>::try_from(b).unwrap()))),
                16 => Some(IpAddr::V6(Ipv6Addr::from(<[u8; 16]>::try_from(b).unwrap()))),
                _ => None,
            }),
        })
    }

    /// A private torrent's leaves out peer exchange and hole punching.
    pub fn ours(ours: Ours<'_>) -> Vec<u8> {
        let mut out = Vec::with_capacity(112);
        bencode::write_dict(&mut out, |d| {
            d.dict("m", |m| {
                m.int("lt_donthave", LT_DONTHAVE as i64);
                if !ours.private {
                    m.int("ut_holepunch", UT_HOLEPUNCH as i64);
                }
                m.int("ut_metadata", UT_METADATA as i64);
                if !ours.private {
                    m.int("ut_pex", UT_PEX as i64);
                }
            });
            if let Some(size) = ours.metadata_size {
                d.int("metadata_size", size as i64);
            }
            if let Some(port) = ours.listen {
                d.int("p", port as i64);
            }
            d.int("reqq", ours.reqq as i64)
                .bytes("v", ours.client.as_bytes());
        });
        out
    }
}

pub(crate) struct Ours<'a> {
    pub client: &'a str,
    pub reqq: u32,
    pub metadata_size: Option<u32>,
    pub listen: Option<u16>,
    pub private: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_peers_send() {
        let ours = ExtHandshake::ours(Ours {
            client: "test 1.0",
            reqq: 500,
            metadata_size: Some(31_000),
            listen: Some(6881),
            private: false,
        });
        let parsed = ExtHandshake::parse(&ours).unwrap();
        assert_eq!(parsed.ut_metadata, UT_METADATA);
        assert_eq!(parsed.ut_pex, UT_PEX);
        assert_eq!(parsed.metadata_size, Some(31_000));
        assert_eq!(parsed.reqq, Some(500));
        assert_eq!(parsed.client.as_deref(), Some("test 1.0"));
        assert_eq!(
            (parsed.lt_donthave, parsed.listen_port),
            (LT_DONTHAVE, Some(6881))
        );

        let theirs = b"d1:md11:lt_donthavei7e12:ut_holepunchi4e11:ut_metadatai0e6:ut_pexi999ee1:pi51413e11:upload_onlyi1e6:yourip4:\x01\x02\x03\x04e";
        let parsed = ExtHandshake::parse(theirs).unwrap();
        assert_eq!(
            (
                parsed.lt_donthave,
                parsed.ut_holepunch,
                parsed.ut_metadata,
                parsed.ut_pex
            ),
            (7, 4, 0, 0)
        );
        assert_eq!(parsed.listen_port, Some(51413));
        assert!(parsed.upload_only);
        assert_eq!(parsed.your_ip, Some("1.2.3.4".parse().unwrap()));
        assert!(ExtHandshake::parse(b"le").is_err());
    }
}
