use crate::peer::Behaviour;
use crate::player::Buffering;
use crate::rng::Rng;
use std::time::Duration;
use torrent::Profile;

const KIB: f64 = 1024.0;
const MIB: f64 = 1024.0 * 1024.0;
const LENGTH: u64 = 512 << 20;

/// A swarm, and a stream played from it.
pub struct Scenario {
    pub name: &'static str,
    pub about: &'static str,
    pub length: u64,
    pub piece_length: u32,
    /// Bytes a second.
    pub bitrate: f64,
    /// Bytes played from the start.
    pub play: u64,
    pub buffering: Buffering,
    pub seek: Option<(u64, u64)>,
    pub disk: u64,
    pub profile: Profile,
    /// Keeps the torrent's files, running until every piece is written.
    pub keep: bool,
    pub peers: fn(&mut Rng) -> Vec<Behaviour>,
    /// Torrents played at the same time, each from its own swarm.
    pub players: usize,
    /// Torrents read whole as fast as they come, each from its own swarm.
    pub downloads: usize,
    /// Bytes a second every peer's sends share on the way in.
    pub line: Option<f64>,
    /// The session's memory budget, when not the profile's.
    pub memory: Option<u64>,
    /// Players tell the core their file's bitrate when they open it.
    pub tell_bitrate: bool,
}

pub fn all() -> Vec<Scenario> {
    let base = |name, about, piece_length, peers| Scenario {
        name,
        about,
        length: LENGTH,
        piece_length,
        bitrate: 1.5 * MIB,
        play: 96 << 20,
        buffering: Buffering::default(),
        seek: None,
        disk: 0,
        profile: Profile::Desktop,
        keep: false,
        peers,
        players: 1,
        downloads: 0,
        line: None,
        memory: None,
        tell_bitrate: true,
    };
    // As the server runs: its profile and memory budget, behind a home line.
    let server = |name, about, piece_length, peers, players, downloads, line: f64| Scenario {
        length: 1 << 30,
        profile: Profile::Server,
        players,
        downloads,
        line: Some(line * MIB),
        memory: Some(512_000_000),
        ..base(name, about, piece_length, peers)
    };
    vec![
        base(
            "healthy",
            "40 seeds from 64 KiB/s to 4 MiB/s, 10-60 ms away",
            1 << 20,
            healthy,
        ),
        base(
            "mobile",
            "the same seeds over a phone link: 80-200 ms, jitter, 1% loss",
            2 << 20,
            mobile,
        ),
        base(
            "flaky",
            "half the seeds misbehave: unreachable, choking, stalling, skipping, leaving",
            512 << 10,
            flaky,
        ),
        Scenario {
            bitrate: MIB,
            ..base(
                "thin",
                "six seeds from 150 to 500 KiB/s, not far above the bitrate",
                4 << 20,
                thin,
            )
        },
        base(
            "satellite",
            "40 seeds 300-350 ms away, 0.5% loss",
            1 << 20,
            satellite,
        ),
        Scenario {
            bitrate: 2.0 * MIB,
            ..base(
                "public",
                "40 seeds as public swarms behave, about twice the bitrate between them: rates swing, some rechoke, pause, skip or can't be reached",
                2 << 20,
                public,
            )
        },
        base(
            "poison",
            "healthy, with three seeds sending bad blocks",
            1 << 20,
            poison,
        ),
        Scenario {
            play: 192 << 20,
            seek: Some((160 << 20, 16 << 20)),
            ..base(
                "rewatch",
                "healthy, seeking back from 160 MiB to 16 MiB, long out of memory",
                1 << 20,
                healthy,
            )
        },
        Scenario {
            profile: Profile::Lite,
            ..base(
                "lite",
                "healthy, on a TV's memory budget with 16 MiB pieces",
                16 << 20,
                healthy,
            )
        },
        Scenario {
            profile: Profile::Lite,
            play: 128 << 20,
            seek: Some((96 << 20, 0)),
            ..base(
                "lite-back",
                "lite, going back to the start from 96 MiB",
                16 << 20,
                healthy,
            )
        },
        Scenario {
            keep: true,
            play: 16 << 20,
            ..base(
                "download",
                "healthy, keeping the whole torrent",
                1 << 20,
                healthy,
            )
        },
        Scenario {
            keep: true,
            ..base(
                "watch-keep",
                "healthy, keeping the torrent while one of its files plays",
                1 << 20,
                healthy,
            )
        },
        server("dl", "a 1 GiB file read whole as fast as it comes, healthy, 40 MiB/s line", 1 << 20, healthy, 0, 1, 40.0),
        server("dl-big", "dl with 8 MiB pieces", 8 << 20, healthy, 0, 1, 40.0),
        server("dl-public", "dl from a public swarm, 2 MiB pieces", 2 << 20, public, 0, 1, 40.0),
        Scenario {
            keep: true,
            play: 16 << 20,
            ..server("keep-public", "the dl-public swarm kept whole, for what it can give", 2 << 20, public, 1, 0, 40.0)
        },
        Scenario {
            length: 256 << 20,
            ..server("dl-thin", "a 256 MiB file read whole from six slow seeds", 4 << 20, thin, 0, 1, 40.0)
        },
        server("dl-3", "three downloads at once, healthy swarms, 2 MiB pieces, 40 MiB/s line", 2 << 20, healthy, 0, 3, 40.0),
        server("mixed", "two players and a download at once, healthy swarms, 30 MiB/s line", 2 << 20, healthy, 2, 1, 30.0),
        server("play-3", "three players at once from public swarms, 30 MiB/s line", 2 << 20, public, 3, 0, 30.0),
        Scenario {
            bitrate: 8.0 * MIB,
            play: 512 << 20,
            ..server("uhd", "an 8 MiB/s file played from a healthy swarm, 40 MiB/s line", 4 << 20, healthy, 1, 0, 40.0)
        },
        Scenario {
            bitrate: 8.0 * MIB,
            play: 512 << 20,
            ..server("uhd-flaky", "an 8 MiB/s file played from the flaky swarm, 40 MiB/s line", 4 << 20, flaky, 1, 0, 40.0)
        },
        server("slow", "a player behind a 2 MiB/s line, healthy swarm, 1.5 MiB/s file", 2 << 20, healthy, 1, 0, 2.0),
        server("slow-public", "a player behind a 2 MiB/s line, public swarm, 1.5 MiB/s file", 2 << 20, public, 1, 0, 2.0),
    ]
}

fn ms(v: f64) -> Duration {
    Duration::from_secs_f64(v / 1000.0)
}

fn seed(rng: &mut Rng, delay: (f64, f64)) -> Behaviour {
    Behaviour {
        rate: rng.log_range(64.0 * KIB, 4.0 * MIB),
        delay: ms(rng.range(delay.0, delay.1)),
        jitter: ms(5.0),
        ..Behaviour::default()
    }
}

fn healthy(rng: &mut Rng) -> Vec<Behaviour> {
    (0..40).map(|_| seed(rng, (10.0, 60.0))).collect()
}

fn mobile(rng: &mut Rng) -> Vec<Behaviour> {
    (0..40)
        .map(|_| Behaviour {
            jitter: ms(40.0),
            loss: 0.01,
            ..seed(rng, (80.0, 200.0))
        })
        .collect()
}

fn flaky(rng: &mut Rng) -> Vec<Behaviour> {
    (0..40)
        .map(|i| {
            let mut b = Behaviour {
                rate: rng.log_range(32.0 * KIB, 3.0 * MIB),
                loss: 0.005,
                ..seed(rng, (20.0, 150.0))
            };
            match i % 10 {
                0 | 1 => b.reachable = false,
                2 => b.unchoke = None,
                3 => b.unchoke = Some(ms(rng.range(2000.0, 10000.0))),
                4 => b.stall = Some(ms(rng.range(3000.0, 40000.0))),
                5 => b.skip = 0.15,
                6 => b.leave = Some(ms(rng.range(5000.0, 60000.0))),
                _ => {}
            }
            b
        })
        .collect()
}

fn thin(rng: &mut Rng) -> Vec<Behaviour> {
    (0..6)
        .map(|_| Behaviour {
            rate: rng.range(150.0 * KIB, 500.0 * KIB),
            ..seed(rng, (30.0, 120.0))
        })
        .collect()
}

fn satellite(rng: &mut Rng) -> Vec<Behaviour> {
    (0..40)
        .map(|_| Behaviour {
            loss: 0.005,
            ..seed(rng, (300.0, 350.0))
        })
        .collect()
}

fn public(rng: &mut Rng) -> Vec<Behaviour> {
    (0..40)
        .map(|i| {
            let mut b = Behaviour {
                rate: rng.log_range(8.0 * KIB, 768.0 * KIB),
                swing: 0.6,
                loss: 0.005,
                ..seed(rng, (20.0, 150.0))
            };
            match i % 10 {
                0 => b.reachable = false,
                1 | 2 => {
                    let on = ms(rng.range(10_000.0, 40_000.0));
                    b.rechoke = Some((on, ms(rng.range(3_000.0, 15_000.0))));
                }
                3 | 4 => b.hiccups = 0.05,
                5 => b.skip = 0.05,
                _ => {}
            }
            b
        })
        .collect()
}

fn poison(rng: &mut Rng) -> Vec<Behaviour> {
    let mut peers = healthy(rng);
    for p in peers.iter_mut().take(3) {
        p.corrupt = 0.2;
    }
    peers
}
