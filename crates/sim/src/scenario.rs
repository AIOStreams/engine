use crate::peer::Behaviour;
use crate::player::Buffering;
use crate::rng::Rng;
use aiostreams_torrent::Profile;
use std::time::Duration;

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
