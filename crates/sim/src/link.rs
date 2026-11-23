use crate::rng::Rng;
use aiostreams_torrent::Time;
use std::time::Duration;

const MIN_RTO: Duration = Duration::from_millis(200);

/// One direction of a connection. Bytes arrive in order after the delay and
/// some jitter; a lost segment holds back everything behind it until resent.
pub struct Link {
    delay: Duration,
    jitter: Duration,
    loss: f64,
    last: Time,
}

impl Link {
    pub fn new(delay: Duration, jitter: Duration, loss: f64) -> Link {
        Link {
            delay,
            jitter,
            loss,
            last: Time::ZERO,
        }
    }

    /// When bytes finished sending at `sent` arrive.
    pub fn arrival(&mut self, sent: Time, rng: &mut Rng) -> Time {
        let mut at = sent + self.delay + self.jitter.mul_f64(rng.unit());
        if rng.chance(self.loss) {
            at += MIN_RTO.max(self.delay * 4);
        }
        self.last = self.last.max(at);
        self.last
    }

    pub fn reset(&mut self) {
        self.last = Time::ZERO;
    }
}
