//! How much each provider's STAT is worth, learnt by asking BODY of what it claims.

use super::*;

/// Articles a provider's STAT says it has before its BODY is asked for them.
const CALIBRATION: usize = 3;
/// Present answers remembered per provider, to check again should it prove a liar.
const SOLE_EVIDENCE: usize = 4096;

/// A provider's BODY being asked for articles its STAT claimed.
#[derive(Debug)]
pub(super) struct Calibration {
    pub(super) provider: usize,
    left: usize,
    lied: bool,
    answered: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum Standing {
    #[default]
    Unknown,
    Calibrating,
    Trusted,
    Untrusted,
}

/// What each provider's STAT answers are worth, kept for the engine's life.
#[derive(Debug, Default)]
pub struct Trust {
    standing: Vec<Standing>,
    /// Bumped when a provider proves a liar, so answers asked before then are checked again.
    pub(super) revision: u32,
}

impl Trust {
    pub(super) fn standing(&self, p: usize) -> Standing {
        self.standing.get(p).copied().unwrap_or_default()
    }

    pub(super) fn set(&mut self, p: usize, standing: Standing) {
        if self.standing.len() <= p {
            self.standing.resize(p + 1, Standing::Unknown);
        }
        self.standing[p] = standing;
    }

    /// Providers not proven liars, by index; uncalibrated ones count.
    pub fn trusted(&self, providers: usize) -> Vec<usize> {
        (0..providers).filter(|&p| self.standing(p) != Standing::Untrusted).collect()
    }

    pub fn untrusted(&self, providers: usize) -> Vec<usize> {
        (0..providers).filter(|&p| self.standing(p) == Standing::Untrusted).collect()
    }
}

impl Census {
    /// Notes provider `p`'s STAT claiming an article; its first few claims calibrate it.
    pub(super) fn observe(&mut self, p: usize, flat: u32, trust: &mut Trust) {
        let sole = self.sole.entry(p).or_default();
        if sole.len() < SOLE_EVIDENCE {
            sole.push(flat);
        }
        if trust.standing(p) != Standing::Unknown {
            return;
        }
        let samples = self.samples.entry(p).or_default();
        samples.push(flat);
        if samples.len() < CALIBRATION {
            return;
        }
        let picked: Vec<u32> = samples.drain(..CALIBRATION).collect();
        trust.set(p, Standing::Calibrating);
        self.calibrations.push(Calibration {
            provider: p,
            left: picked.len(),
            lied: false,
            answered: false,
        });
        for flat in picked {
            let tag = self.ask(flat, Ask::Body, vec![p]);
            self.waiters.insert(tag, Waiter::Calibrate { provider: p });
        }
    }

    pub(super) fn calibrated(&mut self, provider: usize, result: Probed, trust: &mut Trust) {
        let Some(i) = self.calibrations.iter().position(|c| c.provider == provider) else { return };
        let c = &mut self.calibrations[i];
        c.left -= 1;
        match result {
            Probed::Missing => c.lied = true,
            Probed::Present(_) => c.answered = true,
            Probed::Unanswered | Probed::Kept => {}
        }
        if c.left > 0 {
            return;
        }
        let c = self.calibrations.remove(i);
        if c.lied {
            log::warn!("census: a provider's STAT claims articles its BODY lacks; its answers are left out");
            trust.set(provider, Standing::Untrusted);
            trust.revision += 1;
            self.requeue.extend(self.sole.remove(&provider).unwrap_or_default());
        } else if c.answered {
            trust.set(provider, Standing::Trusted);
        } else {
            // Unreachable throughout: calibrated another time, not trusted on no evidence.
            trust.set(provider, Standing::Unknown);
        }
    }
}
