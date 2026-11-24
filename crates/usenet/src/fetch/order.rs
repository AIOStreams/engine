//! The order providers are asked for an article.

use super::affinity::Affinity;
use super::provider::Provider;
use crate::Time;
use crate::nzb::ContentHash;
use std::cmp::Ordering;

/// Primaries then backups. Within each, the healthy ones, or only when none is, the
/// tripped ones, by `compare`; then those demoted for the release go last.
pub fn candidates(providers: &[Provider], affinity: &Affinity, release: Option<ContentHash>, now: Time) -> Vec<usize> {
    let mut order = Vec::with_capacity(providers.len());
    for backup in [false, true] {
        let tier: Vec<usize> = (0..providers.len())
            .filter(|&i| providers[i].config.backup == backup)
            .collect();
        let healthy: Vec<usize> = tier.iter().copied().filter(|&i| !providers[i].tripped(now)).collect();
        let mut chosen = if healthy.is_empty() { tier } else { healthy };
        chosen.sort_by(|&a, &b| compare(&providers[a], &providers[b], now));
        order.extend(chosen);
    }
    if let Some(release) = release
        && order.len() > 1
    {
        order.sort_by_key(|&i| affinity.is_demoted(release, i, now));
    }
    order
}

/// Configured priority; then a provider missing much more content than the other;
/// then one with room and no measurement yet, so every provider gets measured; then
/// one with room over a full one; then the least backlog for its measured speed, or
/// the most room while neither is measured; then the faster to serve.
fn compare(a: &Provider, b: &Provider, now: Time) -> Ordering {
    let by_priority = a.config.priority.cmp(&b.config.priority);
    if by_priority != Ordering::Equal {
        return by_priority;
    }
    let (a_miss, a_rate, a_ms) = a.measures();
    let (b_miss, b_rate, b_ms) = b.measures();
    if (a_miss - b_miss).abs() > 0.2 {
        return a_miss.total_cmp(&b_miss);
    }
    let (a_free, b_free) = (a.free_slots(now), b.free_slots(now));
    let a_unmeasured = a_rate == 0.0 && a_free > 0;
    let b_unmeasured = b_rate == 0.0 && b_free > 0;
    if a_unmeasured != b_unmeasured {
        return b_unmeasured.cmp(&a_unmeasured);
    }
    if (a_free == 0) != (b_free == 0) {
        return (a_free == 0).cmp(&(b_free == 0));
    }
    if a_rate > 0.0 && b_rate > 0.0 {
        let a_load = a.in_flight as f64 / (a_rate * a.depth() as f64);
        let b_load = b.in_flight as f64 / (b_rate * b.depth() as f64);
        if a_load != b_load {
            return a_load.total_cmp(&b_load);
        }
    } else if a_free != b_free {
        return b_free.cmp(&a_free);
    }
    a_ms.total_cmp(&b_ms)
}
