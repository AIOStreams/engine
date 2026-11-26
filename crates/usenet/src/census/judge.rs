//! What a census says of a release's files.

use super::*;

/// What a census says of a release's playable files.
#[derive(Debug, Clone, Serialize)]
pub struct Judgement {
    /// `None` when the evidence says nothing: a full census that didn't finish, or one
    /// that answered nothing.
    pub verdict: Option<Verdict>,
    /// The files damaged past what padding covers.
    pub failed: Vec<String>,
}

/// Judges each target, a file named by its selector and the posted files it reads,
/// by the damage `snapshot` confirmed among them. Every target failing fails the
/// release, finished or not, as answers still to come only add damage; any damage
/// degrades it; a spot check never calls it clean.
pub fn judge(snapshot: &Snapshot, spot: bool, targets: &[(String, Vec<u32>)], nzb: &Nzb) -> Judgement {
    let silent = Judgement {
        verdict: None,
        failed: Vec::new(),
    };
    if snapshot.sampled == 0 || targets.is_empty() {
        return silent;
    }
    let mut any = false;
    let mut failed = Vec::new();
    for (selector, files) in targets {
        let runs = Runs::from(&snapshot.holes.iter().copied().filter(|r| files.contains(&r.file)).collect::<Vec<_>>());
        let (bytes, segments) = files.iter().filter_map(|&f| nzb.files.get(f as usize)).fold((0, 0), |(b, s), f| (b + f.encoded_size, s + f.segments.len() as u64));
        any |= runs.total() > 0;
        if holes::classify(&runs, bytes, bytes / segments.max(1)) == Verdict::Failed {
            failed.push(selector.clone());
        }
    }
    let verdict = match (any, failed.len() == targets.len()) {
        (true, true) => Some(Verdict::Failed),
        _ if !spot && !snapshot.complete => return silent,
        (true, false) => Some(Verdict::Degraded),
        (false, _) if spot => None,
        (false, _) => Some(Verdict::Clean),
    };
    Judgement { verdict, failed }
}
