use std::fmt;

pub struct Usage {
    user_ms: u64,
    system_ms: u64,
    peak_rss_kib: u64,
    reads: u64,
    writes: u64,
    faults: u64,
    switches: u64,
}

impl fmt::Display for Usage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "cpu user {} ms system {} ms | peak rss {} KiB | read calls {} write calls {} | page faults {} | context switches {}",
            self.user_ms,
            self.system_ms,
            self.peak_rss_kib,
            self.reads,
            self.writes,
            self.faults,
            self.switches
        )
    }
}

#[cfg(target_os = "linux")]
pub fn now() -> Option<Usage> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields: Vec<&str> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    let stat_field = |i: usize| fields.get(i).and_then(|f| f.parse::<u64>().ok());
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let io = std::fs::read_to_string("/proc/self/io").unwrap_or_default();
    let field = |text: &str, key: &str| {
        text.lines()
            .find(|l| l.starts_with(key))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
    };
    Some(Usage {
        user_ms: stat_field(11)? * 10,
        system_ms: stat_field(12)? * 10,
        peak_rss_kib: field(&status, "VmHWM"),
        reads: field(&io, "syscr"),
        writes: field(&io, "syscw"),
        faults: stat_field(7)?,
        switches: field(&status, "voluntary_ctxt_switches")
            + field(&status, "nonvoluntary_ctxt_switches"),
    })
}

#[cfg(not(target_os = "linux"))]
pub fn now() -> Option<Usage> {
    None
}
