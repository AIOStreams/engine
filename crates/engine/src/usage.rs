use std::fmt;

pub struct Usage {
    user_ms: u64,
    system_ms: u64,
    rss_kib: u64,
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
        rss_kib: field(&status, "VmRSS"),
        peak_rss_kib: field(&status, "VmHWM"),
        reads: field(&io, "syscr"),
        writes: field(&io, "syscw"),
        faults: stat_field(7)?,
        switches: field(&status, "voluntary_ctxt_switches")
            + field(&status, "nonvoluntary_ctxt_switches"),
    })
}

#[cfg(windows)]
pub fn now() -> Option<Usage> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessIoCounters, GetProcessTimes, IO_COUNTERS};
    let ms = |t: FILETIME| ((t.dwHighDateTime as u64) << 32 | t.dwLowDateTime as u64) / 10_000;
    let zero = FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let (mut created, mut exited, mut kernel, mut user) = (zero, zero, zero, zero);
    // SAFETY: the current process's pseudo-handle and out-parameters of the right types.
    let mut memory: PROCESS_MEMORY_COUNTERS = unsafe { std::mem::zeroed() };
    let mut io: IO_COUNTERS = unsafe { std::mem::zeroed() };
    unsafe {
        let process = GetCurrentProcess();
        if GetProcessTimes(process, &mut created, &mut exited, &mut kernel, &mut user) == 0 {
            return None;
        }
        memory.cb = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
        GetProcessMemoryInfo(process, &mut memory, memory.cb);
        GetProcessIoCounters(process, &mut io);
    }
    Some(Usage {
        user_ms: ms(user),
        system_ms: ms(kernel),
        rss_kib: memory.WorkingSetSize as u64 / 1024,
        peak_rss_kib: memory.PeakWorkingSetSize as u64 / 1024,
        reads: io.ReadOperationCount,
        writes: io.WriteOperationCount,
        faults: memory.PageFaultCount as u64,
        switches: 0,
    })
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn now() -> Option<Usage> {
    None
}

impl Usage {
    /// CPU time used, user and system together.
    pub fn cpu_ms(&self) -> u64 {
        self.user_ms + self.system_ms
    }

    /// Resident memory now, in bytes.
    pub fn rss(&self) -> u64 {
        self.rss_kib * 1024
    }
}
