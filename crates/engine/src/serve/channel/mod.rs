//! Node's IPC channel to this process, `NODE_CHANNEL_FD`: JSON lines, with sockets passed
//! alongside them.

#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

#[cfg(unix)]
pub use unix::Channel;
#[cfg(windows)]
pub use windows::Channel;

impl Channel {
    pub fn from_env() -> std::io::Result<Option<Channel>> {
        match std::env::var("NODE_CHANNEL_FD").ok().and_then(|fd| fd.parse().ok()) {
            Some(fd) => Channel::open(fd).map(Some),
            None => Ok(None),
        }
    }
}
