//! Usenet with no I/O of its own: NZBs, yEnc, NNTP, and fetching articles from providers.

pub mod article;
pub mod fetch;
pub mod memory;
pub mod nntp;
pub mod nzb;
mod time;
pub mod yenc;

pub use time::Time;
