mod extension;
mod framer;
mod handshake;
mod message;
pub(crate) mod metadata;
pub(crate) mod mse;
pub(crate) mod pex;

pub(crate) use extension::{ExtHandshake, UT_METADATA, UT_PEX};
pub(crate) use framer::{Frame, Framer};
pub(crate) use handshake::Handshake;
pub(crate) use message::{BlockRef, Message};

/// The request size every client uses.
pub const BLOCK: u32 = 16384;
