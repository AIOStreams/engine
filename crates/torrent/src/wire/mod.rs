mod extension;
mod framer;
mod handshake;
pub(crate) mod holepunch;
mod message;
pub(crate) mod metadata;
pub(crate) mod mse;
pub(crate) mod pex;

pub(crate) use extension::{ExtHandshake, LT_DONTHAVE, Ours, UT_HOLEPUNCH, UT_METADATA, UT_PEX};
pub(crate) use framer::{Frame, Framer};
pub(crate) use handshake::Handshake;
pub(crate) use message::{BlockRef, HashAsk, Message, write_piece};

/// The request size every client uses.
pub const BLOCK: u32 = 16384;
