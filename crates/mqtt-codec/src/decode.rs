//! Frame decoding: coalesced/partial frames, variable integers, flags, and v3/v5 dispatch.
//!
//! Zero-copy: parse frozen `Bytes`, extracting payloads with `split_to().freeze()`,
//! without `String`/`Vec<u8>` deep copies (payload, Correlation Data, Auth Data are exempt from UTF-8 validation).
//!
//! Split by responsibility: `frame` (fixed header), `reader` (byte primitives),
//! `properties` (property section), `packet` (per-packet bodies), `varint` (shared kernel).

mod frame;
mod packet;
pub(crate) mod properties;
pub(crate) mod reader;
mod varint;

pub use frame::{
    MAX_REMAINING_LENGTH, decode_bytes, decode_frame, frame_len, probe_connect_version,
};
pub use properties::properties_from_bytes;
