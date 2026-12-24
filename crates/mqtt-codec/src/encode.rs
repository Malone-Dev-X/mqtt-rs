//! Frame encoding: fixed header, variable integer, and version-specific v3/v5 bodies.
//!
//! Zero-copy: write payloads and binary fields as `Bytes`/`&[u8]`, without deep copies.
//!
//! Split by responsibility: `frame` (envelope and size limits), `properties` (property
//! section), `packet` (per-packet bodies), `wire` (shared primitives).

mod frame;
mod packet;
pub(crate) mod properties;
pub(crate) mod wire;

#[cfg(test)]
pub(crate) use frame::checked_packet_len;
pub(crate) use frame::encode_packet_with_limit;
pub use frame::{encode_packet, encoded_packet_len};
pub use properties::properties_to_bytes;
