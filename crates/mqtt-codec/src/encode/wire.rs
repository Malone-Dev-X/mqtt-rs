//! Wire primitives shared by the frame, property, and packet encoders.

use bytes::{BufMut, Bytes, BytesMut};
use mqtt_proto::ProtoError;

use crate::error::CodecError;

/// Byte sink shared by real encoding and allocation-free length counting.
pub(crate) trait WireSink {
    fn put_u8(&mut self, value: u8);
    fn put_u16(&mut self, value: u16);
    fn put_u32(&mut self, value: u32);
    fn extend_from_slice(&mut self, src: &[u8]);
}

impl WireSink for BytesMut {
    fn put_u8(&mut self, value: u8) {
        BufMut::put_u8(self, value);
    }

    fn put_u16(&mut self, value: u16) {
        BufMut::put_u16(self, value);
    }

    fn put_u32(&mut self, value: u32) {
        BufMut::put_u32(self, value);
    }

    fn extend_from_slice(&mut self, src: &[u8]) {
        BufMut::put_slice(self, src);
    }
}

/// Sink that counts bytes without allocating or retaining output.
pub(super) struct CountSink {
    len: usize,
}

impl CountSink {
    pub(super) const fn new() -> Self {
        Self { len: 0 }
    }

    pub(super) const fn len(&self) -> usize {
        self.len
    }
}

impl WireSink for CountSink {
    fn put_u8(&mut self, _value: u8) {
        self.len += 1;
    }

    fn put_u16(&mut self, _value: u16) {
        self.len += 2;
    }

    fn put_u32(&mut self, _value: u32) {
        self.len += 4;
    }

    fn extend_from_slice(&mut self, src: &[u8]) {
        self.len += src.len();
    }
}

/// Encode a variable integer (Remaining Length, property length, varint fields).
pub(super) fn encode_varint<S: WireSink>(dst: &mut S, mut value: u32) {
    loop {
        let byte = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            dst.put_u8(byte | 0x80);
        } else {
            dst.put_u8(byte);
            break;
        }
    }
}

/// Encode a length-prefixed UTF-8 string.
///
/// # Errors
/// Returns [`ProtoError::StringTooLong`] when the string exceeds the MQTT
/// two-byte length limit; nothing is written in that case.
pub(super) fn encode_utf8<S: WireSink>(buf: &mut S, s: &str) -> Result<(), CodecError> {
    let len = u16::try_from(s.len()).map_err(|_| CodecError::Proto(ProtoError::StringTooLong))?;
    buf.put_u16(len);
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

/// Encode a length-prefixed binary field.
///
/// # Errors
/// Returns [`ProtoError::StringTooLong`] when the data exceeds the MQTT
/// two-byte length limit; nothing is written in that case.
pub(super) fn encode_binary<S: WireSink>(buf: &mut S, b: &Bytes) -> Result<(), CodecError> {
    let len = u16::try_from(b.len()).map_err(|_| CodecError::Proto(ProtoError::StringTooLong))?;
    buf.put_u16(len);
    buf.extend_from_slice(b);
    Ok(())
}

/// Encode a property string: `Properties::insert` already enforces the
/// MQTT two-byte limit, so this path cannot truncate.
pub(super) fn encode_utf8_bounded<S: WireSink>(buf: &mut S, s: &str) {
    debug_assert!(
        u16::try_from(s.len()).is_ok(),
        "property string exceeds MQTT limit"
    );
    buf.put_u16(s.len() as u16);
    buf.extend_from_slice(s.as_bytes());
}

/// Encode property binary data under the same `Properties` invariant.
pub(super) fn encode_binary_bounded<S: WireSink>(buf: &mut S, b: &Bytes) {
    debug_assert!(
        u16::try_from(b.len()).is_ok(),
        "property data exceeds MQTT limit"
    );
    buf.put_u16(b.len() as u16);
    buf.extend_from_slice(b);
}
