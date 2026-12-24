//! Zero-copy body reader over a frozen frame (`Bytes`).

use bytes::{Buf, Bytes};

use mqtt_proto::ProtoError;
use mqtt_proto::properties::PropertyId;
use mqtt_proto::validate::checked_str;

use super::varint::{Varint, read_varint};
use crate::error::CodecError;

/// Zero-copy body reader slicing frozen `Bytes`.
pub(crate) struct Reader {
    buf: Bytes,
}

impl Reader {
    pub(crate) fn new(buf: Bytes) -> Self {
        Self { buf }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn take(&mut self, n: usize) -> Result<Bytes, CodecError> {
        if self.buf.len() < n {
            return Err(CodecError::Truncated);
        }
        Ok(self.buf.split_to(n))
    }

    pub(crate) fn u8(&mut self) -> Result<u8, CodecError> {
        if self.buf.is_empty() {
            return Err(CodecError::Truncated);
        }
        let v = self.buf[0];
        self.buf.advance(1);
        Ok(v)
    }

    pub(crate) fn u16(&mut self) -> Result<u16, CodecError> {
        if self.buf.len() < 2 {
            return Err(CodecError::Truncated);
        }
        let b = self.buf.split_to(2);
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, CodecError> {
        if self.buf.len() < 4 {
            return Err(CodecError::Truncated);
        }
        let b = self.buf.split_to(4);
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    /// Binary field: 2-byte length + bytes; zero-copy, no UTF-8 validation.
    pub(crate) fn binary(&mut self) -> Result<Bytes, CodecError> {
        let len = self.u16()? as usize;
        self.take(len)
    }

    /// UTF-8 string field: 2-byte length + strict validation (shared with the encoder side).
    pub(crate) fn string(&mut self) -> Result<String, CodecError> {
        let b = self.binary()?;
        Ok(checked_str(&b)?.to_owned())
    }

    /// Boolean property value: only 0/1 are allowed.
    pub(crate) fn boolean(&mut self, id: PropertyId) -> Result<bool, CodecError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ProtoError::MalformedProperty(id).into()),
        }
    }

    /// MQTT variable integer (property section length, Subscription Identifier).
    pub(crate) fn u32_varint(&mut self) -> Result<u32, CodecError> {
        match read_varint(&self.buf) {
            Varint::Complete(value, width) => {
                self.buf.advance(width);
                Ok(value)
            }
            Varint::Incomplete => Err(CodecError::Truncated),
            Varint::Malformed => Err(CodecError::MalformedRemainingLength),
        }
    }
}
