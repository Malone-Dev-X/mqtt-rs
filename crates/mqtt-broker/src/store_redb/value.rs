//! Borrowed byte-slice redb value preserving the legacy `Vec<u8>` disk encoding.
//!
//! Redb stores `Vec<u8>` values with a varint length prefix followed by raw bytes and
//! reconstructs an owned `Vec<u8>` on every read. Existing broker databases use that
//! value type, so this wrapper keeps the exact type name and wire encoding while
//! returning a borrowed slice from [`redb::Value::from_bytes`].

use redb::{TypeName, Value};

#[derive(Debug)]
pub(super) struct RedbBytes;

pub(super) struct EncodedBytes(Vec<u8>);

impl AsRef<[u8]> for EncodedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Value for RedbBytes {
    type SelfType<'a> = &'a [u8];
    type AsBytes<'a> = EncodedBytes;

    fn fixed_width() -> Option<usize> {
        <Vec<u8> as Value>::fixed_width()
    }

    fn from_bytes<'a>(data: &'a [u8]) -> Self::SelfType<'a>
    where
        Self: 'a,
    {
        let Some(&tag) = data.first() else {
            return &[];
        };
        let (length, offset): (usize, usize) = match tag {
            0..=253 => (usize::from(tag), 1),
            254 => {
                let Some(bytes) = data.get(1..3) else {
                    return &[];
                };
                let Ok(bytes) = <[u8; 2]>::try_from(bytes) else {
                    return &[];
                };
                (usize::from(u16::from_le_bytes(bytes)), 3)
            }
            255 => {
                let Some(bytes) = data.get(1..5) else {
                    return &[];
                };
                let Ok(bytes) = <[u8; 4]>::try_from(bytes) else {
                    return &[];
                };
                (u32::from_le_bytes(bytes) as usize, 5)
            }
        };
        if offset.checked_add(length) != Some(data.len()) {
            return &[];
        }
        &data[offset..]
    }

    fn as_bytes<'a, 'b: 'a>(value: &'a Self::SelfType<'b>) -> EncodedBytes
    where
        Self: 'b,
    {
        let data: &'b [u8] = value;
        let mut encoded = Vec::with_capacity(data.len().saturating_add(5));
        encode_varint_len(data.len(), &mut encoded);
        encoded.extend_from_slice(data);
        EncodedBytes(encoded)
    }

    fn type_name() -> TypeName {
        <Vec<u8> as Value>::type_name()
    }
}

fn encode_varint_len(len: usize, output: &mut Vec<u8>) {
    if len < 254 {
        output.push(len as u8);
    } else if let Ok(len) = u16::try_from(len) {
        output.push(254);
        output.extend_from_slice(&len.to_le_bytes());
    } else {
        output.push(255);
        // Redb's `Vec<u8>` encoding stores the element count as u32.
        output.extend_from_slice(&(len as u32).to_le_bytes());
    }
}
