//! Bounds-checked primitive reader for the persistence payload.

pub(super) struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(super) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    pub(super) fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    pub(super) fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| "length overflow".to_owned())?;
        if end > self.bytes.len() {
            return Err("unexpected end of file".into());
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub(super) fn u8(&mut self) -> Result<u8, String> {
        self.take(1)?
            .first()
            .copied()
            .ok_or_else(|| "unexpected end of file".to_owned())
    }

    pub(super) fn u16(&mut self) -> Result<u16, String> {
        let bytes: [u8; 2] = self
            .take(2)?
            .try_into()
            .map_err(|_| "unexpected end of file".to_owned())?;
        Ok(u16::from_le_bytes(bytes))
    }

    pub(super) fn u32(&mut self) -> Result<u32, String> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .map_err(|_| "unexpected end of file".to_owned())?;
        Ok(u32::from_le_bytes(bytes))
    }

    pub(super) fn u64(&mut self) -> Result<u64, String> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .map_err(|_| "unexpected end of file".to_owned())?;
        Ok(u64::from_le_bytes(bytes))
    }

    pub(super) fn boolean(&mut self) -> Result<bool, String> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(format!("invalid boolean {other}")),
        }
    }

    pub(super) fn count(&mut self) -> Result<usize, String> {
        let count = usize::try_from(self.u32()?).map_err(|_| "invalid count".to_owned())?;
        if count > self.remaining() {
            return Err("record count exceeds payload length".into());
        }
        Ok(count)
    }

    pub(super) fn blob(&mut self) -> Result<&'a [u8], String> {
        let length = usize::try_from(self.u32()?).map_err(|_| "invalid length".to_owned())?;
        self.take(length)
    }

    pub(super) fn string(&mut self) -> Result<String, String> {
        let bytes = self.blob()?;
        String::from_utf8(bytes.to_vec()).map_err(|_| "invalid UTF-8 string".to_owned())
    }
}
