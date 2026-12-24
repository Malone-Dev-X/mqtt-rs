//! Encode and decode raw, JSON, hex, and base64 payload data.

use std::str::FromStr;

use crate::error::CliError;

/// Payload encoding format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Raw bytes (default).
    Raw,
    /// Pretty-printed JSON.
    Json,
    /// Hex dump.
    Hex,
    /// Base64.
    Base64,
}

impl FromStr for Format {
    type Err = CliError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "raw" => Ok(Self::Raw),
            "json" => Ok(Self::Json),
            "hex" => Ok(Self::Hex),
            "base64" => Ok(Self::Base64),
            other => Err(CliError::Usage(crate::i18n::detail(
                "cli-invalid-format",
                other,
            ))),
        }
    }
}

/// Decode publication input text into payload bytes.
///
/// # Errors
/// Return [`CliError::General`] for invalid hex/base64 input.
pub fn decode_payload(input: &str, f: &Format) -> Result<Vec<u8>, CliError> {
    match f {
        Format::Raw | Format::Json => Ok(input.as_bytes().to_vec()),
        Format::Hex => hex_decode(input),
        Format::Base64 => b64_decode(input),
    }
}

/// Render received payload bytes in the requested format.
pub fn encode_payload(payload: &[u8], f: &Format) -> String {
    match f {
        Format::Raw => String::from_utf8_lossy(payload).into_owned(),
        Format::Json => match std::str::from_utf8(payload) {
            Ok(text) => {
                // Pretty-print valid JSON; preserve unparseable text.
                match serde_json::from_str::<serde_json::Value>(text) {
                    Ok(v) => serde_json::to_string_pretty(&v).unwrap_or_else(|_| text.to_string()),
                    Err(_) => text.to_string(),
                }
            }
            Err(_) => String::from_utf8_lossy(payload).into_owned(),
        },
        Format::Hex => hex_encode(payload),
        Format::Base64 => b64_encode(payload),
    }
}

fn hex_encode(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(s: &str) -> Result<Vec<u8>, CliError> {
    let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    let invalid = || CliError::General(crate::i18n::t("cli-invalid-hex"));
    if !clean.len().is_multiple_of(2) {
        return Err(invalid());
    }
    clean
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let high = char::from(pair[0]).to_digit(16)?;
            let low = char::from(pair[1]).to_digit(16)?;
            Some(((high << 4) | low) as u8)
        })
        .collect::<Option<Vec<_>>>()
        .ok_or_else(invalid)
}

const B64: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied().unwrap_or(0);
        let b2 = chunk.get(2).copied().unwrap_or(0);
        let n = (b0 as u32) << 16 | (b1 as u32) << 8 | b2 as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn b64_decode(s: &str) -> Result<Vec<u8>, CliError> {
    let clean: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < clean.len() {
        let group = &clean[i..(i + 4).min(clean.len())];
        // Padding determines the number of output bytes.
        let pad = group.iter().filter(|&&c| c == b'=').count();
        // Four characters encode 24 bits.
        let mut n: u32 = 0;
        for &c in group {
            let v: u32 = match c {
                b'=' => 0,
                _ => B64
                    .iter()
                    .position(|&x| x == c)
                    .map(|p| p as u32)
                    .ok_or_else(|| CliError::General(crate::i18n::t("cli-invalid-base64")))?,
            };
            n = n << 6 | v;
        }
        // Emit up to three bytes, most significant first, excluding padding.
        let out_bytes = 3usize.saturating_sub(pad);
        for b in 0..out_bytes {
            out.push((n >> (16 - b * 8)) as u8);
        }
        i += 4;
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
