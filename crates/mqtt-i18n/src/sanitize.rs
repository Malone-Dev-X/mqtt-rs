//! Credential redaction at presentation boundaries; stored errors remain untouched.

const REDACTED: &str = "[REDACTED]";

mod authorization;
mod quoted;
mod uri;

/// Redact URI userinfo, authorization values and password/token/secret/API-key values.
#[must_use]
pub fn sanitize_diagnostic(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut cursor = 0;
    let mut query = 0..0;
    while cursor < input.len() {
        if let Some(uri) = uri::parts(input, cursor) {
            query = uri.query;
            if let Some(at) = uri.userinfo_end {
                output.push_str(&input[cursor..uri.authority]);
                output.push_str(REDACTED);
                output.push('@');
                cursor = at + 1;
                continue;
            }
        }
        if let Some((value, authorization)) = credential_key(input, cursor) {
            let (start, end) = if query.contains(&cursor) && value <= query.end {
                // URI punctuation belongs to the value; only '&' starts another parameter.
                let end = input[value..query.end]
                    .find('&')
                    .map_or(query.end, |offset| value + offset);
                (value, end)
            } else {
                value_bounds(input, value, authorization)
            };
            output.push_str(&input[cursor..start]);
            if start != end {
                output.push_str(REDACTED);
            }
            cursor = end;
        } else if let Some(character) = input[cursor..].chars().next() {
            output.push(character);
            cursor += character.len_utf8();
        }
    }
    output
}

fn credential_key(input: &str, start: usize) -> Option<(usize, bool)> {
    let bytes = input.as_bytes();
    if !bytes[start].is_ascii_alphabetic() || (start > 0 && is_word(bytes[start - 1])) {
        return None;
    }
    for key in [
        "proxy-authorization",
        "authorization",
        "api_key",
        "api-key",
        "apikey",
        "password",
        "passwd",
        "token",
        "secret",
    ] {
        let end = start + key.len();
        if !bytes
            .get(start..end)
            .is_some_and(|part| part.eq_ignore_ascii_case(key.as_bytes()))
            || bytes.get(end).is_some_and(|byte| is_word(*byte))
        {
            continue;
        }
        let mut separator = end;
        if let Some((_, width)) = quoted::prefix(input, separator) {
            separator += width;
        }
        while bytes.get(separator).is_some_and(u8::is_ascii_whitespace) {
            separator += 1;
        }
        if !bytes
            .get(separator)
            .is_some_and(|byte| matches!(byte, b'=' | b':'))
        {
            continue;
        }
        let mut value = separator + 1;
        while bytes.get(value).is_some_and(u8::is_ascii_whitespace) {
            value += 1;
        }
        return Some((value, key.ends_with("authorization")));
    }
    None
}

fn value_bounds(input: &str, start: usize, authorization: bool) -> (usize, usize) {
    let bytes = input.as_bytes();
    if let Some(bounds) = quoted::bounds(input, start) {
        return (bounds.start, bounds.end);
    }
    if authorization {
        return (start, authorization::end(input, start));
    }
    let bracketed = bytes.get(start) == Some(&b'[');
    let end = bytes[start..]
        .iter()
        .position(|byte| {
            byte.is_ascii_whitespace() || b",;)}&".contains(byte) || (!bracketed && *byte == b']')
        })
        .map_or(input.len(), |offset| start + offset);
    (start, end)
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
}

#[cfg(test)]
mod tests;
