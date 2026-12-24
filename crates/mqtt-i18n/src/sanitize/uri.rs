//! Locate URI userinfo and queries without treating value punctuation as prose.

use std::ops::Range;

pub(super) struct Parts {
    pub authority: usize,
    pub userinfo_end: Option<usize>,
    pub query: Range<usize>,
}

pub(super) fn parts(input: &str, start: usize) -> Option<Parts> {
    let bytes = input.as_bytes();
    if !bytes[start].is_ascii_alphabetic() || (start > 0 && super::is_word(bytes[start - 1])) {
        return None;
    }
    let mut scheme = start + 1;
    while bytes
        .get(scheme)
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || b"+.-".contains(byte))
    {
        scheme += 1;
    }
    if bytes.get(scheme..scheme + 3) != Some(b"://") {
        return None;
    }
    let authority = scheme + 3;
    let mut end = bytes[authority..]
        .iter()
        .position(|byte| byte.is_ascii_whitespace() || b"\"'<>".contains(byte))
        .map_or(input.len(), |offset| authority + offset);
    if end < input.len() && matches!(bytes[end], b'\'' | b'"') {
        while end > authority && bytes[end - 1] == b'\\' {
            end -= 1;
        }
    }
    let authority_end = input[authority..end]
        .find(['/', '?', '#'])
        .map_or(end, |offset| authority + offset);
    let userinfo_end = input[authority..authority_end]
        .rfind('@')
        .map(|offset| authority + offset);
    let query_end = input[authority_end..end]
        .find('#')
        .map_or(end, |offset| authority_end + offset);
    let query_start = input[authority_end..query_end]
        .find('?')
        .map_or(query_end, |offset| authority_end + offset + 1);
    Some(Parts {
        authority,
        userinfo_end,
        query: query_start..query_end,
    })
}
