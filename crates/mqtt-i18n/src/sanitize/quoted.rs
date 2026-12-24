//! Quoted diagnostic values may already carry one or more layers of Debug escaping.

use std::ops::Range;

pub(super) fn prefix(input: &str, start: usize) -> Option<(u8, usize)> {
    let bytes = input.as_bytes();
    let mut cursor = start;
    while bytes.get(cursor) == Some(&b'\\') {
        cursor += 1;
    }
    match bytes.get(cursor) {
        Some(quote @ (b'\'' | b'"')) => Some((*quote, cursor - start + 1)),
        _ => None,
    }
}

pub(super) fn bounds(input: &str, start: usize) -> Option<Range<usize>> {
    let (quote, width) = prefix(input, start)?;
    let bytes = input.as_bytes();
    let mut cursor = start + width;
    while cursor < bytes.len() {
        let escape_start = cursor;
        while bytes.get(cursor) == Some(&b'\\') {
            cursor += 1;
        }
        // Embedded quotes gain another escape layer; closing quotes retain this one.
        if bytes.get(cursor) == Some(&quote) && (cursor - escape_start) % (2 * width) == width - 1 {
            return Some(start + width..cursor - (width - 1));
        }
        cursor += 1;
    }
    Some(start + width..input.len())
}

pub(super) fn enclosing(input: &str, position: usize) -> Option<(Range<usize>, usize)> {
    let mut cursor = 0;
    let mut enclosing = None;
    while cursor < position {
        if let Some(range) = bounds(input, cursor) {
            let width = range.start - cursor;
            if range.start <= position && position < range.end {
                enclosing = Some((range, width));
                cursor += width;
            } else {
                cursor = range.end + width;
            }
        } else {
            cursor += 1;
        }
    }
    enclosing
}
