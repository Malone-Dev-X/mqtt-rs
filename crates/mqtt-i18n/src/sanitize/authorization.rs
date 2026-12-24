//! Authorization parameters belong to one value, including commas and semicolons.

pub(super) fn end(input: &str, start: usize) -> usize {
    let (end, width) = super::quoted::enclosing(input, start)
        .map_or((input.len(), 0), |(range, width)| (range.end, width));
    let bytes = input.as_bytes();
    let mut cursor = start;
    while cursor < end {
        if matches!(bytes[cursor], b'\r' | b'\n') {
            return cursor;
        }
        let escape_start = cursor;
        while cursor < end && bytes[cursor] == b'\\' {
            cursor += 1;
        }
        // Debug renders header line endings as escapes inside its string container.
        if width > 0
            && cursor - escape_start == width
            && bytes
                .get(cursor)
                .is_some_and(|byte| matches!(byte, b'r' | b'n'))
        {
            return escape_start;
        }
        cursor += 1;
    }
    end
}
