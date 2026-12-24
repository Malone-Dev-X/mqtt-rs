"""Small lexical reader for Rust presentation literals, not a Rust parser."""

import re

EMITTER = re.compile(
    r'\b(?:eprintln|eprint|println|print|warn|error|info|debug|trace)\s*!\s*[({\[]'
    r'|\.\s*(?:with_prompt|set_message|about|long_about|help|long_help|before_help|after_help)\s*\('
    r'|#\s*\[\s*error\s*\('
    r'|\b(?:new_err|new)\s*(?:::<[^;{}]*?>)?\s*\('
)


def literals(source: str):
    """Yield string literals while masking strings/comments for delimiter scans."""
    mask, strings = list(source), []
    index = 0
    while index < len(source):
        start = index
        if source.startswith('//', index):
            end = source.find('\n', index)
            index = len(source) if end < 0 else end
        elif source.startswith('/*', index):
            depth, index = 1, index + 2
            while index < len(source) and depth:
                if source.startswith('/*', index):
                    depth, index = depth + 1, index + 2
                elif source.startswith('*/', index):
                    depth, index = depth - 1, index + 2
                else:
                    index += 1
        else:
            raw = re.match(r'(?:b|c)?r(#{0,255})"', source[index:])
            if raw:
                marker = '"' + raw[1]
                content = index + raw.end()
                end = source.find(marker, content)
                end = len(source) if end < 0 else end
                strings.append((start, end + len(marker), source[content:end]))
                index = end + len(marker)
            elif source[index] == '"':
                index += 1
                content = index
                while index < len(source):
                    if source[index] == '\\':
                        index += 2
                    elif source[index] == '"':
                        break
                    else:
                        index += 1
                strings.append((start, index + 1, source[content:index]))
                index += 1
            else:
                char = re.match(r"'(?:\\.|[^'\\\n])'", source[index:])
                index += len(char[0]) if char else 1
                continue
        for position in range(start, min(index, len(mask))):
            if mask[position] != '\n':
                mask[position] = ' '
    return ''.join(mask), strings


def presentation_literals(source: str):
    """Return strings inside presentation call sites, including nested calls."""
    mask, strings = literals(source)
    found = set()
    for emitter in EMITTER.finditer(mask):
        opening = emitter.end() - 1
        stack, end = [mask[opening]], opening + 1
        pairs = {')': '(', ']': '[', '}': '{'}
        while stack and end < len(mask):
            char = mask[end]
            if char in '([{':
                stack.append(char)
            elif char in pairs:
                if stack[-1] != pairs[char]:
                    break
                stack.pop()
            end += 1
        for start, finish, value in strings:
            if opening < start < end:
                found.add((source.count('\n', 0, start) + 1, value, finish))
    return sorted(found)
