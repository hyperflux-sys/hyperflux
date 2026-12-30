//! Lines of files as text for a model.

/// Enough for any line that a person wrote.
const MAX_LINE_CHARS: usize = 500;

/// Adds `line` and ends it. Shortens it if it is very long, as in generated files.
pub fn push_line(text: &mut String, line: &[u8]) {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    // No character has more than four bytes.
    let (start, rest) = line.split_at(line.len().min(MAX_LINE_CHARS * 4));
    let start = String::from_utf8_lossy(start);
    match start.char_indices().nth(MAX_LINE_CHARS) {
        None if rest.is_empty() => text.push_str(&start),
        end => {
            text.push_str(&start[..end.map_or(start.len(), |(end, _)| end)]);
            text.push_str(" [... the line goes on]");
        }
    }
    text.push('\n');
}

#[cfg(test)]
mod tests {
    use super::push_line;

    fn pushed(line: &[u8]) -> String {
        let mut text = String::new();
        push_line(&mut text, line);
        text
    }

    #[test]
    fn lines_end_once_and_are_not_too_long() {
        for line in ["text", "text\n", "text\r\n"] {
            assert_eq!(pushed(line.as_bytes()), "text\n");
        }
        assert_eq!(pushed(b"\xff\n"), "\u{fffd}\n");
        for character in ["x", "ü", "語", "🦀"] {
            let longest = character.repeat(500);
            assert_eq!(pushed(longest.as_bytes()), format!("{longest}\n"));
            for more in [501, 5000] {
                assert_eq!(
                    pushed(character.repeat(more).as_bytes()),
                    format!("{longest} [... the line goes on]\n")
                );
            }
        }
    }
}
