//! Text for a model to read, which must not be longer than it can use.

/// A result that is written line by line, up to a limit.
#[derive(Default)]
pub struct Output {
    text: String,
    full: bool,
}

impl Output {
    /// Agents refuse or cut results that are much longer than this.
    pub const MAX_BYTES: usize = 48 << 10;

    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a line, or several. Returns false if there is no room for them, and then
    /// takes no more.
    pub fn push(&mut self, line: &str) -> bool {
        self.full |= self.text.len() + line.len() + 1 > Self::MAX_BYTES;
        if !self.full {
            self.text.push_str(line);
            self.text.push('\n');
        }
        !self.full
    }

    /// Adds as many lines of `text` as there is room for. Returns false if that is not
    /// all.
    pub fn push_lines(&mut self, text: &str) -> bool {
        text.lines().all(|line| self.push(line))
    }

    /// The text. If something did not fit, the last line says so, followed by
    /// `advice` on how to get less.
    pub fn finish(mut self, advice: &str) -> String {
        if self.full {
            self.text.push_str("[There is more, but it is too long. ");
            self.text.push_str(advice);
            self.text.push_str("]\n");
        }
        self.text
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn says_when_something_is_missing() {
        let mut output = Output::new();
        assert!(output.push("one"));
        assert!(output.push_lines("two\nthree"));
        assert_eq!(output.finish("Ask for less."), "one\ntwo\nthree\n");

        let mut output = Output::new();
        let long = "x".repeat(Output::MAX_BYTES / 2 - 1);
        assert!(output.push(&long));
        assert!(output.push(&long));
        assert!(!output.push(""));
        let text = output.finish("Ask for less.");
        assert!(text.ends_with("x\n[There is more, but it is too long. Ask for less.]\n"));
    }

    #[test]
    fn takes_nothing_after_a_line_that_did_not_fit() {
        let mut output = Output::new();
        assert!(!output.push(&"x".repeat(Output::MAX_BYTES)));
        assert!(!output.push("short"));
        assert!(!output.push_lines("short\nlines"));
        assert!(output.finish("").starts_with("[There is more"));
    }
}
