//! Shows part of a file.

use std::fmt::Write;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read};
use std::thread;

use encoding_rs_io::DecodeReaderBytes;
use serde::Deserialize;
use tool_server::{Output, push_line};

const DEFAULT_LINES: usize = 1000;
/// Reading leaves the VM, so read most files in one piece.
const READ_SIZE: usize = 256 << 10;
/// Of a line that is longer, the rest is not kept in memory. More than is shown.
const MAX_LINE_BYTES: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Part {
    path: String,
    #[serde(default = "first_line")]
    start_line: usize,
    #[serde(default = "default_lines")]
    lines: usize,
}

fn first_line() -> usize {
    1
}

fn default_lines() -> usize {
    DEFAULT_LINES
}

pub fn run(part: Part) -> Result<String, String> {
    let path = source_files::resolve_file(&part.path)?;
    show(File::open(path), &part).map_err(|error| format!("Cannot read {}: {error}", part.path))
}

fn show(file: io::Result<File>, part: &Part) -> io::Result<String> {
    // Files in UTF-16 are text too.
    let mut reader = BufReader::with_capacity(READ_SIZE, DecodeReaderBytes::new(file?));
    let mut start = Vec::new();
    let _ = (&mut reader)
        .take(READ_SIZE as u64)
        .read_to_end(&mut start)?;
    if start.contains(&0) {
        return Err(io::Error::other("it is not text"));
    }
    let mut reader = start.chain(reader);

    let first = part.start_line.max(1);
    let mut output = Output::new();
    let mut line = Vec::new();
    let mut number = 1;
    loop {
        line.clear();
        if !read_line(&mut reader, &mut line)? {
            break;
        }
        if number >= first {
            let mut text = String::new();
            let _ = write!(text, "{number}\t");
            push_line(&mut text, &line);
            let next = format!("Continue with start_line {number}.");
            if number - first == part.lines {
                let text = output.finish("");
                return Ok(text + &format!("[The file goes on. {next}]\n"));
            }
            if !output.push(text.trim_end_matches('\n')) {
                return Ok(output.finish(&next));
            }
        }
        number += 1;
        if number.is_multiple_of(1000) {
            // Other calls may wait for this vCPU.
            thread::yield_now();
        }
    }
    let count = number - 1;
    if count < first {
        return Ok(format!("[The file has {count} lines.]\n"));
    }
    Ok(output.finish(""))
}

/// Reads the next line, or its start if it is very long. Returns false at the end of the
/// file.
fn read_line(reader: &mut impl BufRead, line: &mut Vec<u8>) -> io::Result<bool> {
    let mut is_any = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(is_any);
        }
        is_any = true;
        let end = available.iter().position(|&byte| byte == b'\n');
        let part = &available[..end.unwrap_or(available.len())];
        line.extend(&part[..part.len().min(MAX_LINE_BYTES - line.len())]);
        let used = part.len() + usize::from(end.is_some());
        reader.consume(used);
        if end.is_some() {
            return Ok(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use source_files::testing::TestDirectory;

    use super::*;

    fn read(directory: &TestDirectory, file: &str, mut arguments: Value) -> Result<String, String> {
        arguments["path"] = directory.0.join(file).to_str().unwrap().into();
        run(serde_json::from_value(arguments).unwrap())
    }

    #[test]
    fn shows_part_of_a_file() {
        let directory = TestDirectory::new(&[("file", "a\nb\r\n\nd"), ("empty", "")]);
        let read = |file, arguments| read(&directory, file, arguments).unwrap();
        assert_eq!(read("file", json!({})), "1\ta\n2\tb\n3\t\n4\td\n");
        assert_eq!(
            read("file", json!({"start_line": 2, "lines": 2})),
            "2\tb\n3\t\n[The file goes on. Continue with start_line 4.]\n"
        );
        assert_eq!(read("file", json!({"start_line": 4, "lines": 1})), "4\td\n");
        assert_eq!(
            read("file", json!({"start_line": 5})),
            "[The file has 4 lines.]\n"
        );
        assert_eq!(read("empty", json!({})), "[The file has 0 lines.]\n");
    }

    #[test]
    fn continues_where_the_result_was_too_long() {
        let directory = TestDirectory::new(&[]);
        let lines: Vec<String> = (1..=5000).map(|n| format!("this is line {n}")).collect();
        directory.write("file", lines.join("\n"));
        let mut start = 1;
        let mut seen = Vec::new();
        loop {
            let text = read(
                &directory,
                "file",
                json!({"start_line": start, "lines": 9999}),
            );
            let text = text.unwrap();
            assert!(text.len() < Output::MAX_BYTES + 200);
            let numbered = text.lines().filter_map(|line| line.split_once('\t'));
            seen.extend(numbered.map(|(_, line)| line.to_owned()));
            match text.split_once("Continue with start_line ") {
                Some((_, next)) => start = next.trim_end_matches(".]\n").parse().unwrap(),
                None => break,
            }
        }
        assert!(start > 1);
        assert_eq!(seen, lines);
    }

    #[test]
    fn long_lines_are_cut() {
        let directory = TestDirectory::new(&[]);
        directory.write("file", "x".repeat(1 << 20) + "\nnext\n");
        let text = read(&directory, "file", json!({})).unwrap();
        assert!(text.ends_with("x [... the line goes on]\n2\tnext\n"));
        assert!(text.len() < 600);
    }

    #[test]
    fn reads_utf_16() {
        let directory = TestDirectory::new(&[]);
        let text = "\u{feff}one\ntwo é\n";
        let little: Vec<u8> = text.encode_utf16().flat_map(u16::to_le_bytes).collect();
        let big: Vec<u8> = text.encode_utf16().flat_map(u16::to_be_bytes).collect();
        for content in [text.as_bytes(), &little, &big] {
            directory.write("file", content);
            let text = read(&directory, "file", json!({}));
            assert_eq!(text.unwrap(), "1\tone\n2\ttwo é\n");
        }
    }

    #[test]
    fn what_is_not_text_is_an_error() {
        let directory = TestDirectory::new(&[("a/b", "")]);
        directory.write("binary", [&[1; 1000][..], &[0]].concat());
        let error = |file| read(&directory, file, json!({})).unwrap_err();
        assert!(error("a").ends_with("is a directory. This needs a file."));
        assert!(error("binary").ends_with("/binary: it is not text"));
        assert!(error("missing").starts_with("There is no "));
    }
}
