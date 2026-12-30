//! Searches the contents of files with ripgrep's libraries.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::thread;

use grep_regex::{RegexMatcher, RegexMatcherBuilder};
use grep_searcher::{
    BinaryDetection, Searcher, SearcherBuilder, Sink, SinkContext, SinkFinish, SinkMatch,
};
use serde::Deserialize;
use tool_server::{Output, push_line};

/// A longer line than this makes a file unusable. It is in memory once per thread.
const MAX_LINE_BYTES: usize = 1 << 20;
/// Parsing takes up to a kilobyte for each byte of the pattern.
const MAX_PATTERN_BYTES: usize = 10_000;
const MAX_REGEX_BYTES: usize = 10 << 20;
/// Memory that each thread may use to speed up the matching.
const MAX_REGEX_CACHE_BYTES: usize = 2 << 20;
pub const MAX_CONTEXT: usize = 50;

/// Leaves room for what comes after the counts.
const MAX_COUNTS_BYTES: usize = Output::MAX_BYTES - 1000;

/// Reading leaves the VM, so read most files in one piece.
const READ_SIZE: usize = 256 << 10;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Search {
    pattern: String,
    path: Option<String>,
    glob: Option<String>,
    #[serde(default)]
    output: Show,
    #[serde(default)]
    context: usize,
    #[serde(default)]
    ignore_case: bool,
    #[serde(default)]
    literal: bool,
    #[serde(default)]
    all_files: bool,
}

#[derive(Deserialize, Default, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Show {
    #[default]
    Lines,
    Files,
    Counts,
}

pub fn run(search: Search) -> Result<String, String> {
    if search.context > MAX_CONTEXT {
        return Err(format!("The context can be at most {MAX_CONTEXT} lines."));
    }
    let matcher = matcher(&search)?;
    let start = source_files::resolve(search.path.as_deref())?;
    let glob = search.glob.as_deref();
    let files = source_files::list(&start, glob, search.all_files, |_| true)?;

    let found = source_files::map(
        &files.paths,
        || Worker::new(&matcher, &search),
        Worker::search,
        // Counts are worth having even if there is no room for all of them.
        |found| match found {
            Ok(found) if search.output != Show::Counts => found.text.len(),
            _ => 0,
        },
        Output::MAX_BYTES,
    );

    let searched = found.len();
    let mut problems = files.problems;
    let mut files_with_matches = Vec::new();
    for (path, found) in files.paths.iter().zip(found) {
        match found {
            Ok(found) if found.matches > 0 => files_with_matches.push((path.as_path(), found)),
            Ok(_) => {}
            Err(error) => problems.add(path, &error),
        }
    }
    let mut output = Output::new();
    if files_with_matches.is_empty() {
        output.push(&format!("No matches in {searched} files."));
    } else {
        show(&start, &files_with_matches, search.output, &mut output);
    }
    if let Some(problems) = problems.describe() {
        output.push(&problems);
    }
    Ok(output
        .finish("Use a more specific pattern, path or glob, or set output to files or counts."))
}

fn matcher(search: &Search) -> Result<RegexMatcher, String> {
    if search.pattern.len() > MAX_PATTERN_BYTES {
        return Err(format!(
            "The pattern can be at most {MAX_PATTERN_BYTES} bytes long."
        ));
    }
    RegexMatcherBuilder::new()
        .case_insensitive(search.ignore_case)
        .fixed_strings(search.literal)
        .multi_line(true)
        .line_terminator(Some(b'\n'))
        .size_limit(MAX_REGEX_BYTES)
        .dfa_size_limit(MAX_REGEX_CACHE_BYTES)
        .build(&search.pattern)
        .map_err(|error| {
            format!(
                "The pattern is not valid: {error}\nIt is a regular expression as in \
                 ripgrep, for one line. To search for text as it is, set literal to true."
            )
        })
}

/// Writes what was found below `start`, and how much it is.
fn show(start: &Path, files: &[(&Path, Found)], show: Show, output: &mut Output) {
    let count = files.len();
    let matches: usize = files.iter().map(|(_, found)| found.matches).sum();
    let size: usize = files.iter().map(|(_, found)| found.text.len()).sum();
    if show == Show::Counts && size > MAX_COUNTS_BYTES {
        output.push_lines(&count_in_directories(start, files));
        output.push(&format!(
            "[{matches} matching lines in {count} files. That is too many files to show, \
             so these are directories.]"
        ));
        return;
    }
    // Most of this may be too much, so stop at the first that does not fit.
    let _ = files
        .iter()
        .all(|(_, found)| output.push_lines(&found.text));
    output.push(&match show {
        Show::Files => format!("[{count} files]"),
        Show::Lines | Show::Counts => format!("[{matches} matching lines in {count} files]"),
    });
}

/// Adds up the counts of the files in each directory. Goes as deep below `start` as there
/// is room for.
fn count_in_directories(start: &Path, files: &[(&Path, Found)]) -> String {
    let mut text = String::new();
    for depth in 0.. {
        let mut directories = BTreeMap::new();
        let mut is_deepest = true;
        for (path, found) in files {
            let below = path.strip_prefix(start).ok().and_then(Path::parent);
            let mut names = below.unwrap_or(Path::new("")).components();
            let directory = start.join(names.by_ref().take(depth).collect::<PathBuf>());
            is_deepest &= names.next().is_none();
            let (matches, files) = directories.entry(directory).or_insert((0, 0));
            *matches += found.matches;
            *files += 1;
        }
        let deeper: String = directories
            .iter()
            .map(|(path, (matches, files))| {
                format!("{}: {matches} in {files} files\n", path.display())
            })
            .collect();
        if depth > 0 && deeper.len() > MAX_COUNTS_BYTES {
            break;
        }
        text = deeper;
        if is_deepest {
            break;
        }
        // Other calls may wait for this vCPU.
        thread::yield_now();
    }
    text
}

/// What one thread needs to search files.
struct Worker {
    matcher: RegexMatcher,
    searcher: Searcher,
    buffer: Vec<u8>,
    show: Show,
}

/// The result for a file. There is no text without a match.
struct Found {
    matches: usize,
    text: String,
}

impl Worker {
    fn new(matcher: &RegexMatcher, search: &Search) -> Self {
        let context = match search.output {
            Show::Lines => search.context,
            Show::Files | Show::Counts => 0,
        };
        let searcher = SearcherBuilder::new()
            .line_number(true)
            .before_context(context)
            .after_context(context)
            .heap_limit(Some(MAX_LINE_BYTES))
            .binary_detection(BinaryDetection::quit(0))
            .build();
        Self {
            matcher: matcher.clone(),
            searcher,
            buffer: vec![0; READ_SIZE],
            show: search.output,
        }
    }

    fn search(&mut self, path: &PathBuf) -> io::Result<Found> {
        let file = InPieces {
            file: File::open(path)?,
            buffer: &mut self.buffer,
            unread: 0..0,
        };
        let mut found = FoundInFile {
            path,
            show: self.show,
            matches: 0,
            text: String::new(),
        };
        self.searcher
            .search_reader(&self.matcher, file, &mut found)?;
        let FoundInFile {
            matches, mut text, ..
        } = found;
        if matches > 0 {
            match self.show {
                Show::Lines => text.push('\n'),
                Show::Files => text = format!("{}\n", path.display()),
                Show::Counts => text = format!("{}: {matches}\n", path.display()),
            }
        }
        Ok(Found { matches, text })
    }
}

/// Collects the lines that match.
struct FoundInFile<'a> {
    path: &'a Path,
    show: Show,
    matches: usize,
    text: String,
}

impl FoundInFile<'_> {
    fn add_line(&mut self, number: Option<u64>, separator: char, line: &[u8]) {
        if self.text.is_empty() {
            let _ = writeln!(self.text, "{}", self.path.display());
        }
        let _ = write!(self.text, "{}{separator}", number.unwrap_or_default());
        push_line(&mut self.text, line);
    }
}

impl Sink for &mut FoundInFile<'_> {
    type Error = io::Error;

    fn matched(&mut self, _: &Searcher, found: &SinkMatch<'_>) -> io::Result<bool> {
        self.matches += 1;
        match self.show {
            Show::Lines => self.add_line(found.line_number(), ':', found.bytes()),
            Show::Files => return Ok(false),
            Show::Counts => {}
        }
        Ok(self.text.len() <= Output::MAX_BYTES)
    }

    fn context(&mut self, _: &Searcher, context: &SinkContext<'_>) -> io::Result<bool> {
        self.add_line(context.line_number(), '-', context.bytes());
        Ok(true)
    }

    fn context_break(&mut self, _: &Searcher) -> io::Result<bool> {
        self.text.push_str("--\n");
        Ok(true)
    }

    fn finish(&mut self, _: &Searcher, finish: &SinkFinish) -> io::Result<()> {
        // A match in a binary file is a coincidence.
        if finish.binary_byte_offset().is_some() {
            self.matches = 0;
            self.text.clear();
        }
        Ok(())
    }
}

/// Reads a file with few calls, whatever size the reader asks for.
struct InPieces<'a> {
    file: File,
    buffer: &'a mut [u8],
    unread: std::ops::Range<usize>,
}

impl Read for InPieces<'_> {
    fn read(&mut self, target: &mut [u8]) -> io::Result<usize> {
        if self.unread.is_empty() {
            self.unread = 0..self.file.read(self.buffer)?;
            // A large file must not keep the vCPU from other calls.
            thread::yield_now();
        }
        let mut unread = &self.buffer[self.unread.clone()];
        let size = unread.read(target)?;
        self.unread.start += size;
        Ok(size)
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use serde_json::{Value, json};
    use source_files::testing::TestDirectory;

    use super::*;

    /// Searches `directory`, and leaves its path out of the result.
    fn search_in(directory: &TestDirectory, mut arguments: Value) -> Result<String, String> {
        let path = directory.0.to_str().unwrap();
        arguments["path"] = path.into();
        let text = run(serde_json::from_value(arguments).unwrap())?;
        Ok(text.replace(&format!("{path}/"), ""))
    }

    fn poem() -> TestDirectory {
        TestDirectory::new(&[
            ("b/two.txt", "one\nTwo two\nthree\nfour\nfive\nsix\ntwo\n"),
            ("a.txt", "nothing here\r\nbut two\r\n"),
            ("empty.txt", ""),
        ])
    }

    #[test]
    fn shows_lines_files_and_counts() {
        let directory = poem();
        let search = |arguments| search_in(&directory, arguments).unwrap();
        assert_eq!(
            search(json!({"pattern": "two"})),
            "a.txt\n2:but two\n\nb/two.txt\n2:Two two\n7:two\n\n\
             [3 matching lines in 2 files]\n"
        );
        assert_eq!(
            search(json!({"pattern": "^t[wh]", "context": 1, "glob": "two*"})),
            "b/two.txt\n2-Two two\n3:three\n4-four\n--\n6-six\n7:two\n\n\
             [2 matching lines in 1 files]\n"
        );
        assert_eq!(
            search(json!({"pattern": "TWO", "ignore_case": true, "output": "files"})),
            "a.txt\nb/two.txt\n[2 files]\n"
        );
        assert_eq!(
            search(json!({"pattern": "two", "output": "counts"})),
            "a.txt: 1\nb/two.txt: 2\n[3 matching lines in 2 files]\n"
        );
        assert_eq!(
            search(json!({"pattern": "TWO"})),
            "No matches in 3 files.\n"
        );
    }

    #[test]
    fn literal_patterns_are_not_regular_expressions() {
        let directory = TestDirectory::new(&[("file", "f(x)\nfx\n")]);
        let search = |arguments| search_in(&directory, arguments);
        assert!(
            search(json!({"pattern": "f(", "literal": true}))
                .unwrap()
                .contains("1:f(x)")
        );
        let error = search(json!({"pattern": "f("})).unwrap_err();
        assert!(error.contains("unclosed group") && error.contains("set literal to true"));
        let long = "x".repeat(MAX_PATTERN_BYTES + 1);
        let error = search(json!({"pattern": long})).unwrap_err();
        assert_eq!(error, "The pattern can be at most 10000 bytes long.");
        assert!(
            search(json!({"pattern": "a\\nb"}))
                .unwrap_err()
                .contains("for one line")
        );
    }

    #[test]
    fn leaves_out_binary_files_but_reads_utf_16() {
        let directory = TestDirectory::new(&[]);
        directory.write("binary", b"needle\n\0");
        // Longer than what the searcher reads at first.
        let long = [b"needle\n".to_vec(), b"hay\n".repeat(100_000), vec![0]].concat();
        directory.write("long", &long);
        let utf16: Vec<u8> = "\u{feff}a needle\n"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        directory.write("utf16", utf16);
        assert_eq!(
            search_in(&directory, json!({"pattern": "needle"})).unwrap(),
            "utf16\n1:a needle\n\n[1 matching lines in 1 files]\n"
        );
    }

    #[test]
    fn stops_when_there_is_too_much() {
        let directory = TestDirectory::new(&[]);
        for number in 100..400 {
            directory.write(&format!("{number}"), "some text\n".repeat(20));
        }
        let search = || search_in(&directory, json!({"pattern": "text"})).unwrap();
        let text = search();
        assert!(text.len() < Output::MAX_BYTES + 200);
        assert!(text.starts_with("100\n1:some text\n"));
        assert!(text.contains("There is more, but it is too long. Use a more specific"));
        assert_eq!(text, search());
        // Counting is not cut off, because its result is short.
        let counts = search_in(&directory, json!({"pattern": "text", "output": "counts"}));
        assert!(
            counts
                .unwrap()
                .ends_with("[6000 matching lines in 300 files]\n")
        );
    }

    #[test]
    fn counts_in_directories_if_there_are_too_many_files() {
        let directory = TestDirectory::new(&[("top", "text\n")]);
        for number in 0..3000 {
            let top = ["a", "b"][number % 2];
            directory.write(&format!("{top}/c{}/{number}", number % 5), "text\ntext\n");
        }
        let count = |arguments| search_in(&directory, arguments).unwrap();
        let text = count(json!({"pattern": "text", "output": "counts"}));
        assert!(
            text.contains("\na/c0: 600 in 300 files\na/c1: 600"),
            "{text}"
        );
        assert!(text.ends_with(
            "\nb/c4: 600 in 300 files\n[6001 matching lines in 3001 files. That is too \
             many files to show, so these are directories.]\n"
        ));
        assert_eq!(text.lines().count(), 12);

        // One more level would be too much.
        for number in 0..1000 {
            let name = "long".repeat(20);
            directory.write(&format!("d/{name}/{name}{number}/e"), "text\n");
        }
        let text = count(json!({"pattern": "text", "output": "counts"}));
        assert!(text.contains("long: 1000 in 1000 files\n["), "{text}");
        assert_eq!(text.lines().count(), 13);
    }

    #[test]
    fn a_file_that_cannot_be_searched_is_reported() {
        let directory = TestDirectory::new(&[("short", "needle\n")]);
        directory.write("long", "x".repeat(MAX_LINE_BYTES * 3) + "needle");
        let text = search_in(&directory, json!({"pattern": "needle"})).unwrap();
        assert!(text.contains("1:needle"), "{text}");
        assert!(text.contains("[Could not read "), "{text}");
    }

    /// Threads of tools have a stack of 1 MB, and a VM ends when one overflows.
    #[test]
    fn nested_patterns_need_less_than_1_mb_of_stack() {
        let directory = poem();
        thread::scope(|scope| {
            let test = || {
                for depth in [10, 100, 200, 249, 250, 1000, 100_000] {
                    for (open, close) in [("(", ")"), ("(?:x|", ")*"), ("[a&&[", "]]")] {
                        let pattern = [&open.repeat(depth), "two", &close.repeat(depth)].concat();
                        let _ = search_in(&directory, json!({"pattern": pattern}));
                    }
                }
            };
            let thread = thread::Builder::new().stack_size(1 << 20);
            thread.spawn_scoped(scope, test).unwrap().join().unwrap();
        });
    }

    #[test]
    #[ignore = "needs rg, and in COMPARE_WITH_RIPGREP a directory without nested repositories"]
    fn finds_the_same_lines_as_ripgrep() {
        let directory = std::env::var_os("COMPARE_WITH_RIPGREP").unwrap();
        let directory = std::fs::canonicalize(directory).unwrap();
        for pattern in [r"\bTODO\b", r"^static \w+ \*", r"(?i)deadlock.*lock", "é|ü"] {
            let output = Command::new("rg")
                .args(["--no-config", "--no-require-git", "--count", "--sort=path"])
                .args(["--with-filename", "--regexp", pattern])
                .arg(&directory)
                .output()
                .unwrap();
            let files = source_files::list(&directory, None, false, |_| true)
                .unwrap()
                .paths;
            let search = serde_json::from_value(json!({"pattern": pattern, "output": "counts"}));
            let search = search.unwrap();
            let matcher = RegexMatcherBuilder::new()
                .multi_line(true)
                .line_terminator(Some(b'\n'))
                .build(pattern)
                .unwrap();
            let ours = source_files::map(
                &files,
                || Worker::new(&matcher, &search),
                Worker::search,
                |_| 0,
                0,
            );
            let ours: String = ours.into_iter().map(|found| found.unwrap().text).collect();
            let theirs = String::from_utf8_lossy(&output.stdout);
            assert!(!theirs.is_empty(), "{pattern}");
            for (ours, theirs) in ours.lines().zip(theirs.lines()) {
                assert_eq!(ours.replace(": ", ":"), theirs, "{pattern}");
            }
            assert_eq!(ours.lines().count(), theirs.lines().count(), "{pattern}");
        }
    }
}
