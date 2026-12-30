//! Finds the definitions in a file.

use std::fmt::Write;
use std::fs::File;
use std::io::{self, Read};
use std::ops::{ControlFlow, Range};
use std::path::Path;
use std::time::{Duration, Instant};
use std::{iter, thread};

use memchr::{memchr, memmem, memrchr};
use tool_server::{Limit, Output, push_line};
use tree_sitter::{
    Node, ParseOptions, Parser, QueryCursor, QueryCursorOptions, QueryMatch, StreamingIterator,
    Tree,
};

use crate::language::{self, Language};

/// The syntax tree of a file needs up to 50 times the memory of the file. So this is
/// also the limit for all files together that are parsed at the same time.
const MAX_SOURCE_BYTES: usize = 4 << 20;
const FIRST_BUFFER_BYTES: usize = 256 << 10;
static PARSED_BYTES: Limit = Limit::new(MAX_SOURCE_BYTES);
/// For one file. Almost every file needs a few milliseconds, but text that only looks
/// like source code can need minutes.
const MAX_TIME: Duration = Duration::from_secs(10);

pub struct Definition {
    /// What it defines, for example `function`.
    pub kind: &'static str,
    /// Where it is in the source.
    pub bytes: Range<usize>,
    pub name: Range<usize>,
    /// Counted from 1.
    first_line: usize,
    last_line: usize,
}

impl Definition {
    /// Adds a line with the place of the definition, and the line that has its name.
    pub fn describe(&self, source: &[u8], text: &mut String) {
        let start = memrchr(b'\n', &source[..self.name.start]).map_or(0, |end| end + 1);
        let end = memchr(b'\n', &source[start..]).map_or(source.len(), |len| start + len);
        let Self {
            kind,
            first_line,
            last_line,
            ..
        } = self;
        let _ = match first_line == last_line {
            true => write!(text, "{first_line} {kind}: "),
            false => write!(text, "{first_line}-{last_line} {kind}: "),
        };
        push_line(text, source[start..end].trim_ascii_start());
    }

    /// Adds all of its lines with their numbers, up to about the length of a result.
    pub fn show(&self, source: &[u8], text: &mut String) {
        let start = memrchr(b'\n', &source[..self.bytes.start]).map_or(0, |end| end + 1);
        let lines = source[start..self.bytes.end].split(|&byte| byte == b'\n');
        for (number, line) in (self.first_line..).zip(lines) {
            if number > self.last_line || text.len() > Output::MAX_BYTES {
                break;
            }
            let _ = write!(text, "{number}\t");
            push_line(text, line);
        }
    }
}

/// What one thread needs to look at files.
pub struct Worker {
    parser: Parser,
    cursor: QueryCursor,
    buffer: Vec<u8>,
}

impl Worker {
    pub fn new() -> Self {
        Self {
            parser: Parser::new(),
            cursor: QueryCursor::new(),
            buffer: vec![0; FIRST_BUFFER_BYTES],
        }
    }

    /// The source in the file `path` and its definitions, sorted by where they start.
    ///
    /// With a `name`, both are empty if the file does not contain it. That is much faster
    /// to find out than what the definitions are.
    pub fn definitions(
        &mut self,
        path: &Path,
        name: Option<&[u8]>,
    ) -> io::Result<(&[u8], Vec<Definition>)> {
        let unknown = || {
            let known = language::NAMES;
            io::Error::other(format!("its language is not one of {known}"))
        };
        if !language::is_known(path) {
            return Err(unknown());
        }
        let Some(size) = self.read(&mut File::open(path)?, name)? else {
            return Ok((&[], Vec::new()));
        };
        let source = &self.buffer[..size];
        let language = language::of(path, source).ok_or_else(unknown)?;
        let definitions = PARSED_BYTES.run(size, || {
            let deadline = Deadline(Instant::now() + MAX_TIME);
            let tree = parse(&mut self.parser, language, source, &deadline)?;
            definitions(&mut self.cursor, language, &tree, source, &deadline)
        })?;
        Ok((source, definitions))
    }

    /// Reads a file into the buffer and returns its size, or nothing if it does not
    /// contain `name`.
    fn read(&mut self, file: &mut File, name: Option<&[u8]>) -> io::Result<Option<usize>> {
        let mut size = 0;
        let mut is_whole = true;
        loop {
            let read = file.read(&mut self.buffer[size..])?;
            // Other calls may wait for this vCPU.
            thread::yield_now();
            size += read;
            let is_full = size == self.buffer.len();
            if read > 0 && !is_full {
                continue;
            }
            if is_full && size < MAX_SOURCE_BYTES {
                self.buffer.resize(size * 2, 0);
                continue;
            }
            is_whole &= !is_full;
            let has_name = name.is_none_or(|name| contains_name(&self.buffer[..size], name));
            if is_whole {
                return Ok(has_name.then_some(size));
            }
            if has_name {
                let limit = MAX_SOURCE_BYTES >> 20;
                return Err(io::Error::other(format!("it is larger than {limit} MB")));
            }
            if read == 0 {
                return Ok(None);
            }
            // The name can be partly in the next piece.
            let start = size - name.map_or(0, |name| name.len() - 1);
            self.buffer.copy_within(start..size, 0);
            size -= start;
        }
    }
}

/// Whether `source` contains `name`, but not only as a part of longer names.
fn contains_name(source: &[u8], name: &[u8]) -> bool {
    let continues = |inner: Option<&u8>, outer: Option<&u8>| {
        inner.is_some_and(is_part_of_name) && outer.is_some_and(is_part_of_name)
    };
    memmem::find_iter(source, name).any(|start| {
        let (before, rest) = source.split_at(start);
        !continues(name.first(), before.last()) && !continues(name.last(), rest.get(name.len()))
    })
}

fn is_part_of_name(byte: &u8) -> bool {
    byte.is_ascii_alphanumeric() || *byte == b'_' || !byte.is_ascii()
}

/// When to give up on a file.
struct Deadline(Instant);

impl Deadline {
    fn check(&self) -> ControlFlow<()> {
        // Other calls may wait for this vCPU.
        thread::yield_now();
        match Instant::now() < self.0 {
            true => ControlFlow::Continue(()),
            false => ControlFlow::Break(()),
        }
    }

    fn error() -> io::Error {
        io::Error::other("it takes too long to understand")
    }
}

fn parse(
    parser: &mut Parser,
    language: &Language,
    source: &[u8],
    deadline: &Deadline,
) -> io::Result<Tree> {
    parser
        .set_language(&language.grammar)
        .map_err(io::Error::other)?;
    // Without this, it goes on with a file that it gave up before.
    parser.reset();
    let mut progress = |_: &_| deadline.check();
    let options = ParseOptions::new().progress_callback(&mut progress);
    parser
        .parse_with_options(&mut |start, _| &source[start..], None, Some(options))
        .ok_or_else(Deadline::error)
}

fn definitions(
    cursor: &mut QueryCursor,
    language: &'static Language,
    tree: &Tree,
    source: &[u8],
    deadline: &Deadline,
) -> io::Result<Vec<Definition>> {
    let mut found = Vec::new();
    let mut progress = |_: &_| deadline.check();
    let options = QueryCursorOptions::new().progress_callback(&mut progress);
    let mut matches =
        cursor.matches_with_options(&language.query, tree.root_node(), source, options);
    while let Some(matched) = matches.next() {
        let definition = definition(language, matched);
        found.extend(definition.map(|definition| (matched.pattern_index, definition)));
    }
    // It ends early without an error.
    if deadline.check().is_break() {
        return Err(Deadline::error());
    }
    if language.has_macros {
        found.extend(macros(source).map(|definition| (0, definition)));
    }

    // Of several patterns that match the same name, the first one counts.
    found.sort_by_key(|(pattern, definition)| (definition.name.start, *pattern));
    found.dedup_by_key(|(_, definition)| definition.name.start);
    let mut found: Vec<_> = found.into_iter().map(|(_, found)| found).collect();
    found.sort_by_key(|found| (found.bytes.start, usize::MAX - found.bytes.end));
    remove_local_variables(&mut found);
    Ok(found)
}

/// What a match of the query for `language` says, or nothing if it only declares a name.
fn definition(language: &'static Language, matched: &QueryMatch) -> Option<Definition> {
    let kinds = language.query.capture_names();
    let mut name = None;
    let mut declarator = None;
    let mut definition = None;
    for capture in matched.captures() {
        match kinds[capture.index as usize] {
            "name" => name = Some(capture.node),
            "declarator" => declarator = Some(capture.node),
            kind if kind.starts_with('_') => {}
            kind => definition = Some((kind, capture.node)),
        }
    }
    let (kind, node) = definition?;
    if let Some(declarator) = declarator {
        let (declared, is_function) = declared_name(declarator)?;
        // Only a function with a body is a definition.
        if (kind == "function" && !is_function) || (kind == "variable" && is_function) {
            return None;
        }
        name = Some(declared);
    }
    // Some nodes contain the end of their last line.
    let end = node.end_position();
    Some(Definition {
        kind,
        bytes: node.byte_range(),
        name: name?.byte_range(),
        first_line: node.start_position().row + 1,
        last_line: end.row + usize::from(end.column > 0),
    })
}

/// Variables of functions are not interesting.
fn remove_local_variables(definitions: &mut Vec<Definition>) {
    let mut function_end = 0;
    definitions.retain(|definition| {
        let is_local = definition.bytes.start < function_end && definition.kind == "variable";
        if definition.kind == "function" {
            function_end = function_end.max(definition.bytes.end);
        }
        !is_local
    });
}

/// The macros in C or C++. They are easy to find without the syntax tree, which often
/// lacks some, because a parser cannot know what other macros around them mean.
fn macros(source: &[u8]) -> impl Iterator<Item = Definition> {
    let mut lines = source.split_inclusive(|&byte| byte == b'\n').enumerate();
    let mut start = 0;
    iter::from_fn(move || {
        loop {
            let (number, mut line) = lines.next()?;
            let first = start;
            start += line.len();
            let Some(name) = macro_name(line) else {
                continue;
            };
            let mut last_line = number + 1;
            while line.trim_ascii_end().ends_with(b"\\")
                && let Some((number, next)) = lines.next()
            {
                line = next;
                last_line = number + 1;
                start += line.len();
            }
            return Some(Definition {
                kind: "macro",
                bytes: first..start,
                name: first + name.start..first + name.end,
                first_line: number + 1,
                last_line,
            });
        }
    })
}

/// Where the name is if `line` starts to define a macro.
fn macro_name(line: &[u8]) -> Option<Range<usize>> {
    let rest = line.trim_ascii_start().strip_prefix(b"#")?;
    let rest = rest.trim_ascii_start().strip_prefix(b"define")?;
    let name = rest.trim_ascii_start();
    let len = name.iter().take_while(|byte| is_part_of_name(byte)).count();
    let start = line.len() - name.len();
    (len > 0 && name.len() < rest.len()).then_some(start..start + len)
}

/// The name in a declarator of C or C++, and whether it is the name of a function.
fn declared_name(mut node: Node) -> Option<(Node, bool)> {
    let mut is_function = false;
    loop {
        node = match node.kind() {
            "identifier" | "type_identifier" | "field_identifier" | "destructor_name"
            | "operator_name" | "operator_cast" => return Some((node, is_function)),
            "qualified_identifier" | "template_function" => node.child_by_field_name("name")?,
            kind => {
                // What is closest to the name decides: `(*name)(int)` is a pointer.
                is_function = kind == "function_declarator";
                let inner = node.child_by_field_name("declarator");
                // Some have it without the name of the field, after attributes.
                inner
                    .or_else(|| node.named_child(node.named_child_count().checked_sub(1)? as u32))?
            }
        };
    }
}
