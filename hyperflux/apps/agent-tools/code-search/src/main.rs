//! Offers agents tools that search and read source code.

#[cfg(target_os = "fluxos")]
use hyperflux_fluxos as _;

mod find;
mod read;
mod search;

use std::process::ExitCode;

use serde_json::json;
use tool_server::Tool;

fn main() -> ExitCode {
    let path = |description| json!({"type": "string", "description": description});
    let glob = source_files::glob_schema();
    let all_files = source_files::all_files_schema();

    let search = json!({
        "pattern": {
            "type": "string",
            "description": "A regular expression as in ripgrep, for example fn \\w+_init\\(",
        },
        "path": path("A directory or file to search. The default is all code."),
        "glob": glob,
        "output": {
            "type": "string",
            "enum": ["lines", "files", "counts"],
            "description": "lines (the default) shows the matching lines with their \
                numbers, files only the paths of files with a match, and counts the \
                number of matching lines in each of them, or in each directory if there \
                are too many files.",
        },
        "context": {
            "type": "integer",
            "minimum": 0,
            "maximum": search::MAX_CONTEXT,
            "description": "How many lines to show before and after each match. The \
                default is 0.",
        },
        "ignore_case": {
            "type": "boolean",
            "description": "Treat upper and lower case as the same. The default is false.",
        },
        "literal": {
            "type": "boolean",
            "description": "Search for the pattern as it is, not as a regular expression. \
                The default is false.",
        },
        "all_files": all_files,
    });
    let find = json!({
        "glob": glob,
        "path": path("The directory to list. The default is all code."),
        "all_files": all_files,
    });
    let read = json!({
        "path": path("The file to read"),
        "start_line": {
            "type": "integer",
            "minimum": 1,
            "description": "The first line to show. The default is 1.",
        },
        "lines": {
            "type": "integer",
            "minimum": 1,
            "description": "How many lines to show. The default is 1000.",
        },
    });

    let tools = vec![
        Tool::new(
            "search_code",
            "Searches the contents of files for a regular expression, line by line. Leaves \
             out binary files.",
            search,
            &["pattern"],
            search::run,
        ),
        Tool::new(
            "find_files",
            "Lists the files in a directory and in all directories below it.",
            find,
            &[],
            find::run,
        ),
        Tool::new(
            "read_file",
            "Shows the lines of a text file with their numbers.",
            read,
            &["path"],
            read::run,
        ),
    ];
    tool_server::serve(env!("CARGO_PKG_NAME"), tools)
}
