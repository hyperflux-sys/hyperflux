//! Offers agents tools that find where names in source code are defined.

#[cfg(target_os = "fluxos")]
use fluxos_c_library as _;
#[cfg(target_os = "fluxos")]
use hyperflux_fluxos as _;

// tree-sitter uses these to log what it does, which nothing here asks for, and to say
// why it ends the program when there is no memory, which `fluxos-c-library` also says.
#[cfg(target_os = "fluxos")]
hyperflux_fluxos::accept_unsupported!(fluxos_unsupported_c_format, fluxos_unsupported_c_stdio);

mod definition;
mod find;
mod language;
mod outline;

use std::process::ExitCode;

use serde_json::json;
use tool_server::Tool;

fn main() -> ExitCode {
    let find = json!({
        "name": {
            "type": "string",
            "description": "The complete name, without the type or module that it is in, \
                for example push_back",
        },
        "path": {
            "type": "string",
            "description": "A directory or file to look in. The default is all code.",
        },
        "glob": source_files::glob_schema(),
        "code": {
            "type": "boolean",
            "description": "Show all lines of each definition, with their numbers. The \
                default is false.",
        },
        "all_files": source_files::all_files_schema(),
    });
    let outline = json!({
        "path": {"type": "string", "description": "A file with source code"},
    });

    let languages = language::NAMES;
    let tools = vec![
        Tool::new(
            "find_definitions",
            format!(
                "Finds where a function, type, constant, macro or global variable is \
                 defined, not where it is only used, and not C and C++ prototypes. Shows \
                 the first and last line of each definition. Understands {languages}."
            ),
            find,
            &["name"],
            find::run,
        ),
        Tool::new(
            "outline_file",
            format!(
                "Lists all definitions in a file, with their first and last line. Shows \
                 what is in a long file without reading it. Understands {languages}."
            ),
            outline,
            &["path"],
            outline::run,
        ),
    ];
    tool_server::serve(env!("CARGO_PKG_NAME"), tools)
}
