//! Finds the files that a tool works on, and works on many of them at once.

#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod tree;
mod workers;

use serde_json::{Value, json};

pub use tree::{Files, Problems, list, resolve, resolve_file};
pub use workers::map;

/// The JSON Schema of the argument `glob` of [`list`].
pub fn glob_schema() -> Value {
    json!({
        "type": "string",
        "description": "Only files that match, for example *.rs, *.{c,h}, or with a \
            directory src/**/*.rs. With ! at the start, only files that do not match.",
    })
}

/// The JSON Schema of the argument `all_files` of [`list`].
pub fn all_files_schema() -> Value {
    json!({
        "type": "boolean",
        "description": "Include hidden files and files that .gitignore excludes. The \
            default is false.",
    })
}
