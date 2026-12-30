//! Offers agents a tool that runs jq filters.

#[cfg(target_os = "fluxos")]
use hyperflux_fluxos as _;

mod query;

use std::process::ExitCode;

use serde_json::json;
use tool_server::Tool;

fn main() -> ExitCode {
    let properties = json!({
        "filter": {
            "type": "string",
            "description": "A jq filter, for example .items[] | {name, size}",
        },
        "json": {
            "type": "string",
            "description": "One JSON value, or several, for example JSON Lines. The filter \
                runs once for each. At most 1 MB; for more, use path instead.",
        },
        "path": {
            "type": "string",
            "description": "A JSON file, instead of json. If it is a directory, the filter \
                runs on each JSON file in it.",
        },
        "glob": source_files::glob_schema(),
        "all_files": source_files::all_files_schema(),
        "raw": {
            "type": "boolean",
            "description": "Print strings as they are, without quotes and escapes, for \
                example after join. The default is false.",
        },
    });
    let tool = Tool::new(
        "query_json",
        "Selects, counts, groups or transforms JSON data with a jq filter. The data is \
         either in the call or in files. Returns each result as compact JSON on its own \
         line.",
        properties,
        &["filter"],
        query::run,
    );
    tool_server::serve(env!("CARGO_PKG_NAME"), vec![tool])
}
