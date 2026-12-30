//! Lists files.

use serde::Deserialize;
use tool_server::Output;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Find {
    glob: Option<String>,
    path: Option<String>,
    #[serde(default)]
    all_files: bool,
}

pub fn run(find: Find) -> Result<String, String> {
    let start = source_files::resolve(find.path.as_deref())?;
    let files = source_files::list(&start, find.glob.as_deref(), find.all_files, |_| true)?;
    let mut output = Output::new();
    let count = files.paths.len();
    if files
        .paths
        .iter()
        .all(|path| output.push(&path.display().to_string()))
    {
        output.push(&format!("[{count} files]"));
    }
    if let Some(problems) = files.problems.describe() {
        output.push(&problems);
    }
    Ok(output.finish(&format!(
        "There are {count} files. Use a more specific path or glob."
    )))
}
