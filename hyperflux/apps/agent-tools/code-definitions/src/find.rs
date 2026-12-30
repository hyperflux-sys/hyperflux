//! Finds where a name is defined.

use std::path::Path;
use std::{io, iter};

use serde::Deserialize;
use tool_server::Output;

use crate::definition::Worker;
use crate::language;

/// Longer than any name that a person wrote.
const MAX_NAME_BYTES: usize = 1000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Find {
    name: String,
    path: Option<String>,
    glob: Option<String>,
    #[serde(default)]
    code: bool,
    #[serde(default)]
    all_files: bool,
}

pub fn run(find: Find) -> Result<String, String> {
    if find.name.is_empty() || find.name.len() > MAX_NAME_BYTES {
        return Err(format!(
            "The name must have from 1 to {MAX_NAME_BYTES} bytes."
        ));
    }
    let start = source_files::resolve(find.path.as_deref())?;
    let glob = find.glob.as_deref();
    let files = source_files::list(&start, glob, find.all_files, language::is_known)?;

    let found = source_files::map(
        &files.paths,
        Worker::new,
        |worker, path| in_file(worker, path, &find),
        |found| found.as_ref().map_or(0, |found| found.text.len()),
        Output::MAX_BYTES,
    );

    let searched = found.len();
    let mut problems = files.problems;
    let (mut definitions, mut files_with_definitions) = (0, 0);
    let mut output = Output::new();
    for (path, found) in iter::zip(&files.paths, found) {
        match found {
            Ok(found) if found.definitions > 0 => {
                definitions += found.definitions;
                files_with_definitions += 1;
                output.push_lines(&found.text);
            }
            Ok(_) => {}
            Err(error) => problems.add(path, &error),
        }
    }
    output.push(&match definitions {
        0 => format!(
            "No definition of {} in {searched} files. The name must be complete, without \
             the type or module that it is in.",
            find.name
        ),
        _ => format!("[{definitions} definitions in {files_with_definitions} files]"),
    });
    if let Some(problems) = problems.describe() {
        output.push(&problems);
    }
    Ok(output.finish("Use a more specific path or glob, or set code to false."))
}

/// The result for a file. There is no text without a definition.
struct Found {
    definitions: usize,
    text: String,
}

fn in_file(worker: &mut Worker, path: &Path, find: &Find) -> io::Result<Found> {
    let name = find.name.as_bytes();
    let (source, mut definitions) = worker.definitions(path, Some(name))?;
    // Whoever looks for a type wants the type, and not everything that it implements.
    definitions.retain(|found| &source[found.name.clone()] == name && found.kind != "impl");
    let mut text = String::new();
    if !definitions.is_empty() {
        text = format!("{}\n", path.display());
        for definition in &definitions {
            definition.describe(source, &mut text);
            if find.code {
                definition.show(source, &mut text);
            }
        }
        text.push('\n');
    }
    Ok(Found {
        definitions: definitions.len(),
        text,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use source_files::testing::TestDirectory;

    use super::*;

    /// Leaves the path of the directory out of the result.
    fn find_in(directory: &TestDirectory, mut arguments: Value) -> Result<String, String> {
        let path = directory.0.to_str().unwrap();
        arguments["path"] = path.into();
        let text = run(serde_json::from_value(arguments).unwrap())?;
        Ok(text.replace(&format!("{path}/"), ""))
    }

    #[test]
    fn finds_definitions_and_not_uses() {
        let directory = TestDirectory::new(&[
            (
                "a/use.c",
                "int f(void) { return size(size); }\nint size(int);\n",
            ),
            ("a/size.c", "\nint\nsize(int a)\n{\n\treturn a;\n}\n"),
            ("b.rs", "struct Size;\nimpl Size {\n    fn size() {}\n}\n"),
            ("c.txt", "int size(int a) { return a; }"),
            (".hidden.c", "int size;"),
        ]);
        let find = |arguments| find_in(&directory, arguments).unwrap();
        assert_eq!(
            find(json!({"name": "size"})),
            "a/size.c\n2-6 function: size(int a)\n\n\
             b.rs\n3 function: fn size() {}\n\n\
             [2 definitions in 2 files]\n"
        );
        assert_eq!(
            find(json!({"name": "size", "glob": "*.c", "code": true})),
            "a/size.c\n2-6 function: size(int a)\n\
             2\tint\n3\tsize(int a)\n4\t{\n5\t\treturn a;\n6\t}\n\n\
             [1 definitions in 1 files]\n"
        );
        assert_eq!(
            find(json!({"name": "Size"})),
            "b.rs\n1 struct: struct Size;\n\n[1 definitions in 1 files]\n"
        );
        assert!(find(json!({"name": "siz"})).starts_with("No definition of siz in 3 files."));
        assert!(find(json!({"name": "size", "all_files": true})).contains(".hidden.c\n1 var"));
        for name in [String::new(), "x".repeat(MAX_NAME_BYTES + 1)] {
            assert!(find_in(&directory, json!({"name": name})).is_err());
        }
    }

    #[test]
    fn stops_when_there_is_too_much() {
        let directory = TestDirectory::new(&[]);
        let body = "\tstatement();\n".repeat(100);
        for number in 100..200 {
            let source = format!("void run(void)\n{{\n{body}}}\n");
            directory.write(&format!("{number}.c"), source);
        }
        let text = find_in(&directory, json!({"name": "run", "code": true})).unwrap();
        assert!(text.len() < Output::MAX_BYTES + 200);
        assert!(text.ends_with("or set code to false.]\n"));
        let text = find_in(&directory, json!({"name": "run"})).unwrap();
        assert!(text.ends_with("[100 definitions in 100 files]\n"));
    }

    #[test]
    fn large_files_are_a_problem_only_if_they_have_the_name() {
        let directory = TestDirectory::new(&[]);
        let filler = "int x;\n".repeat(700_000);
        // The name is across the end of what is read at once.
        let start = " ".repeat((4 << 20) - 3);
        directory.write("large.c", format!("{start}needle; needles; {filler}"));
        directory.write("medium.c", format!("{}int needle;", &filler[..3_500_000]));
        let find = |name| find_in(&directory, json!({"name": name})).unwrap();
        assert_eq!(
            find("needle"),
            "medium.c\n500001 variable: int needle;\n\n[1 definitions in 1 files]\n\
             [Could not read large.c: it is larger than 4 MB]\n"
        );
        assert!(find("needles").contains("Could not read large.c"));
        assert!(!find("needl").contains("Could not"));
    }

    /// Threads of tools have a stack of 1 MB, and a VM ends when one overflows.
    #[test]
    fn deep_nesting_needs_less_than_1_mb_of_stack() {
        let directory = TestDirectory::new(&[]);
        for (name, start, open, close) in [
            ("a.c", "int needle = ", "(", ")"),
            ("b.c", "int ", "(*", ")"),
            ("c.c", "int needle ", "{", "}"),
            ("d.cc", "int needle ", "a<", ">"),
            ("e.rs", "fn needle() ", "{", "}"),
            ("f.py", "needle = ", "[", "]"),
            ("g.js", "const needle = ", "() => {", "}"),
            ("h.ts", "type needle = ", "{a:", "}"),
            ("i.go", "var needle = ", "[]", ""),
            ("j.java", "class needle ", "{ class a", "}"),
        ] {
            for depth in [1000, 10_000] {
                let nested = [&open.repeat(depth), "needle", &close.repeat(depth)].concat();
                directory.write(&format!("{depth}{name}"), format!("{start}{nested};"));
                directory.write(
                    &format!("{depth}open{name}"),
                    start.to_owned() + &open.repeat(depth),
                );
            }
        }
        let test = || find_in(&directory, json!({"name": "needle"})).unwrap();
        std::thread::scope(|scope| {
            let thread = std::thread::Builder::new().stack_size(1 << 20);
            let text = thread.spawn_scoped(scope, test).unwrap().join().unwrap();
            assert!(text.contains("1000a.c\n1 variable: int needle ="), "{text}");
        });
    }
}
