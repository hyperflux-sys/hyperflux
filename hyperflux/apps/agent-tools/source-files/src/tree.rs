//! Which files a search looks at.
//!
//! The rules are those of ripgrep: it leaves out hidden files and files that a
//! `.gitignore` or `.ignore` excludes, and does not follow symlinks. Unlike ripgrep, it
//! also follows `.gitignore` where there is no Git repository. The `ignore` package has a
//! function for all of this, but only for systems that it knows.

use std::ffi::OsString;
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ignore::Match;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use ignore::overrides::{Override, OverrideBuilder};

use crate::workers;

/// Where a search starts if the caller names no path. A VM has nothing but code; a
/// computer on which someone tries the program does.
const DEFAULT_PATH: &str = if cfg!(target_os = "fluxos") { "/" } else { "." };

/// The library for globs goes deeper into the stack for each nested bracket.
const MAX_GLOB_BYTES: usize = 1000;

/// The file or directory that the caller means.
pub fn resolve(path: Option<&str>) -> Result<PathBuf, String> {
    let path = path.unwrap_or(DEFAULT_PATH);
    fs::canonicalize(path).map_err(|error| match error.kind() {
        ErrorKind::NotFound => {
            let top = fs::read_dir("/").into_iter().flatten().flatten();
            let mut top: Vec<_> = top
                .map(|entry| entry.path().display().to_string())
                .collect();
            top.sort();
            if top.is_empty() {
                return format!("There is no {path}. This tool has no files.");
            }
            format!(
                "There is no {path}. All files are in these directories: {}",
                top.join(", ")
            )
        }
        _ => format!("Cannot use {path}: {error}"),
    })
}

/// Like [`resolve`], for a tool that needs one file.
pub fn resolve_file(path: &str) -> Result<PathBuf, String> {
    let resolved = resolve(Some(path))?;
    if resolved.is_dir() {
        return Err(format!("{path} is a directory. This needs a file."));
    }
    Ok(resolved)
}

/// Files and directories that could not be used.
#[derive(Default)]
pub struct Problems {
    count: usize,
    first: String,
}

impl Problems {
    pub fn add(&mut self, path: &Path, error: &io::Error) {
        if self.count == 0 {
            self.first = format!("{}: {error}", path.display());
        }
        self.count += 1;
    }

    /// A line for the end of a result.
    pub fn describe(&self) -> Option<String> {
        let first = &self.first;
        match self.count {
            0 => None,
            1 => Some(format!("[Could not read {first}]")),
            count => Some(format!(
                "[Could not read {count} paths. The first is {first}]"
            )),
        }
    }
}

#[derive(Default)]
pub struct Files {
    /// Sorted, as if each directory came right after its name. There is at least one.
    pub paths: Vec<PathBuf>,
    pub problems: Problems,
}

/// Lists the files in `start` that `is_wanted` accepts, or `start` itself if it is a
/// file.
///
/// A `glob` without a slash, such as `*.rs`, is for the name of a file. One with a slash
/// is for the path, from `/` on if it starts with that, and else from any directory on. A
/// `!` before it selects all other files. `all_files` turns the rules for hidden and
/// excluded files off.
pub fn list(
    start: &Path,
    glob: Option<&str>,
    all_files: bool,
    is_wanted: impl Fn(&Path) -> bool,
) -> Result<Files, String> {
    let glob = glob.map(parse_glob).transpose()?;
    let mut files = Files::default();
    if start.is_file() {
        files.paths.push(start.to_path_buf());
        return Ok(files);
    }

    let filter = Filter {
        glob: glob.unwrap_or_else(Override::empty),
        all_files,
    };
    let contents = filter.list(start, &mut files.problems);
    files.paths = in_order(contents);
    files.paths.retain(|path| is_wanted(path));
    if files.paths.is_empty() {
        return Err(files.problems.describe().unwrap_or_else(|| {
            "No file fits the path and glob. Hidden files, and files that .gitignore \
             excludes, count only if all_files is true."
                .into()
        }));
    }
    Ok(files)
}

fn parse_glob(glob: &str) -> Result<Override, String> {
    if glob.len() > MAX_GLOB_BYTES {
        return Err(format!(
            "The glob can be at most {MAX_GLOB_BYTES} bytes long."
        ));
    }
    let (not, pattern) = match glob.strip_prefix('!') {
        Some(pattern) => ("!", pattern),
        None => ("", glob),
    };
    let from_any = if pattern.contains('/') && !pattern.starts_with('/') {
        "**/"
    } else {
        ""
    };
    OverrideBuilder::new("/")
        .add(&format!("{not}{from_any}{pattern}"))
        .and_then(|builder| builder.build())
        .map_err(|error| format!("The glob is not valid: {error}"))
}

/// The files in the first of `contents`, with those of each directory right after its
/// name.
fn in_order(mut contents: Vec<Contents>) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    let mut open = vec![0];
    while let Some(&index) = open.last() {
        let directory = &mut contents[index];
        match directory.entries.next() {
            Some((name, None)) => paths.push(directory.path.join(name)),
            Some((_, Some(index))) => open.push(index),
            None => drop(open.pop()),
        }
    }
    paths
}

struct Directory {
    path: PathBuf,
    /// Those of the directory above.
    rules: Option<Arc<Rules>>,
}

struct Contents {
    path: PathBuf,
    /// Names, and for a directory its index in the list of all contents.
    entries: std::vec::IntoIter<(OsString, Option<usize>)>,
}

struct Filter {
    glob: Override,
    all_files: bool,
}

impl Filter {
    /// The contents of `start` and of all directories below it. Those of one level are
    /// after those of the level above.
    fn list(&self, start: &Path, problems: &mut Problems) -> Vec<Contents> {
        // The rules of the directories above also count.
        let mut above: Vec<&Path> = start.ancestors().skip(1).collect();
        above.reverse();
        let mut rules = None;
        for directory in above {
            rules = Rules::read(directory, |name| directory.join(name).exists(), rules);
        }

        let mut contents: Vec<Contents> = Vec::new();
        let mut level = vec![Directory {
            path: start.to_path_buf(),
            rules,
        }];
        while !level.is_empty() {
            let mut next_level = Vec::new();
            let first_of_next = contents.len() + level.len();
            let listed = workers::map(
                &level,
                || (),
                |(), directory| self.entries(directory),
                |_| 0,
                0,
            );
            for (directory, listed) in level.into_iter().zip(listed) {
                let (entries, rules) = listed.unwrap_or_else(|error| {
                    problems.add(&directory.path, &error);
                    Default::default()
                });
                let entries = entries.into_iter().map(|(name, is_directory)| {
                    let index = is_directory.then(|| {
                        next_level.push(Directory {
                            path: directory.path.join(&name),
                            rules: rules.clone(),
                        });
                        first_of_next + next_level.len() - 1
                    });
                    (name, index)
                });
                contents.push(Contents {
                    entries: entries.collect::<Vec<_>>().into_iter(),
                    path: directory.path,
                });
            }
            level = next_level;
        }
        contents
    }

    /// The names of the files and directories to look at, sorted, and whether each is a
    /// directory. Also returns the rules that count in this directory.
    fn entries(
        &self,
        directory: &Directory,
    ) -> io::Result<(Vec<(OsString, bool)>, Option<Arc<Rules>>)> {
        let mut entries = Vec::new();
        for entry in fs::read_dir(&directory.path)? {
            let entry = entry?;
            let file_type = entry.file_type()?;
            if file_type.is_file() || file_type.is_dir() {
                entries.push((entry.file_name(), file_type.is_dir()));
            }
        }
        entries.sort();

        let mut rules = None;
        if !self.all_files {
            let has = |name: &str| entries.iter().any(|(entry, _)| entry == name);
            rules = Rules::read(&directory.path, has, directory.rules.clone());
        }
        entries.retain(|(name, is_directory)| {
            let path = directory.path.join(name);
            match self.glob.matched(&path, *is_directory) {
                Match::Ignore(_) => false,
                _ => self.all_files || Rules::allow(rules.as_deref(), &path, *is_directory),
            }
        });
        Ok((entries, rules))
    }
}

/// What the ignore files of a directory, and of those above it, say.
struct Rules {
    above: Option<Arc<Rules>>,
    /// Of `.ignore`, `.gitignore` and `.git/info/exclude`. The earlier ones win.
    own: [Option<Gitignore>; 3],
    /// `.gitignore` of directories above does not count in here.
    is_repository: bool,
}

impl Rules {
    /// The rules in `directory`. `has` tells whether something with this name is in it.
    fn read(
        directory: &Path,
        has: impl Fn(&str) -> bool,
        above: Option<Arc<Rules>>,
    ) -> Option<Arc<Rules>> {
        let read = |file: &str| {
            let mut builder = GitignoreBuilder::new(directory);
            // Lines that are not valid are left out, as in Git.
            let _ = builder.add(directory.join(file));
            builder.build().ok()
        };
        let is_repository = has(".git");
        let own = [
            has(".ignore").then(|| read(".ignore")).flatten(),
            has(".gitignore").then(|| read(".gitignore")).flatten(),
            is_repository.then(|| read(".git/info/exclude")).flatten(),
        ];
        if !is_repository && own.iter().all(Option::is_none) {
            return above;
        }
        Some(Arc::new(Rules {
            above,
            own,
            is_repository,
        }))
    }

    fn allow(rules: Option<&Rules>, path: &Path, is_directory: bool) -> bool {
        for kind in 0..3 {
            let mut current = rules;
            while let Some(rules) = current {
                let own = rules.own[kind].as_ref();
                match own.map_or(Match::None, |own| own.matched(path, is_directory)) {
                    Match::Ignore(_) => return false,
                    Match::Whitelist(_) => return true,
                    Match::None => {}
                }
                if rules.is_repository && kind > 0 {
                    break;
                }
                current = rules.above.as_deref();
            }
        }
        let name = path.file_name().unwrap_or_default();
        !name.as_encoded_bytes().starts_with(b".")
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;
    use std::thread;

    use super::*;
    use crate::testing::TestDirectory;

    fn names(directory: &TestDirectory, start: &str, glob: Option<&str>, all: bool) -> Vec<String> {
        let files = list(&directory.0.join(start), glob, all, |_| true).unwrap();
        assert_eq!(files.problems.describe(), None);
        let relative = |path: &PathBuf| {
            let path = path.strip_prefix(&directory.0).unwrap();
            path.to_str().unwrap().to_owned()
        };
        files.paths.iter().map(relative).collect()
    }

    fn many_rules() -> TestDirectory {
        TestDirectory::new(&[
            (".gitignore", "*.log\n/build\nsub/*.tmp\n!.shown\n"),
            (".git/info/exclude", "secret\n"),
            ("a.rs", ""),
            ("b.log", ""),
            ("build/x.rs", ""),
            ("secret", ""),
            (".hidden", ""),
            (".shown", ""),
            ("sub/build/x.rs", ""),
            ("sub/c.tmp", ""),
            ("sub/.gitignore", "!keep.log\n"),
            ("sub/keep.log", ""),
            ("sub/deeper/d.tmp", ""),
            ("sub/deeper/e.log", ""),
            ("sub-a", ""),
            ("other/.ignore", "*.rs\n!b.log\n"),
            ("other/a.rs", ""),
            ("other/b.log", ""),
            ("nested/.git/config", ""),
            ("nested/f.log", ""),
            ("nested/f.rs", ""),
        ])
    }

    #[test]
    fn leaves_out_hidden_and_excluded_files() {
        let directory = many_rules();
        assert_eq!(
            names(&directory, "", None, false),
            [
                ".shown",
                "a.rs",
                "nested/f.log",
                "nested/f.rs",
                "other/b.log",
                "sub/build/x.rs",
                "sub/deeper/d.tmp",
                "sub/keep.log",
                "sub-a",
            ]
        );
        // Rules from above count, and whoever names a directory wants to see it.
        assert_eq!(
            names(&directory, "sub/deeper", None, false),
            ["sub/deeper/d.tmp"]
        );
        assert_eq!(names(&directory, "build", None, false), ["build/x.rs"]);
        assert_eq!(names(&directory, "b.log", None, false), ["b.log"]);
        assert_eq!(names(&directory, "", None, true).len(), 21);
    }

    #[test]
    fn globs_select_files() {
        let directory = many_rules();
        let glob = |glob: &str| names(&directory, "", Some(glob), false);
        assert_eq!(glob("*.rs"), ["a.rs", "nested/f.rs", "sub/build/x.rs"]);
        assert_eq!(glob("*.{tmp,log}").len(), 4);
        assert_eq!(glob("build/*.rs"), ["sub/build/x.rs"]);
        assert_eq!(glob("sub/**/*.rs"), ["sub/build/x.rs"]);
        let absolute = format!("{}/*.rs", directory.0.display());
        assert_eq!(glob(&absolute), ["a.rs"]);
        assert_eq!(glob("!*.{rs,log}"), [".shown", "sub/deeper/d.tmp", "sub-a"]);
        assert_eq!(glob("!sub/**").len(), 6);
        assert!(list(&directory.0, Some("{a"), false, |_| true).is_err());
    }

    #[test]
    fn having_no_files_is_an_error() {
        let directory = TestDirectory::new(&[(".hidden", ""), ("a.rs", "")]);
        let error = |glob, is_wanted: fn(&Path) -> bool| {
            list(&directory.0, Some(glob), false, is_wanted).err()
        };
        assert!(error("*.rs", |_| true).is_none());
        for error in [error(".hidden", |_| true), error("*.rs", |_| false)] {
            assert!(
                error
                    .unwrap()
                    .starts_with("No file fits the path and glob.")
            );
        }
    }

    /// Threads of tools have a stack of 1 MB, and a VM ends when one overflows.
    #[test]
    fn nested_globs_need_less_than_1_mb_of_stack() {
        let directory = many_rules();
        let test = || {
            for (open, close) in [("{", "}"), ("{a,", "}"), ("[", "]"), ("**/", "")] {
                for length in [MAX_GLOB_BYTES, 1 << 20] {
                    let depth = length / (open.len() + close.len());
                    let glob = open.repeat(depth) + &close.repeat(depth);
                    let files = list(&directory.0, Some(&glob), false, |_| true);
                    let is_too_long = files.err().is_some_and(|e| e.contains("bytes long"));
                    assert_eq!(is_too_long, length > MAX_GLOB_BYTES);
                }
            }
        };
        thread::scope(|scope| {
            let thread = thread::Builder::new().stack_size(1 << 20);
            thread.spawn_scoped(scope, test).unwrap().join().unwrap();
        });
    }

    #[test]
    fn does_not_follow_symlinks() {
        let directory = TestDirectory::new(&[("a/file", "")]);
        std::os::unix::fs::symlink("a", directory.0.join("b")).unwrap();
        std::os::unix::fs::symlink("a/file", directory.0.join("c")).unwrap();
        assert_eq!(names(&directory, "", None, false), ["a/file"]);
        let link = directory.0.join("b/file");
        assert_eq!(resolve(link.to_str()).unwrap(), directory.0.join("a/file"));
    }

    #[test]
    fn missing_paths_are_errors_and_unreadable_ones_are_reported() {
        let error = resolve(Some("/no/such/path")).unwrap_err();
        assert!(error.starts_with("There is no /no/such/path. All files are in"));
        let error = resolve_file("/").unwrap_err();
        assert_eq!(error, "/ is a directory. This needs a file.");

        let mut problems = Problems::default();
        let error = io::Error::from(ErrorKind::PermissionDenied);
        problems.add(Path::new("/a"), &error);
        assert_eq!(
            problems.describe().unwrap(),
            "[Could not read /a: permission denied]"
        );
        problems.add(Path::new("/b"), &error);
        assert_eq!(
            problems.describe().unwrap(),
            "[Could not read 2 paths. The first is /a: permission denied]"
        );
    }

    #[test]
    #[ignore = "needs rg, and in COMPARE_WITH_RIPGREP a directory without nested repositories"]
    fn finds_the_same_files_as_ripgrep() {
        let directory = std::env::var_os("COMPARE_WITH_RIPGREP").unwrap();
        let directory = fs::canonicalize(directory).unwrap();
        for (arguments, all) in [(vec![], false), (vec!["--hidden", "--no-ignore"], true)] {
            let output = Command::new("rg")
                .args(["--no-config", "--files", "--no-require-git", "--sort=path"])
                .args(arguments)
                .arg(&directory)
                .output()
                .unwrap();
            let theirs = String::from_utf8_lossy(&output.stdout);
            let ours = list(&directory, None, all, |_| true).unwrap().paths;
            let ours: Vec<_> = ours.iter().map(|path| path.to_string_lossy()).collect();
            for (ours, theirs) in ours.iter().zip(theirs.lines()) {
                assert_eq!(ours, theirs);
            }
            assert_eq!(ours.len(), theirs.lines().count());
        }
    }
}
