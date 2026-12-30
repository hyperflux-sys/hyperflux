//! The programming languages, and what a definition is in each.

use std::path::Path;
use std::sync::LazyLock;

use memchr::memmem;
use tree_sitter::Query;

pub struct Language {
    pub grammar: tree_sitter::Language,
    /// Captures definitions; see `queries/c.scm`.
    pub query: Query,
    /// Whether a preprocessor expands macros before the parser of the language.
    pub has_macros: bool,
}

/// Defines languages that are prepared when the first file needs them. Each has a
/// grammar, `has_macros`, and queries.
macro_rules! languages {
    ($($name:ident: $grammar:expr, $has_macros:expr, $($query:literal),+;)+) => {$(
        static $name: LazyLock<Language> = LazyLock::new(|| {
            let grammar = tree_sitter::Language::new($grammar);
            let query = concat!($(include_str!(concat!("../queries/", $query))),+);
            let query = Query::new(&grammar, query)
                .expect(concat!("the query for ", stringify!($name)));
            Language { grammar, query, has_macros: $has_macros }
        });
    )+};
}

languages! {
    C: tree_sitter_c::LANGUAGE, true, "c.scm";
    CPP: tree_sitter_cpp::LANGUAGE, true, "c.scm", "cpp.scm";
    GO: tree_sitter_go::LANGUAGE, false, "go.scm";
    JAVA: tree_sitter_java::LANGUAGE, false, "java.scm";
    JAVASCRIPT: tree_sitter_javascript::LANGUAGE, false, "javascript.scm";
    PYTHON: tree_sitter_python::LANGUAGE, false, "python.scm";
    RUST: tree_sitter_rust::LANGUAGE, false, "rust.scm";
    TSX: tree_sitter_typescript::LANGUAGE_TSX, false, "javascript.scm", "typescript.scm";
    TYPESCRIPT: tree_sitter_typescript::LANGUAGE_TYPESCRIPT, false,
        "javascript.scm", "typescript.scm";
}

/// For the descriptions of the tools.
pub const NAMES: &str = "C, C++, Go, Java, JavaScript, Python, Rust and TypeScript";

pub fn is_known(path: &Path) -> bool {
    by_name(path).is_some()
}

/// The language of the file `path`, which contains `source`.
pub fn of(path: &Path, source: &[u8]) -> Option<&'static Language> {
    // A header can be C or C++, and only its content tells.
    let is_header = path.extension().is_some_and(|extension| extension == "h");
    let is_cpp = |text: &str| memmem::find(source, text.as_bytes()).is_some();
    if is_header
        && ["\nclass ", "\nnamespace ", "\ntemplate"]
            .into_iter()
            .any(is_cpp)
    {
        return Some(&CPP);
    }
    by_name(path).map(|language| &**language)
}

fn by_name(path: &Path) -> Option<&'static LazyLock<Language>> {
    Some(match path.extension()?.to_str()? {
        "c" | "h" => &C,
        "cc" | "cpp" | "cxx" | "c++" | "hh" | "hpp" | "hxx" | "h++" | "inl" => &CPP,
        "go" => &GO,
        "java" => &JAVA,
        "js" | "jsx" | "mjs" | "cjs" => &JAVASCRIPT,
        "py" | "pyi" => &PYTHON,
        "rs" => &RUST,
        "ts" | "mts" | "cts" => &TYPESCRIPT,
        "tsx" => &TSX,
        _ => return None,
    })
}
