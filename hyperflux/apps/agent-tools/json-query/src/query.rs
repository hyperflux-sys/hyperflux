//! Runs a jq filter on JSON text, with jaq.

use jaq_core::data::JustLut;
use jaq_core::load::{self, Arena, Loader};
use jaq_core::{Compiler, Ctx, Vars};
use jaq_json::Val;
use jaq_json::write::Pp;
use serde::Deserialize;
use serde::de::IgnoredAny;
use tool_server::{Limit, Output};

/// jaq goes deeper into the stack for each level of nesting, both in the data and in
/// the filter, and a stack that overflows ends the VM. With both limits it needs less
/// than 1 MB. They cannot stop a filter with a function that calls itself forever, or
/// one that builds a value with very many levels.
const MAX_JSON_DEPTH: usize = 256;
const MAX_FILTER_DEPTH: usize = 150;
/// jaq also goes deeper for each part of a path and for each escape in a string, but
/// needs less than a quarter of the stack for it.
const SMALL_LEVELS_PER_LEVEL: usize = 4;

/// A value can need 60 times the memory of its text. So this is also the limit for all
/// JSON together that is used at the same time.
const MAX_JSON_BYTES: usize = 8 << 20;
static JSON_BYTES: Limit = Limit::new(MAX_JSON_BYTES);

/// Errors can quote the value that they are about.
const MAX_ERROR_LEN: usize = 500;

/// For results that are too long.
const ADVICE: &str = "Select less with the filter, for example with limit(10; .items[]).";

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    filter: String,
    json: String,
    #[serde(default)]
    raw: bool,
}

type Filter = jaq_core::Filter<JustLut<Val>>;

/// Returns one result per line, or what is wrong.
pub fn run(query: Query) -> Result<String, String> {
    let filter = compile(&query.filter)?;
    let json = &query.json;
    let results = JSON_BYTES.run(json.len(), || apply(&filter, json, query.raw));
    match results.error {
        None => Ok(results.text),
        Some(error) => Err(results.text + &error),
    }
}

/// Of one text.
struct Results {
    text: String,
    /// Why there are no more.
    error: Option<String>,
}

/// Runs the filter once for each value in `json`.
fn apply(filter: &Filter, json: &str, raw: bool) -> Results {
    let mut output = Output::new();
    let error = check_json(json)
        .and_then(|()| push_results(filter, json, raw, &mut output))
        .err();
    Results {
        text: output.finish(ADVICE),
        error,
    }
}

fn push_results(filter: &Filter, json: &str, raw: bool, output: &mut Output) -> Result<(), String> {
    for input in jaq_json::read::parse_many(json.as_bytes()) {
        let input = input.map_err(|error| format!("The JSON is not valid: {error}"))?;
        let context = Ctx::<JustLut<Val>>::new(&filter.lut, Vars::new([]));
        for result in filter.id.run((context, input)) {
            match result {
                Ok(value) => {
                    if !output.push(&to_text(&value, raw)) {
                        return Ok(());
                    }
                }
                Err(exception) => {
                    // `halt` ends the program, without an error.
                    let Ok(error) = exception.get_err() else {
                        return Ok(());
                    };
                    let error = shorten(error.to_string());
                    return Err(format!("The filter failed: {error}"));
                }
            }
            // Other calls may wait for this vCPU.
            std::thread::yield_now();
        }
    }
    Ok(())
}

fn compile(text: &str) -> Result<Filter, String> {
    if most_filter_depth(text) > MAX_FILTER_DEPTH {
        return Err(
            "The filter has too many brackets and operators. Use a shorter one, or several.".into(),
        );
    }
    let definitions = jaq_core::defs()
        .chain(jaq_std::defs())
        .chain(jaq_json::defs());
    let functions = jaq_core::funs()
        .chain(jaq_std::funs())
        .chain(jaq_json::funs());
    let arena = Arena::default();
    let file = load::File {
        code: text,
        path: (),
    };
    let modules = Loader::new(definitions).load(&arena, file);
    let modules = modules.map_err(|errors| {
        let mut problems = Vec::new();
        for (_, error) in errors {
            match error {
                load::Error::Io(errors) => {
                    problems.extend(
                        errors
                            .iter()
                            .map(|(path, error)| format!("{path}: {error}")),
                    );
                }
                load::Error::Lex(errors) => problems.extend(
                    errors
                        .iter()
                        .map(|(expected, at)| syntax_error(text, expected.as_str(), at)),
                ),
                load::Error::Parse(errors) => problems.extend(
                    errors
                        .iter()
                        .map(|(expected, at)| syntax_error(text, expected.as_str(), at)),
                ),
            }
        }
        wrong_filter(&problems)
    })?;
    let compiler = Compiler::default().with_funs(functions);
    compiler.compile(modules).map_err(|errors| {
        let undefined = errors.into_iter().flat_map(|(_, errors)| errors);
        let problems: Vec<_> = undefined
            .map(|(name, kind)| format!("there is no {} {name}", kind.as_str()))
            .collect();
        wrong_filter(&problems)
    })
}

/// Every level of nesting needs an opening bracket, an operator or a keyword, so this
/// is as deep as a filter can be. `1+1+1` counts because jaq nests such chains too.
fn most_filter_depth(text: &str) -> usize {
    const KEYWORDS: [&str; 10] = [
        "and", "as", "def", "elif", "foreach", "if", "label", "or", "reduce", "try",
    ];
    let count = |symbols: &str| text.matches(|c| symbols.contains(c)).count();
    let words = text.split(|c: char| !c.is_alphanumeric() && c != '_');
    let keywords = words.filter(|word| KEYWORDS.contains(word)).count();
    count("([{|,+-*/%=<>?") + keywords + count(".\\").div_ceil(SMALL_LEVELS_PER_LEVEL)
}

fn wrong_filter(problems: &[String]) -> String {
    format!("The filter is not valid: {}", problems.join("; "))
}

/// `rest` is where in `text` the problem is, or an empty string.
fn syntax_error(text: &str, expected: &str, rest: &str) -> String {
    if rest.is_empty() {
        return format!("expected {expected} at the end");
    }
    let before = &text[..load::span(text, rest).start];
    let position = before.chars().count() + 1;
    let found: String = rest.chars().take(20).collect();
    format!("expected {expected} at character {position}, before {found:?}")
}

/// Checks that this is JSON, without the extensions that jaq has, and not nested too
/// deep.
fn check_json(text: &str) -> Result<(), String> {
    for value in serde_json::Deserializer::from_str(text).into_iter::<IgnoredAny>() {
        value.map_err(|error| format!("The JSON is not valid: {error}"))?;
    }
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'"' => in_string = !in_string,
            b'\\' if in_string => {
                bytes.next();
            }
            b'[' | b'{' if !in_string => depth += 1,
            b']' | b'}' if !in_string => depth -= 1,
            _ => {}
        }
        if depth > MAX_JSON_DEPTH {
            return Err(format!(
                "The JSON is nested deeper than {MAX_JSON_DEPTH} levels, which is too deep."
            ));
        }
    }
    Ok(())
}

fn to_text(value: &Val, raw: bool) -> String {
    let mut text = Vec::new();
    match value {
        Val::TStr(string) if raw => text.extend_from_slice(string),
        _ => jaq_json::write::write(&mut text, &Pp::default(), 0, value)
            .expect("writing to memory does not fail"),
    }
    String::from_utf8_lossy(&text).into_owned()
}

fn shorten(mut text: String) -> String {
    if text.len() > MAX_ERROR_LEN {
        text.truncate(text.floor_char_boundary(MAX_ERROR_LEN));
        text.push_str("...");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(filter: &str, json: &str) -> Result<String, String> {
        run(Query {
            filter: filter.into(),
            json: json.into(),
            ..Query::default()
        })
    }

    #[track_caller]
    fn check(filter: &str, json: &str, expected: &str) {
        assert_eq!(query(filter, json).as_deref(), Ok(expected));
    }

    #[test]
    fn runs_filters() {
        let files = r#"[{"name": "a", "size": 3}, {"name": "b", "size": 5}]"#;
        check(".[] | select(.size > 3).name", files, "\"b\"\n");
        check("map(.size) | add", files, "8\n");
        check("length, .[0]", files, "2\n{\"name\":\"a\",\"size\":3}\n");
        check("map({(.name): .size}) | add", files, "{\"a\":3,\"b\":5}\n");
        check("@json \"x\\(.)\"", "[1]", "\"x[1]\"\n");
        check("test(\"^a+$\")", "\"aaa\"", "true\n");
        check("todate", "0", "\"1970-01-01T00:00:00Z\"\n");
        check("empty", "1", "");
    }

    #[test]
    fn runs_once_for_each_value() {
        check(". + 1", "1\n2 3", "2\n3\n4\n");
        check(".", "", "");
        check("if . == 2 then halt else . end", "1 2 3", "1\n");
    }

    #[test]
    fn keeps_numbers_as_they_are() {
        let numbers = "[100000000000000000000001,1.10,1e1000]";
        check(".", numbers, &format!("{numbers}\n"));
    }

    #[test]
    fn prints_raw_strings() {
        let raw = |filter: &str, json: &str| {
            run(Query {
                filter: filter.into(),
                json: json.into(),
                raw: true,
            })
        };
        assert_eq!(
            raw(".[]", r#"["a\"b", 1, ["c"]]"#).unwrap(),
            "a\"b\n1\n[\"c\"]\n"
        );
        assert_eq!(raw("join(\", \")", r#"[1, "a"]"#).unwrap(), "1, a\n");
    }

    #[test]
    fn says_what_is_wrong() {
        let error = |filter: &str, json: &str| query(filter, json).unwrap_err();
        assert_eq!(
            error(".a |", "1"),
            "The filter is not valid: expected term at the end"
        );
        assert_eq!(
            error("(.a", "1"),
            "The filter is not valid: expected closing parenthesis at the end"
        );
        assert_eq!(
            error("\"é\" | }", "1"),
            "The filter is not valid: expected token at character 7, before \"}\""
        );
        assert_eq!(
            error("nothing(1) + $x", "1"),
            "The filter is not valid: there is no filter nothing; there is no variable $x"
        );
        assert_eq!(
            error(".", "[1,\n2"),
            "The JSON is not valid: EOF while parsing a list at line 2 column 1"
        );
        assert_eq!(
            error("., .a", "1 2"),
            "1\nThe filter failed: cannot index 1 with \"a\""
        );
        assert!(error("import \"a\" as a; 1", "1").starts_with("The filter is not valid: "));
    }

    #[test]
    fn takes_only_json() {
        for other in ["NaN", "# comment", "b\"x\"", "{1: 2}", "[1,]", "'a'"] {
            assert!(query(".", other).is_err(), "{other}");
        }
    }

    #[test]
    fn cuts_long_results() {
        let text = query("range(1e9)", "null").unwrap();
        assert!(text.starts_with("0\n1\n2\n"));
        assert!(text.contains("There is more"));
        let error = query("error(\"é\" * 1000)", "null").unwrap_err();
        assert!(error.len() < 600 && error.ends_with("..."));
    }

    /// With stacks as small as in a VM.
    #[test]
    fn survives_deep_nesting() {
        let nested = |depth| "[".repeat(depth) + &"]".repeat(depth);
        let in_small_stack = |filter: &str, json: &str| {
            let (filter, json) = (filter.to_owned(), json.to_owned());
            let thread = std::thread::Builder::new().stack_size(960 << 10);
            let run = move || query(&filter, &json);
            thread.spawn(run).unwrap().join().unwrap()
        };
        let deepest = nested(MAX_JSON_DEPTH);
        assert!(in_small_stack(".", &nested(MAX_JSON_DEPTH + 1)).is_err());
        assert!(in_small_stack(".", &nested(1 << 18)).is_err());
        assert!(query(".", r#""[[[[\"[[[""#).is_ok());
        let escapes = |count| format!("\"{}\"", "\\n".repeat(count));
        let most_escapes = MAX_FILTER_DEPTH * SMALL_LEVELS_PER_LEVEL;
        assert!(in_small_stack(&escapes(most_escapes), "1").is_ok());
        assert!(in_small_stack(&escapes(most_escapes + 1), "1").is_err());

        for (start, end) in [
            ("[", "]"),
            ("(", ")"),
            ("{a:", "}"),
            ("-", ""),
            (".[", "]"),
            ("\"\\(", ")\""),
            ("try ", ""),
            ("if ", " then 1 else 1 end"),
            ("def a: ", "; 1"),
            (". as $x | ", ""),
            ("reduce 1 as $x (", "; 1)"),
            ("first(", ")"),
            ("try error(", ")"),
            ("[.[]?|", "|1]"),
            (".[0]|=", ""),
            ("1+", ""),
            (".|", ""),
            ("1,", ""),
            (".a", ""),
        ] {
            let filter = |depth| start.repeat(depth) + "tojson" + &end.repeat(depth);
            let mut depth = 1;
            while most_filter_depth(&filter(depth + 1)) <= MAX_FILTER_DEPTH {
                depth += 1;
            }
            let _ = in_small_stack(&filter(depth), &deepest);
            let error = in_small_stack(&filter(depth + 1), &deepest).unwrap_err();
            assert!(error.contains("brackets and operators"), "{error}");
            let _ = in_small_stack(&start.repeat(depth), &deepest);
        }
    }
}
