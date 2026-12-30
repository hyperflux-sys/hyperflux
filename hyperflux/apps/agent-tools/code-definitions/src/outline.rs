//! Lists the definitions in a file.

use std::ops::Range;

use memchr::memchr;
use serde::Deserialize;
use tool_server::Output;

use crate::definition::Worker;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Outline {
    path: String,
}

pub fn run(outline: Outline) -> Result<String, String> {
    let path = source_files::resolve_file(&outline.path)?;
    let mut worker = Worker::new();
    let (source, mut definitions) = worker
        .definitions(&path, None)
        .map_err(|error| format!("Cannot use {}: {error}", outline.path))?;

    definitions.retain(|definition| definition.kind != "enumerator");
    // For `int a, b;` one line is enough.
    definitions.dedup_by(|next, last| {
        let between = &source[last.name.start..next.name.start.max(last.name.start)];
        next.bytes == last.bytes && memchr(b'\n', between).is_none()
    });
    let mut output = Output::new();
    // The definitions that the current one is in.
    let mut around: Vec<&Range<usize>> = Vec::new();
    for definition in &definitions {
        let bytes = &definition.bytes;
        while around
            .pop_if(|other| other.end <= bytes.start || *other == bytes)
            .is_some()
        {}
        let mut line = "  ".repeat(around.len());
        around.push(bytes);
        definition.describe(source, &mut line);
        if !output.push(line.trim_end_matches('\n')) {
            break;
        }
    }
    if definitions.is_empty() {
        output.push("The file has no definitions.");
    }
    Ok(output.finish("Use find_definitions to look for a name."))
}

#[cfg(test)]
mod tests {
    use source_files::testing::TestDirectory;

    use super::*;

    fn outline(name: &str, source: &str) -> String {
        let directory = TestDirectory::new(&[(name, source)]);
        let path = directory.0.join(name).to_str().unwrap().to_owned();
        run(Outline { path }).unwrap()
    }

    #[test]
    fn c() {
        let source = r"
#define LIMIT 10
#define MAX(a, b) \
    ((a) > (b) ? (a) : (b))

struct point { int x, y; };
enum color {
    RED,
};
typedef struct { int a; } pair_t;
typedef int (*handler_t)(int);
extern int declared;
static int counter = 1;
int uninitialized, *second;
struct point *origins[2] = { 0 };
static int (*handler)(int) = 0;
int several,
    in_lines;
enum { ANONYMOUS };
int prototype(int a);
#ifdef CONFIG
static inline struct point **first(void)
{
    int local = 1;
    struct point other;
    return 0;
}
#endif
int
main(int argc, char **argv) { return 0; }
int (*returns_function(void))(int) { return 0; }
";
        assert_eq!(
            outline("a.c", source),
            r"2 macro: #define LIMIT 10
3-4 macro: #define MAX(a, b) \
6 struct: struct point { int x, y; };
7-9 enum: enum color {
10 typedef: typedef struct { int a; } pair_t;
11 typedef: typedef int (*handler_t)(int);
13 variable: static int counter = 1;
14 variable: int uninitialized, *second;
15 variable: struct point *origins[2] = { 0 };
16 variable: static int (*handler)(int) = 0;
17-18 variable: int several,
17-18 variable: in_lines;
22-27 function: static inline struct point **first(void)
29-30 function: main(int argc, char **argv) { return 0; }
31 function: int (*returns_function(void))(int) { return 0; }
"
        );
        let nothing = "The file has no definitions.\n";
        assert_eq!(outline("b.c", "enum { ANONYMOUS };"), nothing);
    }

    #[test]
    fn cpp() {
        let source = r"
namespace a::b {
template <typename T>
class Stack : public Base {
public:
    explicit Stack(int size) : size_(size) {}
    virtual ~Stack() { clear(); }
    int size() const { return size_; }
    int declared();
    T &operator[](int i) { return data_[i]; }
private:
    int size_ = 0;
};
template <typename T>
const T &Stack<T>::top() const { return data_[size_ - 1]; }
}
int a::b::Queue::pop() { int local = 1; return local; }
Queue::~Queue() {}
using Numbers = std::vector<int>;
struct Plain { int x; };
";
        let expected = r"2-16 namespace: namespace a::b {
  4-13 class: class Stack : public Base {
    6 function: explicit Stack(int size) : size_(size) {}
    7 function: virtual ~Stack() { clear(); }
    8 function: int size() const { return size_; }
    10 function: T &operator[](int i) { return data_[i]; }
  15 function: const T &Stack<T>::top() const { return data_[size_ - 1]; }
17 function: int a::b::Queue::pop() { int local = 1; return local; }
18 function: Queue::~Queue() {}
19 alias: using Numbers = std::vector<int>;
20 struct: struct Plain { int x; };
";
        assert_eq!(outline("a.cc", source), expected);
        assert_eq!(outline("a.h", source), expected);
    }

    #[test]
    fn rust() {
        let source = r"
pub struct Point { x: i32 }
enum Color { Red }
trait Shape {
    type Unit;
    fn area(&self) -> f64;
}
#[derive(Clone)]
struct Circle<T>(T);
impl<T> Shape for Circle<T> {
    type Unit = T;
    fn area(&self) -> f64 {
        const LOCAL: i32 = 1;
        fn helper() {}
        1.0
    }
}
mod declared;
mod inner {
    pub static COUNT: i32 = 1;
}
macro_rules! make { () => {} }
type Alias = Point;
";
        assert_eq!(
            outline("a.rs", source),
            r"2 struct: pub struct Point { x: i32 }
3 enum: enum Color { Red }
4-7 trait: trait Shape {
  5 alias: type Unit;
  6 function: fn area(&self) -> f64;
9 struct: struct Circle<T>(T);
10-17 impl: impl<T> Shape for Circle<T> {
  11 alias: type Unit = T;
  12-16 function: fn area(&self) -> f64 {
    13 constant: const LOCAL: i32 = 1;
    14 function: fn helper() {}
19-21 module: mod inner {
  20 variable: pub static COUNT: i32 = 1;
22 macro: macro_rules! make { () => {} }
23 alias: type Alias = Point;
"
        );
    }

    #[test]
    fn python() {
        let source = r"
LIMIT: int = 10
class Stack(list):
    kind = 1
    @property
    def size(self):
        local = 1
        return local
async def main():
    def helper(): pass
LIMIT.x = 3
";
        assert_eq!(
            outline("a.py", source),
            r"2 variable: LIMIT: int = 10
3-8 class: class Stack(list):
  6-8 function: def size(self):
9-10 function: async def main():
  10 function: def helper(): pass
"
        );
    }

    #[test]
    fn go() {
        let source = r"package main

const Limit = 10
var (
	count int
	names = []string{}
)
type Point struct{ X int }
type Shape interface {
	Area() float64
}
type Alias = Point

func (p *Point) Area() float64 {
	var local int
	return float64(local)
}
func main() {}
";
        assert_eq!(
            outline("a.go", source),
            r"3 constant: const Limit = 10
5 variable: count int
6 variable: names = []string{}
8 type: type Point struct{ X int }
9-11 type: type Shape interface {
  10 function: Area() float64
12 alias: type Alias = Point
14-17 function: func (p *Point) Area() float64 {
18 function: func main() {}
"
        );
    }

    #[test]
    fn javascript_and_typescript() {
        let source = r"
const limit = 10;
export const add = (a, b) => a + b;
export default class Stack extends Base {
  constructor() { super(); const local = 1; }
  #hidden() {}
}
function* numbers() { yield 1; }
module.exports.run = async function () {};
const handlers = { click: () => {} };
describe('x', () => { const inner = 1; });
";
        let expected = r"2 variable: const limit = 10;
3 function: export const add = (a, b) => a + b;
4-7 class: export default class Stack extends Base {
  5 function: constructor() { super(); const local = 1; }
  6 function: #hidden() {}
8 function: function* numbers() { yield 1; }
9 function: module.exports.run = async function () {};
10 variable: const handlers = { click: () => {} };
  10 function: const handlers = { click: () => {} };
";
        for name in ["a.js", "a.jsx", "a.mjs", "a.ts", "a.tsx"] {
            assert_eq!(outline(name, source), expected, "{name}");
        }

        let source = r"
export interface Shape { area(): number; }
type Name = string;
enum Color { Red }
export abstract class A<T> {
  abstract size(): number;
  private get value(): T { return this.x as T; }
}
namespace Inner { export function f(x: number): void {} }
declare function declared(x: number): void;
";
        let expected = r"2 interface: export interface Shape { area(): number; }
  2 function: export interface Shape { area(): number; }
3 alias: type Name = string;
4 enum: enum Color { Red }
5-8 class: export abstract class A<T> {
  6 function: abstract size(): number;
  7 function: private get value(): T { return this.x as T; }
9 namespace: namespace Inner { export function f(x: number): void {} }
  9 function: namespace Inner { export function f(x: number): void {} }
10 function: declare function declared(x: number): void;
";
        for name in ["a.ts", "a.tsx"] {
            assert_eq!(outline(name, source), expected, "{name}");
        }
    }

    #[test]
    fn java() {
        let source = r"
package a;
public class Stack<T> implements Shape {
    private static final int LIMIT = 10;
    enum Color { RED }
    public Stack() { int local = 1; }
    @Override
    public T top() { return null; }
    interface Visitor { void visit(); }
}
record Point(int x, int y) {}
";
        assert_eq!(
            outline("A.java", source),
            r"3-10 class: public class Stack<T> implements Shape {
  4 variable: private static final int LIMIT = 10;
  5 enum: enum Color { RED }
  6 function: public Stack() { int local = 1; }
  7-8 function: public T top() { return null; }
  9 interface: interface Visitor { void visit(); }
    9 function: interface Visitor { void visit(); }
11 record: record Point(int x, int y) {}
"
        );
    }
}
