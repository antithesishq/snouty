//! `runs coverage --lcov`: the run's locations as an LCOV tracefile.
//!
//! Each file of a module becomes one record. A location marks the lines
//! from its `begin_line` to its `end_line`. As in gcov, a line is hit when
//! the run reached any code on it: a location that begins or ends on the
//! line, or else the narrowest location that the line is inside. Locations
//! can nest, such as a JavaScript function and the branches in it, so an
//! unreached branch's inner lines stay unhit in a reached function. A
//! function starts at the first line of its locations, and counts as hit
//! when the run reached any of them. The API says only whether the run
//! reached a location, so each hit count is 0 or 1.
//!
//! A location without a file or a line has no place in LCOV, and is left
//! out. A file in two modules gets a record in each, which LCOV tools merge.
//! The `lcov` crate writes the records.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::PathBuf;

use lcov::Report;
use lcov::report::section::function::{self, Functions};
use lcov::report::section::{self, line};

use crate::api::LocationCoverage as Location;
use crate::render::sanitize;

/// A line strictly inside a location, by the narrowest such location.
struct Inside {
    /// The location's number of lines, less one.
    span: u32,
    hit: bool,
}

#[derive(Default)]
struct Line {
    /// Whether the run reached a location that begins or ends on the line.
    edge_hit: bool,
    inside: Option<Inside>,
}

impl Line {
    fn hit(&self) -> bool {
        self.edge_hit || self.inside.as_ref().is_some_and(|inside| inside.hit)
    }
}

/// The lines and functions of one file.
#[derive(Default)]
struct File {
    lines: BTreeMap<u32, Line>,
    functions: Functions,
}

/// A function's name: with the class, if any, as `Class.method`.
///
/// Unlike the text tree, which keeps such names apart, functions merge by
/// this name: LCOV knows a function only by its name in the file.
fn function_name(location: &Location, function: &str) -> String {
    let name = match super::class(location) {
        Some(class) => format!("{class}.{function}"),
        None => function.to_string(),
    };
    // lcov 1.x ends a name at its first comma, and a demangled name can
    // hold one, as in `Box<dyn Fn(A, B)>`.
    sanitize(&name).replace(',', ";")
}

/// Write a record for each file of a module's `locations`. Returns whether
/// any location had a file and a line.
pub fn write_module(out: &mut impl Write, locations: &[Location]) -> io::Result<bool> {
    let line_number = |line: Option<i64>| line.and_then(|line| u32::try_from(line).ok());
    let mut files: BTreeMap<&str, File> = BTreeMap::new();
    for location in locations {
        let Some(file) = location.file.as_deref() else {
            continue;
        };
        // DWARF gives line 0 to code that has no source line.
        let Some(begin) = line_number(location.begin_line).filter(|&line| line > 0) else {
            continue;
        };
        let end = line_number(location.end_line).map_or(begin, |end| end.max(begin));
        let hit = location.first_reached.is_some();
        let span = end - begin;
        let file = files.entry(file).or_default();
        for number in begin..=end {
            let line = file.lines.entry(number).or_default();
            if number == begin || number == end {
                line.edge_hit |= hit;
            } else if line.inside.as_ref().is_none_or(|inside| span < inside.span) {
                line.inside = Some(Inside { span, hit });
            }
        }
        if let Some(function) = location.function.as_deref() {
            let key = function::Key {
                name: function_name(location, function),
            };
            let function = file.functions.entry(key).or_insert(function::Value {
                start_line: Some(begin),
                count: 0,
            });
            function.start_line = function.start_line.map(|line| line.min(begin));
            function.count = function.count.max(u64::from(hit));
        }
    }
    let placed = !files.is_empty();
    let mut report = Report::new();
    for (path, file) in files {
        let lines = file
            .lines
            .into_iter()
            .map(|(number, line)| {
                let value = line::Value {
                    count: u64::from(line.hit()),
                    checksum: None,
                };
                (line::Key { line: number }, value)
            })
            .collect();
        let key = section::Key {
            test_name: String::new(),
            source_file: PathBuf::from(sanitize(path)),
        };
        let value = section::Value {
            functions: file.functions,
            lines,
            ..section::Value::default()
        };
        report.sections.insert(key, value);
    }
    for record in report.into_records() {
        writeln!(out, "{record}")?;
    }
    Ok(placed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use serde_json::{Value, json};

    fn location(mut json: Value, reached: bool) -> Location {
        json["module_id"] = json!("m");
        if reached {
            json["first_reached"] = json!({
                "run_seconds": 1, "moment": {"input_hash": "h", "vtime": "0.5"},
            });
        }
        Location::deserialize(json).unwrap()
    }

    fn lcov(locations: &[Location]) -> (String, bool) {
        let mut out = Vec::new();
        let any = write_module(&mut out, locations).unwrap();
        (String::from_utf8(out).unwrap(), any)
    }

    #[test]
    fn a_file_is_one_record_of_functions_then_lines() {
        let (out, any) = lcov(&[
            location(
                json!({"address": "1", "file": "b.go", "function": "Spin", "class": "Worker",
                       "begin_line": 7, "end_line": 9}),
                true,
            ),
            location(
                json!({"address": "2", "file": "b.go", "function": "Spin", "class": "Worker",
                       "begin_line": 9, "end_line": 10}),
                false,
            ),
            location(
                json!({"address": "3", "file": "b.go", "function": "main", "begin_line": 3}),
                false,
            ),
            location(
                json!({"address": "4", "file": "a.rs", "function": "f", "class": "",
                       "begin_line": 1, "end_line": 1}),
                true,
            ),
        ]);
        assert!(any);
        assert_eq!(
            out,
            "TN:\nSF:a.rs\nFN:1,f\nFNDA:1,f\nFNF:1\nFNH:1\nDA:1,1\nLF:1\nLH:1\nend_of_record\n\
             TN:\nSF:b.go\nFN:3,main\nFN:7,Worker.Spin\nFNDA:0,main\nFNDA:1,Worker.Spin\n\
             FNF:2\nFNH:1\nDA:3,0\nDA:7,1\nDA:8,1\nDA:9,1\nDA:10,0\nLF:5\nLH:3\n\
             end_of_record\n"
        );
    }

    /// In a reached function, the lines inside an unreached branch are
    /// unhit, and the branch's first and last lines, which hold code of the
    /// function too, are hit.
    #[test]
    fn a_line_inside_a_location_takes_the_narrowest() {
        let (out, _) = lcov(&[
            location(
                json!({"address": "1", "file": "w.js", "function": "f",
                       "begin_line": 3, "end_line": 8}),
                true,
            ),
            location(
                json!({"address": "2", "file": "w.js", "function": "f",
                       "begin_line": 4, "end_line": 6}),
                false,
            ),
        ]);
        assert!(out.contains("DA:3,1\nDA:4,1\nDA:5,0\nDA:6,1\nDA:7,1\nDA:8,1\nLF:6\nLH:5\n"));
    }

    #[test]
    fn names_with_one_spelling_are_one_function() {
        let (out, _) = lcov(&[
            location(
                json!({"address": "1", "file": "a.py", "function": "b", "class": "A",
                       "begin_line": 1}),
                true,
            ),
            location(
                json!({"address": "2", "file": "a.py", "function": "A.b", "begin_line": 2}),
                false,
            ),
        ]);
        assert!(out.contains("FN:1,A.b\nFNDA:1,A.b\nFNF:1\n"));
    }

    #[test]
    fn a_comma_in_a_name_becomes_a_semicolon() {
        let (out, _) = lcov(&[location(
            json!({"address": "1", "file": "a.rs", "function": "f<A, B>", "begin_line": 1}),
            true,
        )]);
        assert!(out.contains("FN:1,f<A; B>\nFNDA:1,f<A; B>\n"));
    }

    #[test]
    fn locations_without_a_file_or_line_are_left_out() {
        let (out, any) = lcov(&[
            location(
                json!({"address": "1", "function": "f", "begin_line": 3}),
                true,
            ),
            location(
                json!({"address": "2", "file": "a.rs", "function": "f"}),
                true,
            ),
            location(
                json!({"address": "3", "file": "a.rs", "function": "f", "begin_line": 0}),
                true,
            ),
        ]);
        assert!(!any);
        assert_eq!(out, "");
    }
}
