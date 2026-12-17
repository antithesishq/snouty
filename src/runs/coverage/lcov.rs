//! `runs coverage --lcov`: the run's locations as an LCOV tracefile.
//!
//! Each file of a module becomes one record. A location marks the lines
//! from its `begin_line` to its `end_line`. As in gcov, a line is hit when
//! the run reached any code on it: a location that begins or ends on the
//! line, or else the narrowest location that the line is inside. Locations
//! can nest, such as a JavaScript function and the branches in it, so an
//! unreached branch's inner lines stay unhit in a reached function. A function starts at the first line of its locations, and counts as
//! hit when the run reached any of them. The API says only whether the run
//! reached a location, so each hit count is 0 or 1.
//!
//! A location without a file or a line has no place in LCOV, and is left
//! out. A file in two modules gets a record in each, which LCOV tools merge.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, Write};

use crate::api::LocationCoverage as Location;
use crate::render::sanitize;

/// A line strictly inside a location, by the narrowest such location.
struct Inside {
    /// The location's number of lines, less one.
    span: i64,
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

struct Function {
    first_line: i64,
    hit: bool,
}

/// The lines and functions of one file.
#[derive(Default)]
struct Record<'a> {
    lines: BTreeMap<i64, Line>,
    /// By name, with the class, if any, as `Class.method`.
    functions: BTreeMap<Cow<'a, str>, Function>,
}

/// Write a record for each file of a module's `locations`. Returns whether
/// any location had a file and a line.
pub fn write_module(out: &mut impl Write, locations: &[Location]) -> io::Result<bool> {
    let mut records: BTreeMap<&str, Record> = BTreeMap::new();
    for location in locations {
        let (Some(file), Some(begin)) = (location.file.as_deref(), location.begin_line) else {
            continue;
        };
        // DWARF gives line 0 to code that has no source line.
        if begin < 1 {
            continue;
        }
        let hit = location.first_reached.is_some();
        let end = location.end_line.unwrap_or(begin).max(begin);
        let span = end - begin;
        let record = records.entry(file).or_default();
        for number in begin..=end {
            let line = record.lines.entry(number).or_default();
            if number == begin || number == end {
                line.edge_hit |= hit;
            } else if line.inside.as_ref().is_none_or(|inside| span < inside.span) {
                line.inside = Some(Inside { span, hit });
            }
        }
        if let Some(function) = location.function.as_deref() {
            let name = match location.class.as_deref() {
                Some(class) if !class.is_empty() => Cow::Owned(format!("{class}.{function}")),
                _ => Cow::Borrowed(function),
            };
            let function = record.functions.entry(name).or_insert(Function {
                first_line: begin,
                hit: false,
            });
            function.first_line = function.first_line.min(begin);
            function.hit |= hit;
        }
    }
    for (file, record) in &records {
        writeln!(out, "SF:{}", sanitize(file))?;
        let mut functions: Vec<(String, &Function)> = record
            .functions
            .iter()
            // lcov 1.x ends a name at its first comma, and a demangled name
            // can hold one, as in `Box<dyn Fn(A, B)>`.
            .map(|(name, function)| (sanitize(name).replace(',', ";"), function))
            .collect();
        functions.sort_by(|(a, a_fn), (b, b_fn)| (a_fn.first_line, a).cmp(&(b_fn.first_line, b)));
        for (name, function) in &functions {
            writeln!(out, "FN:{},{name}", function.first_line)?;
        }
        for (name, function) in &functions {
            writeln!(out, "FNDA:{},{name}", u8::from(function.hit))?;
        }
        let hit_functions = functions
            .iter()
            .filter(|(_, function)| function.hit)
            .count();
        writeln!(out, "FNF:{}", functions.len())?;
        writeln!(out, "FNH:{hit_functions}")?;
        for (number, line) in &record.lines {
            writeln!(out, "DA:{number},{}", u8::from(line.hit()))?;
        }
        let hit_lines = record.lines.values().filter(|line| line.hit()).count();
        writeln!(out, "LF:{}", record.lines.len())?;
        writeln!(out, "LH:{hit_lines}")?;
        writeln!(out, "end_of_record")?;
    }
    Ok(!records.is_empty())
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
            "SF:a.rs\nFN:1,f\nFNDA:1,f\nFNF:1\nFNH:1\nDA:1,1\nLF:1\nLH:1\nend_of_record\n\
             SF:b.go\nFN:3,main\nFN:7,Worker.Spin\nFNDA:0,main\nFNDA:1,Worker.Spin\n\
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
            location(
                json!({"address": "3", "file": "a.py", "function": "c\nSF:x", "begin_line": 0}),
                true,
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
        ]);
        assert!(!any);
        assert_eq!(out, "");
    }
}
