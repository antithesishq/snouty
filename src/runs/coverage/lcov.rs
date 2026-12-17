//! `runs coverage --lcov`: the run's locations as an LCOV tracefile.
//!
//! Each file of a module becomes one record. A location marks the lines
//! from its `begin_line` to its `end_line`, and a line counts as hit when
//! the run reached any location on it. A function starts at the first line
//! of its locations, and counts as hit when the run reached any of them.
//! The API says only whether the run reached a location, so each hit count
//! is 0 or 1.
//!
//! A location without a file or a line has no place in LCOV, and is left
//! out. A file in two modules gets a record in each, which LCOV tools merge.

use std::collections::BTreeMap;
use std::io::{self, Write};

use crate::api::LocationCoverage as Location;

/// The lines and functions of one file.
#[derive(Default)]
struct Record<'a> {
    /// Whether the run reached each line.
    lines: BTreeMap<i64, bool>,
    /// The first line of each function, by class and function, and whether
    /// the run reached it.
    functions: BTreeMap<(Option<&'a str>, &'a str), (i64, bool)>,
}

/// A function's name in LCOV: with its class, when the API gives one, as
/// `Class.method`.
fn function_name(class: Option<&str>, function: &str) -> String {
    match class {
        Some(class) => format!("{class}.{function}"),
        None => function.to_string(),
    }
}

/// Write a record for each file of a module's `locations`. Returns whether
/// any location had a file and a line.
pub fn write_module(out: &mut impl Write, locations: &[Location]) -> io::Result<bool> {
    let mut records: BTreeMap<&str, Record> = BTreeMap::new();
    for location in locations {
        let (Some(file), Some(begin)) = (location.file.as_deref(), location.begin_line) else {
            continue;
        };
        let reached = location.first_reached.is_some();
        let end = location.end_line.unwrap_or(begin).max(begin);
        let record = records.entry(file).or_default();
        for line in begin..=end {
            *record.lines.entry(line).or_default() |= reached;
        }
        if let Some(function) = location.function.as_deref() {
            let class = location.class.as_deref().filter(|class| !class.is_empty());
            let (first, hit) = record
                .functions
                .entry((class, function))
                .or_insert((begin, false));
            *first = (*first).min(begin);
            *hit |= reached;
        }
    }
    for (file, record) in &records {
        writeln!(out, "SF:{file}")?;
        let mut functions: Vec<_> = record
            .functions
            .iter()
            .map(|(&(class, function), &(line, hit))| (function_name(class, function), line, hit))
            .collect();
        functions.sort_by(|(a, a_line, _), (b, b_line, _)| (a_line, a).cmp(&(b_line, b)));
        for (name, line, _) in &functions {
            writeln!(out, "FN:{line},{name}")?;
        }
        for (name, _, hit) in &functions {
            writeln!(out, "FNDA:{},{name}", u8::from(*hit))?;
        }
        let hit_functions = functions.iter().filter(|(_, _, hit)| *hit).count();
        writeln!(out, "FNF:{}", functions.len())?;
        writeln!(out, "FNH:{hit_functions}")?;
        for (line, hit) in &record.lines {
            writeln!(out, "DA:{line},{}", u8::from(*hit))?;
        }
        let hit_lines = record.lines.values().filter(|hit| **hit).count();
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
