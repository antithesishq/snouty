//! `runs coverage`: the run's coverage, as a tree for each module of files,
//! classes, functions and locations.
//!
//! Down to functions, the tree comes from the run's coverage totals. The rows
//! arrive in no order, so the command reads all of them before it prints.
//! With `--rollup none`, for a run created before
//! [`MIN_COVERAGE_SUMMARY_RELEASE`], or on a tenant without the totals, the
//! tree comes from the locations. They
//! arrive by module, and each module prints before the next one is read.
//!
//! Each module becomes a [`Module`] tree, then prints as text through
//! [`tree::render`] or as one JSON line.
//!
//! A location can lack a file, a class or a function. At each level, the
//! locations with no name there form one group with a `None` name. The JSON
//! gives that group a null name, and the text calls it `(no file)`,
//! `(no class)` or `(no function)`. The text skips the file or class level
//! when the unnamed group is the only one at that level, so that its children
//! take its place.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufWriter, Write};
use std::iter::Sum;
use std::ops::{Add, Sub};
use std::pin::pin;

use color_eyre::Section;
use color_eyre::eyre::{Report, Result, eyre};
use console::{Alignment, Style, measure_text_width, pad_str};
use futures_util::{Stream, StreamExt, TryStreamExt, future, stream};
use indexmap::IndexMap;
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::OutputOptions;
use crate::api::{
    self, AntithesisApi, CoverageCounts, CoverageModule, CoverageSummaryFile,
    CoverageSummaryFunction, CoverageSummaryModule, FirstReached, GetRunCoverageKindItem,
    LocationCoverage as Location, MIN_COVERAGE_RELEASE, MIN_COVERAGE_SUMMARY_RELEASE, RunDetail,
};
use crate::cli::{CoverageRollup, RunsCoverageArgs};
use crate::error::{api_error_status, user_error};
use crate::render::{Truncate, count, sanitize};
use crate::settings::Settings;
use crate::tree::{self, Node, Span};

use super::{
    READY_POLL, format_count_si, mid_stream_error, ready, stream_error_message, terminal_width,
};

/// One location of the stream. A `Stream_Error` line fails.
fn parse_location(json: Value) -> Result<Location> {
    if let Some(message) = stream_error_message(&json) {
        return Err(mid_stream_error(message));
    }
    Ok(Location::deserialize(json)?)
}

enum SummaryRow {
    Module(CoverageSummaryModule),
    File(CoverageSummaryFile),
    Function(CoverageSummaryFunction),
}

/// One row of the totals, by its `kind`, which the request asks for. A
/// `Stream_Error` line fails.
fn parse_summary_row(json: Value) -> Result<SummaryRow> {
    if let Some(message) = stream_error_message(&json) {
        return Err(mid_stream_error(message));
    }
    let row = match json.get("kind").and_then(Value::as_str) {
        Some("module") => SummaryRow::Module(CoverageSummaryModule::deserialize(json)?),
        Some("file") => SummaryRow::File(CoverageSummaryFile::deserialize(json)?),
        Some("function") => SummaryRow::Function(CoverageSummaryFunction::deserialize(json)?),
        kind => return Err(eyre!("unexpected coverage row kind {kind:?}")),
    };
    Ok(row)
}

/// The locations reached, of all the locations.
#[derive(Clone, Copy, Default)]
struct Counts {
    reached: u64,
    total: u64,
}

impl Counts {
    fn of(locations: &[Location]) -> Self {
        let reached = locations
            .iter()
            .filter(|location| location.first_reached.is_some())
            .count();
        Self {
            reached: reached as u64,
            total: locations.len() as u64,
        }
    }

    /// `66.7%`, or `–` of no locations. Only all locations round to
    /// `100.0%`, and only none to `0.0%`.
    fn percent(self) -> String {
        if self.total == 0 {
            return "–".to_string();
        }
        let min = if self.reached > 0 { 0.1 } else { 0.0 };
        let max = if self.reached < self.total {
            99.9
        } else {
            100.0
        };
        let share = self.reached as f64 * 100.0 / self.total as f64;
        format!("{:.1}%", share.clamp(min, max))
    }
}

impl From<&CoverageCounts> for Counts {
    fn from(counts: &CoverageCounts) -> Self {
        Self {
            reached: counts.covered as u64,
            total: counts.total as u64,
        }
    }
}

impl Add for Counts {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            reached: self.reached + other.reached,
            total: self.total + other.total,
        }
    }
}

/// `other` is a part of `self`. A larger `other` gives zero.
impl Sub for Counts {
    type Output = Self;

    fn sub(self, other: Self) -> Self {
        Self {
            reached: self.reached.saturating_sub(other.reached),
            total: self.total.saturating_sub(other.total),
        }
    }
}

impl Sum for Counts {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        iter.fold(Self::default(), Add::add)
    }
}

/// The offsets where `pattern` starts in `text`, outside angle brackets.
fn top_level_matches<'a>(text: &'a str, pattern: &'a str) -> impl Iterator<Item = usize> + 'a {
    let mut depth = 0i32;
    text.char_indices().filter_map(move |(index, c)| {
        match c {
            '<' => depth += 1,
            '>' => depth -= 1,
            _ => {}
        }
        (depth == 0 && text[index..].starts_with(pattern)).then_some(index)
    })
}

/// The last `::`-separated segment of `path`, outside angle brackets.
fn last_segment(path: &str) -> &str {
    top_level_matches(path, "::")
        .last()
        .map_or(path, |at| &path[at + "::".len()..])
}

/// A class's short name: the last segment of its full name, as the API
/// (`com.x.Cache$Entry`) or a demangled name (`a::b::Box<T>`) gives it.
fn short_class(class: &str) -> &str {
    let class = last_segment(class);
    class.rsplit('.').next().unwrap_or(class)
}

/// The full name of the class of a function, from the API's `class` or else
/// from a demangled function name, and the function's name in it.
fn split_class(class: Option<String>, function: String) -> (Option<String>, String) {
    if class.is_some() {
        return (class, function);
    }
    // A demangled `<Type>::rest` or `<Type as Trait>::rest`.
    let Some(close) = function
        .starts_with('<')
        .then(|| top_level_matches(&function, ">").next())
        .flatten()
    else {
        return (None, function);
    };
    let Some(rest) = function[close + 1..].strip_prefix("::") else {
        return (None, function);
    };
    let inner = &function[1..close];
    let (class, function) = match top_level_matches(inner, " as ").next() {
        Some(at) => {
            let trait_name = last_segment(&inner[at + " as ".len()..]);
            (&inner[..at], format!("{trait_name}::{rest}"))
        }
        None => (inner, rest.to_string()),
    };
    (Some(class.to_string()), function)
}

fn none_last(value: Option<i64>) -> (bool, Option<i64>) {
    (value.is_none(), value)
}

struct Function {
    /// `None` for the locations with no function.
    name: Option<String>,
    counts: Counts,
    first_reached: Option<FirstReached>,
    /// In source order. Empty when the tree comes from the totals.
    locations: Vec<Location>,
}

impl Function {
    fn from_locations(name: Option<String>, mut locations: Vec<Location>) -> Self {
        locations.sort_by_cached_key(|location| {
            (
                none_last(location.begin_line),
                none_last(location.begin_column),
                location.address.parse::<u64>().ok(),
            )
        });
        let first_reached = locations
            .iter()
            .filter_map(|location| location.first_reached.as_ref())
            .min_by(|a, b| a.run_seconds.total_cmp(&b.run_seconds))
            .cloned();
        Self {
            name,
            counts: Counts::of(&locations),
            first_reached,
            locations,
        }
    }

    /// A function of the totals, which has no locations.
    fn counted(name: Option<String>, counts: Counts, first_reached: Option<FirstReached>) -> Self {
        Self {
            name,
            counts,
            first_reached,
            locations: Vec::new(),
        }
    }
}

struct Class {
    /// The full name, or `None` for the free functions.
    name: Option<String>,
    functions: Vec<Function>,
}

impl Class {
    fn counts(&self) -> Counts {
        self.functions.iter().map(|function| function.counts).sum()
    }
}

/// A function with its full name, and the API's class of it: `None`, never
/// empty, for a free function.
struct ClassFunction {
    class: Option<String>,
    function: Function,
}

/// Group a file's functions by class. Free functions come first, then the
/// classes by name, each with its functions by name.
fn classes(functions: Vec<ClassFunction>) -> Vec<Class> {
    let mut classes: BTreeMap<Option<String>, Vec<Function>> = BTreeMap::new();
    for ClassFunction { class, function } in functions {
        let (class, name) = match function.name {
            Some(name) => {
                let (class, name) = split_class(class, name);
                (class, Some(name))
            }
            None => (class, None),
        };
        classes
            .entry(class)
            .or_default()
            .push(Function { name, ..function });
    }
    classes
        .into_iter()
        .map(|(name, mut functions)| {
            functions.sort_by(|a, b| a.name.cmp(&b.name));
            Class { name, functions }
        })
        .collect()
}

/// The counts of a row of the totals, and when the run first reached it.
struct Tally {
    counts: Counts,
    first_reached: Option<FirstReached>,
}

struct File {
    /// `None` for the locations with no file.
    path: Option<String>,
    counts: Counts,
    classes: Vec<Class>,
}

impl File {
    fn from_locations(path: Option<String>, locations: Vec<Location>) -> Self {
        // By the API's class and full function name, so methods with one
        // name in two classes, and two trait impls with one short name, like
        // `<E as de::Error>::custom` and `<E as ser::Error>::custom`, stay
        // apart.
        let mut functions: BTreeMap<(Option<String>, Option<String>), Vec<Location>> =
            BTreeMap::new();
        for location in locations {
            functions
                .entry((
                    location.class.clone().filter(|class| !class.is_empty()),
                    location.function.clone(),
                ))
                .or_default()
                .push(location);
        }
        let classes = classes(
            functions
                .into_iter()
                .map(|((class, name), locations)| ClassFunction {
                    class,
                    function: Function::from_locations(name, locations),
                })
                .collect(),
        );
        Self {
            path,
            counts: classes.iter().map(Class::counts).sum(),
            classes,
        }
    }
}

/// A module's files, classes and functions, each level in the order that
/// the text and JSON print.
struct Module {
    id: String,
    name: Option<String>,
    language: Option<String>,
    counts: Counts,
    /// Whether the module has a catalog but no location has a source
    /// position, as in a binary built without debug info.
    without_positions: bool,
    /// The file with no path first, then the files by path.
    files: Vec<File>,
}

impl Module {
    /// `locations` is not empty, and all of one module.
    fn from_locations(locations: Vec<Location>, labels: &HashMap<String, CoverageModule>) -> Self {
        let id = locations[0].module_id.clone();
        let label = labels.get(&id);
        // Without a catalog, no location has a position whatever the build.
        // A module with no label counts as one with a catalog.
        let without_positions = label.is_none_or(|module| module.has_catalog)
            && locations
                .iter()
                .all(|location| location.begin_line.is_none());
        let mut files: BTreeMap<Option<String>, Vec<Location>> = BTreeMap::new();
        for location in locations {
            files
                .entry(location.file.clone())
                .or_default()
                .push(location);
        }
        let files: Vec<File> = files
            .into_iter()
            .map(|(path, locations)| File::from_locations(path, locations))
            .collect();
        Self {
            name: label.map(|module| module.name.clone()),
            language: label.and_then(|module| module.language.clone()),
            counts: files.iter().map(|file| file.counts).sum(),
            without_positions,
            id,
            files,
        }
    }

    /// The locations that no file row counts form the file with no path, and
    /// those of a file that no function row counts form its function with
    /// no name. Such a group has the `first_reached` of its parent row when
    /// it holds all of the parent's locations. Without function rows, each file holds one such function,
    /// which the file rollup does not print.
    fn from_summary(
        module: CoverageSummaryModule,
        files: Vec<CoverageSummaryFile>,
        functions: Vec<CoverageSummaryFunction>,
    ) -> Self {
        let mut by_file: HashMap<Option<String>, Vec<CoverageSummaryFunction>> = HashMap::new();
        for mut function in functions {
            by_file
                .entry(function.path.take())
                .or_default()
                .push(function);
        }
        let counts = Counts::from(&module.locations);
        let mut paths: BTreeMap<Option<String>, Tally> = files
            .into_iter()
            .map(|file| {
                let tally = Tally {
                    counts: Counts::from(&file.locations),
                    first_reached: file.first_reached,
                };
                (Some(file.path), tally)
            })
            .collect();
        let rest = counts - paths.values().map(|tally| tally.counts).sum();
        if rest.total > 0 {
            let first_reached = module.first_reached.filter(|_| rest.total == counts.total);
            paths.insert(
                None,
                Tally {
                    counts: rest,
                    first_reached,
                },
            );
        }
        let files = paths
            .into_iter()
            .map(|(path, tally)| {
                let mut functions: Vec<ClassFunction> = by_file
                    .remove(&path)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|row| ClassFunction {
                        class: row.class.filter(|class| !class.is_empty()),
                        function: Function::counted(
                            Some(row.name),
                            Counts::from(&row.locations),
                            row.first_reached,
                        ),
                    })
                    .collect();
                let rest = tally.counts - functions.iter().map(|f| f.function.counts).sum();
                if rest.total > 0 {
                    let first_reached = tally
                        .first_reached
                        .filter(|_| rest.total == tally.counts.total);
                    functions.push(ClassFunction {
                        class: None,
                        function: Function::counted(None, rest, first_reached),
                    });
                }
                File {
                    path,
                    counts: tally.counts,
                    classes: classes(functions),
                }
            })
            .collect();
        Self {
            without_positions: module.has_catalog
                && module.files.is_some_and(|files| files.total == 0)
                && counts.total > 0,
            id: module.module_id,
            name: Some(module.name),
            language: module.language,
            counts,
            files,
        }
    }

    fn locations(&self) -> impl Iterator<Item = &Location> {
        self.files
            .iter()
            .flat_map(|file| &file.classes)
            .flat_map(|class| &class.functions)
            .flat_map(|function| &function.locations)
    }
}

/// The fewest columns that a cut label keeps, however narrow the terminal.
const MIN_LABEL: usize = 8;

/// A node with the COVERAGE cell in its gutter.
fn node(counts: Counts, label: Vec<Span>, children: Vec<Node>) -> Node {
    let cell = format!(
        "{:>6}  {:<6}",
        counts.percent(),
        format!(
            "{}/{}",
            format_count_si(counts.reached),
            format_count_si(counts.total)
        )
    );
    let style = if counts.reached == 0 {
        Style::new().yellow()
    } else if counts.reached == counts.total {
        Style::new().green()
    } else {
        Style::new()
    };
    Node {
        gutter: style.apply_to(cell).to_string(),
        label,
        body: Vec::new(),
        children,
    }
}

/// The cells of a row: `LOCATION`, `INPUT_HASH` and `VTIME`, or `None` for an empty cell.
fn location_cells(location: &Location) -> [Option<String>; 3] {
    let place = match (location.begin_line, location.begin_column) {
        (Some(line), Some(column)) => Some(format!("{line}:{column}")),
        (Some(line), None) => Some(line.to_string()),
        (None, _) => None,
    };
    let moment = location.first_reached.as_ref().map(|first| &first.moment);
    [
        place,
        moment.map(|moment| sanitize(&moment.input_hash)),
        moment.map(|moment| moment.vtime.to_string()),
    ]
}

const LOCATION_HEADER: [&str; 3] = ["LOCATION", "INPUT_HASH", "VTIME"];

/// The location tables of one module, which share their column widths.
struct LocationTable {
    widths: [usize; 3],
}

impl LocationTable {
    fn new(module: &Module) -> Self {
        let mut widths = LOCATION_HEADER.map(measure_text_width);
        for location in module.locations() {
            for (width, cell) in widths.iter_mut().zip(location_cells(location)) {
                *width = (*width).max(cell.as_deref().map_or(1, measure_text_width));
            }
        }
        Self { widths }
    }

    /// The header, then a row for each set of locations with the same
    /// cells, in the order of the first location of each, with `×N` after
    /// a row of N > 1 locations. The empty row, if any, is last. No lines
    /// when it is the only row: the function's own line says that the run
    /// reached none of them.
    ///
    /// A `-` is an empty cell. It is dim, and so is each cell of a location
    /// that the run did not reach.
    fn lines(&self, locations: &[Location]) -> Vec<String> {
        let mut rows: IndexMap<[Option<String>; 3], usize> = IndexMap::new();
        for location in locations {
            *rows.entry(location_cells(location)).or_default() += 1;
        }
        let empty = |cells: &[Option<String>; 3]| cells.iter().all(Option::is_none);
        rows.sort_by(|a, _, b, _| empty(a).cmp(&empty(b)));
        if rows.len() == 1 && rows.keys().all(empty) {
            return Vec::new();
        }
        let header = self.line(LOCATION_HEADER.map(|cell| (cell, Style::new())), 1);
        let rows = rows.iter().map(|(cells, &count)| {
            // Only a reached location has an input hash.
            let reached = cells[1].is_some();
            let cells = cells.each_ref().map(|cell| match cell {
                Some(text) if reached => (text.as_str(), Style::new()),
                Some(text) => (text.as_str(), Style::new().dim()),
                None => ("-", Style::new().dim()),
            });
            self.line(cells, count)
        });
        std::iter::once(header).chain(rows).collect()
    }

    /// The cells, padded to the widths. The last is padded only when
    /// `×count` follows it.
    fn line(&self, cells: [(&str, Style); 3], count: usize) -> String {
        let last = cells.len() - 1;
        let line = cells
            .into_iter()
            .zip(self.widths)
            .enumerate()
            .map(|(index, ((text, style), width))| {
                let width = if index == last && count == 1 {
                    0
                } else {
                    width
                };
                style
                    .apply_to(pad_str(text, width, Alignment::Left, None))
                    .to_string()
            })
            .collect::<Vec<_>>()
            .join("  ");
        if count > 1 {
            format!("{line}  ×{count}")
        } else {
            line
        }
    }
}

/// How deep the text tree goes.
enum Depth {
    Files,
    Functions,
    Locations(LocationTable),
}

fn function_node(function: &Function, depth: &Depth) -> Node {
    let label = vec![match &function.name {
        Some(name) => Span::new(sanitize(name)).truncate(Truncate::end(MIN_LABEL)),
        None => Span::new("(no function)").style(Style::new().dim()),
    }];
    let body = match depth {
        Depth::Locations(table) => table.lines(&function.locations),
        _ => Vec::new(),
    };
    Node {
        body,
        ..node(function.counts, label, Vec::new())
    }
}

fn class_node(class: &Class, depth: &Depth) -> Node {
    let label = match &class.name {
        Some(name) => Span::new(sanitize(short_class(name)))
            .style(Style::new().cyan())
            .truncate(Truncate::end(MIN_LABEL)),
        None => Span::new("(no class)").style(Style::new().dim()),
    };
    let children = class
        .functions
        .iter()
        .map(|function| function_node(function, depth))
        .collect();
    node(class.counts(), vec![label], children)
}

/// The nodes under a file: its classes, or its functions when it has
/// only free functions.
fn file_children(file: &File, depth: &Depth) -> Vec<Node> {
    match (depth, file.classes.as_slice()) {
        (Depth::Files, _) => Vec::new(),
        // Free functions only: no class level.
        (_, [free]) if free.name.is_none() => free
            .functions
            .iter()
            .map(|function| function_node(function, depth))
            .collect(),
        (_, classes) => classes
            .iter()
            .map(|class| class_node(class, depth))
            .collect(),
    }
}

fn file_node(file: &File, depth: &Depth) -> Node {
    let path = file.path.as_deref().map_or("(no file)".into(), sanitize);
    let label = vec![
        Span::new(path)
            .style(Style::new().bold())
            .truncate(Truncate::start(MIN_LABEL)),
    ];
    node(file.counts, label, file_children(file, depth))
}

fn module_node(module: &Module, depth: &Depth) -> Node {
    let id = Span::new(format!("module {}", sanitize(&module.id))).style(Style::new().bold());
    let about = [&module.name, &module.language]
        .into_iter()
        .flatten()
        .map(|text| {
            Span::new(format!("  {}", sanitize(text)))
                .style(Style::new().dim())
                .truncate(Truncate::end(MIN_LABEL))
        });
    let label = std::iter::once(id).chain(about).collect();
    let children = match module.files.as_slice() {
        // No file at all: no file level.
        [file] if file.path.is_none() => file_children(file, depth),
        files => files.iter().map(|file| file_node(file, depth)).collect(),
    };
    node(module.counts, label, children)
}

/// A level of the tree, or a slice of them, as JSON down to the rollup.
struct Json<'a, T: ?Sized>(&'a T, CoverageRollup);

impl<T> Serialize for Json<'_, [T]>
where
    for<'a> Json<'a, T>: Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|node| Json(node, self.1)))
    }
}

/// A location without the module, file, class and function, which its
/// parents give.
impl Serialize for Json<'_, Location> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let location = self.0;
        let mut json = serializer.serialize_map(None)?;
        json.serialize_entry("address", &location.address)?;
        for (key, value) in [
            ("begin_line", location.begin_line),
            ("begin_column", location.begin_column),
            ("end_line", location.end_line),
            ("end_column", location.end_column),
        ] {
            if let Some(value) = value {
                json.serialize_entry(key, &value)?;
            }
        }
        if let Some(first_reached) = &location.first_reached {
            json.serialize_entry("first_reached", first_reached)?;
        }
        json.end()
    }
}

impl Serialize for Json<'_, Function> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(function, rollup) = *self;
        let counts = function.counts;
        let mut json = serializer.serialize_map(None)?;
        json.serialize_entry("function", &function.name)?;
        json.serialize_entry("reached", &counts.reached)?;
        json.serialize_entry("total", &counts.total)?;
        if let Some(first_reached) = &function.first_reached {
            json.serialize_entry("first_reached", first_reached)?;
        }
        if rollup == CoverageRollup::None {
            json.serialize_entry("locations", &Json(function.locations.as_slice(), rollup))?;
        }
        json.end()
    }
}

impl Serialize for Json<'_, Class> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(class, rollup) = *self;
        let counts = class.counts();
        let mut json = serializer.serialize_map(None)?;
        json.serialize_entry("class", &class.name)?;
        json.serialize_entry("reached", &counts.reached)?;
        json.serialize_entry("total", &counts.total)?;
        json.serialize_entry("functions", &Json(class.functions.as_slice(), rollup))?;
        json.end()
    }
}

impl Serialize for Json<'_, File> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(file, rollup) = *self;
        let counts = file.counts;
        let mut json = serializer.serialize_map(None)?;
        json.serialize_entry("file", &file.path)?;
        json.serialize_entry("reached", &counts.reached)?;
        json.serialize_entry("total", &counts.total)?;
        if rollup != CoverageRollup::File {
            json.serialize_entry("classes", &Json(file.classes.as_slice(), rollup))?;
        }
        json.end()
    }
}

impl Serialize for Json<'_, Module> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(module, rollup) = *self;
        let counts = module.counts;
        let mut json = serializer.serialize_map(None)?;
        json.serialize_entry("module_id", &module.id)?;
        json.serialize_entry("module_name", &module.name)?;
        json.serialize_entry("language", &module.language)?;
        json.serialize_entry("reached", &counts.reached)?;
        json.serialize_entry("total", &counts.total)?;
        json.serialize_entry("files", &Json(module.files.as_slice(), rollup))?;
        json.end()
    }
}

/// Write `module` to stdout as one line of JSON.
fn write_module_json(module: &Module, rollup: CoverageRollup) -> std::io::Result<()> {
    let mut out = BufWriter::new(crate::stdio::stdout().lock());
    // `io::Error::from` keeps the stdout error, which marks a closed pipe.
    serde_json::to_writer(&mut out, &Json(module, rollup)).map_err(std::io::Error::from)?;
    writeln!(out)?;
    out.flush()
}

/// Annotate a coverage error for `run`: a 404 from a run that will never
/// have coverage.
fn explain_coverage_error(run: &RunDetail, err: Report) -> Report {
    if api_error_status(&err) == Some(404) && !run.created_on_or_after(MIN_COVERAGE_RELEASE) {
        let (major, minor) = MIN_COVERAGE_RELEASE;
        user_error(format!("run {} has no coverage locations", run.run_id)).note(format!(
            "coverage needs a run created on release {major}.{minor} or later"
        ))
    } else {
        err
    }
}

/// The locations, which arrive by module, as one `Vec` for each module.
/// An error fails the module that it interrupts, so a module is whole or
/// not yielded.
fn by_module(
    locations: impl Stream<Item = Result<Location>>,
) -> impl Stream<Item = Result<Vec<Location>>> {
    stream::try_unfold(Box::pin(locations.peekable()), |mut locations| async move {
        let Some(first) = locations.next().await.transpose()? else {
            return Ok(None);
        };
        let module_id = first.module_id.clone();
        let mut module = vec![first];
        while let Some(location) = locations
            .as_mut()
            .next_if(|next| match next {
                Ok(next) => next.module_id == module_id,
                Err(_) => true,
            })
            .await
        {
            module.push(location?);
        }
        Ok(Some((module, locations)))
    })
}

/// The name and language of each module, by ID. Without them the tree
/// shows the IDs only, so a failure gives none.
async fn module_labels(api: &AntithesisApi, run_id: &str) -> HashMap<String, CoverageModule> {
    let labels = async {
        api::ensure_module_list_supported(run_id)?;
        api.stream_run_modules(run_id)
            .map_ok(|module| (module.module_id.clone(), module))
            .try_collect()
            .await
    };
    labels.await.unwrap_or_else(|err: Report| {
        log::debug!("no module names: {err:#}");
        HashMap::new()
    })
}

/// The modules of the run's coverage totals, down to `rollup`: a request
/// for each module ID, `None` for every module, and each module in the
/// order of its row. `None` when the tenant has no totals route, which
/// answers 404 for a run that exists.
async fn summary_modules(
    api: &AntithesisApi,
    run_id: &str,
    module_ids: &[Option<&str>],
    rollup: CoverageRollup,
) -> Result<Option<Vec<Module>>> {
    let mut kinds = vec![GetRunCoverageKindItem::Module, GetRunCoverageKindItem::File];
    if rollup == CoverageRollup::Function {
        kinds.push(GetRunCoverageKindItem::Function);
    }
    let mut modules = Vec::new();
    let mut files: HashMap<String, Vec<CoverageSummaryFile>> = HashMap::new();
    let mut functions: HashMap<String, Vec<CoverageSummaryFunction>> = HashMap::new();
    for (index, &module_id) in module_ids.iter().enumerate() {
        let mut rows = match api.get_run_coverage(run_id, module_id, &kinds).await {
            Ok(rows) => rows.untag(),
            Err(err) if index == 0 && api_error_status(&err) == Some(404) => return Ok(None),
            Err(err) => return Err(err),
        };
        while let Some(row) = rows.try_next().await? {
            match parse_summary_row(row)? {
                SummaryRow::Module(module) => modules.push(module),
                SummaryRow::File(mut file) => files
                    .entry(std::mem::take(&mut file.module_id))
                    .or_default()
                    .push(file),
                SummaryRow::Function(mut function) => functions
                    .entry(std::mem::take(&mut function.module_id))
                    .or_default()
                    .push(function),
            }
        }
    }
    Ok(Some(
        modules
            .into_iter()
            .map(|module| {
                let files = files.remove(&module.module_id).unwrap_or_default();
                let functions = functions.remove(&module.module_id).unwrap_or_default();
                Module::from_summary(module, files, functions)
            })
            .collect(),
    ))
}

pub(super) async fn cmd_runs_coverage(
    args: RunsCoverageArgs,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    let RunsCoverageArgs {
        run_id,
        module_ids,
        rollup,
    } = args;
    let run_id = run_id.as_str();
    let api = &AntithesisApi::new(settings, verbose)?;
    let run = &ready::wait_until_ready(api, run_id, READY_POLL).await?;

    let mut seen = HashSet::new();
    let mut requests: Vec<Option<&str>> = module_ids
        .iter()
        .map(String::as_str)
        .filter(|id| seen.insert(*id))
        .map(Some)
        .collect();
    if requests.is_empty() {
        requests.push(None);
    }
    let totals = if rollup != CoverageRollup::None
        && run.created_on_or_after(MIN_COVERAGE_SUMMARY_RELEASE)
    {
        summary_modules(api, run_id, &requests, rollup).await?
    } else {
        None
    };
    let modules = if let Some(totals) = totals {
        stream::iter(totals.into_iter().map(Ok)).left_stream()
    } else {
        let locations = stream::iter(requests)
            .then(|module_id| async move {
                match api.get_coverage_locations(run_id, module_id).await {
                    Ok(locations) => Ok(locations.untag()),
                    Err(err) => Err(explain_coverage_error(run, err)),
                }
            })
            .try_flatten()
            .and_then(|line| future::ready(parse_location(line)));
        let mut groups = Box::pin(by_module(locations));
        let (labels, first) = future::join(module_labels(api, run_id), groups.try_next()).await;
        stream::iter(first?.map(Ok))
            .chain(groups)
            .map_ok(move |locations| Module::from_locations(locations, &labels))
            .right_stream()
    };
    let mut modules = pin!(modules);

    let width = terminal_width();
    let mut counts = Counts::default();
    let mut without_positions = Vec::new();
    let mut first_module = true;
    while let Some(module) = modules.try_next().await? {
        if json {
            write_module_json(&module, rollup)?;
            continue;
        }
        let depth = match rollup {
            CoverageRollup::File => Depth::Files,
            CoverageRollup::Function => Depth::Functions,
            CoverageRollup::None => Depth::Locations(LocationTable::new(&module)),
        };
        if !first_module {
            outln!()?;
        }
        outln!("{}", tree::render(&module_node(&module, &depth), width))?;
        counts = counts + module.counts;
        if module.without_positions {
            without_positions.push(module.id);
        }
        first_module = false;
    }
    if json {
        return Ok(());
    }

    for module_id in without_positions {
        eprintln!(
            "module {} has no source positions, so build it with debug info: \
             for Rust, debug = 1 or -g; for C and C++, -g",
            sanitize(&module_id)
        );
    }
    let status = &run.status;
    eprintln!(
        "{} · {} reached · run {}",
        count(counts.total, "location"),
        counts.percent(),
        status.words()
    );
    if !status.is_terminal() {
        eprintln!("the run is in progress, so re-run the command later for more coverage");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use color_eyre::eyre::eyre;
    use serde_json::json;

    fn location(json: Value) -> Location {
        parse_location(json).unwrap()
    }

    fn at(function: &str, line: i64, reached: bool) -> Location {
        let mut json = json!({
            "module_id": "m", "address": line.to_string(), "file": "a.rs",
            "function": function, "begin_line": line, "begin_column": 1,
        });
        if reached {
            json["first_reached"] = json!({
                "run_seconds": line,
                "moment": {"input_hash": "h", "vtime": "12.3456789"},
            });
        }
        location(json)
    }

    /// A location with no file or position, as a module without debug info
    /// has.
    fn bare(address: &str, function: &str, reached: bool) -> Location {
        let mut json = json!({"module_id": "m", "address": address, "function": function});
        if reached {
            json["first_reached"] = json!({
                "run_seconds": 1,
                "moment": {"input_hash": "h", "vtime": "0.5"},
            });
        }
        location(json)
    }

    fn class_of(function: &str, class: Option<&str>) -> (Option<(String, String)>, String) {
        let mut json = json!({"module_id": "m", "address": "1", "function": function});
        if let Some(class) = class {
            json["class"] = json!(class);
        }
        let module = Module::from_locations(vec![location(json)], &HashMap::new());
        let class = &module.files[0].classes[0];
        let name = class
            .name
            .clone()
            .map(|full| (full.clone(), short_class(&full).to_string()));
        (name, class.functions[0].name.clone().unwrap())
    }

    fn named(full: &str, short: &str, function: &str) -> (Option<(String, String)>, String) {
        (
            Some((full.to_string(), short.to_string())),
            function.to_string(),
        )
    }

    #[test]
    fn percent_rounds_to_the_ends_only_at_the_ends() {
        let percent = |reached, total| Counts { reached, total }.percent();
        assert_eq!(percent(2, 3), "66.7%");
        assert_eq!(percent(428_459, 428_460), "99.9%");
        assert_eq!(percent(1, 428_460), "0.1%");
        assert_eq!(percent(3, 3), "100.0%");
        assert_eq!(percent(0, 3), "0.0%");
        assert_eq!(percent(0, 0), "–");
    }

    #[tokio::test]
    async fn an_error_fails_the_module_that_it_interrupts() {
        let at_module = |module_id: &str| {
            Ok(location(
                json!({"module_id": module_id, "address": "1", "function": "f"}),
            ))
        };
        let locations = stream::iter([
            at_module("a"),
            at_module("b"),
            Err(eyre!("cut")),
            at_module("b"),
        ]);
        let modules: Vec<Result<Vec<Location>>> = by_module(locations).collect().await;
        assert_eq!(modules.len(), 2);
        assert_eq!(modules[0].as_ref().unwrap().len(), 1);
        assert!(modules[1].is_err());
    }

    #[test]
    fn the_class_field_names_the_class() {
        assert_eq!(
            class_of("get", Some("com.x.Cache$Entry")),
            named("com.x.Cache$Entry", "Cache$Entry", "get")
        );
        assert_eq!(class_of("main", Some("")), (None, "main".to_string()));
    }

    #[test]
    fn a_demangled_type_names_the_class() {
        assert_eq!(
            class_of("<rusthello::Spinner>::spin", None),
            named("rusthello::Spinner", "Spinner", "spin")
        );
        assert_eq!(
            class_of("<a::Harness as a::disk::Component>::deliver", None),
            named("a::Harness", "Harness", "Component::deliver")
        );
        assert_eq!(
            class_of("<alloc::Box<dyn core::Fn<(), Output = a::B>>>::call", None),
            named(
                "alloc::Box<dyn core::Fn<(), Output = a::B>>",
                "Box<dyn core::Fn<(), Output = a::B>>",
                "call"
            )
        );
    }

    #[test]
    fn other_functions_are_free() {
        for function in ["a::b", "<a::B>", "<a::B>x", "<a::B", "<a::B> as c"] {
            assert_eq!(class_of(function, None), (None, function.to_string()));
        }
    }

    #[test]
    fn a_file_puts_free_functions_first_then_classes_by_name() {
        let module = Module::from_locations(
            vec![
                at("<a::Early>::g", 10, false),
                at("<a::Late>::f", 20, true),
                at("<a::Early>::f", 30, true),
                at("free", 40, false),
            ],
            &HashMap::new(),
        );
        let file = &module.files[0];
        let order: Vec<(Option<&str>, Vec<&str>)> = file
            .classes
            .iter()
            .map(|class| {
                (
                    class.name.as_deref().map(short_class),
                    class
                        .functions
                        .iter()
                        .map(|f| f.name.as_deref().unwrap())
                        .collect(),
                )
            })
            .collect();
        assert_eq!(
            order,
            [
                (None, vec!["free"]),
                (Some("Early"), vec!["f", "g"]),
                (Some("Late"), vec!["f"]),
            ]
        );
        assert_eq!((module.counts.reached, module.counts.total), (2, 4));
    }

    #[test]
    fn methods_with_one_name_in_two_classes_stay_apart() {
        let method = |class: &str, line: i64| {
            location(json!({
                "module_id": "m", "address": line.to_string(), "file": "a.py",
                "function": "__init__", "class": class, "begin_line": line,
            }))
        };
        let module = Module::from_locations(vec![method("A", 1), method("B", 2)], &HashMap::new());
        let classes: Vec<Option<&str>> = module.files[0]
            .classes
            .iter()
            .map(|class| class.name.as_deref())
            .collect();
        assert_eq!(classes, [Some("A"), Some("B")]);
    }

    #[test]
    fn two_trait_impls_with_one_short_name_stay_apart() {
        let module = Module::from_locations(
            vec![
                at("<a::E as serde::de::Error>::custom", 10, true),
                at("<a::E as serde::ser::Error>::custom", 20, false),
            ],
            &HashMap::new(),
        );
        let functions = &module.files[0].classes[0].functions;
        let found: Vec<(&str, u64)> = functions
            .iter()
            .map(|f| (f.name.as_deref().unwrap(), f.counts.total))
            .collect();
        assert_eq!(found, [("Error::custom", 1), ("Error::custom", 1)]);
    }

    #[test]
    fn a_function_puts_its_locations_without_a_line_last() {
        let no_line = bare("9", "f", false);
        let function = Function::from_locations(
            Some("f".to_string()),
            vec![no_line, at("f", 5, false), at("f", 3, false)],
        );
        let lines: Vec<Option<i64>> = function
            .locations
            .iter()
            .map(|location| location.begin_line)
            .collect();
        assert_eq!(lines, [Some(3), Some(5), None]);
    }

    #[test]
    fn the_text_tree_elides_a_class_level_of_free_functions_only() {
        let module = Module::from_locations(
            vec![at("main", 1, true), at("step", 2, false)],
            &HashMap::new(),
        );
        assert_eq!(
            tree::render(&module_node(&module, &Depth::Functions), usize::MAX),
            " 50.0%  1/2     module m\n \
             50.0%  1/2     ┗━━ a.rs\n\
             100.0%  1/1         ┣━━ main\n  \
             0.0%  0/1         ┗━━ step"
        );
    }

    #[test]
    fn location_tables_share_their_widths_and_dash_empty_cells() {
        let module = Module::from_locations(
            vec![at("f", 1, true), at("long_line", 1000, false)],
            &HashMap::new(),
        );
        let table = LocationTable::new(&module);
        let function = &module.files[0].classes[0].functions[0];
        assert_eq!(
            table.lines(&function.locations),
            [
                "LOCATION  INPUT_HASH  VTIME",
                "1:1       h           12.3456789",
            ]
        );
        let other = &module.files[0].classes[0].functions[1];
        assert_eq!(table.lines(&other.locations)[1], "1000:1    -           -");
    }

    /// The empty row is last, even when its first location comes first.
    #[test]
    fn identical_rows_collapse_even_when_they_interleave() {
        let module = Module::from_locations(
            vec![
                bare("1", "f", false),
                bare("2", "f", true),
                bare("3", "f", false),
                bare("4", "f", true),
                bare("5", "f", true),
                bare("6", "g", false),
                bare("7", "g", false),
            ],
            &HashMap::new(),
        );
        let table = LocationTable::new(&module);
        let [f, g] = &module.files[0].classes[0].functions[..] else {
            panic!("two functions");
        };
        assert_eq!(
            table.lines(&f.locations),
            [
                "LOCATION  INPUT_HASH  VTIME",
                "-         h           0.5    ×3",
                "-         -           -      ×2",
            ]
        );
        // Only empty rows: the function's line says it all.
        assert!(table.lines(&g.locations).is_empty());
    }

    #[test]
    fn a_module_without_files_has_no_file_level() {
        let module = Module::from_locations(
            vec![bare("1", "f", true), bare("2", "g", false)],
            &HashMap::new(),
        );
        assert_eq!(
            tree::render(&module_node(&module, &Depth::Functions), usize::MAX),
            " 50.0%  1/2     module m\n\
             100.0%  1/1     ┣━━ f\n  \
             0.0%  0/1     ┗━━ g"
        );
    }

    #[test]
    fn locations_without_a_function_share_one_unnamed_function() {
        let unnamed = |address: &str, reached: bool| Location {
            function: None,
            ..bare(address, "", reached)
        };
        let module = Module::from_locations(
            vec![
                unnamed("1", true),
                unnamed("2", false),
                bare("3", "f", true),
            ],
            &HashMap::new(),
        );
        assert_eq!(
            tree::render(&module_node(&module, &Depth::Functions), usize::MAX),
            " 66.7%  2/3     module m\n \
             50.0%  1/2     ┣━━ (no function)\n\
             100.0%  1/1     ┗━━ f"
        );
        let json = serde_json::to_value(Json(&module, CoverageRollup::Function)).unwrap();
        assert_eq!(
            json["files"][0]["classes"][0]["functions"][0]["function"],
            Value::Null
        );
    }

    #[test]
    fn a_function_json_has_the_first_reached_of_its_earliest_location() {
        let module = Module::from_locations(
            vec![at("f", 9, true), at("f", 4, true), at("f", 6, false)],
            &HashMap::new(),
        );
        let json = serde_json::to_value(Json(&module, CoverageRollup::Function)).unwrap();
        let function = &json["files"][0]["classes"][0]["functions"][0];
        assert_eq!(function["first_reached"]["run_seconds"], 4.0);
        assert_eq!(function["first_reached"]["moment"]["vtime"], 12.3456789);
        assert!(function.get("locations").is_none());
    }

    fn summary_module(json: Value) -> CoverageSummaryModule {
        serde_json::from_value(json).unwrap()
    }

    fn summary_file(path: &str, covered: u64, total: u64) -> CoverageSummaryFile {
        serde_json::from_value(json!({
            "kind": "file", "module_id": "m", "path": path,
            "locations": {"total": total, "covered": covered},
            "functions": {"total": 1, "covered": 1},
        }))
        .unwrap()
    }

    fn summary_function(
        path: Option<&str>,
        name: &str,
        covered: u64,
        total: u64,
    ) -> CoverageSummaryFunction {
        let mut json = json!({
            "kind": "function", "module_id": "m", "name": name,
            "locations": {"total": total, "covered": covered},
        });
        if let Some(path) = path {
            json["path"] = json!(path);
        }
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn totals_put_uncounted_locations_in_unnamed_groups() {
        let module = Module::from_summary(
            summary_module(json!({
                "kind": "module", "module_id": "m", "name": "app", "has_catalog": true,
                "language": "native", "locations": {"total": 10, "covered": 4},
                "files": {"total": 1, "covered": 1},
            })),
            vec![summary_file("a.rs", 3, 6)],
            vec![
                summary_function(Some("a.rs"), "<a::S>::run", 2, 4),
                summary_function(None, "init", 1, 3),
            ],
        );
        assert_eq!(
            tree::render(&module_node(&module, &Depth::Functions), usize::MAX),
            " 40.0%  4/10    module m  app  native\n \
             25.0%  1/4     ┣━━ (no file)\n  \
             0.0%  0/1     ┃   ┣━━ (no function)\n \
             33.3%  1/3     ┃   ┗━━ init\n \
             50.0%  3/6     ┗━━ a.rs\n \
             50.0%  1/2         ┣━━ (no class)\n \
             50.0%  1/2         ┃   ┗━━ (no function)\n \
             50.0%  2/4         ┗━━ S\n \
             50.0%  2/4             ┗━━ run"
        );
        assert!(!module.without_positions);
    }

    #[test]
    fn totals_of_a_catalog_without_files_lack_positions() {
        let module = Module::from_summary(
            summary_module(json!({
                "kind": "module", "module_id": "m", "name": "app", "has_catalog": true,
                "locations": {"total": 2, "covered": 1},
                "files": {"total": 0, "covered": 0},
            })),
            Vec::new(),
            vec![summary_function(None, "main", 1, 2)],
        );
        assert!(module.without_positions);
        assert_eq!(
            tree::render(&module_node(&module, &Depth::Functions), usize::MAX),
            " 50.0%  1/2     module m  app\n \
             50.0%  1/2     ┗━━ main"
        );
    }

    #[test]
    fn locations_without_positions_ask_for_debug_info_only_with_a_catalog() {
        let label = |has_catalog: bool| {
            let module: CoverageModule = serde_json::from_value(json!({
                "module_id": "m", "name": "app", "has_catalog": has_catalog,
                "num_locations": 1,
            }))
            .unwrap();
            HashMap::from([("m".to_string(), module)])
        };
        let without_positions =
            |labels| Module::from_locations(vec![bare("1", "f", true)], &labels).without_positions;
        assert!(without_positions(label(true)));
        assert!(without_positions(HashMap::new()));
        assert!(!without_positions(label(false)));
    }

    /// A group that holds all of its parent's locations has the parent's
    /// `first_reached`; a part of them has none.
    #[test]
    fn an_unnamed_group_has_the_first_reached_of_a_whole_parent() {
        let reached = json!({"run_seconds": 5.0, "moment": {"input_hash": "h", "vtime": "1.5"}});
        let module = Module::from_summary(
            summary_module(json!({
                "kind": "module", "module_id": "m", "name": "app", "has_catalog": false,
                "locations": {"total": 3, "covered": 1}, "first_reached": reached,
            })),
            Vec::new(),
            Vec::new(),
        );
        let json = serde_json::to_value(Json(&module, CoverageRollup::Function)).unwrap();
        let function = &json["files"][0]["classes"][0]["functions"][0];
        assert_eq!(function["function"], Value::Null);
        assert_eq!(function["first_reached"]["run_seconds"], 5.0);

        let mut file = summary_file("a.rs", 1, 3);
        file.first_reached = serde_json::from_value(reached).unwrap();
        let module = Module::from_summary(
            summary_module(json!({
                "kind": "module", "module_id": "m", "name": "app", "has_catalog": true,
                "locations": {"total": 3, "covered": 1},
            })),
            vec![file],
            vec![summary_function(Some("a.rs"), "f", 1, 2)],
        );
        let json = serde_json::to_value(Json(&module, CoverageRollup::Function)).unwrap();
        let unnamed = &json["files"][0]["classes"][0]["functions"][0];
        assert_eq!(unnamed["function"], Value::Null);
        assert!(unnamed.get("first_reached").is_none());
    }
}
