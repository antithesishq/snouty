//! The tenant's test launchers: the `snouty launchers` commands, and the
//! launch flags that come from a launcher's params.

use std::fmt::{self, Display, Formatter, Write as _};
use std::io::Write;

use color_eyre::Section;
use color_eyre::eyre::{Report, Result, WrapErr};
use futures_util::TryStreamExt;
use indexmap::IndexMap;
use jiff::Span;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{AntithesisApi, LauncherDetail};
use crate::cli::{LaunchersCommands, launch_flags, tree};
use crate::error::user_error;
use crate::params::{
    ANT_DURATION, ANT_IS_EPHEMERAL, ANT_REPORT_RECIPIENTS, ANT_SETUP_TIMEOUT, ATTRS_PREFIX, Params,
    RUN_PREFIX, VCS_PREFIX, mark_secret,
};
use crate::render::{
    CodeSpans, OutputOptions, count, render_kv, sanitize, sanitize_multiline, terminal_width,
    wrap_text,
};
use crate::settings::Settings;
use crate::stdio;
use crate::table::{Column, Fit, Table};

/// The prefix of the params that have a flag.
const ANT_PREFIX: &str = "antithesis.";

/// The built-in flags whose name does not follow from the param's key.
const RENAMED_FLAGS: [(&str, &str); 2] = [
    (ANT_REPORT_RECIPIENTS, "recipients"),
    (ANT_IS_EPHEMERAL, "ephemeral"),
];

/// The params that count minutes. The schema gives them as plain numbers, and
/// only the description names the unit. Their built-in flags take a duration.
const MINUTES: [&str; 2] = [ANT_DURATION, ANT_SETUP_TIMEOUT];

/// The flag of the param `key`, without its `--`: `fault-overrides.none` for
/// `antithesis.fault_overrides.none`. The dots stay, so that two nested params
/// cannot get the same flag.
fn flag_name(key: &str) -> Option<String> {
    if let Some((_, flag)) = RENAMED_FLAGS.iter().find(|(renamed, _)| *renamed == key) {
        return Some((*flag).to_owned());
    }
    Some(key.strip_prefix(ANT_PREFIX)?.replace('_', "-"))
}

/// Whether the built-in flag `flag` refuses one of `choices`, because the
/// tenant is newer than this snouty.
fn built_in_flag_refuses(flag: &str, choices: &[String]) -> bool {
    let values = tree::find(&["launch"])
        .expect("snouty has a launch command")
        .get_arguments()
        .find(|arg| arg.get_long() == Some(flag))
        .map_or_default(clap::Arg::get_possible_values);
    !values.is_empty()
        && choices
            .iter()
            .any(|choice| !values.iter().any(|value| value.matches(choice, false)))
}

#[derive(Debug, PartialEq)]
enum ParamKind {
    Boolean,
    Number,
    /// A number of minutes, whose flag takes a duration.
    Minutes,
    /// An ISO 8601 duration.
    Duration,
    Secret,
    Choice(Vec<String>),
    /// Any string. The choices are suggestions. A param that takes several
    /// choices is here too, because the spec does not say how a launch passes
    /// more than one.
    Text(Vec<String>),
}

impl ParamKind {
    /// `value` as the API takes it, or what the param expects instead.
    fn wire_value(&self, value: String) -> Result<String, String> {
        match self {
            Self::Boolean if !matches!(value.as_str(), "true" | "false") => {
                Err("expected true or false".to_owned())
            }
            Self::Number | Self::Minutes
                if serde_json::from_str::<serde_json::Number>(&value).is_err() =>
            {
                Err("expected a number".to_owned())
            }
            Self::Choice(choices) if !choices.contains(&value) => {
                Err(format!("expected one of: {}", choices.join(", ")))
            }
            // Reads the ISO 8601 form and `1h30m`.
            Self::Duration => match value.parse::<Span>() {
                Ok(duration) if !duration.is_negative() => Ok(duration.to_string()),
                _ => Err("expected a duration, such as 1h30m".to_owned()),
            },
            _ => Ok(value),
        }
    }
}

/// The value as a usage line shows it, such as `<standard|fast|turbo>`.
impl Display for ParamKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Boolean => f.write_str("<true|false>"),
            Self::Number => f.write_str("<NUMBER>"),
            Self::Minutes | Self::Duration => f.write_str("<DURATION>"),
            Self::Secret => f.write_str("<SECRET>"),
            Self::Choice(choices) => write!(f, "<{}>", choices.join("|")),
            Self::Text(choices) if choices.is_empty() => f.write_str("<STRING>"),
            Self::Text(choices) => write!(f, "<{}|STRING>", choices.join("|")),
        }
    }
}

/// The JSON Schema of one param, in the forms that the OpenAPI spec gives for
/// `Launcher_Detail.param_schema`.
#[derive(Default, Deserialize)]
struct ParamSchema {
    #[serde(rename = "type")]
    value_type: Option<String>,
    format: Option<String>,
    #[serde(rename = "enum")]
    choices: Option<Vec<String>>,
    #[serde(rename = "anyOf", default)]
    any_of: Vec<ParamSchema>,
    items: Option<Box<ParamSchema>>,
    default: Option<Value>,
    #[serde(default)]
    description: String,
    /// The launcher's form shows the param in its advanced section. Observed
    /// on orbitinghail, release 70.0; the spec does not name the key.
    #[serde(rename = "x-advanced", default)]
    advanced: bool,
}

impl ParamSchema {
    /// The choices that the schema names at any depth.
    fn into_choices(self) -> Vec<String> {
        let nested = self
            .any_of
            .into_iter()
            .chain(self.items.map(|items| *items));
        self.choices
            .into_iter()
            .flatten()
            .chain(nested.flat_map(Self::into_choices))
            .collect()
    }
}

struct Param {
    key: String,
    kind: ParamKind,
    default: Option<String>,
    description: String,
    advanced: bool,
}

impl Param {
    /// A schema in an unknown form gives a param that takes any string, so
    /// that it does not block the other params.
    fn new(key: String, schema: Value) -> Self {
        let mut schema = ParamSchema::deserialize(schema).unwrap_or_default();
        let default = schema.default.take();
        let description = std::mem::take(&mut schema.description);
        let advanced = schema.advanced;
        let kind = match (schema.value_type.as_deref(), schema.format.as_deref()) {
            (Some("boolean"), _) => ParamKind::Boolean,
            (Some("number"), _) if MINUTES.contains(&key.as_str()) => ParamKind::Minutes,
            (Some("number"), _) => ParamKind::Number,
            (Some("string"), Some("duration")) => ParamKind::Duration,
            (Some("string"), Some("password")) => ParamKind::Secret,
            _ if schema.choices.is_some() => ParamKind::Choice(schema.into_choices()),
            _ => ParamKind::Text(schema.into_choices()),
        };
        let default = default.map(|value| match value {
            Value::String(text) => text,
            value if kind == ParamKind::Minutes => format!("{value}m"),
            value => value.to_string(),
        });
        Self {
            key,
            kind,
            default: default.filter(|text| !text.is_empty()),
            description,
            advanced,
        }
    }

    /// How `snouty launch` takes the param: its flag, or `--param`.
    fn usage(&self) -> String {
        match (flag_name(&self.key), &self.kind) {
            (Some(flag), ParamKind::Choice(choices)) if built_in_flag_refuses(&flag, choices) => {
                format!("--param {}={}", self.key, self.kind)
            }
            // A built-in flag, which takes no value.
            (Some(flag), ParamKind::Boolean) if self.key == ANT_IS_EPHEMERAL => {
                format!("--{flag}")
            }
            (Some(flag), kind @ ParamKind::Boolean) => format!("--{flag}[={kind}]"),
            (Some(flag), kind) => format!("--{flag} {kind}"),
            (None, kind) => format!("--param {}={kind}", self.key),
        }
    }
}

/// A `snouty launch` flag that snouty does not define, so the launcher must.
#[derive(Clone, Debug)]
pub struct LauncherFlag {
    /// Without the `--`, and with `-` for each `_`.
    pub name: String,
    pub value: Option<String>,
}

/// The params that a launcher takes.
pub struct LauncherParams {
    launcher: String,
    params: Vec<Param>,
}

impl TryFrom<&LauncherDetail> for LauncherParams {
    type Error = Report;

    fn try_from(launcher: &LauncherDetail) -> Result<Self> {
        #[derive(Deserialize)]
        struct Body {
            properties: BodyProperties,
        }
        #[derive(Deserialize)]
        struct BodyProperties {
            params: ParamsObject,
        }
        #[derive(Deserialize)]
        struct ParamsObject {
            #[serde(default)]
            properties: IndexMap<String, Value>,
        }

        let body = Body::deserialize(Value::Object(launcher.param_schema.clone()))
            .wrap_err_with(|| format!("cannot read the params of {}", launcher.name))?;
        Ok(Self {
            launcher: launcher.name.clone(),
            params: body
                .properties
                .params
                .properties
                .into_iter()
                .map(|(key, schema)| Param::new(key, schema))
                .collect(),
        })
    }
}

impl LauncherParams {
    /// The params that `flags` set.
    pub fn resolve_flags(&self, flags: Vec<LauncherFlag>) -> Result<Params> {
        let mut resolved = Params::new();
        for LauncherFlag { name, value } in flags {
            let Some(param) = self
                .params
                .iter()
                .find(|param| flag_name(&param.key).as_deref() == Some(&name))
            else {
                return Err(self.unknown_flag(&name));
            };
            let value = match (value, &param.kind) {
                (Some(value), _) => value,
                (None, ParamKind::Boolean) => "true".to_owned(),
                (None, _) => {
                    return Err(user_error(format!(
                        "a value is required for '{}'",
                        param.usage()
                    )));
                }
            };
            let value = param.kind.wire_value(value.clone()).map_err(|expected| {
                user_error(format!(
                    "invalid value '{value}' for '--{name}': {expected}"
                ))
            })?;
            resolved.insert(param.key.clone(), value);
        }
        Ok(resolved)
    }

    /// Checks each param that the launcher lists, and puts its value in the
    /// form that the API takes. Warns about each other param that is the
    /// launcher's own. The launcher does not list every `antithesis.*` param
    /// that it takes.
    pub fn check(&self, params: &mut Params) -> Result<()> {
        for param in &self.params {
            let Some(value) = params.get(&param.key) else {
                continue;
            };
            let wire_value = param
                .kind
                .wire_value(value.to_owned())
                .map_err(|expected| {
                    user_error(format!(
                        "invalid value '{value}' for {}: {expected}",
                        param.key
                    ))
                })?;
            params.insert(param.key.clone(), wire_value);
            if param.kind == ParamKind::Secret {
                mark_secret(param.key.clone());
            }
        }
        for key in params.as_map().keys() {
            if is_launcher_param(key)
                && !key.starts_with(ANT_PREFIX)
                && !self.params.iter().any(|param| param.key == *key)
            {
                eprintln!(
                    "warning: {} does not list the param {key}; run `snouty launchers show {}`                      to see its params",
                    self.launcher, self.launcher
                );
            }
        }
        Ok(())
    }

    fn unknown_flag(&self, name: &str) -> Report {
        let own = self.params.iter().map(|param| {
            let flag = flag_name(&param.key).unwrap_or_else(|| {
                let (_, name) = param.key.split_once('.').unwrap_or(("", &param.key));
                name.replace('_', "-")
            });
            (flag, param.usage())
        });
        let built_in = launch_flags().map(|flag| (flag.to_owned(), format!("--{flag}")));
        // The least similarity at which clap suggests a flag.
        let similar = own
            .chain(built_in)
            .map(|(flag, usage)| (strsim::jaro(&flag, name), usage))
            .filter(|(similarity, _)| *similarity > 0.7)
            .max_by(|(a, _), (b, _)| a.total_cmp(b));
        let error = user_error(format!(
            "unexpected argument '--{name}': {} has no such flag",
            self.launcher
        ));
        match similar {
            Some((_, usage)) => error.suggestion(format!("did you mean `{usage}`?")),
            None => error.suggestion(format!(
                "run `snouty launchers show {}` to see its flags",
                self.launcher
            )),
        }
    }
}

/// Whether a launcher can define the param `key`. Every launcher takes the
/// run's metadata.
pub fn is_launcher_param(key: &str) -> bool {
    ![ATTRS_PREFIX, VCS_PREFIX, RUN_PREFIX]
        .iter()
        .any(|prefix| key.starts_with(prefix))
}

/// The error for a launcher that the tenant does not have.
pub fn unknown_launcher(launcher: &str) -> Report {
    user_error(format!("unknown launcher: {launcher}"))
        .suggestion("run `snouty launchers list` to see the launchers on your tenant")
}

fn render_launchers_table(launchers: &[LauncherDetail], width: usize) -> String {
    let rows = launchers.iter().map(|launcher| {
        vec![
            sanitize(&launcher.name),
            launcher.display_name.as_deref().map_or_default(sanitize),
            launcher.description.as_deref().map_or_default(sanitize),
        ]
    });
    Table::builder()
        .column(Column::new("LAUNCHER"))
        .column(Column::new("NAME").fit(Fit::wrap(12)).priority(1))
        .column(Column::new("DESCRIPTION").fit(Fit::wrap(30)))
        .render(rows.collect(), width)
}

/// The launcher's metadata, then its params: first those that its form shows,
/// then the advanced ones.
fn render_launcher(launcher: &LauncherDetail, params: &LauncherParams, width: usize) -> String {
    const INDENT: &str = "      ";
    let mut rows = vec![("Launcher", launcher.name.clone())];
    rows.extend(launcher.display_name.clone().map(|name| ("Name", name)));
    rows.extend(
        launcher
            .description
            .clone()
            .map(|text| ("Description", text)),
    );
    let mut out = render_kv(&rows, 0, width);
    for (title, advanced) in [("Params", false), ("Advanced params", true)] {
        let mut params = params
            .params
            .iter()
            .filter(|param| param.advanced == advanced)
            .peekable();
        if params.peek().is_some() {
            let _ = writeln!(out, "\n{title}:");
        }
        for param in params {
            let _ = write!(out, "  {}", sanitize(&param.usage()));
            if let Some(default) = &param.default {
                let _ = write!(out, " [default: {}]", sanitize(default));
            }
            out.push('\n');
            if param.description.is_empty() {
                continue;
            }
            let description = sanitize_multiline(&param.description);
            let width = width.saturating_sub(INDENT.len());
            for line in wrap_text(&description, width, CodeSpans::Ignore) {
                let _ = writeln!(out, "{INDENT}{line}");
            }
        }
    }
    out
}

pub async fn cmd_launchers(
    command: LaunchersCommands,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    let api = AntithesisApi::new(settings, verbose)?;
    match command {
        LaunchersCommands::List => {
            let mut launchers = std::pin::pin!(api.stream_launchers());
            if json {
                while let Some(launcher) = launchers.try_next().await? {
                    let line = json!({
                        "name": launcher.name,
                        "display_name": launcher.display_name,
                        "description": launcher.description,
                    });
                    writeln!(stdio::stdout(), "{line}")?;
                }
                return Ok(());
            }
            let launchers: Vec<LauncherDetail> = launchers.try_collect().await?;
            if !launchers.is_empty() {
                let table = render_launchers_table(&launchers, terminal_width());
                writeln!(stdio::stdout(), "{table}")?;
            }
            eprintln!("{}", count(launchers.len(), "launcher"));
        }
        LaunchersCommands::Show { launcher } => {
            let detail = api
                .get_launcher(&launcher)
                .await?
                .ok_or_else(|| unknown_launcher(&launcher))?;
            if json {
                writeln!(
                    stdio::stdout(),
                    "{}",
                    serde_json::to_string_pretty(&detail)?
                )?;
            } else {
                let params = LauncherParams::try_from(&detail)?;
                write!(
                    stdio::stdout(),
                    "{}",
                    render_launcher(&detail, &params, terminal_width())
                )?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hegel::generators::{self, Generator};

    /// Each param form of the spec, in the layout of a live `Launcher_Detail`.
    fn detail() -> LauncherDetail {
        serde_json::from_value(json!({
            "name": "advanced_test",
            "display_name": "Advanced test",
            "param_schema": {"type": "object", "properties": {"params": {
                "type": "object",
                "additionalProperties": {},
                "properties": {
                    "antithesis.performance_tier": {
                        "type": "string", "enum": ["standard", "fast"], "default": "standard",
                        "description": "Higher tiers explore faster.",
                    },
                    // `--fault-tolerance` does not know `extreme`.
                    "antithesis.fault_tolerance": {
                        "type": "string", "enum": ["none", "extreme"],
                    },
                    "antithesis.setup_timeout": {"type": "number", "default": 5},
                    "antithesis.fault_overrides.none": {
                        "type": "string", "x-advanced": true,
                        "description": "One regular expression.\ne.g. ^db$",
                    },
                    "antithesis.is_ephemeral": {
                        "type": "boolean", "default": false, "x-advanced": true,
                    },
                    "antithesis.deep.er.max_rate": {"type": "number"},
                    "antithesis.warm_up": {"type": "string", "format": "duration"},
                    "antithesis.dry_run": {"type": "boolean"},
                    "custom.enabled_faults": {"type": "string", "default": "network"},
                    "antithesis.password": {"type": "string", "format": "password"},
                    "custom.several": {
                        "type": "array", "uniqueItems": true,
                        "items": {"type": "string", "enum": ["x", "y"]},
                    },
                    // A form that the spec does not give.
                    "custom.odd": {"enum": [1, 2]},
                    "custom.mode": {"anyOf": [
                        {"type": "string", "enum": ["a", "b"]}, {"type": "string"},
                    ]},
                },
            }}},
        }))
        .unwrap()
    }

    fn params() -> LauncherParams {
        LauncherParams::try_from(&detail()).unwrap()
    }

    fn resolve(name: &str, value: Option<&str>) -> Result<Params> {
        params().resolve_flags(vec![LauncherFlag {
            name: name.to_owned(),
            value: value.map(str::to_owned),
        }])
    }

    #[test]
    fn show_lists_how_launch_takes_each_param() {
        insta::assert_snapshot!(render_launcher(&detail(), &params(), usize::MAX), @"
        Launcher  advanced_test
        Name      Advanced test

        Params:
          --performance-tier <standard|fast> [default: standard]
              Higher tiers explore faster.
          --param antithesis.fault_tolerance=<none|extreme>
          --setup-timeout <DURATION> [default: 5m]
          --deep.er.max-rate <NUMBER>
          --warm-up <DURATION>
          --dry-run[=<true|false>]
          --param custom.enabled_faults=<STRING> [default: network]
          --password <SECRET>
          --param custom.several=<x|y|STRING>
          --param custom.odd=<STRING>
          --param custom.mode=<a|b|STRING>

        Advanced params:
          --fault-overrides.none <STRING>
              One regular expression.
              e.g. ^db$
          --ephemeral [default: false]
        ");
    }

    #[test]
    fn a_flag_sets_its_param() {
        for (flag, value, key, wire) in [
            (
                "fault-overrides.none",
                Some("^a=b$"),
                "antithesis.fault_overrides.none",
                "^a=b$",
            ),
            (
                "deep.er.max-rate",
                Some("-1.5"),
                "antithesis.deep.er.max_rate",
                "-1.5",
            ),
            ("warm-up", Some("1h30m"), "antithesis.warm_up", "PT1H30M"),
            ("dry-run", None, "antithesis.dry_run", "true"),
            ("dry-run", Some("false"), "antithesis.dry_run", "false"),
        ] {
            assert_eq!(resolve(flag, value).unwrap().get(key), Some(wire), "{flag}");
        }
    }

    #[test]
    fn a_bad_flag_is_an_error() {
        for (flag, value) in [
            ("deep.er.max-rate", Some("fast")),
            ("deep.er.max-rate", Some("NaN")),
            ("deep.er.max-rate", None),
            ("warm-up", Some("soon")),
            ("dry-run", Some("yes")),
            // Only an `antithesis.*` param has a flag.
            ("enabled-faults", Some("network")),
            ("custom.enabled-faults", Some("network")),
        ] {
            assert!(resolve(flag, value).is_err(), "--{flag} {value:?}");
        }
    }

    #[test]
    fn an_unknown_flag_suggests_the_closest_param() {
        for (flag, usage) in [
            ("fault-overrides-none", "--fault-overrides.none <STRING>"),
            ("enabled-faults", "--param custom.enabled_faults=<STRING>"),
            ("max-compute-hour", "--max-compute-hours"),
        ] {
            let error = format!("{:?}", resolve(flag, Some("x")).unwrap_err());
            assert!(error.contains(usage), "{error}");
        }
    }

    #[test]
    fn check_refuses_a_value_that_the_launcher_does_not_take() {
        let check = |pair: &str| params().check(&mut Params::from_key_value_pairs([pair]).unwrap());
        assert!(check("antithesis.performance_tier=fast").is_ok());
        assert!(check("antithesis.performance_tier=warp").is_err());
        assert!(check("antithesis.setup_timeout=10").is_ok());
        assert!(check("custom.mode=other").is_ok());
        assert!(check("custom.odd=1").is_ok());
        assert!(check("custom.unlisted=1").is_ok());
    }

    /// A value from a flag is already in the form that the API takes.
    #[test]
    fn check_puts_a_duration_in_the_form_that_the_api_takes() {
        for (value, wire) in [("1h30m", "PT1H30M"), ("PT1H30M", "PT1H30M"), ("P1D", "P1D")] {
            let mut params = resolve("warm-up", Some(value)).unwrap();
            self::params().check(&mut params).unwrap();
            assert_eq!(params.get("antithesis.warm_up"), Some(wire), "{value}");
        }
    }

    /// Params that differ get flags that differ, at any depth.
    #[hegel::test]
    fn no_two_params_share_a_flag(tc: hegel::TestCase) {
        let key = || {
            generators::text()
                .alphabet("ab_.")
                .map(|name: String| format!("antithesis.{name}"))
        };
        let (a, b) = (tc.draw(key()), tc.draw(key()));
        assert_eq!(a == b, flag_name(&a) == flag_name(&b));
    }
}
