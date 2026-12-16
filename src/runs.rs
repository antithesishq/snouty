use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::{IsTerminal, Read, Write};
use std::num::NonZeroU64;
use std::time::{Duration, Instant};

use color_eyre::Section;
use color_eyre::eyre::{Result, WrapErr, eyre};
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use indexmap::IndexMap;
use indexmap::map::Entry;
use indicatif::{ProgressBar, ProgressStyle};
use log::debug;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use jiff::tz::TimeZone;
use jiff::{Timestamp, Unit, ZonedDateTime};

use crate::api::{
    AntithesisApi, Event, EventProperty, ExecOutput, ExecRequest, MIN_STREAM_RELEASE, Moment,
    NonEventProperty, Property, PropertyStatus, RewarmSource, RunDetail, RunStatus, RunSummary,
    RunsFilterOptions, SearchLimit, SearchMode,
};
use crate::cli::{RunsCommands, RunsListArgs, RunsSearchArgs, WaitUntil};
use crate::error::{api_error_message, api_error_status, user_error};
use crate::event_render::{EventStreamRenderer, normalize_terminal_text, strip_ansi};
use crate::event_set_dsl;
use crate::ndjson::JsonStream;
use crate::render::{
    CodeSpans, OutputOptions, count, indent_lines, render_kv, sanitize, sanitize_multiline,
    shell_command, wrap_if_tty, wrap_text,
};
use crate::settings::Settings;
use crate::stdio;
use crate::table::{Align, Column, Fit, Table};
use crate::time::{HumanDuration, format_timestamp_for_display};
use crate::vtime::VTime;

mod event_search;
mod ready;
mod run_stream;

use event_search::EventOutput;
use ready::{Needs, RetryDecision, RetryPolicy};

/// Print a rendered event stream, then the text-mode commentary under it.
/// Rows go out one at a time, because the search backend holds the connection
/// open on an in-progress run and a row that sits in a buffer waiting for EOF
/// may never be seen.
///
/// Commentary goes to stderr and only in text mode: under `--json` the rows
/// are the whole answer. An empty stream gets `empty_message`. A stream that
/// filled its `limit` gets a note that the events were randomly sampled, and
/// any other stream gets an end marker, so a quiet stream doesn't read as one
/// cut short. Either one is set apart by a blank line because the text
/// rendering separates its moment blocks with blank lines.
async fn print_event_lines(
    mut lines: BoxStream<'_, Result<String>>,
    output: EventOutput,
    empty_message: &str,
    limit: Option<NonZeroU64>,
) -> Result<()> {
    let mut stdout = stdio::stdout().lock();
    let mut seen: usize = 0;
    while let Some(line) = lines.try_next().await? {
        seen += 1;
        writeln!(stdout, "{line}")?;
    }
    if output.json() {
        return Ok(());
    }
    // Only a successfully-empty stream earns the friendly empty note; a
    // mid-stream error propagated above instead.
    if seen == 0 {
        eprintln!("{empty_message}");
        return Ok(());
    }
    match limit {
        Some(limit) if seen as u64 >= limit.get() => eprintln!(
            "\n{}",
            wrap_if_tty(&format!(
                "showing {}; raise the limit for more",
                count(limit.get(), "randomly sampled event")
            ))
        ),
        _ => eprintln!("\n— end of stream"),
    }
    Ok(())
}

/// `print!`/`println!`, but routed through `write!`/`writeln!` to stdout so a
/// closed pipe (e.g. `snouty runs list | head`) surfaces as an `io::Error` the
/// caller propagates with `?` — `println!` would panic instead. Each call
/// evaluates to an `io::Result<()>`, so every use must be `?`-ed.
macro_rules! out {
    ($($arg:tt)*) => {{ write!(crate::stdio::stdout(), $($arg)*) }};
}
macro_rules! outln {
    () => {{ writeln!(crate::stdio::stdout()) }};
    ($($arg:tt)*) => {{ writeln!(crate::stdio::stdout(), $($arg)*) }};
}

// Declared after the macros above, so that the modules can use them.
mod coverage;
mod modules;
pub mod usage;

pub async fn cmd_runs(
    command: Option<RunsCommands>,
    settings: &Settings,
    output: OutputOptions,
) -> Result<()> {
    // `--detail` produces text formatting, so it can't combine with
    // `--json`; `--raw` is a JSON output shape, so it requires `--json`.
    // Both flags ride on more than one subcommand, and a global `--json` vs
    // a per-subcommand flag can't be expressed with clap's `conflicts_with`,
    // so the two rules are checked once here.
    let (raw, detail) = match &command {
        Some(RunsCommands::List(args)) => (false, args.detail),
        Some(RunsCommands::Properties { detail, .. } | RunsCommands::Exec { detail, .. }) => {
            (false, *detail)
        }
        Some(RunsCommands::Logs { render, .. } | RunsCommands::Events { render, .. }) => {
            (render.raw, render.detail)
        }
        Some(RunsCommands::Search(args)) => (args.render.raw, args.render.detail),
        _ => (false, false),
    };
    reject_detail_with_json(output.json, detail)?;
    if raw && !output.json {
        return Err(raw_requires_json_error());
    }
    if raw {
        eprintln!("warning: --raw is deprecated, use --json alone instead");
    }
    // The stream commands' output mode, resolved once the flags are known
    // legal. Fault annotation is `runs logs`' default `--json` shape; the
    // other stream commands carry no fault windows to thread.
    let mode = if output.json {
        EventOutput::Json {
            raw,
            annotate_faults: !raw && matches!(&command, Some(RunsCommands::Logs { .. })),
        }
    } else {
        EventOutput::Text { detail }
    };

    match command {
        None => cmd_runs_list(RunsListArgs::default(), settings, output).await,
        Some(RunsCommands::List(args)) => cmd_runs_list(args, settings, output).await,
        Some(RunsCommands::Show { run_id, web }) => {
            cmd_runs_show(&run_id, web, settings, output).await
        }
        Some(RunsCommands::Wait {
            run_id,
            poll_interval,
            timeout,
            until,
        }) => {
            cmd_runs_wait(
                &run_id,
                poll_interval.into(),
                timeout,
                until,
                settings,
                output,
            )
            .await
        }
        Some(RunsCommands::Cancel { run_id }) => cmd_runs_cancel(&run_id, settings, output).await,
        Some(RunsCommands::Property {
            run_id,
            property_id,
        }) => cmd_runs_property(&run_id, &property_id, settings, output).await,
        Some(RunsCommands::Properties {
            run_id,
            passing,
            failing,
            pending,
            name,
            group,
            detail,
        }) => {
            let statuses = [
                (passing, PropertyStatus::Passing),
                (failing, PropertyStatus::Failing),
                (pending, PropertyStatus::Pending),
            ]
            .into_iter()
            .filter_map(|(on, status)| on.then_some(status))
            .collect();
            let filter = PropertyFilter {
                statuses,
                name: name.as_deref(),
                group: group.as_deref(),
            };
            cmd_runs_properties(&run_id, filter, detail, settings, output).await
        }
        Some(RunsCommands::Stream {
            run_id,
            property_ids,
        }) => cmd_runs_stream(&run_id, property_ids, settings, output).await,
        Some(RunsCommands::BuildLogs { run_id }) => {
            // `--json` on build-logs is the raw passthrough: the records
            // carry no vtime to normalize and no faults to annotate.
            let mode = if output.json {
                EventOutput::Json {
                    raw: true,
                    annotate_faults: false,
                }
            } else {
                EventOutput::Text { detail: false }
            };
            cmd_runs_build_logs(&run_id, settings, output.verbose, mode).await
        }
        Some(RunsCommands::Logs {
            run_id,
            input_hash,
            vtime,
            begin_vtime,
            ..
        }) => {
            // The endpoint requires a vtime; `0` is the placeholder for "no
            // end moment".
            let moment = Moment {
                input_hash,
                vtime: vtime.unwrap_or(VTime::ZERO),
            };
            cmd_runs_logs(&run_id, moment, begin_vtime, settings, output.verbose, mode).await
        }
        Some(RunsCommands::Exec {
            run_id,
            input_hash,
            vtime,
            script,
            container,
            timeout,
            events,
            include_filtered_logs,
            source_run_id,
            source_session_id,
            ..
        }) => {
            // clap makes the two flags mutually exclusive.
            let rewarm = source_run_id
                .map(RewarmSource::Run)
                .or(source_session_id.map(RewarmSource::Session));
            let exec = ExecRequest {
                moment: Moment { input_hash, vtime },
                script: resolve_exec_script(script)?,
                container,
                timeout: timeout.map(Duration::from),
                // clap makes --include-filtered-logs require --events.
                output: if events {
                    ExecOutput::Events {
                        include_filtered_logs,
                    }
                } else {
                    ExecOutput::Script
                },
                rewarm,
            };
            cmd_runs_exec(&run_id, exec, settings, output.verbose, mode).await
        }
        Some(RunsCommands::Events {
            run_id,
            mut matches,
            limit,
            query,
            ..
        }) => {
            // `-m/--match` is the documented form; the trailing positional
            // `query` is a backward-compatible alias whose terms are additional
            // needles. Merge both into a single needle list.
            matches.extend(query);
            cmd_runs_events(
                &run_id,
                &matches,
                limit.into(),
                settings,
                output.verbose,
                mode,
            )
            .await
        }
        Some(RunsCommands::Search(args)) => {
            cmd_runs_search(args, settings, output.verbose, mode).await
        }
        Some(RunsCommands::Usage(args)) => usage::cmd_runs_usage(args, settings, output).await,
        Some(RunsCommands::Coverage(args)) => {
            coverage::cmd_runs_coverage(args, settings, output).await
        }
        Some(RunsCommands::Modules { run_id, detail }) => {
            modules::cmd_runs_modules(&run_id, detail, settings, output).await
        }
    }
}

async fn cmd_runs_list(
    args: RunsListArgs,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("listing runs");

    let api = AntithesisApi::new(settings, verbose)?;

    // clap parsed and validated the filter flags into their real types, so the
    // options struct is built directly with no further string parsing here.
    let opts = RunsFilterOptions {
        status: args.status,
        launcher: args.launcher,
        created_after: args.created_after,
        created_before: args.created_before,
    };

    // The server returns runs newest first, so every mode prints them in the
    // order they arrive.
    let stream = api.stream_runs_filtered(&opts, args.limit);
    let mut stream = std::pin::pin!(stream);

    if json {
        while let Some(run) = stream.try_next().await? {
            outln!("{}", serde_json::to_string(&run)?)?;
        }
        return Ok(());
    }

    // The table sizes its columns from the rows it holds, so the text modes
    // collect first.
    let mut runs: Vec<RunSummary> = Vec::new();
    while let Some(run) = stream.try_next().await? {
        runs.push(run);
    }

    if runs.is_empty() {
        outln!("No runs found.")?;
        return Ok(());
    }

    if args.detail {
        out!("{}", render_runs_detail(&runs))?;
    } else {
        let width = terminal_width();
        outln!("{}", render_runs_table(&runs, width))?;
    }
    // Fewer runs than the limit means there are no more, so only a filled
    // limit gets the note. `--detail` separates its blocks with blank lines.
    if runs.len() as u64 >= args.limit.get() {
        if args.detail {
            eprintln!();
        }
        eprintln!(
            "{}",
            wrap_if_tty(&format!(
                "Showing up to {} results. Additional results may be available.",
                args.limit
            ))
        );
    }
    Ok(())
}

/// Width budget for terminal-aware rendering. When stdout is a tty we use its
/// real column count; otherwise (a pipe or file) we return `usize::MAX` so the
/// truncating/wrapping call sites become no-ops and full cell content reaches
/// the consumer — `snouty runs properties RUN | grep '<long name>'` must not
/// silently miss a row whose NAME was wrapped or ellipsized to fit a screen.
fn terminal_width() -> usize {
    let term = console::Term::stdout();
    if !term.is_term() {
        return usize::MAX;
    }
    term.size().1 as usize
}

/// Compact relative age for the runs table ("21h ago", "2d ago"), trading
/// prose ("21 hours ago") for column width. Shows only the largest whole
/// unit of the calendar age in the time zone of `now`; under a month, seven
/// or more days show as weeks. A future time (clock skew) shows as `0s ago`.
fn relative_time(then: Timestamp, now: &ZonedDateTime) -> String {
    let age = then
        .to_zoned_datetime(now.time_zone().clone())
        .until((Unit::Year, now))
        .expect("the age of a timestamp fits in a span");
    let days = i64::from(age.get_days());
    let (value, unit) = [
        (i64::from(age.get_years()), "y"),
        (i64::from(age.get_months()), "mo"),
        (days / 7, "w"),
        (days, "d"),
        (i64::from(age.get_hours()), "h"),
        (age.get_minutes(), "m"),
        (age.get_seconds(), "s"),
    ]
    .into_iter()
    .find(|&(value, _)| value > 0)
    .unwrap_or((0, "s"));
    format!("{value}{unit} ago")
}

/// A launch parameter that counts minutes, such as `antithesis.setup_timeout`,
/// rendered in the `1h30m` vocabulary of [`HumanDuration`]. A value in a form
/// we can't parse falls back to the raw string, so it still shows something
/// truthful rather than vanishing.
fn format_minutes(raw: &str) -> String {
    raw.parse::<HumanDuration>()
        .map_or_else(|_| raw.to_string(), |d| d.to_string())
}

/// Wall-clock time the run was (or has been) active, rendered through
/// [`HumanDuration`] in `h`/`m`/`s` units. A still-running run counts up to `end` (`Timestamp::now()` at the call
/// site). Returns `None` on clock skew (a negative span).
fn elapsed_duration(started: Timestamp, end: Timestamp) -> Option<HumanDuration> {
    let secs = (end - started).as_secs();
    (secs >= 0).then(|| HumanDuration::from_seconds(secs as u64))
}

async fn cmd_runs_show(
    run_id: &str,
    web: bool,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("showing run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let run = api.get_run(run_id).await?.untag();

    if web {
        return open_run_page(api.base_url(), &run.run_id, json);
    }

    if json {
        outln!("{}", serde_json::to_string_pretty(&run)?)?;
    } else {
        print_run_detail(&run)?;
    }

    Ok(())
}

fn run_page_url(base_url: &str, run_id: &str) -> Result<reqwest::Url> {
    reqwest::Url::parse_with_params(&format!("{base_url}/run"), [("run_id", run_id)])
        .map_err(|err| eyre!("invalid run page URL: {err}"))
}

/// `runs show --web`: open the run's page in a browser. With `--json`, emit the
/// URL instead of launching anything so scripts can capture it.
fn open_run_page(base_url: &str, run_id: &str, json: bool) -> Result<()> {
    let url = run_page_url(base_url, run_id)?;

    if json {
        outln!("{}", serde_json::json!({ "url": url.as_str() }))?;
        return Ok(());
    }

    let launched = crate::browser::open_in_browser(url.as_str()).is_ok();
    if launched {
        outln!("Opening run {run_id}…")?;
        outln!("If your browser didn't open, manually visit:")?;
        outln!("  {url}")?;
    } else {
        outln!("Open this URL to view the run:")?;
        outln!("  {url}")?;
    }
    Ok(())
}

/// `runs wait`: poll the run until it reaches a terminal state, then report
/// the final status. `timeout` bounds the whole wait — including any in-flight
/// request, since the HTTP client has no read timeout (see `CONNECT_TIMEOUT`
/// in api.rs) — so a hung request cannot outlive it.
async fn cmd_runs_wait(
    run_id: &str,
    poll_interval: Duration,
    timeout: Option<HumanDuration>,
    until: WaitUntil,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("waiting for run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let mut last_status = None;
    let mut warned_over_schedule = false;
    let wait = wait_for_run(&api, run_id, poll_interval, until, |run| {
        let label = run.status_label();
        if last_status.as_ref() != Some(&label) {
            eprintln!("run {run_id} is {label}");
            last_status = Some(label);
        }
        if !warned_over_schedule && let Some(warning) = over_schedule_warning(run, Timestamp::now())
        {
            eprintln!("warning: {warning}");
            warned_over_schedule = true;
        }
    });
    let run = match timeout {
        Some(limit) => match tokio::time::timeout(limit.into(), wait).await {
            Ok(result) => result?,
            Err(_) => {
                return Err(user_error(format!(
                    "timed out waiting for run {run_id} after {limit}"
                )));
            }
        },
        None => wait.await?,
    };

    if json {
        let mut out = json!({
            "run_id": run.run_id,
            "status": run.status,
        });
        // Absent, as in the run's detail, when the run has no sub-status.
        if let Some(sub_status) = &run.sub_status {
            out["sub_status"] = json!(sub_status);
        }
        outln!("{}", serde_json::to_string_pretty(&out)?)?;
    } else {
        outln!("run {} is {}", run.run_id, run.status_label())?;
    }

    Ok(())
}

async fn cmd_runs_cancel(
    run_id: &str,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("cancelling run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    if let Err(err) = api.cancel_run(run_id).await {
        return Err(match api_error_status(&err) {
            Some(409) => user_error(format!("run {run_id} has already finished"))
                .note("only a run that is starting or in progress can be cancelled")
                .suggestion(format!(
                    "see the run's final status with `snouty runs show {run_id}`"
                )),
            // A tenant older than MIN_CANCEL_RELEASE has no cancel endpoint
            // and answers 404 for a real run, so probe the run.
            _ => explain_run_scoped_error(&api, run_id, err).await,
        });
    }

    if json {
        outln!("{}", json!({ "run_id": run_id }))?;
    } else {
        outln!("cancelled run {run_id}")?;
    }
    Ok(())
}

/// The failure for a run whose status is unclassified (see
/// [`RunStatus::is_unclassified`]): it may never progress.
fn unclassified_status_error(run_id: &str, status: &RunStatus) -> color_eyre::eyre::Report {
    user_error(format!("run {run_id} reported status \"{status}\""))
        .note("snouty cannot tell whether this run will still make progress")
        .suggestion(format!("inspect the run with `snouty runs show {run_id}`"))
}

/// Poll `get_run` every `poll_interval` until the run reaches the `until`
/// point, and call `on_wait` with each poll that has not reached it. The first
/// poll is at once. An unclassified run fails the wait (see
/// [`RunStatus::is_unclassified`]).
///
/// Never returns on its own — the caller bounds it with `tokio::time::timeout`.
async fn wait_for_run(
    api: &AntithesisApi,
    run_id: &str,
    poll_interval: Duration,
    until: WaitUntil,
    mut on_wait: impl FnMut(&RunDetail),
) -> Result<RunDetail> {
    let mut poll = tokio::time::interval(poll_interval);
    // A poll delayed by a slow response schedules the next one a full
    // interval later, instead of firing early to catch up.
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        poll.tick().await;

        let run = api.get_run(run_id).await?.untag();
        if run.status.is_unclassified() {
            return Err(unclassified_status_error(run_id, &run.status));
        }
        let reached = match until {
            WaitUntil::Ready => run.is_ready_or_terminal(),
            WaitUntil::Complete => run.status.is_terminal(),
        };
        if reached {
            return Ok(run);
        }
        on_wait(&run);
    }
}

/// Read the run after `err`, an error from one of its endpoints. When the
/// read fails, a 404 gets the read's error, which names a bad run ID; any
/// other error stays the endpoint's own.
async fn fetch_run_after(
    api: &AntithesisApi,
    run_id: &str,
    err: color_eyre::eyre::Report,
) -> Result<(RunDetail, color_eyre::eyre::Report), color_eyre::eyre::Report> {
    match api.get_run(run_id).await {
        Ok(run) => Ok((run.untag(), err)),
        Err(read_err) if api_error_status(&err) == Some(404) => Err(read_err),
        Err(_) => Err(err),
    }
}

/// The warning line for a run active for more than twice its scheduled
/// duration (`antithesis.duration`); the wall clock also spans provisioning,
/// setup, and teardown, so some overshoot is normal. Runs that haven't started
/// or record no usable scheduled duration never warn.
fn over_schedule_warning(run: &RunDetail, now: Timestamp) -> Option<String> {
    let scheduled = run.requested_duration()?.parse::<HumanDuration>().ok()?;
    let elapsed = elapsed_duration(run.started_at?, run.completed_at.unwrap_or(now))?;
    // A zero schedule would flag every run that has run at all.
    if scheduled.seconds() > 0 && elapsed.seconds() > 2 * scheduled.seconds() {
        Some(format!(
            "run {} has been active for {elapsed}, more than twice its scheduled duration of \
             {scheduled}",
            run.run_id
        ))
    } else {
        None
    }
}

/// Filters applied to `runs properties`. `statuses` is served by the API, and
/// an empty list means every status; `name`
/// and `group` are case-insensitive substring matches applied client-side.
/// `name` matches [`property_display_name`].
struct PropertyFilter<'a> {
    statuses: Vec<PropertyStatus>,
    name: Option<&'a str>,
    group: Option<&'a str>,
}

/// `--detail` formats text output, so it conflicts with `--json` (which always
/// emits the full structured data). Reject the combination with a clear error
/// rather than silently ignoring one. Called once from [`cmd_runs`] for whichever
/// subcommand carries `--detail` (`runs list`, `runs properties`).
fn reject_detail_with_json(json: bool, detail: bool) -> Result<()> {
    if json && detail {
        return Err(user_error("--detail and --json cannot be combined")
            .note("--json already emits the full data"));
    }
    Ok(())
}

async fn cmd_runs_properties(
    run_id: &str,
    filter: PropertyFilter<'_>,
    detail: bool,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("listing properties for run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let mut properties = api
        .stream_run_properties(run_id, &filter.statuses)
        .try_collect::<Vec<_>>()
        .await?;

    if let Some(group) = filter.group {
        let needle = group.to_lowercase();
        properties
            .retain(|p| property_group(p).is_some_and(|g| g.to_lowercase().contains(&needle)));
    }
    if let Some(name) = filter.name {
        let needle = name.to_lowercase();
        properties.retain(|p| property_display_name(p).to_lowercase().contains(&needle));
    }

    properties.sort_by(cmp_by_group_then_name);

    if json {
        for property in &properties {
            outln!("{}", serde_json::to_string(property)?)?;
        }
    } else if properties.is_empty() {
        outln!("{}", no_properties_message(&filter))?;
    } else if detail {
        print_properties_detail(run_id, &properties)?;
    } else {
        outln!("{}", render_properties_table(&properties))?;
    }

    // The list endpoint reports a property as Pending while the server
    // still processes a finished run's data, with nonzero example counts
    // (antithesis-orbitinghail tenant, release 67).
    if !json
        && properties
            .iter()
            .any(|p| matches!(p.status(), PropertyStatus::Pending))
    {
        eprintln!(
            "\n{}",
            wrap_if_tty(&format!(
                "Some properties are still being processed. \
                 Run `snouty runs properties {run_id}` again later for the final results."
            ))
        );
    }

    Ok(())
}

/// Show one property in full. The summary table is for scanning many
/// properties.
async fn cmd_runs_property(
    run_id: &str,
    property_id: &str,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("fetching property {property_id} for run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let property = match api.get_run_property(run_id, property_id).await {
        Ok(property) => property,
        Err(err) => return Err(explain_property_error(&api, run_id, property_id, err).await),
    };

    if json {
        outln!("{}", serde_json::to_string(&property)?)?;
        return Ok(());
    }
    print_properties_detail(run_id, std::slice::from_ref(&property))
}

fn print_properties_detail(run_id: &str, properties: &[Property]) -> Result<()> {
    outln!("{}", render_properties_detail(properties))?;
    // One next step for the whole listing: every HASH/VTIME row above feeds it.
    let has_moments = properties.iter().any(|p| match p {
        Property::EventProperty(p) => !p.examples.is_empty() || !p.counterexamples.is_empty(),
        Property::NonEventProperty(_) => false,
    });
    if has_moments {
        outln!(
            "\nview logs leading up to an example:\n  snouty runs logs {run_id} <hash> <vtime>"
        )?;
    }
    Ok(())
}

fn no_properties_message(filter: &PropertyFilter) -> String {
    let mut parts = Vec::new();
    if !filter.statuses.is_empty() {
        let labels: Vec<_> = filter.statuses.iter().map(property_status_word).collect();
        parts.push(labels.join(" or "));
    }
    if let Some(name) = filter.name {
        parts.push(format!("name containing '{name}'"));
    }
    if let Some(group) = filter.group {
        parts.push(format!("group '{group}'"));
    }
    if parts.is_empty() {
        "No properties found.".to_string()
    } else {
        format!("No properties match ({}).", parts.join(", "))
    }
}

/// Fail unless `snouty debug` can use the run `run_id`. An unknown run gives
/// the shared "run not found: X" error. A run that is not ready or terminal
/// also gives an error: before a run is ready, its events search and count
/// answer 404 `Resource not found` (observed on tenant orbitinghail, release
/// 64.0), so its input hash cannot be checked.
pub async fn ensure_run_debuggable(api: &AntithesisApi, run_id: &str) -> Result<()> {
    let run = api.get_run(run_id).await?.untag();
    if !run.is_ready_or_terminal() {
        return Err(user_error(format!(
            "run {run_id} is not ready yet: its status is {}",
            run.status_label()
        ))
        .suggestion(format!(
            "wait for it with `snouty runs wait {run_id} --until ready`"
        )));
    }
    Ok(())
}

/// Fail unless run `run_id` has an event under `input_hash`. The launch
/// endpoint accepts a hash that the run never reached and starts a billable
/// session, so check the hash first. Use the count: on a run in progress, a
/// search for a hash with no event ran 10 minutes without an answer
/// (orbitinghail, release 64.0).
pub async fn ensure_input_hash_exists(
    api: &AntithesisApi,
    run_id: &str,
    input_hash: &str,
) -> Result<()> {
    let query = event_set_dsl::input_hash_filter(input_hash);
    let count = event_search::search_when_ready(api, run_id, READY_POLL, || {
        api.count_run_events_query(run_id, &query)
    })
    .await?;
    if count == 0 {
        return Err(user_error(format!(
            "no moment matches input hash {input_hash} in run {run_id}"
        ))
        .suggestion(format!(
            "search for a moment using `snouty runs events {run_id} <search query>`"
        )));
    }
    Ok(())
}

/// Explain the 404 of an endpoint whose 404 is ambiguous: it
/// can mean a bad run id *or* a real run whose nested resource isn't available
/// yet. Probes the run with `get_run` to disambiguate, falling back to "run not
/// found: X" when the run is genuinely missing and otherwise to the original
/// error. Non-404 errors pass through untouched.
async fn explain_run_scoped_error(
    api: &AntithesisApi,
    run_id: &str,
    err: color_eyre::eyre::Report,
) -> color_eyre::eyre::Report {
    if api_error_status(&err) != Some(404) {
        return err;
    }
    // A run that exists but whose endpoint still 404'd keeps the original
    // error rather than a guess at why.
    match fetch_run_after(api, run_id, err).await {
        Ok((_, err)) | Err(err) => err,
    }
}

/// Like [`explain_run_scoped_error`], for the logs endpoint. A 404 that
/// survives the probe means the run exists and the hash/vtime pair does not
/// name a moment in it, so say that and point at the command that searches for
/// moments. The probe already ran inside [`explain_run_scoped_error`]; nothing
/// extra is fetched here.
async fn explain_logs_error(
    api: &AntithesisApi,
    run_id: &str,
    err: color_eyre::eyre::Report,
) -> color_eyre::eyre::Report {
    let err = explain_run_scoped_error(api, run_id, err).await;
    if api_error_status(&err) == Some(404) {
        user_error(format!(
            "no moment in run {run_id} matches this input hash and vtime"
        ))
        .suggestion(format!(
            "search for a moment using `snouty runs events {run_id} <search query>`"
        ))
    } else {
        err
    }
}

/// Like [`explain_run_scoped_error`], for the property endpoint. A 404 that
/// survives the run probe means the run has no property with this ID. On
/// release 65.3, orbitinghail sends a bare `Resource not found` for an unknown
/// property ID.
async fn explain_property_error(
    api: &AntithesisApi,
    run_id: &str,
    property_id: &str,
    err: color_eyre::eyre::Report,
) -> color_eyre::eyre::Report {
    let err = explain_run_scoped_error(api, run_id, err).await;
    if api_error_status(&err) == Some(404) {
        user_error(format!("property not found: {property_id}")).suggestion(format!(
            "find the property's ID with `snouty runs properties {run_id} --detail \
             --name <substring>`, or with `--group <group>` in place of `--name`"
        ))
    } else {
        err
    }
}

/// An empty-string group counts as no group.
fn property_group(p: &Property) -> Option<&str> {
    match p {
        Property::EventProperty(p) => p.group.as_deref(),
        Property::NonEventProperty(p) => p.group.as_deref(),
    }
    .filter(|g| !g.is_empty())
}

/// Order names ignoring case, with a case-sensitive tie-break so the order
/// does not depend on input order.
fn cmp_names(a: &str, b: &str) -> std::cmp::Ordering {
    fn fold(s: &str) -> impl Iterator<Item = char> + '_ {
        s.chars().flat_map(char::to_lowercase)
    }
    fold(a).cmp(fold(b)).then_with(|| a.cmp(b))
}

/// The `--json` line order: ungrouped first, then by group and name, each
/// compared with [`cmp_names`].
fn cmp_by_group_then_name(a: &Property, b: &Property) -> std::cmp::Ordering {
    cmp_names(
        property_group(a).unwrap_or(""),
        property_group(b).unwrap_or(""),
    )
    .then_with(|| cmp_names(a.name(), b.name()))
}

/// The property's name without the `"<group>: "` prefix that the API puts on a
/// grouped property's name in newer runs. Older runs send the bare name.
fn property_display_name(p: &Property) -> &str {
    property_group(p)
        .and_then(|g| p.name().strip_prefix(g)?.strip_prefix(": "))
        .unwrap_or(p.name())
}

/// `(examples, counterexamples)` for a property, defaulting a missing count to 0.
fn property_example_counts(p: &Property) -> (u64, u64) {
    let (ex, cex) = match p {
        Property::EventProperty(p) => (p.example_count, p.counterexample_count),
        Property::NonEventProperty(p) => (p.example_count, p.counterexample_count),
    };
    (u64::from(ex.unwrap_or(0)), u64::from(cex.unwrap_or(0)))
}

/// Format a count in short SI-style notation so the count columns stay narrow
/// and scannable: values under 1000 print exactly (`0`, `20`, `885`); larger
/// ones use ~3 significant figures with a k/M/G/T suffix (`2.3k`, `13k`, `18M`).
fn format_count_si(n: u64) -> String {
    const UNITS: [&str; 4] = ["k", "M", "G", "T"];
    if n < 1000 {
        return n.to_string();
    }
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1000.0 && unit < UNITS.len() {
        value /= 1000.0;
        unit += 1;
    }
    // `value` is now in [1, 1000). One decimal below 10 (`2.3k`), none at/above
    // (`13k`). If rounding tips it over a boundary, step up a unit / drop the
    // decimal so we never emit `10.0k` or `1000k`.
    if value < 10.0 {
        let rounded = (value * 10.0).round() / 10.0;
        if rounded >= 10.0 {
            format!("{:.0}{}", rounded, UNITS[unit - 1])
        } else {
            format!("{rounded:.1}{}", UNITS[unit - 1])
        }
    } else {
        let rounded = value.round();
        if rounded >= 1000.0 && unit < UNITS.len() {
            format!("{:.1}{}", rounded / 1000.0, UNITS[unit])
        } else {
            format!("{rounded:.0}{}", UNITS[unit - 1])
        }
    }
}

/// The status as an uncolored word.
fn property_status_word(status: &PropertyStatus) -> Cow<'static, str> {
    match status {
        PropertyStatus::Passing => "passing".into(),
        PropertyStatus::Failing => "failing".into(),
        PropertyStatus::Pending => "pending".into(),
        PropertyStatus::Other(_) => status.to_string().into(),
    }
}

fn style_property_status(status: &PropertyStatus, word: Cow<'_, str>) -> String {
    let word = console::style(word);
    match status {
        PropertyStatus::Passing => word.green(),
        PropertyStatus::Failing => word.red(),
        PropertyStatus::Pending => word.yellow(),
        PropertyStatus::Other(_) => word,
    }
    .to_string()
}

/// How a wrapped free-text block lays its label out (see [`render_prose_block`]).
#[derive(Clone, Copy)]
enum ProseLayout {
    /// Label sits in a fixed-width column; the first body line follows it and
    /// continuation lines indent to the same column (hanging indent). The body
    /// wraps to `terminal_width - label_col`, floored at `min_body_width`.
    HangingIndent {
        label_col: usize,
        min_body_width: usize,
    },
    /// Label sits on its own line; the body follows at column 0 and wraps to the
    /// full terminal width.
    OwnLine,
}

/// Render a labelled block of free-form prose (e.g. a run description):
/// sanitize while keeping real line breaks, drop stray leading/trailing blank
/// lines, and wrap to the terminal so a long paragraph doesn't blow past the
/// screen. Blank interior lines are emitted bare (no padding) in every layout.
/// Returns the empty string when the text has no non-blank lines.
fn render_prose_block(label: &str, text: &str, layout: ProseLayout) -> String {
    let body_width = match layout {
        ProseLayout::HangingIndent {
            label_col,
            min_body_width,
        } => terminal_width()
            .saturating_sub(label_col)
            .max(min_body_width),
        ProseLayout::OwnLine => terminal_width(),
    };
    let wrapped = wrap_text(&sanitize_multiline(text), body_width, CodeSpans::Ignore);
    let lines = trim_blank_edges(&wrapped);
    if lines.is_empty() {
        return String::new();
    }

    let mut out = String::new();
    match layout {
        ProseLayout::HangingIndent { label_col, .. } => {
            for (index, line) in lines.iter().enumerate() {
                if line.is_empty() {
                    out.push('\n');
                } else if index == 0 {
                    let _ = writeln!(out, "{label:<label_col$}{line}");
                } else {
                    let _ = writeln!(out, "{:<label_col$}{line}", "");
                }
            }
        }
        ProseLayout::OwnLine => {
            out.push_str(label);
            out.push('\n');
            for line in lines {
                out.push_str(line);
                out.push('\n');
            }
        }
    }
    out
}

/// `runs properties --detail`: the same per-group sections as the summary table,
/// but each property is expanded into its examples (indented beneath it) rather
/// than a one-line row.
fn render_properties_detail(properties: &[Property]) -> String {
    group_property_sections(properties)
        .iter()
        .map(|(title, props)| {
            let blocks = props
                .iter()
                .map(|p| render_property_detail(p))
                .collect::<Vec<_>>()
                .join("\n\n");
            match title {
                Some(title) => format!("{}\n\n{}", sanitize(title), blocks),
                None => blocks,
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// One property's detail: a `Name`/`ID`/`Group`/`Status` header, then its
/// examples.
fn render_property_detail(property: &Property) -> String {
    let hanging = ProseLayout::HangingIndent {
        label_col: PROPERTY_LABEL_WIDTH,
        min_body_width: 1,
    };
    let mut out = render_prose_block("Name", &sanitize(property_display_name(property)), hanging);
    // `render_prose_block` drops a blank body, but the Name line always prints.
    if out.is_empty() {
        out.push_str("Name\n");
    }
    if let Some(id) = property.id() {
        out.push_str(&render_field("ID", &sanitize(id)));
        out.push('\n');
    }
    if let Some(group) = property_group(property) {
        out.push_str(&render_prose_block("Group", &sanitize(group), hanging));
    }
    for (label, value) in [("Category", property.category()), ("Team", property.team())] {
        if let Some(value) = value.filter(|v| !v.trim().is_empty()) {
            out.push_str(&render_prose_block(label, &sanitize(value), hanging));
        }
    }
    out.push_str(&render_field(
        "Status",
        &style_property_status(property.status(), property_status_word(property.status())),
    ));
    out.push('\n');
    match property {
        // Event properties have moments — the user feeds a HASH/VTIME into
        // `runs logs`. The `Examples` label carries the run's totals, and a
        // STATUS/HASH/VTIME table of the sampled moments follows when the API
        // sent some.
        Property::EventProperty(p) => {
            if p.examples.is_empty() && p.counterexamples.is_empty() {
                let examples = match p.status {
                    PropertyStatus::Passing => "passed with no examples",
                    PropertyStatus::Failing => "failed with no examples",
                    PropertyStatus::Pending => "none yet",
                    PropertyStatus::Other(_) => "none",
                };
                out.push_str(&render_field("Examples", examples));
            } else {
                out.push_str(&render_field("Examples", &example_totals(p)));
                out.push('\n');
                out.push_str(&indent_lines(&render_moments_table(p), "  "));
            }
        }
        // Non-event "system" properties have no moments; their values show under
        // a `Result` (or, when failing, labelled Counter-examples/Examples).
        Property::NonEventProperty(p) => out.push_str(&render_result(p)),
    }
    out
}

/// How many passing and failing examples the run recorded, and how many of
/// them the table below shows, as in `showing 1 out of 2558 passing examples
/// and 1 out of 27 failing examples`. When the table shows all, only the
/// totals, as in `2 passing examples and 1 failing example`.
fn example_totals(p: &EventProperty) -> String {
    // A missing count cannot be smaller than the moments the API sent.
    let groups = [
        ("passing", p.examples.len(), p.example_count),
        ("failing", p.counterexamples.len(), p.counterexample_count),
    ]
    .map(|(status, shown, total)| (status, shown, (total.unwrap_or(0) as usize).max(shown)));
    let sampled = groups.iter().any(|&(_, shown, total)| shown < total);
    let parts = groups.map(|(status, shown, total)| {
        let noun = if total == 1 { "example" } else { "examples" };
        if sampled {
            format!("{shown} out of {total} {status} {noun}")
        } else {
            format!("{total} {status} {noun}")
        }
    });
    let prefix = if sampled { "showing " } else { "" };
    format!("{prefix}{}", parts.join(" and "))
}

/// The STATUS/HASH/VTIME table for an event property's moments: counterexamples
/// (failing) first, then examples (passing), each ascending by vtime.
fn render_moments_table(p: &EventProperty) -> String {
    let mut rows: Vec<Vec<String>> = Vec::new();
    for event in sorted_by_vtime(&p.counterexamples) {
        rows.push(vec![
            "failing".to_string(),
            sanitize(&event.moment.input_hash),
            event.moment.vtime.to_string(),
        ]);
    }
    for event in sorted_by_vtime(&p.examples) {
        rows.push(vec![
            "passing".to_string(),
            sanitize(&event.moment.input_hash),
            event.moment.vtime.to_string(),
        ]);
    }
    Table::builder()
        .column(Column::new("STATUS"))
        .column(Column::new("HASH"))
        .column(Column::new("VTIME"))
        .render(rows, usize::MAX)
}

/// The values of a non-event ("system") property under a `Result` label. A
/// passing property has only example values, shown directly. A failing property
/// also has counterexamples — the values that violated it — so those are
/// labelled and shown first (mirroring the event table's failing-first order)
/// instead of being merged into one unlabelled list where the offending value
/// can't be told from the rest.
fn render_result(p: &NonEventProperty) -> String {
    if p.counterexamples.is_empty() {
        return render_result_values(&p.examples);
    }
    let mut out = render_value_group("Counter-examples", &p.counterexamples);
    if !p.examples.is_empty() {
        out.push('\n');
        out.push_str(&render_value_group("Examples", &p.examples));
    }
    out
}

/// The example values of a passing non-event property under a single `Result`
/// field: a lone scalar (or small object) inline, a large one as a block, several
/// as a block of one value per line, none as a placeholder.
fn render_result_values(values: &[Value]) -> String {
    match values {
        [] => render_field("Result", "(none)"),
        [one] => render_result_value("Result", one),
        many => render_value_group("Result", many),
    }
}

/// Render `values` under `label` as a block, one value per line, each as a
/// [`value_token`].
fn render_value_group(label: &str, values: &[Value]) -> String {
    let body = values
        .iter()
        .map(value_token)
        .collect::<Vec<_>>()
        .join("\n");
    format!("{label}\n{}", indent_lines(&body, "  "))
}

/// Render one value under `label`: a scalar or string inline when it fits; an
/// object/array through [`render_json_field`].
fn render_result_value(label: &str, value: &Value) -> String {
    match value {
        Value::Array(_) | Value::Object(_) => render_json_field(label, value),
        other => render_field(label, &value_token(other)),
    }
}

/// A non-event value as a single sanitised inline token: a string as its
/// trimmed text (`""` when empty or all whitespace, so it stays visible), other
/// scalars via their `Display`, an object/array as compact one-line JSON. A
/// string that holds JSON (the SDK often reports examples that way, some with a
/// trailing newline) thus shows as the reported JSON text, unescaped.
fn value_token(value: &Value) -> String {
    match value {
        Value::String(s) => match s.trim() {
            "" => r#""""#.to_string(),
            s => sanitize(s),
        },
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => "null".to_string(),
        container => sanitize(&container.to_string()),
    }
}

/// Render a JSON object/array under `label`, sanitised: compact and inline when
/// it fits, otherwise pretty-printed as a block.
fn render_json_field(label: &str, value: &Value) -> String {
    let compact = sanitize(&value.to_string());
    if fits_inline(label, &compact) {
        render_field(label, &compact)
    } else {
        render_field(
            label,
            &sanitize_multiline(&serde_json::to_string_pretty(value).unwrap_or_default()),
        )
    }
}

/// Render a `label` + `value` field in a property detail block. A single-line
/// value that fits sits inline, aligned to the [`PROPERTY_LABEL_WIDTH`] value
/// column (like `Name`/`Status`); a taller or wider value goes on the lines below
/// the label, indented. No trailing `:` — the column does the separating, matching
/// every other field.
fn render_field(label: &str, value: &str) -> String {
    if fits_inline(label, value) {
        format!("{label:<PROPERTY_LABEL_WIDTH$}{value}")
    } else {
        format!("{label}\n{}", indent_lines(value, "  "))
    }
}

/// Whether `value` can sit inline after `label` in the value column: it must be a
/// single line, the label must leave at least one space before the column, and the
/// whole line must fit (capped at 100 cols so piped output — where the width is
/// unbounded — still inlines only genuinely short values).
fn fits_inline(label: &str, value: &str) -> bool {
    !value.contains('\n')
        && label.chars().count() < PROPERTY_LABEL_WIDTH
        && PROPERTY_LABEL_WIDTH + value.chars().count() <= terminal_width().min(100)
}

/// Width of the label column in `render_property_detail` (`"Examples  "`).
const PROPERTY_LABEL_WIDTH: usize = 10;

/// Drop leading and trailing blank lines, keeping interior ones.
fn trim_blank_edges(lines: &[String]) -> &[String] {
    let start = lines.iter().position(|l| !l.is_empty()).unwrap_or(0);
    let end = lines
        .iter()
        .rposition(|l| !l.is_empty())
        .map_or(0, |i| i + 1);
    lines.get(start..end).unwrap_or(&[])
}

/// Return references to `events` ordered ascending by `moment.vtime`. The
/// sort is stable, so events with equal vtimes keep their incoming order.
fn sorted_by_vtime(events: &[Event]) -> Vec<&Event> {
    let mut sorted: Vec<&Event> = events.iter().collect();
    sorted.sort_by_key(|e| e.moment.vtime);
    sorted
}

fn is_failing(p: &Property) -> bool {
    matches!(p.status(), PropertyStatus::Failing)
}

/// The short status word for the table's STATUS column.
fn property_status_cell(status: &PropertyStatus) -> String {
    let word = match status {
        PropertyStatus::Passing => "pass".into(),
        PropertyStatus::Failing => "fail".into(),
        PropertyStatus::Pending => "pending".into(),
        PropertyStatus::Other(_) => status.to_string().into(),
    };
    style_property_status(status, word)
}

/// Order properties into display sections shared by the table and `--detail`
/// views: named groups containing a failing property first (then the rest,
/// alphabetical, ignoring case), with ungrouped properties in a final
/// "(ungrouped)" section. Within each section, failing entries sort first,
/// then by name, ignoring case.
///
/// Each section's heading is `Some(name)`, except the ungrouped section's, which
/// is `None` when there are no named groups to contrast it against — a lone
/// "(ungrouped)" heading over every property is just noise.
fn group_property_sections(properties: &[Property]) -> Vec<(Option<String>, Vec<&Property>)> {
    fn sort_section(props: &mut [&Property]) {
        props.sort_by(|a, b| {
            is_failing(b)
                .cmp(&is_failing(a))
                .then_with(|| cmp_names(property_display_name(a), property_display_name(b)))
        });
    }

    let mut grouped = std::collections::BTreeMap::<&str, Vec<&Property>>::new();
    let mut ungrouped: Vec<&Property> = Vec::new();
    for p in properties {
        match property_group(p) {
            Some(g) => grouped.entry(g).or_default().push(p),
            None => ungrouped.push(p),
        }
    }

    let mut named: Vec<(&str, Vec<&Property>)> = grouped.into_iter().collect();
    named.sort_by(|(a, aps), (b, bps)| {
        bps.iter()
            .any(|p| is_failing(p))
            .cmp(&aps.iter().any(|p| is_failing(p)))
            .then_with(|| cmp_names(a, b))
    });

    let mut sections: Vec<(Option<String>, Vec<&Property>)> = Vec::new();
    for (name, mut props) in named {
        sort_section(&mut props);
        sections.push((Some(name.to_string()), props));
    }
    if !ungrouped.is_empty() {
        sort_section(&mut ungrouped);
        // Only label the ungrouped section when named groups precede it; with no
        // named groups a "(ungrouped)" heading over everything carries no signal.
        let heading = (!sections.is_empty()).then(|| "(ungrouped)".to_string());
        sections.push((heading, ungrouped));
    }
    sections
}

fn render_properties_table(properties: &[Property]) -> String {
    // One table per group, like the report UI. The heading carries the group, so
    // NAME drops the group prefix.
    let width = terminal_width();
    // Right-align the counts so magnitudes line up. ID never shrinks, so a
    // user can copy it whole into `runs property`.
    let table = Table::builder()
        .column(Column::new("STATUS"))
        .column(Column::new("✓").align(Align::Right))
        .column(Column::new("✗").align(Align::Right))
        .column(Column::new("ID"))
        .column(Column::new("NAME").fit(Fit::wrap(20)));

    group_property_sections(properties)
        .iter()
        .map(|(title, props)| {
            let rows: Vec<Vec<String>> = props
                .iter()
                .map(|p| {
                    let (examples, counterexamples) = property_example_counts(p);
                    vec![
                        property_status_cell(p.status()),
                        format_count_si(examples),
                        format_count_si(counterexamples),
                        sanitize(p.id().unwrap_or_default()),
                        sanitize(property_display_name(p)),
                    ]
                })
                .collect();
            let table = table.render(rows, width);
            match title {
                Some(title) => format!("{}\n{}", sanitize(title), table),
                None => table,
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Prints nothing when `rows` is empty.
fn print_kv_block<'a>(
    title: &str,
    rows: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    let rows: Vec<_> = rows.into_iter().collect();
    if !rows.is_empty() {
        let block = render_kv(&rows, 0, terminal_width().saturating_sub(2));
        out!("\n{title}\n{}\n", indent_lines(&block, "  "))?;
    }
    Ok(())
}

fn print_run_detail(run: &RunDetail) -> Result<()> {
    // Bound once and reused for both the Failure Hash/VTime rows and the deferred
    // "view logs" hint below, so the two can't drift apart (a placeholder 0/0
    // moment is treated as no moment — see `RunDetail::real_failure_moment`).
    let failure = run.real_failure_moment();
    let mut rows: Vec<(&str, String)> = Vec::new();

    // Lead with the identifier; the other labels follow.
    rows.push(("Run ID", run.run_id.clone()));
    if let Some(name) = run.test_name() {
        rows.push(("Test Name", name.to_string()));
    }

    rows.push(("Status", run.status_label()));
    rows.push(("Created", format_timestamp_for_display(run.created_at)));

    if let Some(t) = run.started_at {
        rows.push(("Started", format_timestamp_for_display(t)));
    }
    if let Some(t) = run.completed_at {
        rows.push(("Completed", format_timestamp_for_display(t)));
    }

    // A run sized by compute hours can also record `antithesis.duration`,
    // which says nothing about its size, so the text output leaves it out.
    if let Some(hours) = run.max_compute_hours() {
        rows.push(("Max Compute Hours", hours.to_string()));
    } else if let Some(raw) = run.requested_duration() {
        rows.push(("Duration", format_minutes(raw)));
    }
    if let Some(raw) = run.setup_timeout() {
        rows.push(("Setup Timeout", format_minutes(raw)));
    }
    if let Some(started) = run.started_at
        && let Some(elapsed) =
            elapsed_duration(started, run.completed_at.unwrap_or_else(Timestamp::now))
    {
        rows.push(("Elapsed", elapsed.to_string()));
    }

    rows.push(("Launcher", run.launcher.clone()));
    if let Some(source) = run.source() {
        rows.push(("Source", source.to_string()));
    }

    if let Some(moment) = failure {
        // Hash before VTime to match the `runs logs <hash> <vtime>` argument
        // order, so the values read top-to-bottom in the order you paste them.
        rows.push(("Failure Hash", moment.input_hash.clone()));
        rows.push(("Failure VTime", moment.vtime.to_string()));
    }
    if let Some(reason) = &run.failure_reason {
        rows.push(("Failure Reason", reason.clone()));
    }

    if let Some(ref creator) = run.creator
        && let Some(ref name) = creator.name
    {
        rows.push(("Creator", name.clone()));
    }

    out!("{}", render_kv(&rows, 0, terminal_width()))?;

    // Each block aligns its own labels, so these rows do not widen the metadata
    // labels above.
    print_kv_block("Attributes", run.attrs())?;
    print_kv_block("Version Control", run.vcs())?;

    // The description can be an enormous multi-paragraph blob, so it goes as its
    // own block — wrapped to the terminal, with the label on its own line —
    // rather than as a metadata row that would otherwise bury Status/timestamps
    // below a wall of text. The leading blank line separates it from the block.
    if let Some(desc) = run.display_description() {
        let block = render_prose_block("Description", desc, ProseLayout::OwnLine);
        if !block.is_empty() {
            out!("\n{block}")?;
        }
    }

    // Hand the user the exact command to read logs at the failure moment.
    if let Some(moment) = failure {
        outln!(
            "\nview logs at the failure moment:\n  snouty runs logs {} {} {}",
            run.run_id,
            moment.input_hash,
            moment.vtime
        )?;
    }

    // A run lists the properties it has recorded so far, whatever its status. A
    // starting run has recorded none, and a debugging session lists none of its
    // own (observed on the antithesis-orbitinghail tenant, release 67.0).
    if run.status != RunStatus::Starting && run.launcher != crate::api::DEBUGGING_LAUNCHER {
        outln!(
            "\nsee property results:\n  snouty runs properties {}",
            run.run_id
        )?;
    }

    outln!(
        "\nview the run in your browser:\n  snouty runs show {} --web",
        run.run_id
    )?;
    Ok(())
}

/// `runs list --detail`: one aligned key-value block per run (no table),
/// separated by blank lines. Empty optional fields are omitted.
fn render_runs_detail(runs: &[RunSummary]) -> String {
    let blocks: Vec<String> = runs
        .iter()
        .map(|run| {
            let mut rows: Vec<(&str, String)> = vec![
                ("Run ID", run.run_id.clone()),
                ("Status", run.status.to_string()),
                ("Created", format_timestamp_for_display(run.created_at)),
                ("Launcher", run.launcher.clone()),
            ];
            if let Some(name) = run.test_name() {
                rows.push(("Test Name", name.to_string()));
            }

            // The description can be a multi-paragraph blob, so it wraps to the
            // terminal with a hanging indent under the value column (matching
            // `runs show`) instead of running off as one giant line.
            //
            // Every block reserves its label, present or not. A run that is
            // still `starting` carries no description, and sizing that block to
            // its own labels alone would make it narrower than its neighbours,
            // so the values would step in and out down the page.
            let description = run.display_description();
            let min_label_width = "Description".len();
            let label_width = rows
                .iter()
                .map(|(label, _)| label.len())
                .max()
                .unwrap_or(0)
                .max(min_label_width);

            let mut out = render_kv(&rows, min_label_width, terminal_width());
            if let Some(description) = description {
                out.push_str(&render_prose_block(
                    "Description",
                    description,
                    // The value column starts two spaces past the label column;
                    // floored at one so the body never vanishes on a tiny term.
                    ProseLayout::HangingIndent {
                        label_col: label_width + 2,
                        min_body_width: 1,
                    },
                ));
            }
            out
        })
        .collect();

    // Each block already ends in a newline; joining with "\n" inserts one blank
    // line between consecutive runs.
    blocks.join("\n")
}

/// The refusal for `--raw` without `--json`. Raw output is the server's
/// events as JSON lines; there is no raw text rendering to fall back to.
fn raw_requires_json_error() -> color_eyre::eyre::Report {
    user_error("--raw requires --json")
        .note("--raw prints the server's events untouched, one JSON object per line")
        .suggestion("add --json, or drop --raw for the rendered output")
}

async fn cmd_runs_stream(
    run_id: &str,
    property_ids: Vec<String>,
    settings: &Settings,
    OutputOptions { json, verbose }: OutputOptions,
) -> Result<()> {
    debug!("streaming status for run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let mut stream = open_run_stream(&api, run_id, &property_ids, READY_POLL).await?;
    // The stream is silent between events, so a spinner shows that it is
    // open. When stdout goes to a pipe, the next program writes to the same
    // terminal, and its output would mix with the spinner frames.
    let spinner = (stdio::stdout().is_terminal() && stdio::stderr().is_terminal())
        .then(|| spinner(format!("streaming run {run_id}")));
    // A script reads the current results once the stream is open, so it
    // misses no event (see the help). Without a spinner, this line says when.
    if spinner.is_none() {
        eprintln!("the stream of run {run_id} is open");
    }
    let mut denormalizer = run_stream::Denormalizer::default();
    let result = async {
        while let Some(line) = stream.try_next().await? {
            let record = run_stream::Record::parse(line)?;
            let finalized = matches!(record, run_stream::Record::Finalized);
            let mut text = String::new();
            for line in denormalizer.lines(record, run_id) {
                let line = if json { line.json().to_string() } else { line.render() };
                text.push_str(&line);
                text.push('\n');
            }
            // One write per notification, so the spinner redraws once.
            let write = || stdio::stdout().lock().write_all(text.as_bytes());
            match &spinner {
                Some(spinner) => spinner.suspend(write)?,
                None => write()?,
            }
            if finalized {
                return Ok(());
            }
        }
        // Without RUN_FINALIZED, the run can still change.
        Err(eyre!("the stream ended before the run was final")
            .note("later events are missing")
            .suggestion(format!(
                "read the current results with `snouty runs properties {run_id}`, or stream again with `snouty runs stream {run_id}`"
            )))
    }
    .await;
    if let Some(spinner) = spinner {
        spinner.finish_and_clear();
    }
    result
}

/// `runs stream`. The server answers 404 until the run's stream opens,
/// minutes after the run reports that it is ready (observed on the
/// antithesis-orbitinghail tenant, release 65.3: ready at 73 s, stream at
/// 241 s). A tenant before release 65.3 has no stream route and answers 404
/// for every run; the run ID names the release that created the run.
const STREAM_RETRY: RetryPolicy = RetryPolicy {
    needs: Needs::Live,
    waiting: "waiting for the run's stream to open",
    decide: |run, err| {
        RetryDecision::retry_if(
            api_error_status(err) == Some(404) && run.created_on_or_after(MIN_STREAM_RELEASE),
        )
    },
};

/// Open the run's status stream, and wait while the run has none yet.
async fn open_run_stream(
    api: &AntithesisApi,
    run_id: &str,
    property_ids: &[String],
    poll: Duration,
) -> Result<JsonStream> {
    ready::send_when_ready(
        api,
        run_id,
        poll,
        STREAM_RETRY,
        || api.stream_run_status(run_id, property_ids),
        explain_stream_error,
    )
    .await
}

/// Annotate a stream error for `run`: a 404 from a run that will never have
/// a stream.
fn explain_stream_error(
    run: &RunDetail,
    err: color_eyre::eyre::Report,
) -> color_eyre::eyre::Report {
    if api_error_status(&err) != Some(404) {
        return err;
    }
    let run_id = &run.run_id;
    if !run.created_on_or_after(MIN_STREAM_RELEASE) {
        let (major, minor) = MIN_STREAM_RELEASE;
        user_error(format!("run {run_id} has no status stream")).note(format!(
            "streaming needs a run created on release {major}.{minor} or later"
        ))
    } else if run.status.is_terminal() {
        user_error(format!(
            "run {run_id} has finished, and has no status stream"
        ))
        .suggestion(format!(
            "read the results with `snouty runs properties {run_id}`"
        ))
    } else {
        err
    }
}

async fn cmd_runs_build_logs(
    run_id: &str,
    settings: &Settings,
    verbose: bool,
    mode: EventOutput,
) -> Result<()> {
    debug!("streaming build logs for run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let stream = match api.get_run_build_logs(run_id).await {
        Ok(stream) => stream.untag(),
        Err(err) => return Err(explain_run_scoped_error(&api, run_id, err).await),
    };
    let lines = event_search::render_event_stream(stream, mode);
    print_event_lines(lines, mode, "No build logs for this run.", None).await
}

async fn cmd_runs_search(
    args: RunsSearchArgs,
    settings: &Settings,
    verbose: bool,
    mode: EventOutput,
) -> Result<()> {
    debug!("querying events for run: {}", args.run_id);

    let api = AntithesisApi::new(settings, verbose)?;
    if args.check {
        return event_search::check_query(&api, &args.run_id, &args.query, mode.json()).await;
    }
    if args.count {
        return event_search::count_query(&api, &args.run_id, &args.query, mode.json()).await;
    }
    // `--follow` with no limit is the one unbounded case: the caller asked to
    // watch an in-progress run, so the stream stays open.
    let limit = match (args.follow, args.limit) {
        (true, None) => None,
        (_, limit) => Some(limit.unwrap_or(SearchLimit::DEFAULT).into()),
    };
    let search = SearchMode::Query {
        stream: args.follow,
        limit,
    };
    let stream = event_search::search_when_ready(&api, &args.run_id, READY_POLL, || {
        api.search_run_events_query(&args.run_id, &args.query, search)
    })
    .await?;
    let lines = event_search::render_event_stream(stream, mode);
    print_event_lines(lines, mode, "No events matched the query.", limit).await
}

async fn cmd_runs_events(
    run_id: &str,
    matches: &[String],
    limit: NonZeroU64,
    settings: &Settings,
    verbose: bool,
    mode: EventOutput,
) -> Result<()> {
    debug!("searching events for run: {run_id}");

    if matches.is_empty() {
        return Err(user_error("no search term given")
            .suggestion("pass at least one needle via `-m/--match` or as a positional argument"));
    }
    // An empty needle matches every event (`contains("")` is always true),
    // which would silently disable filtering, so reject it rather than dump
    // the whole stream as if no filter were given.
    if matches.iter().any(String::is_empty) {
        return Err(user_error("empty search term")
            .suggestion("each `-m/--match` needle must be a non-empty substring"));
    }

    let api = AntithesisApi::new(settings, verbose)?;
    let search = SearchMode::Query {
        stream: false,
        limit: Some(limit),
    };
    let query = event_set_dsl::substring_filter(matches);
    let stream = event_search::search_when_ready(&api, run_id, READY_POLL, || {
        api.search_run_events_query(run_id, &query, search)
    })
    .await?;
    let lines = event_search::render_event_stream(stream, mode);
    print_event_lines(
        lines,
        mode,
        &format!("No events matched \"{}\".", matches.join(" ")),
        Some(limit),
    )
    .await
}

async fn cmd_runs_logs(
    run_id: &str,
    moment: Moment,
    begin_vtime: Option<VTime>,
    settings: &Settings,
    verbose: bool,
    mode: EventOutput,
) -> Result<()> {
    debug!("streaming logs for run: {run_id}");

    let api = AntithesisApi::new(settings, verbose)?;
    let stream = match api.get_run_logs(run_id, moment, begin_vtime).await {
        Ok(stream) => stream.untag(),
        Err(err) => return Err(explain_logs_error(&api, run_id, err).await),
    };
    // A moment with no logs (e.g. a manually-supplied 0/0 placeholder)
    // yields an empty stream; the pipeline says so in text mode rather
    // than printing nothing.
    let lines = event_search::render_event_stream(stream, mode);
    print_event_lines(lines, mode, "No log lines at this moment.", None).await
}

/// The script's stdout is `info`, and its stderr is `error`.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExecStream {
    Info,
    Error,
}

/// The terminal record of a successful stream.
///
/// Hand-written rather than the generated `CommandTerminationResult`: that
/// type is an untagged enum whose variants progenitor names `Variant0/1`,
/// which reads far worse at the match sites than the named variants here.
#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ExecResult {
    Exited {
        exit_code: Option<i64>,
        end_moment: Moment,
    },
    /// `last_moment` is not read: the spec marks it informational, so nothing
    /// chains from it.
    TimedOut,
}

/// A rewarm progress record. The server sends these before the command's
/// output, and the last one is at 100 (observed on orbitinghail, release
/// 64.0, 2026-10-07).
#[derive(Debug, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum ExecProgress {
    Rewarming { percent_complete: u8 },
}

/// How a command shows progress on stderr.
enum ProgressMode {
    /// A redrawn bar or spinner, on a terminal.
    Redraw,
    /// A line for each step, off a terminal, because a redrawn bar garbles a
    /// log.
    Lines,
    /// Nothing, in an MCP tool call.
    Hidden,
}

impl ProgressMode {
    fn of_stderr() -> Self {
        if crate::mcp::in_tool_call() {
            Self::Hidden
        } else if stdio::stderr().is_terminal() {
            Self::Redraw
        } else {
            Self::Lines
        }
    }
}

/// Shows rewarm progress on stderr, to keep stdout for the script's output.
enum RewarmDisplay {
    Hidden,
    Bar(ProgressBar),
    /// The last percentage printed. The server repeats a percentage across
    /// many records, and a line for each floods the log.
    Lines(Option<u8>),
}

impl Default for RewarmDisplay {
    fn default() -> Self {
        match ProgressMode::of_stderr() {
            ProgressMode::Hidden => return Self::Hidden,
            ProgressMode::Lines => return Self::Lines(None),
            ProgressMode::Redraw => {}
        }
        let style = ProgressStyle::with_template("rewarming moment [{bar:40}] {pos}%")
            .expect("the template is valid")
            .progress_chars("=> ");
        Self::Bar(ProgressBar::new(100).with_style(style))
    }
}

impl Drop for RewarmDisplay {
    /// A rewarm that stops early leaves its bar at the last percentage. The
    /// newline puts the next error on a line of its own.
    fn drop(&mut self) {
        if let Self::Bar(bar) = self
            && !bar.is_finished()
        {
            bar.abandon();
            eprintln!();
        }
    }
}

impl RewarmDisplay {
    fn show(&mut self, percent_complete: u8) {
        match self {
            Self::Hidden => {}
            Self::Bar(bar) => {
                bar.set_position(percent_complete.into());
                // A finished bar keeps the cursor on its line, so clear the
                // bar and print a line of its own.
                if percent_complete >= 100 {
                    bar.finish_and_clear();
                    eprintln!("rewarming moment: done");
                }
            }
            Self::Lines(last) => {
                if *last != Some(percent_complete) {
                    *last = Some(percent_complete);
                    eprintln!("rewarming moment: {percent_complete}%");
                }
            }
        }
    }
}

/// A spinner on stderr that shows `message` and the time since it started.
fn spinner(message: impl Into<std::borrow::Cow<'static, str>>) -> ProgressBar {
    let style =
        ProgressStyle::with_template("{spinner} {msg} ({elapsed})").expect("the template is valid");
    let spinner = ProgressBar::new_spinner()
        .with_style(style)
        .with_message(message);
    spinner.enable_steady_tick(Duration::from_millis(120));
    spinner
}

/// What a command shows on stderr while it waits: a spinner on a terminal,
/// else a line at once and a line each whole minute.
enum ReadyDisplay {
    Hidden,
    Spinner(ProgressBar),
    Lines {
        waiting: &'static str,
        start: Instant,
        /// The whole minutes waited at the last line.
        last_minutes: Option<u64>,
    },
}

impl ReadyDisplay {
    fn new(waiting: &'static str) -> Self {
        match ProgressMode::of_stderr() {
            ProgressMode::Hidden => Self::Hidden,
            ProgressMode::Lines => Self::Lines {
                waiting,
                start: Instant::now(),
                last_minutes: None,
            },
            ProgressMode::Redraw => Self::Spinner(spinner(waiting)),
        }
    }

    fn show(&mut self) {
        if let Self::Lines {
            waiting,
            start,
            last_minutes,
        } = self
        {
            let waited = start.elapsed().as_secs();
            let minutes = waited / 60;
            if last_minutes.is_none_or(|last| minutes > last) {
                let waited = HumanDuration::from_seconds(waited);
                eprintln!("{waiting} ({waited})");
                *last_minutes = Some(minutes);
            }
        }
    }

    /// End the display. A run that stopped instead of becoming ready gets no
    /// line: the error that follows names its status.
    fn finish(self, run: &RunDetail) {
        self.clear();
        if run.is_ready() && !matches!(self, Self::Hidden) {
            eprintln!("run {} is ready", run.run_id);
        }
    }

    /// End the display, and print nothing.
    fn clear(&self) {
        if let Self::Spinner(spinner) = self {
            spinner.finish_and_clear();
        }
    }
}

impl Drop for ReadyDisplay {
    /// A wait that fails leaves its spinner on the line. The newline puts the
    /// error on a line of its own.
    fn drop(&mut self) {
        if let Self::Spinner(spinner) = self
            && !spinner.is_finished()
        {
            spinner.abandon();
            eprintln!();
        }
    }
}

/// The markers in a 400's message that the moment is cold and no source was
/// given, as observed on orbitinghail:
///
/// - Release 64.0, any run: `Moment not warm and no provided source_run_id or
///   source_session_id. …`, then `Moment not warm in the live run and no
///   source_run_id provided.` from 2026-10-07.
/// - Release 66.0, a test run: `The requested moment is unavailable in this
///   run. Provide source_run_id or source_session_id to restore it.`
/// - Release 66.0, a debugging session: `The requested moment is not valid in
///   the original run.` A debugging session rewarms a moment of the run it
///   was launched from, so only a moment of another run gets this answer.
const MOMENT_NOT_WARM: [&str; 3] = [
    "Moment not warm",
    "moment is unavailable in this run",
    "moment is not valid in the original run",
];

/// Why the server rejected a `runs exec` request in a live run.
enum ExecRejection {
    MissingSource,
    ColdMoment,
    /// The moment's run is on a different performance tier than the live run.
    TierMismatch,
    /// A rewarm did not finish, or the source is not the moment's run.
    BadRewarm,
}

/// Explain a failed `runs exec` request in `run`, which is ready or
/// complete. `input_hash` names the request's moment, `debug_command` starts
/// a debugging session at that moment, and `rewarm` is the rewarm source, if
/// one was given.
///
/// A run that has stopped cannot accept a command: on orbitinghail (release
/// 65.0), a completed test run answers 400 `Run <id> has ended. Commands
/// require an active run.` In a live run, the server's responses on
/// orbitinghail mean:
///
/// - 404 `Resource not found`: the source session (release 67.0), or any
///   source (release 64.0), does not exist.
/// - 400 `Source run '<id>' does not exist.` (release 67.0): the source run
///   does not exist.
/// - A 400 that `MOMENT_NOT_WARM` matches: the moment is cold and there is
///   no source.
/// - 400 `Bad request: The performance tier does not match between the
///   current run and the moment that we are attempting to re-materialize. …`
///   (release 69.0): the source run is on another tier. A debugging session
///   is on the tier of the run it was launched from, whatever its own
///   `antithesis.performance_tier` parameter says.
/// - Any other 400 (release 64.0): a rewarm did not finish, or the source is
///   not the moment's run.
fn explain_exec_error(
    run: &RunDetail,
    input_hash: &str,
    debug_command: &str,
    rewarm: Option<&RewarmSource>,
    err: color_eyre::eyre::Report,
) -> color_eyre::eyre::Report {
    let Some(status) = api_error_status(&err) else {
        return err;
    };
    let run_id = &run.run_id;
    if run.status.is_terminal() && status == 400 {
        return user_error(format!(
            "run {run_id} is {}, and `runs exec` needs a run that is in progress",
            run.status
        ))
        .suggestion(format!(
            "start a debugging session at this moment with:\n{}",
            indent_lines(debug_command, "  ")
        ));
    }
    let message = api_error_message(&err).unwrap_or_default();
    let rejection = match status {
        404 => ExecRejection::MissingSource,
        400 if message.contains("Source run '") => ExecRejection::MissingSource,
        400 if message.contains("performance tier does not match") => {
            ExecRejection::TierMismatch
        }
        400 if MOMENT_NOT_WARM
            .iter()
            .any(|marker| message.contains(marker)) =>
        {
            ExecRejection::ColdMoment
        }
        400 => ExecRejection::BadRewarm,
        _ => return err,
    };
    match (rejection, rewarm) {
        (ExecRejection::MissingSource, Some(source)) => {
            user_error(format!("source {source} does not exist")).suggestion(format!(
                "check that {} names an existing source",
                rewarm_flag(source)
            ))
        }
        (ExecRejection::ColdMoment, None) => {
            user_error(format!("moment {input_hash} is not loaded in run {run_id}"))
                .suggestion("use --source-run-id to load a moment from a different run")
        }
        (ExecRejection::ColdMoment, Some(source)) => user_error(format!(
            "snouty could not load moment {input_hash} from {source}"
        ))
        .suggestion(format!(
            "check that {} names the run the moment comes from",
            rewarm_flag(source)
        )),
        (ExecRejection::TierMismatch, Some(source)) => user_error(format!(
            "{source} is on a different performance tier than run {run_id}"
        ))
        .suggestion(format!(
            "start a debugging session at this moment with:\n{}",
            indent_lines(debug_command, "  ")
        )),
        // Any other 400: the server's text is the only detail, so the error
        // keeps it.
        (ExecRejection::BadRewarm, Some(source)) => err.suggestion(format!(
            "check that {} names the run the moment comes from",
            rewarm_flag(source)
        )),
        _ => err,
    }
}

/// The `runs exec` flag that names `source`.
fn rewarm_flag(source: &RewarmSource) -> &'static str {
    match source {
        RewarmSource::Run(_) => "--source-run-id",
        RewarmSource::Session(_) => "--source-session-id",
    }
}

/// Show one event of a `runs exec` stream. Without --events, snouty's stdout
/// carries only output text, so `runs exec ... | jq` composes. The server is
/// still in flux, so an unknown or missing stream is stdout. TODO: treat an
/// unknown stream as an error once the execute-command stream settles.
fn render_exec_event(
    entry: &Value,
    json: bool,
    renderer: Option<&mut EventStreamRenderer>,
) -> Result<()> {
    if json {
        outln!("{entry}")?;
    } else if let Some(renderer) = renderer {
        outln!("{}", renderer.render_entry(entry))?;
    } else if let Some(text) = entry["output_text"].as_str() {
        let text = normalize_terminal_text(text);
        match ExecStream::deserialize(&entry["source"]["stream"]) {
            Ok(ExecStream::Error) => eprintln!("{text}"),
            Ok(ExecStream::Info) | Err(_) => outln!("{text}")?,
        }
    } else {
        eprintln!("{entry}");
    }
    Ok(())
}

/// Cap on a script read from stdin. Far more than any hand-written bash
/// script needs, and small enough that `snouty runs exec ... < /dev/urandom`
/// fails with a message instead of consuming memory until the OOM killer
/// steps in.
const MAX_SCRIPT_BYTES: u64 = 2 * 1024 * 1024;

/// The script to execute: the SCRIPT argument, or stdin when it is omitted.
/// An empty script is rejected before any API call.
fn resolve_exec_script(arg: Option<String>) -> Result<String> {
    let stdin = std::io::stdin();
    let script = match arg {
        Some(script) => script,
        None => read_script_from_stdin(&stdin, stdin.is_terminal())?,
    };
    // One rule for both sources: a blank script is no script.
    if script.trim().is_empty() {
        return Err(no_script_error());
    }
    Ok(script)
}

fn no_script_error() -> color_eyre::eyre::Report {
    user_error("no script provided")
        .suggestion("pass the script as an argument, or pipe it on stdin")
}

/// Read a script from `input`, refusing to read at all from an interactive
/// terminal: with SCRIPT omitted, a bare `runs exec RUN HASH VTIME` at a
/// prompt would otherwise hang with no indication it wants input. A pipe, a
/// redirect, and a heredoc are all non-interactive, so every scripted way of
/// supplying a script still works.
///
/// Returns the text as read. Whether a blank script counts as no script is
/// [`resolve_exec_script`]'s rule, since it holds for the argument too.
fn read_script_from_stdin(input: impl Read, interactive: bool) -> Result<String> {
    if interactive {
        return Err(no_script_error());
    }
    // Read one byte past the cap so an over-long script is detected rather
    // than silently truncated into a script that means something else.
    //
    // Bytes, not text, and the size is checked before the UTF-8 conversion:
    // reading straight into a `String` would validate the whole capped buffer
    // first, so an over-long script whose cap boundary splits a multi-byte
    // character would fail as invalid UTF-8 and never mention its size.
    let mut buf = Vec::new();
    input
        .take(MAX_SCRIPT_BYTES + 1)
        .read_to_end(&mut buf)
        .wrap_err("failed to read the script from stdin")?;
    if buf.len() as u64 > MAX_SCRIPT_BYTES {
        return Err(user_error(format!(
            "the script on stdin is larger than the {} MiB limit",
            MAX_SCRIPT_BYTES / (1024 * 1024)
        ))
        .note("`runs exec` sends the whole script in one request body"));
    }
    String::from_utf8(buf).map_err(|_| user_error("the script on stdin is not valid UTF-8"))
}

async fn cmd_runs_exec(
    run_id: &str,
    exec: ExecRequest,
    settings: &Settings,
    verbose: bool,
    mode: EventOutput,
) -> Result<()> {
    debug!("executing command in run: {run_id}");
    let api = AntithesisApi::new(settings, verbose)?;
    exec_when_ready(&api, run_id, exec, READY_POLL, mode).await
}

/// How often a command polls a run that is not ready, or retries a request
/// the run does not serve yet.
/// A debugging session becomes ready minutes after it starts, so a one-minute
/// poll (the `runs wait` floor) could delay the command by most of a minute.
const READY_POLL: Duration = Duration::from_secs(10);

/// `runs exec`. On orbitinghail (release 67.0), a run that reports the
/// `Ready` sub-status can still answer 400 `Run <id> is not ready yet. Try
/// again shortly.` for a few minutes.
const EXEC_RETRY: RetryPolicy = RetryPolicy {
    needs: Needs::Ready,
    waiting: "waiting for the run to accept commands",
    decide: |run, err| {
        let not_ready = format!("Run {} is not ready yet", run.run_id);
        RetryDecision::retry_if(
            api_error_status(err) == Some(400)
                && api_error_message(err).is_some_and(|m| m.contains(&not_ready)),
        )
    },
};

/// Wait until the run is ready or complete, and until the server accepts the
/// command, then execute. The wait has no time limit. A complete run executes
/// at once, and the server answers with an error.
async fn exec_when_ready(
    api: &AntithesisApi,
    run_id: &str,
    exec: ExecRequest,
    poll: Duration,
    mode: EventOutput,
) -> Result<()> {
    let timeout = exec.timeout;
    let (json, detail) = match mode {
        EventOutput::Json { .. } => (true, false),
        EventOutput::Text { detail } => (false, detail),
    };
    let mut renderer =
        matches!(exec.output, ExecOutput::Events { .. }).then(|| EventStreamRenderer::new(detail));
    // A cold moment is in its rewarm source, not in RUN_ID, so a debugging
    // session at that moment starts from the source.
    let (target_flag, target) = match &exec.rewarm {
        Some(RewarmSource::Run(id)) => ("--run-id", id.as_str()),
        Some(RewarmSource::Session(id)) => ("--session-id", id.as_str()),
        None => ("--run-id", run_id),
    };
    let debug_command = shell_command(
        "snouty debug",
        &[
            (target_flag, target),
            ("--input-hash", &exec.moment.input_hash),
            ("--vtime", &exec.moment.vtime.to_string()),
        ],
    );
    let stream = ready::send_when_ready(
        api,
        run_id,
        poll,
        EXEC_RETRY,
        || api.execute_command(run_id, exec.clone()),
        |run, err| {
            explain_exec_error(
                run,
                &exec.moment.input_hash,
                &debug_command,
                exec.rewarm.as_ref(),
                err,
            )
        },
    )
    .await?;

    // Only the last line can be the terminal result. A line that parses as
    // one is held until the next line arrives, and is shown as an event if one
    // does. Every other line is shown as it arrives.
    let mut held: Option<(Value, ExecResult)> = None;
    let mut rewarm: Option<RewarmDisplay> = None;
    let mut lines = event_lines(stream);
    while let Some(mut entry) = lines.try_next().await? {
        if let Some((line, _)) = held.take() {
            render_exec_event(&line, json, renderer.as_mut())?;
        }
        if !json
            && let Ok(ExecProgress::Rewarming { percent_complete }) =
                ExecProgress::deserialize(&entry)
        {
            rewarm.get_or_insert_default().show(percent_complete);
            continue;
        }
        // Any other line ends the rewarm display before that line prints.
        rewarm = None;
        match ExecResult::deserialize(&entry) {
            Ok(result) => {
                // The stream normalized `moment.vtime`; the terminal result
                // carries its moment under `end_moment` or `last_moment`.
                normalize_vtime_field(&mut entry, "end_moment");
                normalize_vtime_field(&mut entry, "last_moment");
                held = Some((entry, result));
            }
            Err(_) => render_exec_event(&entry, json, renderer.as_mut())?,
        }
    }
    // Without --json, the trailer and the exit code below show the result.
    if json && let Some((line, _)) = &held {
        outln!("{line}")?;
    }
    let terminal = held.map(|(_, result)| result);

    match terminal {
        Some(ExecResult::Exited {
            exit_code,
            end_moment,
            ..
        }) => {
            // The trailer documents where the branch's timeline ended — the
            // moment to chain a follow-up command from, in the positional
            // order `runs exec` takes it (VTime's Display is exact, so it
            // pastes back unchanged). --json carries it in the exited result.
            if !json {
                eprintln!("end moment: {} {}", end_moment.input_hash, end_moment.vtime);
            }
            match exit_code {
                Some(0) => Ok(()),
                Some(code) => Err(user_error(format!("command exited with code {code}"))),
                None => Err(user_error("command exited without reporting an exit code")),
            }
        }
        Some(ExecResult::TimedOut) => {
            let err = match timeout {
                Some(timeout) => user_error(format!(
                    "command timed out after {}",
                    HumanDuration::from_seconds(timeout.as_secs())
                )),
                None => user_error("command timed out after the server's default timeout")
                    .suggestion("set a longer timeout with --timeout"),
            };
            Err(err)
        }
        // Exit 0 must mean "the script ran and exited 0", so a stream that
        // ends without a terminal result — truncation — is a failure.
        None => Err(eyre!("stream ended before the command reported completion")
            .note("the command may still have run; output above may be incomplete")),
    }
}

/// Convert the vtime under an NDJSON entry's `key` (`moment` for a log/event
/// record, `end_moment` or `last_moment` for an execute-command result) from
/// the server's seconds string to an exact JSON number in place — the only
/// processing snouty does to a vtime (see [`VTime`]). Returns the vtime, or
/// `None` (entry untouched) when there's no parseable one.
fn normalize_vtime_field(entry: &mut Value, key: &str) -> Option<VTime> {
    let vtime = VTime::from_json(&entry[key]["vtime"])?;
    entry[key]["vtime"] = json!(vtime);
    Some(vtime)
}

/// Extract the message from a `Stream_Error` record, the shape every
/// streaming endpoint (logs, events, build logs, run status) uses to report a
/// server-side failure that happens after the `200 OK` is already committed:
/// `{"error": "..."}` as its own NDJSON line, usually ending the stream.
///
/// Such a line is an out-of-band failure signal, not data — rendered as a
/// record it would print as a blank log line or be dropped by the events
/// needle filter, and the command would exit 0 over a truncated stream. The
/// streaming helpers below turn it into the command's failure instead.
///
/// A *data* record can legitimately carry a top-level `error` field of its
/// own (an event's payload is arbitrary workload JSON), but data records
/// always carry their schema's required envelope — `moment` for log/event
/// records, `timestamp` for build log lines, `type` for run status
/// notifications, and `module_id`, `address` and `function` together for
/// coverage locations — which `Stream_Error` never has, so the envelope's
/// absence disambiguates.
fn stream_error_message(entry: &Value) -> Option<&str> {
    let obj = entry.as_object()?;
    let location = ["module_id", "address", "function"]
        .iter()
        .all(|key| obj.contains_key(*key));
    if location
        || ["moment", "timestamp", "type"]
            .iter()
            .any(|key| obj.contains_key(*key))
    {
        return None;
    }
    obj.get("error")?.as_str()
}

/// The failure a `Stream_Error` line becomes.
fn mid_stream_error(message: &str) -> color_eyre::eyre::Report {
    eyre!("the server reported an error mid-stream: {message}")
        .note("output produced before the error may be incomplete")
}

/// Event lines ready to consume: a `Stream_Error` line fails the stream, and
/// `moment.vtime` normalized to an exact JSON number. Commands whose
/// contract is *raw* output use [`raw_lines`] instead — normalization is not
/// their happy case.
fn event_lines(stream: JsonStream) -> impl futures_util::Stream<Item = Result<Value>> + Unpin {
    use futures_util::StreamExt;
    stream.map(|line| {
        let mut value = line?;
        if let Some(message) = stream_error_message(&value) {
            return Err(mid_stream_error(message));
        }
        normalize_vtime_field(&mut value, "moment");
        Ok(value)
    })
}

/// Raw lines: each parsed value serialized back out unmodified (no vtime
/// normalization — `serde_json`'s `float_roundtrip` keeps the round-trip
/// faithful). A `Stream_Error` record still fails the command: it is the
/// server aborting the stream, so even raw modes must not present it (and
/// whatever follows it never arrives) as data.
fn raw_lines(stream: JsonStream) -> impl futures_util::Stream<Item = Result<String>> + Unpin {
    use futures_util::StreamExt;
    stream.map(|line| {
        let value = line?;
        if let Some(message) = stream_error_message(&value) {
            return Err(mid_stream_error(message));
        }
        Ok(value.to_string())
    })
}

struct FaultAnnotator {
    active_fault_windows: ActiveFaultWindows,
    active_faults: Value,
}

/// Not derived: an entry gets `active_faults` attached before any fault event
/// arrives, and that must render as `{}` — `Value::default()` is `null`.
impl Default for FaultAnnotator {
    fn default() -> Self {
        FaultAnnotator {
            active_fault_windows: ActiveFaultWindows::default(),
            active_faults: json!({}),
        }
    }
}

impl FaultAnnotator {
    /// Annotate one parsed log entry in place: advance the fault windows
    /// using the entry's vtime, strip ANSI from `output_text`, and attach the
    /// current `active_faults`.
    fn annotate(&mut self, entry: &mut Value) {
        let mut update_faults = false;

        // The fault-window math runs directly in seconds. Entries without a
        // vtime fall back to zero, which never expires a window (expiry is
        // strict less-than).
        let latest_vtime = VTime::from_json(&entry["moment"]["vtime"]).unwrap_or(VTime::ZERO);
        let fault_name = entry["fault"]["name"].as_str();
        let is_fault_injector = entry["source"]["name"]
            .as_str()
            .is_some_and(|source| source.eq("fault_injector"));

        // Clear network and node faults if the fault injector was paused
        if is_fault_injector
            && entry["info"]["message"]
                .as_str()
                .is_some_and(|message| message.eq("status"))
            && entry["info"]["details"]["paused"]
                .as_bool()
                .unwrap_or(false)
        {
            update_faults = self.active_fault_windows.clear_network_faults() || update_faults;
            update_faults = self.active_fault_windows.clear_node_faults() || update_faults;
        }

        // Clear network faults if the network was restored
        if is_fault_injector && fault_name.is_some_and(|n| n.eq("restore")) {
            update_faults = self.active_fault_windows.clear_network_faults() || update_faults;
        }

        // Clear any expired faults
        update_faults =
            self.active_fault_windows.clear_expired_faults(latest_vtime) || update_faults;

        if is_fault_injector && let Some(fault_name) = fault_name {
            let max_duration = json_f64(&entry["fault"]["max_duration"]).filter(|d| *d > 0.0);
            let end_vtime = max_duration.map(|duration| latest_vtime.plus_seconds(duration));
            let fault_type = entry["fault"]["type"].as_str().unwrap_or("");

            if let Some(target) = entry["fault"]["affected_nodes"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|first| first.as_str())
            {
                if fault_name.eq("partition") || fault_name.eq("clog") {
                    update_faults = self.active_fault_windows.add_network_fault(
                        fault_name.to_string(),
                        FaultWindowBounds {
                            start_vtime: latest_vtime,
                            end_vtime,
                        },
                    ) || update_faults;
                }

                if fault_type.eq("node") && (fault_name.eq("pause") || fault_name.eq("throttle")) {
                    update_faults = self.active_fault_windows.add_node_fault(
                        fault_name.to_string(),
                        target.to_string(),
                        FaultWindowBounds {
                            start_vtime: latest_vtime,
                            end_vtime,
                        },
                    ) || update_faults;
                }
            }

            if fault_name.eq("skip")
                && fault_type.eq("clock")
                && let Some(offset) = json_f64(&entry["fault"]["details"]["offset"])
            {
                update_faults = self.active_fault_windows.add_clock_fault(
                    offset,
                    FaultWindowBounds {
                        start_vtime: latest_vtime,
                        end_vtime,
                    },
                ) || update_faults;
            }
        }

        if update_faults {
            self.active_faults = self.active_fault_windows.to_json();
        }

        if let Some(output_text) = entry["output_text"].as_str() {
            entry["output_text"] = Value::String(strip_ansi(output_text).into_owned());
        }

        entry["active_faults"] = self.active_faults.clone();
    }
}

/// A numeric fault field in either wire form the injector uses: a JSON
/// number, or a stringified number (seen live on `max_duration`). A window
/// built from `as_f64()` alone never expires when the duration arrives as a
/// string.
fn json_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

#[derive(Clone, Copy)]
struct FaultWindowBounds {
    start_vtime: VTime,
    end_vtime: Option<VTime>,
}

impl FaultWindowBounds {
    fn is_expired(&self, latest_vtime: VTime) -> bool {
        self.end_vtime.is_some_and(|expiry| expiry < latest_vtime)
    }
}

#[derive(Default)]
struct ActiveFaultWindows {
    network: IndexMap<String, FaultWindowBounds>,
    node: IndexMap<String, IndexMap<String, FaultWindowBounds>>,
    // The offset is a duration (seconds added to the clock), not a vtime.
    clock: Vec<(f64, FaultWindowBounds)>,
}

impl ActiveFaultWindows {
    fn clear_network_faults(&mut self) -> bool {
        let did_something = !self.network.is_empty();
        self.network.clear();
        did_something
    }

    fn clear_node_faults(&mut self) -> bool {
        let did_something = !self.node.is_empty();
        self.node.clear();
        did_something
    }

    fn clear_expired_faults(&mut self, latest_vtime: VTime) -> bool {
        let mut did_something;

        let clock_faults_length = self.clock.len();
        self.clock.retain(|fault| !fault.1.is_expired(latest_vtime));
        did_something = self.clock.len() != clock_faults_length;

        for _ in self
            .network
            .extract_if(.., |_k, window| window.is_expired(latest_vtime))
        {
            did_something = true;
        }

        let mut dropped_categories_of_node_faults = false;
        for _ in self.node.extract_if(.., |_k, windows_by_container| {
            for _ in
                windows_by_container.extract_if(.., |_c, window| window.is_expired(latest_vtime))
            {
                did_something = true;
            }

            windows_by_container.is_empty()
        }) {
            dropped_categories_of_node_faults = true;
        }
        did_something = did_something || dropped_categories_of_node_faults;

        did_something
    }

    fn add_network_fault(&mut self, name: String, window: FaultWindowBounds) -> bool {
        match self.network.entry(name) {
            Entry::Vacant(entry) => {
                entry.insert(window);
                true
            }
            Entry::Occupied(mut entry) => {
                if let Some(updated) = merge_fault_windows(entry.get(), window) {
                    entry.insert(updated);
                    return true;
                }

                false
            }
        }
    }

    fn add_node_fault(
        &mut self,
        name: String,
        container_name: String,
        window: FaultWindowBounds,
    ) -> bool {
        match self.node.entry(name) {
            Entry::Vacant(entry) => {
                let mut by_container_name_map = IndexMap::new();
                by_container_name_map.insert(container_name, window);
                entry.insert(by_container_name_map);
                true
            }
            Entry::Occupied(mut container_name_to_window_map) => {
                match container_name_to_window_map.get_mut().entry(container_name) {
                    Entry::Vacant(entry) => {
                        entry.insert(window);
                        true
                    }
                    Entry::Occupied(mut entry) => {
                        if let Some(updated) = merge_fault_windows(entry.get(), window) {
                            entry.insert(updated);
                            return true;
                        }

                        false
                    }
                }
            }
        }
    }

    fn add_clock_fault(&mut self, offset: f64, window: FaultWindowBounds) -> bool {
        self.clock.push((offset, window));
        true
    }

    fn to_json(&self) -> Value {
        let mut result = Map::new();

        for entry in &self.network {
            result.insert(
                format!("network_{}", entry.0),
                json!({"vtime": entry.1.start_vtime}),
            );
        }

        for entry in &self.node {
            let mut node_fault_starts_by_container = Map::new();
            for entry in entry.1 {
                node_fault_starts_by_container.insert(entry.0.clone(), json!(entry.1.start_vtime));
            }

            result.insert(
                format!("node_{}", entry.0),
                Value::Object(node_fault_starts_by_container),
            );
        }

        if !&self.clock.is_empty() {
            let mut offset_sum = 0f64;
            let mut max_clock_fault_start = VTime::ZERO;

            for entry in &self.clock {
                offset_sum += entry.0;
                max_clock_fault_start = max_clock_fault_start.max(entry.1.start_vtime);
            }

            result.insert(
                "clock_skip".to_string(),
                json!({"cumulative_offset": offset_sum, "vtime": max_clock_fault_start}),
            );
        }

        Value::Object(result)
    }
}

fn merge_fault_windows(
    incumbent: &FaultWindowBounds,
    new: FaultWindowBounds,
) -> Option<FaultWindowBounds> {
    if new.start_vtime < incumbent.start_vtime {
        return Some(FaultWindowBounds {
            start_vtime: new.start_vtime,
            end_vtime: incumbent.end_vtime.and_then(|prev_expiry| {
                new.end_vtime.map(|new_expiry| new_expiry.max(prev_expiry))
            }),
        });
    }

    match incumbent.end_vtime {
        None => None,
        Some(prev_expiry) => match new.end_vtime {
            None => Some(FaultWindowBounds {
                start_vtime: incumbent.start_vtime,
                end_vtime: None,
            }),
            Some(new_expiry) => {
                if new_expiry > prev_expiry {
                    return Some(FaultWindowBounds {
                        start_vtime: incumbent.start_vtime,
                        end_vtime: Some(new_expiry),
                    });
                }

                None
            }
        },
    }
}

fn render_runs_table(runs: &[RunSummary], width: usize) -> String {
    let now = Timestamp::now().to_zoned_datetime(TimeZone::system());
    let rows: Vec<Vec<String>> = runs
        .iter()
        .map(|run| {
            // A run with no test name (a debugging session, for one) shows the
            // first line of its description or event description. A full
            // description does not fit beside the run id; `runs list --detail`
            // shows it. LAUNCHER is not a fallback, because it has its own
            // column.
            fn first_line(text: &str) -> Option<&str> {
                text.lines().map(str::trim).find(|line| !line.is_empty())
            }
            let test_name = [
                run.test_name(),
                run.display_description().and_then(first_line),
            ]
            .into_iter()
            .flatten()
            .find(|text| !text.is_empty())
            .map_or_else(|| "-".to_string(), sanitize);
            vec![
                sanitize(&run.run_id),
                run.status.to_string(),
                relative_time(run.created_at, &now),
                match run.launcher.as_str() {
                    "" => "-".to_string(),
                    launcher => sanitize(launcher),
                },
                test_name,
            ]
        })
        .collect();

    // LAUNCHER shrinks to 8 columns before RUN shrinks to 8. RUN ID, STATUS,
    // and CREATED never shrink, so a `runs show RUN_ID` follow-up always
    // works.
    Table::builder()
        .column(Column::new("RUN ID"))
        .column(Column::new("STATUS"))
        .column(Column::new("CREATED"))
        .column(Column::new("LAUNCHER").fit(Fit::truncate(8)).priority(0))
        .column(Column::new("RUN").fit(Fit::truncate(8)).priority(1))
        .render(rows, width)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutils::fake_secrets::FAKE_API_KEY_A;
    use hegel::generators;
    use jiff::SignedDuration;

    #[test]
    fn run_page_url_encodes_query_characters() {
        let url = run_page_url("https://acme.antithesis.com", "a&b#c d").unwrap();
        assert_eq!(
            url.as_str(),
            "https://acme.antithesis.com/run?run_id=a%26b%23c+d"
        );
    }

    /// Column indexes of the runs table.
    const RUNS_TABLE_LAUNCHER: usize = 3;
    const RUNS_TABLE_RUN: usize = 4;
    use serde_json::json;

    /// Test surface for the annotated-logs pipeline: classify the line
    /// exactly as the stream does, annotate entries, and return the emitted
    /// text. `None` means the stream would pass the line through raw.
    trait TryTransform {
        fn try_transform(&mut self, line: &str) -> Option<String>;
    }

    impl TryTransform for FaultAnnotator {
        fn try_transform(&mut self, line: &str) -> Option<String> {
            // Parse and normalize the way the stream helpers do.
            match serde_json::from_str::<Value>(line) {
                Ok(mut entry) if entry.is_object() => {
                    normalize_vtime_field(&mut entry, "moment");
                    self.annotate(&mut entry);
                    Some(entry.to_string())
                }
                _ => None,
            }
        }
    }

    fn event(input_hash: &str, vtime: &str) -> Event {
        Event {
            moment: Moment {
                input_hash: input_hash.to_string(),
                vtime: vtime.parse().unwrap(),
            },
        }
    }

    fn event_property(
        name: &str,
        status: PropertyStatus,
        group: Option<&str>,
        examples: Vec<Event>,
        counterexamples: Vec<Event>,
    ) -> Property {
        let ex_count = examples.len() as u32;
        let cex_count = counterexamples.len() as u32;
        Property::EventProperty(EventProperty {
            category: None,
            counterexample_count: Some(cex_count),
            counterexamples,
            event_set: None,
            example_count: Some(ex_count),
            examples,
            group: group.map(str::to_string),
            id: None,
            is_event: true,
            is_group: None,
            name: name.to_string(),
            passing_predicate: None,
            status,
            team: None,
        })
    }

    fn non_event_property(
        name: &str,
        status: PropertyStatus,
        examples: Vec<Value>,
        counterexamples: Vec<Value>,
    ) -> Property {
        let ex_count = examples.len() as u32;
        let cex_count = counterexamples.len() as u32;
        Property::NonEventProperty(NonEventProperty {
            category: None,
            counterexample_count: Some(cex_count),
            counterexamples,
            event_set: None,
            example_count: Some(ex_count),
            examples,
            group: None,
            id: None,
            is_event: false,
            is_group: None,
            name: name.to_string(),
            passing_predicate: None,
            status,
            team: None,
        })
    }

    #[test]
    fn properties_table_renders_one_table_per_group() {
        let mut counter = event_property(
            "Counter value stays below limit",
            PropertyStatus::Failing,
            Some("Safety"),
            vec![event("-300", "15.0")],
            vec![event("-100", "5.0"), event("-200", "10.0")],
        );
        if let Property::EventProperty(p) = &mut counter {
            p.id = Some("prop-1".to_string());
        }
        let properties = vec![
            counter,
            event_property(
                "Setup completes",
                PropertyStatus::Passing,
                None,
                vec![event("-400", "1.0")],
                vec![],
            ),
        ];

        let table = render_properties_table(&properties);
        let lines: Vec<&str> = table.lines().collect();

        // Named groups come before the "(ungrouped)" section.
        assert_eq!(lines[0], "Safety");
        assert_eq!(
            lines[1].split_whitespace().collect::<Vec<_>>(),
            ["STATUS", "✓", "✗", "ID", "NAME"]
        );
        assert!(!table.contains("GROUP"));
        assert!(
            !table.contains('▸'),
            "group should not be folded into NAME\n{table}"
        );

        let counter_row = lines.iter().find(|l| l.contains("Counter value")).unwrap();
        assert_eq!(
            counter_row.split_whitespace().take(4).collect::<Vec<_>>(),
            ["fail", "1", "2", "prop-1"]
        );
        assert!(counter_row.ends_with("Counter value stays below limit"));

        // Ungrouped properties land in a trailing "(ungrouped)" section.
        assert!(
            table.contains("(ungrouped)"),
            "expected an ungrouped section\n{table}"
        );
        let setup_row = lines
            .iter()
            .find(|l| l.contains("Setup completes"))
            .unwrap();
        assert_eq!(
            setup_row.split_whitespace().take(3).collect::<Vec<_>>(),
            ["pass", "1", "0"]
        );
    }

    #[test]
    fn all_ungrouped_properties_omit_the_ungrouped_heading() {
        // With no named groups, the lone "(ungrouped)" heading is just noise, so
        // it's omitted — the table is shown bare.
        let properties = vec![
            event_property(
                "Setup completes",
                PropertyStatus::Passing,
                None,
                vec![event("-400", "1.0")],
                vec![],
            ),
            event_property(
                "Teardown completes",
                PropertyStatus::Passing,
                None,
                vec![event("-401", "2.0")],
                vec![],
            ),
        ];

        let table = render_properties_table(&properties);
        assert!(
            !table.contains("(ungrouped)"),
            "all-ungrouped output should omit the heading\n{table}"
        );
        // The properties themselves still render.
        assert!(table.contains("Setup completes"), "{table}");
        assert!(table.contains("Teardown completes"), "{table}");

        // ...but a single named group brings the "(ungrouped)" heading back, to
        // distinguish the two sections.
        let mixed = vec![
            event_property(
                "Counter stays low",
                PropertyStatus::Failing,
                Some("Safety"),
                vec![],
                vec![event("-1", "1.0")],
            ),
            event_property(
                "Setup completes",
                PropertyStatus::Passing,
                None,
                vec![event("-400", "1.0")],
                vec![],
            ),
        ];
        assert!(render_properties_table(&mixed).contains("(ungrouped)"));
    }

    #[test]
    fn properties_show_an_unknown_status_as_the_server_sent_it() {
        let status: PropertyStatus = serde_json::from_value(json!("Flaky\u{1b}[2J")).unwrap();
        let properties = vec![event_property(
            "Setup completes",
            status,
            None,
            vec![],
            vec![],
        )];

        let table = render_properties_table(&properties);
        assert!(table.contains("Flaky\\x1B[2J"), "{table}");
        let detail = render_property_detail(&properties[0]);
        assert!(detail.contains("Flaky\\x1B[2J"), "{detail}");
        assert!(detail.ends_with("Examples  none"), "{detail}");
    }

    #[test]
    fn format_count_si_shortens_large_counts() {
        // Under 1000: exact.
        assert_eq!(format_count_si(0), "0");
        assert_eq!(format_count_si(20), "20");
        assert_eq!(format_count_si(885), "885");
        // One decimal below 10k, none above.
        assert_eq!(format_count_si(1000), "1.0k");
        assert_eq!(format_count_si(2323), "2.3k");
        assert_eq!(format_count_si(13396), "13k");
        assert_eq!(format_count_si(74843), "75k");
        assert_eq!(format_count_si(278493), "278k");
        // Millions.
        assert_eq!(format_count_si(18496678), "18M");
        // Rounding that tips a boundary steps up cleanly (never "10.0k"/"1000k").
        assert_eq!(format_count_si(9950), "10k");
        assert_eq!(format_count_si(999999), "1.0M");
    }

    fn event_prop(
        status: PropertyStatus,
        examples: Vec<Event>,
        counterexamples: Vec<Event>,
    ) -> EventProperty {
        match event_property("Counter", status, None, examples, counterexamples) {
            Property::EventProperty(p) => p,
            Property::NonEventProperty(_) => unreachable!(),
        }
    }

    // The label states the run's totals, and how many of them the table
    // shows when it shows fewer, with a singular for one.
    #[test]
    fn example_totals_say_how_much_the_table_shows() {
        let mut p = event_prop(
            PropertyStatus::Failing,
            vec![event("ex", "2.0")],
            vec![event("cex", "1.0")],
        );
        p.example_count = Some(1028);
        p.counterexample_count = Some(4);
        assert_eq!(
            example_totals(&p),
            "showing 1 out of 1028 passing examples and 1 out of 4 failing examples"
        );

        // All shown: only the totals.
        p.example_count = Some(1);
        p.counterexample_count = Some(1);
        assert_eq!(
            example_totals(&p),
            "1 passing example and 1 failing example"
        );

        // When one group is a sample, every group says how many it shows, so
        // a group shown in full or with no examples does not look hidden.
        p.counterexample_count = Some(3);
        assert_eq!(
            example_totals(&p),
            "showing 1 out of 1 passing example and 1 out of 3 failing examples"
        );
        let mut p = event_prop(PropertyStatus::Passing, vec![event("ex", "2.0")], vec![]);
        p.example_count = Some(5);
        p.counterexample_count = Some(0);
        assert_eq!(
            example_totals(&p),
            "showing 1 out of 5 passing examples and 0 out of 0 failing examples"
        );
    }

    #[test]
    fn render_moments_table_uses_status_column() {
        let p = event_prop(
            PropertyStatus::Failing,
            vec![event("ex", "2.0")],
            vec![event("cex", "1.0")],
        );
        let out = render_moments_table(&p);
        assert!(out.contains("STATUS"));
        assert!(out.contains("HASH"));
        assert!(out.contains("VTIME"));
        assert!(out.contains("passing"));
        assert!(out.contains("failing"));
    }

    #[test]
    fn render_moments_table_sorts_each_group_by_vtime() {
        // API order is arbitrary; rows must come out failing-first, then passing,
        // each ascending by vtime numerically (5.0 < 10.0, not lexically).
        let p = event_prop(
            PropertyStatus::Failing,
            vec![event("ex-b", "20.0"), event("ex-a", "2.0")],
            vec![event("cex-b", "10.0"), event("cex-a", "5.0")],
        );
        let out = render_moments_table(&p);
        let rows: Vec<&str> = out
            .lines()
            .filter(|l| l.contains("failing") || l.contains("passing"))
            .collect();
        // Failing rows come first, sorted by vtime numerically (5.0 < 10.0).
        assert!(rows[0].contains("failing") && rows[0].contains("cex-a"));
        assert!(rows[1].contains("failing") && rows[1].contains("cex-b"));
        // Passing rows follow, also ascending by vtime (2.0 < 20.0).
        assert!(rows[2].contains("passing") && rows[2].contains("ex-a"));
        assert!(rows[3].contains("passing") && rows[3].contains("ex-b"));
    }

    #[test]
    fn render_non_event_detail_shows_result_not_examples() {
        let property = non_event_property(
            "Determinator Max Memory",
            PropertyStatus::Passing,
            vec![json!({
                "maximum_used_bytes": 17012928512u64,
                "percent_used": "0.04"
            })],
            vec![],
        );
        let out = render_property_detail(&property);
        // A non-event property's value shows under a `Result` label (no `:`) —
        // never the moment-oriented `Examples` table.
        assert!(out.contains("Result"), "got: {out}");
        assert!(out.contains("maximum_used_bytes"));
        assert!(!out.contains("Examples"));
        // The label carries no colon, matching Name/Status.
        assert!(!out.contains("Result:"), "got: {out}");
    }

    /// The display name drops a `<group>: ` prefix and keeps any other name
    /// whole.
    #[hegel::test]
    fn property_display_name_strips_group_prefix(tc: hegel::TestCase) {
        let group = tc.draw(generators::text().min_size(1));
        let name = tc.draw(generators::text());
        let prefixed = format!("{group}: {name}");
        let p = event_property(
            &prefixed,
            PropertyStatus::Passing,
            Some(&group),
            vec![],
            vec![],
        );
        assert_eq!(property_display_name(&p), name);
        let p = event_property(&name, PropertyStatus::Passing, Some(&group), vec![], vec![]);
        if !name.starts_with(&format!("{group}: ")) {
            assert_eq!(property_display_name(&p), name);
        }
        let p = event_property(&prefixed, PropertyStatus::Passing, None, vec![], vec![]);
        assert_eq!(property_display_name(&p), prefixed);
    }

    /// Groups and the names within each group sort ignoring case, and the
    /// order does not depend on the order the API returns properties in.
    #[hegel::test]
    fn property_sections_sort_ignoring_case(tc: hegel::TestCase) {
        let entry = generators::tuples!(
            generators::text().alphabet("aAbB").min_size(1).max_size(3),
            generators::text().alphabet("aAbB ").max_size(4)
        );
        let entries = tc.draw(generators::vecs(entry).min_size(1).max_size(8));
        let props: Vec<Property> = entries
            .iter()
            .map(|(g, n)| event_property(n, PropertyStatus::Passing, Some(g), vec![], vec![]))
            .collect();
        let sorted = |props: &[Property]| -> Vec<(Option<String>, Vec<String>)> {
            group_property_sections(props)
                .into_iter()
                .map(|(heading, ps)| (heading, ps.iter().map(|p| p.name().to_string()).collect()))
                .collect()
        };
        let fold = |s: &str| s.chars().flat_map(char::to_lowercase).collect::<String>();
        let out = sorted(&props);
        for pair in out.windows(2) {
            let (a, b) = (pair[0].0.as_deref().unwrap(), pair[1].0.as_deref().unwrap());
            assert!(fold(a) <= fold(b), "{a:?} before {b:?}");
        }
        for (_, names) in &out {
            for pair in names.windows(2) {
                assert!(fold(&pair[0]) <= fold(&pair[1]), "{pair:?}");
            }
        }
        let reversed: Vec<Property> = props.into_iter().rev().collect();
        assert_eq!(sorted(&reversed), out);
    }

    /// The `--json` order sorts by group, then name, ignoring case, and does
    /// not depend on the order the API returns properties in.
    #[hegel::test]
    fn json_order_sorts_by_group_then_name_ignoring_case(tc: hegel::TestCase) {
        let entry = generators::tuples!(
            generators::text().alphabet("aAbB").max_size(3),
            generators::text().alphabet("aAbB ").max_size(4)
        );
        let entries = tc.draw(generators::vecs(entry).max_size(8));
        let props: Vec<Property> = entries
            .iter()
            .map(|(g, n)| event_property(n, PropertyStatus::Passing, Some(g), vec![], vec![]))
            .collect();
        let sorted = |mut props: Vec<Property>| -> Vec<(String, String)> {
            props.sort_by(cmp_by_group_then_name);
            props
                .iter()
                .map(|p| {
                    (
                        property_group(p).unwrap_or("").to_string(),
                        p.name().to_string(),
                    )
                })
                .collect()
        };
        let fold = |s: &str| s.chars().flat_map(char::to_lowercase).collect::<String>();
        let out = sorted(props.clone());
        for pair in out.windows(2) {
            let key = |(g, n): &(String, String)| (fold(g), g.clone(), fold(n));
            assert!(key(&pair[0]) <= key(&pair[1]), "{pair:?}");
        }
        assert_eq!(sorted(props.into_iter().rev().collect()), out);
    }

    #[test]
    fn render_properties_detail_groups_and_indents_examples() {
        let properties = vec![
            event_property(
                "First",
                PropertyStatus::Failing,
                Some("Safety"),
                vec![],
                vec![event("h", "1.0")],
            ),
            event_property(
                "Second",
                PropertyStatus::Passing,
                None,
                vec![event("h2", "2.0")],
                vec![],
            ),
        ];
        let out = render_properties_detail(&properties);
        // Grouped: the "Safety" group heads its section, ungrouped trails.
        assert!(out.contains("Safety"), "got: {out}");
        assert!(out.contains("(ungrouped)"));
        assert!(
            out.contains("Name      First\nGroup     Safety\nStatus"),
            "got: {out}"
        );
        assert!(out.contains("Name      Second\nStatus"), "got: {out}");
        let bare = event_property(
            "Safety: ",
            PropertyStatus::Passing,
            Some("Safety"),
            vec![],
            vec![],
        );
        let bare_out = render_property_detail(&bare);
        assert!(
            bare_out.starts_with("Name\nGroup     Safety\n"),
            "got: {bare_out}"
        );
        assert!(!out.contains('─'));
        // Each property keeps its header and an Examples line carrying its
        // totals, with the table indented beneath it (no `:`).
        assert!(out.contains("Name      First"));
        assert_eq!(out.matches("\nExamples  ").count(), 2);
        assert!(
            out.contains("Examples  0 passing examples and 1 failing example\n  STATUS"),
            "examples table should be indented\n{out}"
        );
    }

    #[test]
    fn render_property_detail_result_forms() {
        // A lone scalar sits inline next to an aligned `Result` label.
        for (value, expected) in [
            (json!(1234), "Result    1234"),
            (json!("n2-standard-4"), "Result    n2-standard-4"),
            (json!(true), "Result    true"),
        ] {
            let p = non_event_property("Metric", PropertyStatus::Passing, vec![value], vec![]);
            let out = render_property_detail(&p);
            assert!(out.contains(expected), "got: {out}");
            assert!(!out.contains("Examples"));
        }

        // Tiny objects/arrays inline against the `Result` column (compact JSON,
        // no `:` — same value column as a scalar).
        let empty = non_event_property("E", PropertyStatus::Passing, vec![json!([])], vec![]);
        assert!(
            render_property_detail(&empty).contains("Result    []"),
            "empty array"
        );
        let tiny = non_event_property("T", PropertyStatus::Passing, vec![json!({"k": 1})], vec![]);
        assert!(
            render_property_detail(&tiny).contains(r#"Result    {"k":1}"#),
            "tiny object"
        );

        // A large object spills to an indented pretty-printed block under `Result`.
        let big = non_event_property(
            "Big",
            PropertyStatus::Passing,
            vec![json!({
                "session_id": "dfa97857ebbbc219f543e423fea597fd-54-8",
                "total_output_mb": 11773,
                "total_output_rate": "35.05274518966351"
            })],
            vec![],
        );
        let out = render_property_detail(&big);
        assert!(
            out.contains("Result\n  {"),
            "big object should be a block\n{out}"
        );
        assert!(out.contains("total_output_mb"));
        assert!(!out.contains("Examples"));

        let multi = non_event_property(
            "Two values",
            PropertyStatus::Passing,
            vec![json!(1), json!(2)],
            vec![],
        );
        let out = render_property_detail(&multi);
        assert!(out.contains("Result\n  1\n  2"), "got: {out}");

        // A string that holds a JSON object, with or without trailing whitespace,
        // prints as compact JSON.
        let encoded = non_event_property(
            "Container age",
            PropertyStatus::Passing,
            vec![
                json!(r#"{"container":"a","days_old":0}"#),
                json!("{\"container\":\"b\",\"days_old\":1}\n"),
            ],
            vec![],
        );
        let out = render_property_detail(&encoded);
        assert!(
            out.contains(
                "Result\n  {\"container\":\"a\",\"days_old\":0}\n  {\"container\":\"b\",\"days_old\":1}"
            ),
            "got: {out}"
        );
        assert!(!out.contains('\\'), "got: {out}");

        let lone = non_event_property(
            "Lone",
            PropertyStatus::Passing,
            vec![json!(r#"{"k":1}"#)],
            vec![],
        );
        assert!(
            render_property_detail(&lone).contains(r#"Result    {"k":1}"#),
            "lone encoded object"
        );
    }

    #[test]
    fn non_event_json_strings_show_reported_text() {
        // The reported text is shown as is: no reparse, so big integers, number
        // spellings and duplicate keys are unchanged.
        let text = r#"{"id":18446744073709551616,"n":1e2,"k":1,"k":2}"#;
        let p = non_event_property(
            "Raw",
            PropertyStatus::Passing,
            vec![json!(text), json!(text)],
            vec![],
        );
        let out = render_property_detail(&p);
        assert!(
            out.contains(&format!("Result\n  {text}\n  {text}")),
            "got: {out}"
        );
    }

    #[test]
    fn non_event_values_escape_c1_controls() {
        // U+009B (8-bit CSI) inside a JSON-holding string, a native object and
        // a large native object never reaches the terminal raw.
        let encoded = json!("{\"k\":\"\u{9b}31m\"}");
        let native = json!({"k": "\u{9b}31m"});
        let big = json!({"k": "\u{9b}31m", "pad": "x".repeat(200)});
        for values in [
            vec![encoded.clone()],
            vec![encoded, json!(1)],
            vec![native.clone()],
            vec![native, json!(1)],
            vec![big],
        ] {
            let p = non_event_property("C1", PropertyStatus::Passing, values, vec![]);
            let out = render_property_detail(&p);
            assert!(!out.contains('\u{9b}'), "got: {out:?}");
            assert!(out.contains(r"\x9B"), "got: {out:?}");
        }
    }

    #[test]
    fn non_event_empty_strings_stay_visible() {
        let p = non_event_property(
            "Empty",
            PropertyStatus::Passing,
            vec![json!("a"), json!(""), json!(" ")],
            vec![],
        );
        let out = render_property_detail(&p);
        assert!(out.contains("Result\n  a\n  \"\"\n  \"\""), "got: {out}");
    }

    #[test]
    fn exec_result_parses_each_status() {
        let ExecResult::Exited {
            exit_code,
            end_moment,
        } = serde_json::from_str(
            r#"{"status":"exited","exit_code":5,"end_moment":{"input_hash":"-316","vtime":"16.3"}}"#,
        )
        .unwrap()
        else {
            panic!("expected an exited result");
        };
        assert_eq!(exit_code, Some(5));
        // VTime's Display is exact, so a vtime copied off the trailer names
        // the same moment.
        assert_eq!(end_moment.input_hash, "-316");
        assert_eq!(end_moment.vtime.to_string(), "16.3");

        // `exit_code` is nullable ("no exit code was available").
        let ExecResult::Exited { exit_code, .. } = serde_json::from_str(
            r#"{"status":"exited","exit_code":null,"end_moment":{"input_hash":"-1","vtime":"1.0"}}"#,
        )
        .unwrap() else {
            panic!("expected an exited result");
        };
        assert_eq!(exit_code, None);

        // `last_moment` is optional on a timeout: nothing may have been
        // written before the clock ran out.
        for line in [
            r#"{"status":"timed_out","last_moment":{"input_hash":"-1","vtime":"1.5"}}"#,
            r#"{"status":"timed_out"}"#,
        ] {
            assert!(matches!(
                serde_json::from_str(line).unwrap(),
                ExecResult::TimedOut
            ));
        }

        for line in [
            "{}",
            r#"{"status":"heartbeat"}"#,
            r#"{"status":"exited","exit_code":0}"#,
            r#"{"status":"exited","exit_code":"not-a-number","end_moment":{"input_hash":"-1","vtime":"1.0"}}"#,
        ] {
            assert!(
                serde_json::from_str::<ExecResult>(line).is_err(),
                "should be rejected: {line}"
            );
        }
    }

    #[test]
    fn normalize_vtime_field_normalizes_either_moment_key() {
        // The exited result's moment sits under `end_moment`; the rule that
        // rewrites the seconds string to an exact JSON number is the same one
        // `moment` gets, so --json output agrees across commands.
        let mut entry = json!({"end_moment": {"input_hash": "-1", "vtime": "398.4898056755774"}});
        normalize_vtime_field(&mut entry, "end_moment");
        assert_eq!(entry["end_moment"]["vtime"], json!(398.4898056755774));
        assert!(entry["end_moment"]["vtime"].is_number());

        // An entry without that key is left untouched.
        let mut entry = json!({"moment": {"vtime": "1.0"}});
        assert_eq!(normalize_vtime_field(&mut entry, "end_moment"), None);
        assert_eq!(entry["moment"]["vtime"], json!("1.0"));
    }

    #[test]
    fn resolve_exec_script_takes_the_argument_verbatim() {
        assert_eq!(
            resolve_exec_script(Some("uname -a".to_string())).unwrap(),
            "uname -a".to_string()
        );
        // A blank argument is "no script". The same rule covers a blank
        // stdin, which specs/runs_exec.txt drives end to end.
        let err = resolve_exec_script(Some("  ".to_string())).unwrap_err();
        assert!(err.to_string().contains("no script provided"), "{err}");
    }

    #[test]
    fn read_script_from_stdin_accepts_piped_input() {
        // A pipe, a redirect, and a heredoc all arrive here non-interactive.
        let script = read_script_from_stdin(&b"uname -a\n"[..], false).unwrap();
        assert_eq!(script, "uname -a\n");
    }

    #[test]
    fn read_script_from_stdin_refuses_an_interactive_terminal() {
        // Nothing is read: with SCRIPT omitted at a prompt, waiting on stdin
        // would look like a hang.
        let err = read_script_from_stdin(&b"uname -a"[..], true).unwrap_err();
        assert!(err.to_string().contains("no script provided"), "{err}");
    }

    #[test]
    fn read_script_from_stdin_reports_size_before_utf8() {
        // An over-cap script is refused for its size even when the cap
        // boundary splits a multi-byte character. Reading straight into a
        // `String` validated the whole buffer first, so this failed as
        // "invalid UTF-8" and never mentioned the limit.
        let two_byte_chars = "é".repeat(MAX_SCRIPT_BYTES as usize); // 2 bytes each
        let err = read_script_from_stdin(two_byte_chars.as_bytes(), false).unwrap_err();
        assert!(
            err.to_string().contains("larger than the 2 MiB limit"),
            "{err}"
        );

        // Binary input over the cap is the same case, and the one the doc
        // comment names.
        let binary = vec![0xffu8; MAX_SCRIPT_BYTES as usize + 1];
        let err = read_script_from_stdin(binary.as_slice(), false).unwrap_err();
        assert!(
            err.to_string().contains("larger than the 2 MiB limit"),
            "{err}"
        );
    }

    #[test]
    fn read_script_from_stdin_rejects_invalid_utf8_under_the_cap() {
        // Under the cap, a non-text script says so plainly rather than
        // surfacing the raw io error.
        let err = read_script_from_stdin(&[0xff, 0xfe][..], false).unwrap_err();
        assert!(err.to_string().contains("not valid UTF-8"), "{err}");
    }

    #[test]
    fn read_script_from_stdin_caps_the_script_size() {
        // Exactly at the cap is fine; one byte over is refused rather than
        // silently truncated into a script that means something else.
        let at_cap = vec![b'x'; MAX_SCRIPT_BYTES as usize];
        assert_eq!(
            read_script_from_stdin(at_cap.as_slice(), false)
                .unwrap()
                .len(),
            MAX_SCRIPT_BYTES as usize
        );

        let over_cap = vec![b'x'; MAX_SCRIPT_BYTES as usize + 1];
        let err = read_script_from_stdin(over_cap.as_slice(), false).unwrap_err();
        assert!(
            err.to_string().contains("larger than the 2 MiB limit"),
            "{err}"
        );
    }

    #[test]
    fn stream_error_message_extracts_the_server_message() {
        let msg = |line: &str| {
            stream_error_message(&serde_json::from_str::<Value>(line).unwrap()).map(str::to_string)
        };
        assert_eq!(
            msg(r#"{"error":"mock stream failure"}"#).as_deref(),
            Some("mock stream failure")
        );
        // additionalProperties is open on Stream_Error: extra keys don't
        // stop the line from being an error.
        assert_eq!(
            msg(r#"{"error":"boom","request_id":"r-1"}"#).as_deref(),
            Some("boom")
        );
        assert_eq!(
            msg(r#"{"error":"boom","module_id":"m"}"#).as_deref(),
            Some("boom")
        );
    }

    #[test]
    fn stream_error_message_leaves_data_records_alone() {
        let msg = |line: &str| {
            stream_error_message(&serde_json::from_str::<Value>(line).unwrap()).map(str::to_string)
        };
        // A log/event record carrying its own top-level `error` field is data:
        // the `moment` envelope identifies it.
        assert_eq!(
            msg(r#"{"error":"disk full","moment":{"vtime":"1.0"}}"#),
            None
        );
        // A build log line is identified by its `timestamp`.
        assert_eq!(
            msg(r#"{"error":"x","timestamp":"2025-03-20T02:01:12Z"}"#),
            None
        );
        // A coverage location is identified by its `module_id`.
        assert_eq!(
            msg(r#"{"error":"x","module_id":"m","address":"1","function":"f"}"#),
            None
        );
        // `error` under output_text (or any nested position) is not the signal.
        assert_eq!(
            msg(r#"{"output_text":"an \"error\" happened","moment":{}}"#),
            None
        );
        // A non-string `error` and a non-object value are not stream errors.
        assert_eq!(msg(r#"{"error":42}"#), None);
        assert_eq!(stream_error_message(&json!(["error"])), None);
    }

    // A property the API sent no moments for says so in its outcome and
    // renders no table.
    #[test]
    fn a_property_with_no_examples_renders_no_table() {
        for (status, outcome) in [
            (PropertyStatus::Passing, "passed with no examples"),
            (PropertyStatus::Failing, "failed with no examples"),
            (PropertyStatus::Pending, "none yet"),
        ] {
            let p = Property::EventProperty(event_prop(status, vec![], vec![]));
            let out = render_property_detail(&p);
            assert!(out.contains(&format!("Examples  {outcome}")), "{out}");
            assert!(!out.contains("STATUS"), "{out}");
        }
    }

    #[test]
    fn trim_blank_edges_drops_only_outer_blanks() {
        let lines = vec![
            String::new(),
            "a".to_string(),
            String::new(),
            "b".to_string(),
            String::new(),
        ];
        assert_eq!(
            trim_blank_edges(&lines),
            &["a".to_string(), String::new(), "b".to_string()]
        );
    }

    #[test]
    fn render_result_handles_no_values() {
        // A non-event property with no values at all -> "(none)".
        let empty = non_event_property("Empty", PropertyStatus::Passing, vec![], vec![]);
        let out = render_property_detail(&empty);
        assert!(out.contains("Result    (none)"), "got: {out}");
        assert!(!out.contains("Examples"));
    }

    #[test]
    fn render_result_labels_failing_non_event_counterexamples() {
        // A failing non-event property carries the violating value(s) in
        // `counterexamples`. They must be labelled and shown first, so the
        // offending value isn't lost among the satisfying `examples`.
        let p = non_event_property(
            "Peak memory below limit",
            PropertyStatus::Failing,
            vec![json!(720), json!(880)], // satisfying
            vec![json!(1340)],            // violating
        );
        let out = render_property_detail(&p);
        // Both groups are labelled (no `:`), with counterexamples first.
        let cex = out
            .find("Counter-examples\n")
            .expect("counter-examples label");
        let ex = out.find("\nExamples\n").expect("examples label");
        assert!(cex < ex, "counterexamples should come first\n{out}");
        // The violating value sits under the Counter-examples heading, the
        // satisfying ones under Examples — not merged into one unlabelled list.
        assert!(out.contains("Counter-examples\n  1340"), "got: {out}");
        assert!(out.contains("Examples\n  720\n  880"), "got: {out}");
        // No anonymous `Result` blob in the failing case.
        assert!(!out.contains("Result"), "got: {out}");
    }

    #[test]
    fn render_result_failing_non_event_without_examples_only_shows_counterexamples() {
        let p = non_event_property(
            "Invariant held",
            PropertyStatus::Failing,
            vec![],
            vec![json!("n2-standard-4")],
        );
        let out = render_property_detail(&p);
        assert!(
            out.contains("Counter-examples\n  n2-standard-4"),
            "got: {out}"
        );
        // No standalone Examples group (there are no satisfying examples). Guard
        // against the "Examples" inside "Counter-examples" by anchoring on `\n`.
        assert!(!out.contains("\nExamples"), "got: {out}");
    }

    // The injector stringifies numeric fields on some tenants: a string
    // max_duration must still bound the window, or the fault never expires
    // (and a clock skip can never be cleared at all).
    #[test]
    fn stringified_max_duration_still_expires_the_fault_window() {
        let mut transformer = FaultAnnotator::default();
        let opened = transformer
            .try_transform(&format!(
                "{}",
                json!({
                    "moment": {"vtime": "1"},
                    "source": {"name": "fault_injector"},
                    "fault": {
                        "name": "clog", "type": "network",
                        "affected_nodes": ["a"], "max_duration": "5.0"
                    }
                })
            ))
            .unwrap();
        assert!(opened.contains("\"network_clog\""), "{opened}");

        let later = transformer
            .try_transform(&format!(
                "{}",
                json!({"moment": {"vtime": "20"}, "output_text": "hi"})
            ))
            .unwrap();
        assert!(!later.contains("network_clog"), "{later}");
    }

    #[test]
    fn tracks_which_faults_are_active_based_on_vtime_and_max_duration() {
        let mut transformer = FaultAnnotator::default();

        // No faults yet
        assert_eq!(
            transformer.try_transform("{\"foo\":\"bar\"}"),
            Some("{\"foo\":\"bar\",\"active_faults\":{}}".to_string())
        );

        // Open a network partition fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "1"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["a", "b"],
                    "max_duration": 10
                }
            }))),
            Some("{\"moment\":{\"vtime\":1.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"partition\",\"type\":\"network\",\"affected_nodes\":[\"a\",\"b\"],\"max_duration\":10},\"active_faults\":{\"network_partition\":{\"vtime\":1.0}}}".to_string())
        );

        // Another log message; should retain active window state since the log message had no timestamp
        assert_eq!(
            transformer.try_transform("{\"foo\":\"bar\"}"),
            Some(
                "{\"foo\":\"bar\",\"active_faults\":{\"network_partition\":{\"vtime\":1.0}}}"
                    .to_string()
            )
        );

        // Open a node throttled fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "2"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "throttle",
                    "type": "node",
                    "affected_nodes": ["c"],
                    "max_duration": 9
                }
            }))),
            Some("{\"moment\":{\"vtime\":2.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"throttle\",\"type\":\"node\",\"affected_nodes\":[\"c\"],\"max_duration\":9},\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Another non-fault injector message; should retain state
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "11"
                },
                "foo": "bar"
            }))),
            Some("{\"moment\":{\"vtime\":11.0},\"foo\":\"bar\",\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Expire both windows
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": {
                        "vtime": "11.5"
                    },
                    "foo": "bar"
                })
            )),
            Some("{\"moment\":{\"vtime\":11.5},\"foo\":\"bar\",\"active_faults\":{}}".to_string())
        );
    }

    #[test]
    fn restore_closes_network_faults() {
        let mut transformer = FaultAnnotator::default();

        // Open a network partition fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "1"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["a", "b"]
                }
            }))),
            Some("{\"moment\":{\"vtime\":1.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"partition\",\"type\":\"network\",\"affected_nodes\":[\"a\",\"b\"]},\"active_faults\":{\"network_partition\":{\"vtime\":1.0}}}".to_string())
        );

        // Open a node throttled fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "2"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "throttle",
                    "type": "node",
                    "affected_nodes": ["c"]
                }
            }))),
            Some("{\"moment\":{\"vtime\":2.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"throttle\",\"type\":\"node\",\"affected_nodes\":[\"c\"]},\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Open a network clog fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "3"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "clog",
                    "type": "network",
                    "affected_nodes": ["b", "c"]
                }
            }))),
            Some("{\"moment\":{\"vtime\":3.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"clog\",\"type\":\"network\",\"affected_nodes\":[\"b\",\"c\"]},\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"network_clog\":{\"vtime\":3.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Verify that state is retained for a non-control log message
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({"foo": "bar"}))),
            Some("{\"foo\":\"bar\",\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"network_clog\":{\"vtime\":3.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Send a network restore message
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "restore",
                    "type": "network"
                }
            }))),
            Some("{\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"restore\",\"type\":\"network\"},\"active_faults\":{\"node_throttle\":{\"c\":2.0}}}".to_string())
        );
    }

    #[test]
    fn fault_injector_pause_clears_network_and_node_faults() {
        let mut transformer = FaultAnnotator::default();

        // Open a network partition fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "1"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["a", "b"]
                }
            }))),
            Some("{\"moment\":{\"vtime\":1.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"partition\",\"type\":\"network\",\"affected_nodes\":[\"a\",\"b\"]},\"active_faults\":{\"network_partition\":{\"vtime\":1.0}}}".to_string())
        );

        // Open a node throttled fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "2"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "throttle",
                    "type": "node",
                    "affected_nodes": ["c"]
                }
            }))),
            Some("{\"moment\":{\"vtime\":2.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"throttle\",\"type\":\"node\",\"affected_nodes\":[\"c\"]},\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Open a network clog fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "3"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "clog",
                    "type": "network",
                    "affected_nodes": ["b", "c"]
                }
            }))),
            Some("{\"moment\":{\"vtime\":3.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"clog\",\"type\":\"network\",\"affected_nodes\":[\"b\",\"c\"]},\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"network_clog\":{\"vtime\":3.0},\"node_throttle\":{\"c\":2.0}}}".to_string())
        );

        // Open a clock fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "4"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "skip",
                    "type": "clock",
                    "details": {
                        "offset": 10.5
                    }
                }
            }))),
            Some("{\"moment\":{\"vtime\":4.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"skip\",\"type\":\"clock\",\"details\":{\"offset\":10.5}},\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"network_clog\":{\"vtime\":3.0},\"node_throttle\":{\"c\":2.0},\"clock_skip\":{\"cumulative_offset\":10.5,\"vtime\":4.0}}}".to_string())
        );

        // Verify that state is retained for a non-control log message
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({"foo": "bar"}))),
            Some("{\"foo\":\"bar\",\"active_faults\":{\"network_partition\":{\"vtime\":1.0},\"network_clog\":{\"vtime\":3.0},\"node_throttle\":{\"c\":2.0},\"clock_skip\":{\"cumulative_offset\":10.5,\"vtime\":4.0}}}".to_string())
        );

        // Send a fault injector pause message
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "source": {
                    "name": "fault_injector"
                },
                "info": {
                    "message": "status",
                    "details": {
                        "paused": true
                    }
                }
            }))),
            Some("{\"source\":{\"name\":\"fault_injector\"},\"info\":{\"message\":\"status\",\"details\":{\"paused\":true}},\"active_faults\":{\"clock_skip\":{\"cumulative_offset\":10.5,\"vtime\":4.0}}}".to_string())
        );
    }

    #[test]
    fn clock_offsets_are_combined() {
        let mut transformer = FaultAnnotator::default();

        // Open a network partition fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "1"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "skip",
                    "type": "clock",
                    "details": {
                        "offset": 10.5
                    }
                }
            }))),
            Some("{\"moment\":{\"vtime\":1.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"skip\",\"type\":\"clock\",\"details\":{\"offset\":10.5}},\"active_faults\":{\"clock_skip\":{\"cumulative_offset\":10.5,\"vtime\":1.0}}}".to_string())
        );

        // Open a node throttled fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "2"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "skip",
                    "type": "clock",
                    "details": {
                        "offset": 0.1
                    }
                }
            }))),
            Some("{\"moment\":{\"vtime\":2.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"skip\",\"type\":\"clock\",\"details\":{\"offset\":0.1}},\"active_faults\":{\"clock_skip\":{\"cumulative_offset\":10.6,\"vtime\":2.0}}}".to_string())
        );

        // Open a network clog fault window
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": {
                    "vtime": "3"
                },
                "source": {
                    "name": "fault_injector"
                },
                "fault": {
                    "name": "skip",
                    "type": "clock",
                    "details": {
                        "offset": -2.3
                    }
                }
            }))),
            Some("{\"moment\":{\"vtime\":3.0},\"source\":{\"name\":\"fault_injector\"},\"fault\":{\"name\":\"skip\",\"type\":\"clock\",\"details\":{\"offset\":-2.3}},\"active_faults\":{\"clock_skip\":{\"cumulative_offset\":8.3,\"vtime\":3.0}}}".to_string())
        );
    }

    #[test]
    fn empty_affected_nodes_does_not_open_network_window() {
        let mut transformer = FaultAnnotator::default();

        // Open a real window first
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "clog",
                    "type": "network",
                    "affected_nodes": ["node-1"],
                    "max_duration": 100
                }
            })
        ));

        // Empty affected_nodes: network and node faults are only considered active if at least one node is affected,
        // so no new window is pushed and the existing one is unchanged.
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "2" },
                    "source": { "name": "fault_injector" },
                    "fault": {
                        "name": "clog",
                        "type": "network",
                        "affected_nodes": []
                    }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":2.0},"source":{"name":"fault_injector"},"#,
                    r#""fault":{"name":"clog","type":"network","affected_nodes":[]},"#,
                    r#""active_faults":{"network_clog":{"vtime":1.0}}}"#
                )
                .to_string()
            )
        );
    }

    #[test]
    fn missing_affected_nodes_does_not_open_network_window() {
        let mut transformer = FaultAnnotator::default();

        // Open a real window first
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 100
                }
            })
        ));

        // No affected_nodes field at all: same result — no new window
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "2" },
                    "source": { "name": "fault_injector" },
                    "fault": {
                        "name": "partition",
                        "type": "network"
                    }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":2.0},"source":{"name":"fault_injector"},"#,
                    r#""fault":{"name":"partition","type":"network"},"#,
                    r#""active_faults":{"network_partition":{"vtime":1.0}}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: untracked fault names produce no window
    // -----------------------------------------------------------------------

    #[test]
    fn untracked_fault_names_produce_empty_active_faults() {
        let mut transformer = FaultAnnotator::default();

        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "1" },
                    "source": { "name": "fault_injector" },
                    "fault": { "name": "kill" }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":1.0},"source":{"name":"fault_injector"},"#,
                    r#""fault":{"name":"kill"},"#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );

        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "2" },
                    "source": { "name": "fault_injector" },
                    "fault": { "name": "stop" }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":2.0},"source":{"name":"fault_injector"},"#,
                    r#""fault":{"name":"stop"},"#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    #[test]
    fn restore_after_only_untracked_faults_is_noop() {
        let mut transformer = FaultAnnotator::default();

        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": { "name": "kill" }
            })
        ));

        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "2" },
                    "source": { "name": "fault_injector" },
                    "fault": {
                        "name": "restore",
                        "type": "network",
                        "affected_nodes": ["ALL"]
                    }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":2.0},"source":{"name":"fault_injector"},"#,
                    r#""fault":{"name":"restore","type":"network","affected_nodes":["ALL"]},"#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: non-fault_injector sources do not open windows
    // -----------------------------------------------------------------------

    #[test]
    fn fault_fields_from_non_fault_injector_source_are_ignored() {
        let mut transformer = FaultAnnotator::default();

        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "1" },
                    "source": { "name": "some_other_source" },
                    "fault": {
                        "name": "partition",
                        "type": "network",
                        "affected_nodes": ["ALL"]
                    }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":1.0},"source":{"name":"some_other_source"},"#,
                    r#""fault":{"name":"partition","type":"network","affected_nodes":["ALL"]},"#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: event without a vtime still gets active_faults
    // (and gets no vtime field added)
    // -----------------------------------------------------------------------

    #[test]
    fn event_without_vtime_still_gets_active_faults() {
        let mut transformer = FaultAnnotator::default();

        // Open a partition window at a known vtime
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"]
                }
            })
        ));

        // Event with no moment at all: no expiry check, no vtime added, but active_faults injected
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({"output_text": "no moment here"}))),
            Some(
                concat!(
                    r#"{"output_text":"no moment here","#,
                    r#""active_faults":{"network_partition":{"vtime":1.0}}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: natural expiration — boundary semantics
    //
    // is_expired uses strict less-than: end_vtime < latest_vtime.
    // So at exactly end_vtime the window is still active; it expires only when
    // the next message arrives with a strictly greater vtime.
    // -----------------------------------------------------------------------

    #[test]
    fn fault_window_active_at_exact_end_vtime_expires_just_past_end() {
        let mut transformer = FaultAnnotator::default();

        // partition at vtime 5, max_duration=5s → end_vtime = 5 + 5 = 10
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "5" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 5
                }
            })
        ));

        // At exactly end_vtime (10): window is still active (end < latest is false when equal)
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "10" },
                    "output_text": "at exact end"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":10.0},"output_text":"at exact end","#,
                    r#""active_faults":{"network_partition":{"vtime":5.0}}}"#
                )
                .to_string()
            )
        );

        // Just past end_vtime: now expired
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "10.5" },
                    "output_text": "just past end"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":10.5},"output_text":"just past end","#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // vtime precision through the NDJSON paths
    // -----------------------------------------------------------------------

    #[test]
    fn fault_annotator_emits_full_precision_vtime_byte_identically() {
        let mut transformer = FaultAnnotator::default();

        // The full-precision seconds string becomes a JSON number carrying
        // the exact value, byte-for-byte (see src/vtime.rs).
        assert_eq!(
            transformer
                .try_transform(r#"{"moment":{"vtime":"398.4898056755774"},"output_text":"hi"}"#),
            Some(
                concat!(
                    r#"{"moment":{"vtime":398.4898056755774},"output_text":"hi","#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    /// The issue #191 guarantee over the whole tick domain: a vtime string
    /// the server sends survives the stream's parse -> normalize ->
    /// serialize pipeline byte-identically, as a JSON number.
    #[hegel::test]
    fn normalize_vtime_preserves_any_real_vtime_byte_for_byte(tc: hegel::TestCase) {
        let ticks = tc.draw(generators::integers::<u64>().max_value((1 << 53) - 1));
        let vtime = VTime::from_seconds(ticks as f64 / 4294967296.0).unwrap();

        let line = format!(r#"{{"moment":{{"vtime":"{vtime}"}},"output_text":"x"}}"#);
        let mut entry = serde_json::from_str::<Value>(&line).unwrap();
        normalize_vtime_field(&mut entry, "moment");
        assert_eq!(
            entry.to_string(),
            format!(r#"{{"moment":{{"vtime":{vtime}}},"output_text":"x"}}"#)
        );
    }

    #[test]
    fn normalize_vtime_field_converts_string_vtime_to_exact_number() {
        let mut entry = json!({"a": 1, "moment": {"vtime": "313.15126806590706"}, "z": 2});
        assert!(normalize_vtime_field(&mut entry, "moment").is_some());
        assert_eq!(
            entry.to_string(),
            r#"{"a":1,"moment":{"vtime":313.15126806590706},"z":2}"#
        );

        // No parseable vtime: the entry is untouched.
        let mut entry = json!({"moment": {"vtime": "n/a"}});
        assert!(normalize_vtime_field(&mut entry, "moment").is_none());
        assert_eq!(entry, json!({"moment": {"vtime": "n/a"}}));
    }

    // -----------------------------------------------------------------------
    // active_faults: partition without max_duration never expires naturally
    // -----------------------------------------------------------------------

    #[test]
    fn partition_without_max_duration_never_expires() {
        let mut transformer = FaultAnnotator::default();

        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"]
                    // no max_duration → end_vtime = None → is_expired always false
                }
            })
        ));

        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "1000" },
                    "output_text": "much later"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":1000.0},"output_text":"much later","#,
                    r#""active_faults":{"network_partition":{"vtime":1.0}}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: restore before natural expiration clears network faults
    // -----------------------------------------------------------------------

    #[test]
    fn restore_before_natural_expiration_clears_network_faults() {
        let mut transformer = FaultAnnotator::default();

        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 100
                }
            })
        ));

        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "5" },
                    "source": { "name": "fault_injector" },
                    "fault": {
                        "name": "restore",
                        "type": "network",
                        "affected_nodes": ["ALL"]
                    }
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":5.0},"source":{"name":"fault_injector"},"#,
                    r#""fault":{"name":"restore","type":"network","affected_nodes":["ALL"]},"#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: partition and clog expire independently
    // -----------------------------------------------------------------------

    #[test]
    fn partition_and_clog_expire_independently() {
        let mut transformer = FaultAnnotator::default();

        // Partition at vtime 5, max_duration=20 → expires after 25
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "5" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 20
                }
            })
        ));

        // Clog at vtime 10, max_duration=3 → expires after 13
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "10" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "clog",
                    "type": "network",
                    "affected_nodes": ["A"],
                    "max_duration": 3
                }
            })
        ));

        // At vtime 14: clog's end_vtime (13) < 14, so it expires; partition still active
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "14" },
                    "output_text": "clog expired, partition still active"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":14.0},"#,
                    r#""output_text":"clog expired, partition still active","#,
                    r#""active_faults":{"network_partition":{"vtime":5.0}}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: non-overlapping windows — first expires, new one
    // starts fresh with the new start_vtime
    // -----------------------------------------------------------------------

    #[test]
    fn non_overlapping_windows_start_fresh_after_expiry() {
        let mut transformer = FaultAnnotator::default();

        // First window: vtime 1, max_duration=3 → expires after 4
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 3
                }
            }))),
            Some(concat!(
                r#"{"moment":{"vtime":1.0},"source":{"name":"fault_injector"},"#,
                r#""fault":{"name":"partition","type":"network","affected_nodes":["ALL"],"max_duration":3},"#,
                r#""active_faults":{"network_partition":{"vtime":1.0}}}"#
            ).to_string())
        );

        // Second window at vtime 5, after the first has expired (5 > 4):
        // the old window is pruned before the new one is pushed, so the snapshot
        // reflects only the new window's start_vtime.
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": { "vtime": "5" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 3
                }
            }))),
            Some(concat!(
                r#"{"moment":{"vtime":5.0},"source":{"name":"fault_injector"},"#,
                r#""fault":{"name":"partition","type":"network","affected_nodes":["ALL"],"max_duration":3},"#,
                r#""active_faults":{"network_partition":{"vtime":5.0}}}"#
            ).to_string())
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: overlapping same-name windows — active_fault_dictionary
    // reports the earliest start_vtime among all live windows
    // -----------------------------------------------------------------------

    #[test]
    fn overlapping_windows_report_earliest_start_vtime() {
        let mut transformer = FaultAnnotator::default();

        // First partition at vtime 10, max_duration=5 → expires after 15
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "10" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 5
                }
            })
        ));

        // Second partition at vtime 14 (overlapping), max_duration=5 → expires after 19
        // Both windows are alive; active_fault_dictionary picks the min start_vtime (10)
        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": { "vtime": "14" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 5
                }
            }))),
            Some(concat!(
                r#"{"moment":{"vtime":14.0},"source":{"name":"fault_injector"},"#,
                r#""fault":{"name":"partition","type":"network","affected_nodes":["ALL"],"max_duration":5},"#,
                r#""active_faults":{"network_partition":{"vtime":10.0}}}"#
            ).to_string())
        );

        // At vtime 16: first window expired (15 < 16), second still alive (19 not < 16)
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "16" },
                    "output_text": "after first window expired"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":16.0},"output_text":"after first window expired","#,
                    r#""active_faults":{"network_partition":{"vtime":10.0}}}"#
                )
                .to_string()
            )
        );

        // At vtime 20: second window also expired (19 < 20)
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "20" },
                    "output_text": "after both expired"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":20.0},"output_text":"after both expired","#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: pause preserves clock windows
    // -----------------------------------------------------------------------

    #[test]
    fn fault_injector_pause_preserves_clock_windows() {
        let mut transformer = FaultAnnotator::default();

        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "skip",
                    "type": "clock",
                    "details": { "offset": 10.0 }
                }
            })
        ));

        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "2" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "partition",
                    "type": "network",
                    "affected_nodes": ["ALL"],
                    "max_duration": 100
                }
            })
        ));

        // Pause clears network and node windows; clock survives
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "source": { "name": "fault_injector" },
                    "info": {
                        "message": "status",
                        "details": { "paused": true }
                    }
                })
            )),
            Some(
                concat!(
                    r#"{"source":{"name":"fault_injector"},"#,
                    r#""info":{"message":"status","details":{"paused":true}},"#,
                    r#""active_faults":{"clock_skip":{"cumulative_offset":10.0,"vtime":1.0}}}"#
                )
                .to_string()
            )
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: multiple node containers tracked simultaneously
    // -----------------------------------------------------------------------

    #[test]
    fn multiple_containers_paused_simultaneously() {
        let mut transformer = FaultAnnotator::default();

        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "pause",
                    "type": "node",
                    "affected_nodes": ["A"],
                    "max_duration": 100
                }
            })
        ));

        assert_eq!(
            transformer.try_transform(&format!("{}", json!({
                "moment": { "vtime": "2" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "pause",
                    "type": "node",
                    "affected_nodes": ["B"],
                    "max_duration": 100
                }
            }))),
            Some(concat!(
                r#"{"moment":{"vtime":2.0},"source":{"name":"fault_injector"},"#,
                r#""fault":{"name":"pause","type":"node","affected_nodes":["B"],"max_duration":100},"#,
                r#""active_faults":{"node_pause":{"A":1.0,"B":2.0}}}"#
            ).to_string())
        );
    }

    // -----------------------------------------------------------------------
    // active_faults: node fault expires via max_duration
    // -----------------------------------------------------------------------

    #[test]
    fn node_fault_expires_via_max_duration() {
        let mut transformer = FaultAnnotator::default();

        // Throttle C at vtime 1, max_duration=5 → expires after 6
        transformer.try_transform(&format!(
            "{}",
            json!({
                "moment": { "vtime": "1" },
                "source": { "name": "fault_injector" },
                "fault": {
                    "name": "throttle",
                    "type": "node",
                    "affected_nodes": ["C"],
                    "max_duration": 5
                }
            })
        ));

        // Mid-window at vtime 3: still active
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "3.0" },
                    "output_text": "mid-window"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":3.0},"output_text":"mid-window","#,
                    r#""active_faults":{"node_throttle":{"C":1.0}}}"#
                )
                .to_string()
            )
        );

        // After expiry at vtime 7 (6 < 7): empty
        assert_eq!(
            transformer.try_transform(&format!(
                "{}",
                json!({
                    "moment": { "vtime": "7" },
                    "output_text": "after expiry"
                })
            )),
            Some(
                concat!(
                    r#"{"moment":{"vtime":7.0},"output_text":"after expiry","#,
                    r#""active_faults":{}}"#
                )
                .to_string()
            )
        );
    }

    fn summary(
        run_id: &str,
        status: RunStatus,
        created: &str,
        launcher: &str,
        test_name: Option<&str>,
        description: Option<&str>,
    ) -> RunSummary {
        let parameters = if test_name.is_some() || description.is_some() {
            let mut extra = std::collections::HashMap::new();
            if let Some(name) = test_name {
                extra.insert("antithesis.test_name".to_string(), name.to_string());
            }
            Some(crate::api::RunParams {
                antithesis_config_image: None,
                antithesis_description: description.map(str::to_string),
                antithesis_duration: None,
                antithesis_fault_exclusions: None,
                antithesis_fault_tolerance: None,
                antithesis_filter_logs_matching: None,
                antithesis_filter_source_matching: None,
                antithesis_images: None,
                antithesis_is_ephemeral: None,
                antithesis_performance_tier: None,
                antithesis_report_recipients: None,
                antithesis_source: None,
                extra,
            })
        } else {
            None
        };
        RunSummary {
            run_id: run_id.to_string(),
            status,
            created_at: created.parse().unwrap(),
            started_at: None,
            completed_at: None,
            launcher: launcher.to_string(),
            launcher_display_name: None,
            creator: None,
            description: None,
            parameters,
            links: None,
        }
    }

    #[test]
    fn relative_time_is_compact() {
        let now = "2026-03-01T12:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .to_zoned_datetime(TimeZone::UTC);
        let ago = |then: &str| relative_time(then.parse().unwrap(), &now);
        assert_eq!(ago("2026-03-01T11:59:55Z"), "5s ago");
        assert_eq!(ago("2026-03-01T11:57:00Z"), "3m ago");
        assert_eq!(ago("2026-02-28T15:00:00Z"), "21h ago");
        assert_eq!(ago("2026-02-27T12:00:00Z"), "2d ago");
        assert_eq!(ago("2026-02-21T12:00:00Z"), "1w ago");
        // Clock skew: a slightly-future timestamp shows no age.
        assert_eq!(ago("2026-03-01T13:00:00Z"), "0s ago");
    }

    /// Months and years are calendar months and years.
    #[test]
    fn relative_time_counts_calendar_months_and_years() {
        let now = "2026-03-01T12:00:00Z"
            .parse::<Timestamp>()
            .unwrap()
            .to_zoned_datetime(TimeZone::UTC);
        let ago = |then: &str| relative_time(then.parse().unwrap(), &now);
        // 29 days, but one calendar month.
        assert_eq!(ago("2026-01-31T12:00:00Z"), "1mo ago");
        assert_eq!(ago("2026-02-01T12:00:00Z"), "1mo ago");
        assert_eq!(ago("2026-02-01T12:00:01Z"), "3w ago");
        // 364 days back is 11 months, and 365 is a calendar year.
        assert_eq!(ago("2025-03-02T12:00:00Z"), "11mo ago");
        assert_eq!(ago("2025-03-01T12:00:00Z"), "1y ago");
        assert_eq!(ago("2024-03-01T12:00:00Z"), "2y ago");
    }

    /// A day is a calendar day in the zone of `now`, so the day of a clock
    /// change counts as one day. The zone is a POSIX rule, because the Nix
    /// build has no time zone database.
    #[test]
    fn relative_time_counts_local_calendar_days() {
        let new_york = TimeZone::posix("EST5EDT,M3.2.0,M11.1.0").unwrap();
        let now = "2026-03-09T12:00:00-04:00"
            .parse::<Timestamp>()
            .unwrap()
            .to_zoned_datetime(new_york);
        // The clocks went forward on 2026-03-08, so 47 hours make 2 days.
        assert_eq!(
            relative_time("2026-03-07T12:00:00-05:00".parse().unwrap(), &now),
            "2d ago"
        );
    }

    #[test]
    fn minutes_render_via_human_duration() {
        assert_eq!(format_minutes("30"), "30m");
        assert_eq!(format_minutes("90"), "1h30m");
        // A value we can't parse falls back to the raw string rather than
        // dropping the row entirely.
        assert_eq!(format_minutes("soon"), "soon");
    }

    #[test]
    fn elapsed_is_wall_clock_with_second_precision() {
        let started: Timestamp = "2025-03-20T02:01:12Z".parse().unwrap();
        let end: Timestamp = "2025-03-20T02:31:45Z".parse().unwrap();
        assert_eq!(
            elapsed_duration(started, end).unwrap().to_string(),
            "30m33s"
        );
        // Clock skew (end before start) yields no elapsed rather than a negative.
        assert!(elapsed_duration(end, started).is_none());
    }

    #[test]
    fn runs_table_default_view_omits_description_and_bounds_test_name() {
        // Use a fixed past time so relative_time produces a stable-ish value.
        let runs = vec![summary(
            "abc-54-1",
            RunStatus::Completed,
            "2024-01-01T00:00:00Z",
            "basic_test",
            Some("a-very-long-test-name-that-should-be-truncated-on-a-narrow-terminal"),
            Some("issue #91: probe Antithesis behavior with empty test template dir"),
        )];

        let width = 80;
        let table = render_runs_table(&runs, width);
        let lines: Vec<&str> = table.lines().collect();

        assert!(lines[0].contains("RUN ID"));
        assert!(lines[0].contains("STATUS"));
        assert!(lines[0].contains("CREATED"));
        let header: Vec<&str> = lines[0].split("  ").filter(|h| !h.is_empty()).collect();
        assert_eq!(
            header.iter().map(|h| h.trim()).collect::<Vec<_>>(),
            ["RUN ID", "STATUS", "CREATED", "LAUNCHER", "RUN"]
        );

        assert!(lines[1].contains("abc-54-1"));
        assert!(lines[1].contains("completed"));
        // Test name is the final column, truncated with an ellipsis to fit, and
        // every line stays within the terminal width.
        assert!(lines[1].contains('…'));
        for line in &lines {
            assert!(
                line.chars().count() <= width,
                "line exceeds width {width}: {line}"
            );
        }
    }

    #[test]
    fn runs_long_view_renders_aligned_key_value_block() {
        let runs = vec![
            summary(
                "abc-54-1",
                RunStatus::Completed,
                "2024-01-01T00:00:00Z",
                "basic_test",
                Some("snouty-empty-tt"),
                Some("full description goes here"),
            ),
            summary(
                "def-54-2",
                RunStatus::Incomplete,
                "2024-01-02T00:00:00Z",
                "spanner",
                None,
                None,
            ),
        ];

        let out = render_runs_detail(&runs);
        // No table header — each field sits on its own aligned line. Every
        // block reserves the "Description" label whether or not it has one, so
        // the two blocks align with each other.
        assert!(!out.contains("RUN ID  "));
        assert!(out.contains("Run ID       abc-54-1"));
        assert!(out.contains("Status       completed"));
        assert!(out.contains("Test Name    snouty-empty-tt"));
        assert!(out.contains("Description  full description goes here"));
        // Second run omits the empty Test Name / Description rows, but keeps
        // the same label width.
        assert!(out.contains("Run ID       def-54-2"));
        assert!(out.contains("Status       incomplete"));
        // A blank line separates the two run blocks.
        assert!(out.contains("\n\n"));
    }

    #[test]
    fn runs_table_does_not_truncate_test_name_when_piped() {
        // `terminal_width()` returns usize::MAX for a non-tty so piped output
        // keeps the full RUN cell — `snouty runs | grep` must not miss a row.
        let long = "a-very-long-test-name-that-would-be-truncated-on-a-narrow-terminal";
        let runs = vec![summary(
            "abc-54-1",
            RunStatus::Completed,
            "2024-01-01T00:00:00Z",
            "basic_test",
            Some(long),
            None,
        )];
        let table = render_runs_table(&runs, usize::MAX);
        assert!(table.contains(long), "name was truncated: {table}");
        assert!(!table.contains('…'));
    }

    #[test]
    fn runs_table_shows_dash_not_launcher_when_run_has_no_text() {
        let runs = vec![summary(
            "abc-54-1",
            RunStatus::Completed,
            "2024-01-01T00:00:00Z",
            "debugging",
            None,
            None,
        )];
        let table = render_runs_table(&runs, 100);
        let row = table.lines().nth(1).unwrap();
        assert!(
            row.trim_end().ends_with("debugging  -"),
            "expected launcher, then a dash in RUN, got: {row}"
        );
    }

    /// The cell in `column` of a one-run table at `width` columns.
    fn cell(run: RunSummary, width: usize, column: usize) -> String {
        let table = render_runs_table(&[run], width);
        let row = table.lines().nth(1).unwrap();
        row.split("  ")
            .filter(|cell| !cell.is_empty())
            .nth(column)
            .unwrap()
            .trim()
            .to_string()
    }

    fn with_event_description(mut run: RunSummary, text: &str) -> RunSummary {
        run.parameters
            .get_or_insert_with(|| serde_json::from_value(json!({})).unwrap())
            .extra
            .insert(
                crate::params::ANT_EVENT_DESCRIPTION.to_string(),
                text.to_string(),
            );
        run
    }

    fn debugging_run(description: Option<&str>) -> RunSummary {
        summary(
            "abc-54-1",
            RunStatus::Cancelled,
            "2024-01-01T00:00:00Z",
            "debugging",
            None,
            description,
        )
    }

    #[test]
    fn runs_table_shows_whole_launcher_when_it_fits() {
        let mut run = debugging_run(Some("probe the stall"));
        run.launcher = "Basic Test (no faults)".to_string();
        assert_eq!(
            cell(run.clone(), 200, RUNS_TABLE_LAUNCHER),
            "Basic Test (no faults)"
        );
        run.launcher = String::new();
        assert_eq!(cell(run, 200, RUNS_TABLE_LAUNCHER), "-");
    }

    #[test]
    fn runs_table_cuts_launcher_before_run() {
        let mut run = debugging_run(Some(&"long description ".repeat(4)));
        run.launcher = "Basic Test (no faults)".to_string();
        let description = "long description ".repeat(4).trim_end().to_string();
        // Whole, the table is 121 columns wide. At 107, LAUNCHER is at its
        // 8-column floor and RUN is still whole.
        assert_eq!(
            cell(run.clone(), 121, RUNS_TABLE_LAUNCHER),
            "Basic Test (no faults)"
        );
        assert_eq!(cell(run.clone(), 107, RUNS_TABLE_LAUNCHER), "Basic T…");
        assert_eq!(cell(run.clone(), 107, RUNS_TABLE_RUN), description);
        // Then RUN shrinks, and RUN ID stays whole.
        let table = render_runs_table(&[run.clone()], 80);
        assert!(
            table.lines().all(|line| line.chars().count() <= 80),
            "{table}"
        );
        assert_eq!(cell(run.clone(), 80, RUNS_TABLE_LAUNCHER), "Basic T…");
        assert_eq!(
            cell(run.clone(), 80, RUNS_TABLE_RUN),
            "long description long description long …"
        );
        assert!(table.contains("abc-54-1  cancelled"), "{table}");
        // RUN stops at 8 columns, even when the table stays too wide.
        assert_eq!(cell(run.clone(), 40, RUNS_TABLE_RUN), "long de…");
    }

    #[test]
    fn runs_table_prefers_test_name_over_description() {
        let run = summary(
            "abc-54-1",
            RunStatus::Completed,
            "2024-01-01T00:00:00Z",
            "debugging",
            Some("nightly"),
            Some("probe the stall"),
        );
        let run = with_event_description(run, "debug this moment");
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), "nightly");
    }

    #[test]
    fn runs_table_shows_description_first_line_when_test_name_missing() {
        let run = debugging_run(Some("\n  probe the stall\x1b \nsecond line"));
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), r"probe the stall\x1B");
    }

    #[test]
    fn runs_table_reads_top_level_description() {
        let mut run = debugging_run(None);
        run.description = Some("top-level description".to_string());
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), "top-level description");
    }

    #[test]
    fn runs_table_prefers_top_level_description_over_parameter() {
        let mut run = debugging_run(Some("parameter description"));
        run.description = Some("top-level description".to_string());
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), "top-level description");
    }

    #[test]
    fn runs_table_shows_event_description_when_description_missing() {
        let run = with_event_description(debugging_run(None), "debug this moment\nmore");
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), "debug this moment");
    }

    #[test]
    fn runs_table_prefers_description_over_event_description() {
        let run = with_event_description(debugging_run(Some("probe the stall")), "debug this");
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), "probe the stall");
    }

    #[test]
    fn runs_table_skips_blank_description() {
        let run = with_event_description(debugging_run(Some(" \n ")), "\n");
        assert_eq!(cell(run, 100, RUNS_TABLE_RUN), "-");
    }

    #[test]
    fn runs_detail_shows_full_event_description_when_description_missing() {
        let run = with_event_description(debugging_run(None), "debug this moment\nand the next");
        let out = render_runs_detail(&[run]);
        assert!(out.contains("Description  debug this moment"), "got: {out}");
        assert!(out.contains("and the next"), "got: {out}");
    }

    #[test]
    fn runs_detail_prefers_description_over_event_description() {
        let run = with_event_description(debugging_run(Some("probe the stall")), "debug this");
        let out = render_runs_detail(&[run]);
        assert!(out.contains("Description  probe the stall"), "got: {out}");
        assert!(!out.contains("debug this"), "got: {out}");
    }

    #[test]
    fn runs_detail_shows_event_description_when_description_blank() {
        let run = with_event_description(debugging_run(Some(" \n ")), "debug this");
        let out = render_runs_detail(&[run]);
        assert!(out.contains("Description  debug this"), "got: {out}");
    }

    #[test]
    fn runs_table_truncates_long_description() {
        let run = debugging_run(Some(&"long description ".repeat(10)));
        let run_cell = cell(run, 80, RUNS_TABLE_RUN);
        assert!(run_cell.starts_with("long description"), "got: {run_cell}");
        assert!(run_cell.ends_with('…'), "got: {run_cell}");
    }

    #[test]
    fn runs_table_renders_dashes_when_test_name_and_launcher_missing() {
        let runs = vec![summary(
            "abc-54-1",
            RunStatus::Incomplete,
            "2024-01-01T00:00:00Z",
            "",
            None,
            None,
        )];
        let table = render_runs_table(&runs, 100);
        let lines: Vec<&str> = table.lines().collect();
        assert!(lines[1].contains("incomplete"));
        // A placeholder dash stands in for the missing test name (final column).
        assert!(
            lines[1].trim_end().ends_with('-'),
            "expected dash placeholder, got: {}",
            lines[1]
        );
    }

    mod run_scoped_errors {
        use super::*;
        use crate::auth::AuthenticationInfo;
        use crate::error::ApiError;
        use crate::settings::Settings;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn api_error(status: u16, server_message: &str) -> color_eyre::eyre::Report {
            color_eyre::eyre::Report::new(ApiError {
                status,
                message: "the Antithesis API rejected the request".to_string(),
                server_message: server_message.to_string(),
            })
        }

        fn run_in_progress() -> RunDetail {
            serde_json::from_value(json!({
                "run_id": "run-1",
                "status": "in_progress",
                "created_at": "2025-03-20T02:00:00Z",
                "launcher": "nightly"
            }))
            .unwrap()
        }

        // The server's text names API parameters that have no flag, so the
        // error is snouty's own.
        #[test]
        fn a_cold_moment_suggests_a_source_run() {
            for message in [
                "Moment not warm in the live run and no source_run_id provided.",
                "The requested moment is unavailable in this run. Provide source_run_id or \
                 source_session_id to restore it.",
                "The requested moment is not valid in the original run.",
            ] {
                let err = explain_exec_error(
                    &run_in_progress(),
                    "-123",
                    "snouty debug",
                    None,
                    api_error(400, message),
                );
                assert_eq!(err.to_string(), "moment -123 is not loaded in run run-1");
                let debug = format!("{err:?}");
                assert!(debug.contains("use --source-run-id to load"), "{debug}");
                assert!(!debug.contains("source_run_id"), "{debug}");
            }
        }

        // A cold moment that the source cannot load names the source, and
        // the suggestion names the flag that gave it.
        #[test]
        fn a_cold_moment_with_a_source_names_the_source() {
            let source = RewarmSource::Run("src-1".parse().unwrap());
            let err = explain_exec_error(
                &run_in_progress(),
                "-123",
                "snouty debug",
                Some(&source),
                api_error(
                    400,
                    "The requested moment is not valid in the original run.",
                ),
            );
            assert_eq!(
                err.to_string(),
                "snouty could not load moment -123 from run src-1"
            );
            let debug = format!("{err:?}");
            assert!(
                debug.contains("check that --source-run-id names the run the moment comes from"),
                "{debug}"
            );
        }

        // A source on another tier is rejected before any rewarm. The
        // suggestion starts a debugging session from the source, which is on
        // the source's tier.
        #[test]
        fn a_source_on_another_tier_suggests_a_debugging_session() {
            let source = RewarmSource::Run("src-1".parse().unwrap());
            let err = explain_exec_error(
                &run_in_progress(),
                "-123",
                "snouty debug --run-id src-1",
                Some(&source),
                api_error(
                    400,
                    "Bad request: The performance tier does not match between the current \
                     run and the moment that we are attempting to re-materialize.",
                ),
            );
            assert_eq!(
                err.to_string(),
                "run src-1 is on a different performance tier than run run-1"
            );
            let debug = format!("{err:?}");
            assert!(
                debug.contains("start a debugging session at this moment with:\n  snouty debug --run-id src-1"),
                "{debug}"
            );
        }

        // Only the 400 of a stopped run says that the run has ended. A
        // rejected credential keeps its own error.
        #[test]
        fn a_stopped_run_explains_only_its_400() {
            let mut run = run_in_progress();
            run.status = RunStatus::Completed;
            let err = explain_exec_error(
                &run,
                "-123",
                "snouty debug",
                None,
                api_error(400, "Run run-1 has ended. Commands require an active run."),
            );
            assert_eq!(
                err.to_string(),
                "run run-1 is completed, and `runs exec` needs a run that is in progress"
            );
            for status in [401, 403] {
                let err =
                    explain_exec_error(&run, "-123", "snouty debug", None, api_error(status, ""));
                assert_eq!(api_error_status(&err), Some(status));
                assert!(!format!("{err:?}").contains("in progress"), "{err:?}");
            }
        }

        fn test_api(base_url: &str) -> AntithesisApi {
            AntithesisApi::build(
                &Settings::for_test_base_url(base_url),
                AuthenticationInfo::ApiKey {
                    api_key: FAKE_API_KEY_A.to_owned(),
                },
                false,
                crate::api::ResponseCache::Disabled,
            )
            .unwrap()
        }

        pub(super) async fn mock_get_run(
            run_id: &str,
            status: u16,
            body: serde_json::Value,
        ) -> MockServer {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(format!("/api/v0/runs/{run_id}")))
                .respond_with(ResponseTemplate::new(status).set_body_json(body))
                .mount(&server)
                .await;
            server
        }

        #[tokio::test]
        async fn scoped_error_reports_missing_run_on_404_probe() {
            let server = mock_get_run("BAD-ID", 404, json!({"message": "nope"})).await;
            let api = test_api(&server.uri());
            let result =
                explain_run_scoped_error(&api, "BAD-ID", api_error(404, "Resource not found"))
                    .await;
            assert_eq!(format!("{result:#}"), "run not found: BAD-ID");
        }

        #[tokio::test]
        async fn scoped_error_keeps_original_when_run_exists() {
            // Endpoint 404'd but the run is real — surface the original error
            // rather than claiming the run is missing.
            let server = mock_get_run(
                "run-1",
                200,
                json!({
                    "run_id": "run-1",
                    "status": "in_progress",
                    "created_at": "2025-03-20T02:00:00Z",
                    "launcher": "nightly"
                }),
            )
            .await;
            let api = test_api(&server.uri());
            let result =
                explain_run_scoped_error(&api, "run-1", api_error(404, "endpoint 404")).await;
            assert_eq!(api_error_message(&result), Some("endpoint 404"));
            assert!(!format!("{result:#}").contains("run not found"));
        }

        // The logs endpoint's 404-with-existing-run means "bad moment", the
        // one case where snouty can name the next command.
        #[tokio::test]
        async fn logs_error_suggests_searching_for_moments_when_the_run_exists() {
            let server = mock_get_run(
                "run-1",
                200,
                json!({
                    "run_id": "run-1",
                    "status": "completed",
                    "created_at": "2025-03-20T02:00:00Z",
                    "launcher": "nightly"
                }),
            )
            .await;
            let api = test_api(&server.uri());
            let result =
                explain_logs_error(&api, "run-1", api_error(404, "Resource not found")).await;
            assert_eq!(
                result.to_string(),
                "no moment in run run-1 matches this input hash and vtime"
            );
            let debug = strip_ansi(&format!("{result:?}")).into_owned();
            assert!(
                debug.contains(
                    "Suggestion: search for a moment using `snouty runs events run-1 <search query>`"
                ),
                "got: {debug}"
            );
        }

        // The locations endpoint answers 404 while the run starts, and for a
        // while after the run is ready.
        #[tokio::test(start_paused = true)]
        async fn coverage_waits_while_the_run_starts() {
            let server = mock_get_run(
                "run-1",
                200,
                json!({
                    "run_id": "run-1",
                    "status": "in_progress",
                    "sub_status": "Ready",
                    "created_at": "2025-03-20T02:00:00Z",
                    "launcher": "nightly"
                }),
            )
            .await;
            let locations = "/api/v0/runs/run-1/coverage/locations";
            Mock::given(method("GET"))
                .and(path(locations))
                .respond_with(ResponseTemplate::new(404).set_body_json(json!({"message": "nope"})))
                .up_to_n_times(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path(locations))
                .respond_with(ResponseTemplate::new(200).set_body_string(
                    "{\"module_id\":\"m\",\"address\":\"1\",\"function\":\"f\"}\n",
                ))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());
            let stream = ready::send_when_ready(
                &api,
                "run-1",
                READY_POLL,
                coverage::COVERAGE_RETRY,
                || api.get_coverage_locations("run-1", None),
                |_, err| err,
            )
            .await
            .unwrap();
            let lines: Vec<Value> = stream.untag().try_collect().await.unwrap();
            assert_eq!(lines.len(), 1);
        }

        // A finished run's 404 fails at once. A retry would wait
        // READY_POLL, longer than the timeout. The clock is not paused: a
        // paused clock advances while the request waits.
        #[tokio::test]
        async fn coverage_fails_a_404_from_a_finished_run() {
            let server = mock_get_run(
                "run-1",
                200,
                json!({
                    "run_id": "run-1",
                    "status": "completed",
                    "created_at": "2025-03-20T02:00:00Z",
                    "launcher": "nightly"
                }),
            )
            .await;
            Mock::given(method("GET"))
                .and(path("/api/v0/runs/run-1/coverage/locations"))
                .respond_with(ResponseTemplate::new(404).set_body_json(json!({"message": "nope"})))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());
            let send = ready::send_when_ready(
                &api,
                "run-1",
                READY_POLL,
                coverage::COVERAGE_RETRY,
                || api.get_coverage_locations("run-1", None),
                |_, err| err,
            );
            let result = tokio::time::timeout(Duration::from_secs(5), send)
                .await
                .expect("the 404 fails without a retry");
            assert_eq!(api_error_status(&result.err().unwrap()), Some(404));
        }

        // A 404 from a run of a release before coverage fails at once, and
        // names the release that coverage needs.
        #[tokio::test]
        async fn coverage_fails_a_404_from_a_run_before_coverage() {
            let run_id = "ffffffffffffffffffffffffffffffff-67-0";
            let server = mock_get_run(
                run_id,
                200,
                json!({
                    "run_id": run_id,
                    "status": "in_progress",
                    "sub_status": "Ready",
                    "created_at": "2025-03-20T02:00:00Z",
                    "launcher": "nightly"
                }),
            )
            .await;
            Mock::given(method("GET"))
                .and(path(format!("/api/v0/runs/{run_id}/coverage/locations")))
                .respond_with(ResponseTemplate::new(404).set_body_json(json!({"message": "nope"})))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());
            let send = ready::send_when_ready(
                &api,
                run_id,
                READY_POLL,
                coverage::COVERAGE_RETRY,
                || api.get_coverage_locations(run_id, None),
                coverage::explain_coverage_error,
            );
            let err = tokio::time::timeout(Duration::from_secs(5), send)
                .await
                .expect("the 404 fails without a retry")
                .err()
                .unwrap();
            let debug = strip_ansi(&format!("{err:?}")).into_owned();
            assert!(debug.contains("has no coverage locations"), "{debug}");
            assert!(debug.contains("release 67.6 or later"), "{debug}");
        }

        // A missing run keeps the plain "run not found" with no moment talk.
        #[tokio::test]
        async fn logs_error_reports_a_missing_run_without_the_suggestion() {
            let server = mock_get_run("BAD-ID", 404, json!({"message": "nope"})).await;
            let api = test_api(&server.uri());
            let result =
                explain_logs_error(&api, "BAD-ID", api_error(404, "Resource not found")).await;
            assert_eq!(format!("{result:#}"), "run not found: BAD-ID");
            assert!(!format!("{result:?}").contains("runs events"));
        }

        #[tokio::test]
        async fn scoped_error_propagates_non_404_probe_failure() {
            // get_run fails with a 502 (not a 404): the run-scoped error must NOT
            // be misreported as "run not found"; the probe's own error wins.
            let server = mock_get_run("run-1", 502, json!({"message": "bad gateway"})).await;
            let api = test_api(&server.uri());
            let result =
                explain_run_scoped_error(&api, "run-1", api_error(404, "endpoint 404")).await;
            assert!(!format!("{result:#}").contains("run not found"));
            assert_eq!(api_error_status(&result), Some(502));
        }

        #[tokio::test]
        async fn scoped_error_passes_through_non_404_without_probing() {
            // A 500 from the endpoint never probes get_run and is surfaced as-is.
            let server = MockServer::start().await;
            // No mock mounted: a probe would 404 and wrongly say "run not found".
            let api = test_api(&server.uri());
            let result = explain_run_scoped_error(&api, "run-1", api_error(500, "boom 404")).await;
            assert_eq!(api_error_status(&result), Some(500));
            assert!(!format!("{result:#}").contains("run not found"));
        }
    }

    /// `runs wait` status transitions: each test mounts a sequence of
    /// `get_run` responses so the run's status changes between polls. Sub-30s
    /// intervals are fine here: the CLI enforces the floor, `wait_for_run`
    /// takes any `Duration`.
    mod wait {
        use super::*;
        use crate::auth::AuthenticationInfo;
        use crate::error::api_error_status;
        use crate::settings::Settings;
        use std::time::Duration;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        fn test_api(base_url: &str) -> AntithesisApi {
            AntithesisApi::build(
                &Settings::for_test_base_url(base_url),
                AuthenticationInfo::ApiKey {
                    api_key: FAKE_API_KEY_A.to_owned(),
                },
                false,
                crate::api::ResponseCache::Disabled,
            )
            .unwrap()
        }

        fn run_body(status: &str) -> serde_json::Value {
            json!({
                "run_id": "run-w",
                "status": status,
                "created_at": "2025-03-20T02:00:00Z",
                "launcher": "nightly"
            })
        }

        fn ready_run_body() -> serde_json::Value {
            let mut body = run_body("in_progress");
            body["sub_status"] = json!("Ready");
            body
        }

        /// Serve each status in order, the last one indefinitely.
        async fn mount_get_run_statuses(server: &MockServer, statuses: &[&str]) {
            mount_get_run_bodies(server, statuses.iter().map(|s| run_body(s)).collect()).await;
        }

        /// As [`mount_get_run_statuses`], with a whole run body per poll, each
        /// served at its own `run_id`. Wiremock matches in mount order and
        /// skips a mock whose `up_to_n_times` budget is spent.
        async fn mount_get_run_bodies(server: &MockServer, bodies: Vec<serde_json::Value>) {
            let count = bodies.len();
            for (i, body) in bodies.into_iter().enumerate() {
                let route = format!("/api/v0/runs/{}", body["run_id"].as_str().unwrap());
                let mock = Mock::given(method("GET"))
                    .and(path(&route))
                    .respond_with(ResponseTemplate::new(200).set_body_json(body));
                let mock = if i + 1 < count {
                    mock.up_to_n_times(1)
                } else {
                    mock
                };
                mock.mount(server).await;
            }
        }

        /// Sub-minute polling is fine below the CLI: the 1-minute floor is
        /// clap's, `wait_for_run` takes any interval.
        const FAST_POLL: Duration = Duration::from_millis(10);

        const JSON: EventOutput = EventOutput::Json {
            raw: false,
            annotate_faults: false,
        };

        fn true_exec() -> ExecRequest {
            ExecRequest {
                moment: Moment {
                    input_hash: "1".to_owned(),
                    vtime: "2.5".parse().unwrap(),
                },
                script: "true".to_owned(),
                container: None,
                timeout: None,
                output: ExecOutput::Script,
                rewarm: None,
            }
        }

        /// Answer commands in run-w as a ready run that does not accept them
        /// yet, verbatim from orbitinghail (release 67.0): `times` times, or
        /// always. A limited answer takes priority over [`mount_exec_exited`].
        async fn mount_exec_not_ready(server: &MockServer, times: Option<u64>) {
            let body = r#"{"message":"Run run-w is not ready yet. Try again shortly."}"#;
            let mock = Mock::given(method("POST"))
                .and(path("/api/v0/runs/run-w/command"))
                .respond_with(ResponseTemplate::new(400).set_body_string(body));
            match times {
                Some(times) => mock.up_to_n_times(times).with_priority(1),
                None => mock,
            }
            .mount(server)
            .await;
        }

        /// Answer every command in run-w with an exit status of 0.
        async fn mount_exec_exited(server: &MockServer) {
            let result = crate::testutils::mock_exec_exited(Some(0));
            Mock::given(method("POST"))
                .and(path("/api/v0/runs/run-w/command"))
                .respond_with(ResponseTemplate::new(200).set_body_string(format!("{result}\n")))
                .mount(server)
                .await;
        }

        /// The stream of `run_id` answers `404 Resource not found` `misses`
        /// times, then opens with one `RUN_FINALIZED` line.
        async fn mount_stream(server: &MockServer, run_id: &str, misses: u64) {
            let route = format!("/api/v0/runs/{run_id}/stream");
            if misses > 0 {
                Mock::given(method("POST"))
                    .and(path(&route))
                    .respond_with(
                        ResponseTemplate::new(404)
                            .set_body_json(json!({"message": "Resource not found"})),
                    )
                    .up_to_n_times(misses)
                    .mount(server)
                    .await;
            }
            Mock::given(method("POST"))
                .and(path(route))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_string("{\"type\":\"RUN_FINALIZED\",\"data\":[]}\n"),
                )
                .mount(server)
                .await;
        }

        #[tokio::test]
        async fn the_stream_opens_after_a_ready_run_answers_404() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["in_progress"]).await;
            mount_stream(&server, "run-w", 2).await;
            let api = test_api(&server.uri());

            let mut stream = open_run_stream(&api, "run-w", &[], FAST_POLL)
                .await
                .unwrap();
            let line = stream.try_next().await.unwrap().unwrap();

            assert_eq!(line["type"], "RUN_FINALIZED");
        }

        #[tokio::test]
        async fn the_stream_reads_the_run_after_each_miss() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["in_progress"]).await;
            mount_stream(&server, "run-w", 2).await;
            let api = test_api(&server.uri());

            let _stream = open_run_stream(&api, "run-w", &[], FAST_POLL)
                .await
                .unwrap();

            assert_eq!(
                request_methods(&server).await,
                ["POST", "GET", "POST", "GET", "POST"]
            );
        }

        #[tokio::test]
        async fn the_stream_of_an_unknown_run_is_not_found() {
            let server =
                super::run_scoped_errors::mock_get_run("BAD-ID", 404, json!({"message": "nope"}))
                    .await;
            let api = test_api(&server.uri());

            let err = open_run_stream(&api, "BAD-ID", &[], FAST_POLL)
                .await
                .err()
                .unwrap();

            assert_eq!(err.to_string(), "run not found: BAD-ID");
        }

        #[tokio::test]
        async fn the_stream_stops_waiting_once_the_run_ends() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["in_progress", "completed"]).await;
            mount_stream(&server, "run-w", u64::MAX).await;
            let api = test_api(&server.uri());

            let open = open_run_stream(&api, "run-w", &[], FAST_POLL);
            let err = tokio::time::timeout(Duration::from_secs(5), open)
                .await
                .expect("an ended run must not keep the stream waiting")
                .err()
                .unwrap();

            assert_eq!(
                err.to_string(),
                "run run-w has finished, and has no status stream"
            );
        }

        #[tokio::test]
        async fn a_stream_error_outlives_a_failed_run_read() {
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path("/api/v0/runs/run-w/stream"))
                .respond_with(ResponseTemplate::new(403).set_body_json(json!({"message": "no"})))
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .and(path("/api/v0/runs/run-w"))
                .respond_with(ResponseTemplate::new(500).set_body_json(json!({"message": "boom"})))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());

            let err = open_run_stream(&api, "run-w", &[], FAST_POLL)
                .await
                .err()
                .unwrap();

            assert_eq!(api_error_status(&err), Some(403));
        }

        #[tokio::test]
        async fn a_run_with_status_unknown_is_an_error() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["unknown"]).await;
            mount_stream(&server, "run-w", u64::MAX).await;
            let api = test_api(&server.uri());

            let open = open_run_stream(&api, "run-w", &[], FAST_POLL);
            let err = tokio::time::timeout(Duration::from_secs(5), open)
                .await
                .expect("an unknown status must not keep the stream waiting")
                .err()
                .unwrap();

            assert_eq!(err.to_string(), "run run-w reported status \"unknown\"");
        }

        #[tokio::test]
        async fn a_run_from_before_the_stream_release_is_an_error() {
            let server = MockServer::start().await;
            let run_id = "0df9ac1f5155c14f88ea41f5ad503e07-64-0";
            let mut body = run_body("in_progress");
            body["run_id"] = json!(run_id);
            mount_get_run_bodies(&server, vec![body]).await;
            mount_stream(&server, run_id, u64::MAX).await;
            let api = test_api(&server.uri());

            let err = open_run_stream(&api, run_id, &[], FAST_POLL)
                .await
                .err()
                .unwrap();

            assert_eq!(
                err.to_string(),
                format!("run {run_id} has no status stream")
            );
        }

        #[tokio::test]
        async fn a_finished_run_without_a_stream_is_an_error() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["completed"]).await;
            mount_stream(&server, "run-w", u64::MAX).await;
            let api = test_api(&server.uri());

            let err = open_run_stream(&api, "run-w", &[], FAST_POLL)
                .await
                .err()
                .unwrap();

            assert_eq!(
                err.to_string(),
                "run run-w has finished, and has no status stream"
            );
        }

        #[tokio::test]
        async fn wait_polls_until_the_run_completes() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["starting", "in_progress", "completed"]).await;
            let api = test_api(&server.uri());

            let run = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Complete, |_| {})
                .await
                .unwrap();

            assert_eq!(run.status, RunStatus::Completed);
            // One poll per status: the loop stopped at the first terminal one.
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 3);
        }

        #[tokio::test]
        async fn wait_treats_every_terminal_state_as_success() {
            for status in ["completed", "cancelled", "incomplete"] {
                let server = MockServer::start().await;
                mount_get_run_statuses(&server, &["in_progress", status]).await;
                let api = test_api(&server.uri());

                let run = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Complete, |_| {})
                    .await
                    .unwrap();
                assert_eq!(run.status.to_string(), status);
            }
        }

        #[tokio::test]
        async fn wait_for_ready_stops_once_the_run_is_ready() {
            let server = MockServer::start().await;
            let bodies = vec![
                run_body("starting"),
                run_body("in_progress"),
                ready_run_body(),
                run_body("completed"),
            ];
            mount_get_run_bodies(&server, bodies).await;
            let api = test_api(&server.uri());

            let run = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Ready, |_| {})
                .await
                .unwrap();

            assert!(run.is_ready());
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 3);
        }

        #[tokio::test]
        async fn exec_waits_until_the_run_is_ready() {
            let server = MockServer::start().await;
            let bodies = vec![
                run_body("starting"),
                run_body("in_progress"),
                ready_run_body(),
            ];
            mount_get_run_bodies(&server, bodies).await;
            mount_exec_exited(&server).await;
            let api = test_api(&server.uri());
            exec_when_ready(&api, "run-w", true_exec(), FAST_POLL, JSON)
                .await
                .unwrap();

            assert_eq!(
                request_methods(&server).await,
                ["GET", "GET", "GET", "POST"]
            );
        }

        #[tokio::test]
        async fn exec_retries_while_a_ready_run_is_not_ready_yet() {
            let server = MockServer::start().await;
            mount_get_run_bodies(&server, vec![ready_run_body()]).await;
            mount_exec_not_ready(&server, Some(2)).await;
            mount_exec_exited(&server).await;
            let api = test_api(&server.uri());
            exec_when_ready(&api, "run-w", true_exec(), FAST_POLL, JSON)
                .await
                .unwrap();

            assert_eq!(
                request_methods(&server).await,
                ["GET", "POST", "GET", "POST", "GET", "POST"]
            );
        }

        #[tokio::test]
        async fn exec_stops_retrying_once_the_run_ends() {
            let server = MockServer::start().await;
            let bodies = vec![ready_run_body(), ready_run_body(), run_body("completed")];
            mount_get_run_bodies(&server, bodies).await;
            mount_exec_not_ready(&server, None).await;
            let api = test_api(&server.uri());
            let exec = exec_when_ready(&api, "run-w", true_exec(), FAST_POLL, JSON);
            let err = tokio::time::timeout(Duration::from_secs(5), exec)
                .await
                .expect("an ended run must not keep the command waiting")
                .unwrap_err();

            let report = format!("{err:?}");
            assert!(report.contains("run run-w is completed"), "got: {report}");
            assert_eq!(
                request_methods(&server).await,
                ["GET", "POST", "GET", "POST", "GET"]
            );
        }

        #[tokio::test]
        async fn exec_explains_a_run_that_ends_before_the_command() {
            let server = MockServer::start().await;
            mount_get_run_bodies(&server, vec![ready_run_body(), run_body("completed")]).await;
            let ended = "Run run-w has ended. Commands require an active run.";
            Mock::given(method("POST"))
                .and(path("/api/v0/runs/run-w/command"))
                .respond_with(ResponseTemplate::new(400).set_body_json(json!({ "message": ended })))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());

            let err = exec_when_ready(&api, "run-w", true_exec(), FAST_POLL, JSON)
                .await
                .unwrap_err();

            // The error reads the run after the refusal, not before the send.
            let report = format!("{err:?}");
            assert!(report.contains("run run-w is completed"), "got: {report}");
        }

        #[tokio::test]
        async fn exec_does_not_retry_another_400() {
            for message in [
                "Run run-w has ended. Commands require an active run.",
                // Not ready, but names a session, not the run.
                "Session s-1 is not ready yet. Try again shortly.",
            ] {
                let server = MockServer::start().await;
                mount_get_run_bodies(&server, vec![ready_run_body()]).await;
                Mock::given(method("POST"))
                    .and(path("/api/v0/runs/run-w/command"))
                    .respond_with(
                        ResponseTemplate::new(400).set_body_json(json!({ "message": message })),
                    )
                    .mount(&server)
                    .await;
                let api = test_api(&server.uri());
                let exec = exec_when_ready(&api, "run-w", true_exec(), FAST_POLL, JSON);
                let err = tokio::time::timeout(Duration::from_secs(5), exec)
                    .await
                    .expect("the command must not keep waiting")
                    .unwrap_err();

                assert_eq!(api_error_status(&err), Some(400));
                let methods = request_methods(&server).await;
                assert_eq!(methods, ["GET", "POST", "GET"], "message: {message}");
            }
        }

        #[tokio::test]
        async fn wait_for_ready_stops_at_a_complete_run() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["starting", "incomplete"]).await;
            let api = test_api(&server.uri());

            let run = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Ready, |_| {})
                .await
                .unwrap();

            assert_eq!(run.status, RunStatus::Incomplete);
        }

        #[tokio::test]
        async fn wait_fails_when_the_run_turns_unknown() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["in_progress", "unknown"]).await;
            let api = test_api(&server.uri());

            let err = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Complete, |_| {})
                .await
                .unwrap_err();

            let msg = format!("{err:#}");
            assert_eq!(msg, "run run-w reported status \"unknown\"", "got: {msg}");
            // The next steps ride along as notes on the full report.
            let report = format!("{err:?}");
            assert!(report.contains("snouty runs show run-w"), "got: {report}");
            assert!(!report.contains("snouty runs wait"), "got: {report}");
        }

        #[tokio::test]
        async fn wait_never_returns_while_the_run_is_in_progress() {
            let server = MockServer::start().await;
            mount_get_run_statuses(&server, &["in_progress"]).await;
            let api = test_api(&server.uri());

            // cmd_runs_wait bounds the wait exactly like this.
            let wait = wait_for_run(
                &api,
                "run-w",
                Duration::from_secs(3600),
                WaitUntil::Complete,
                |_| {},
            );
            tokio::time::timeout(Duration::from_secs(1), wait)
                .await
                .expect_err("a non-terminal run must keep the wait pending");

            // One immediate poll, then a one-hour tick the timeout cuts short.
            let requests = server.received_requests().await.unwrap();
            assert_eq!(requests.len(), 1);
        }

        #[tokio::test]
        async fn wait_timeout_cuts_off_a_hung_request() {
            // The HTTP client has no read timeout, so only the wrapping
            // tokio::time::timeout keeps a never-answering server from
            // hanging the command forever.
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/api/v0/runs/run-w"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(run_body("in_progress"))
                        .set_delay(Duration::from_secs(3600)),
                )
                .mount(&server)
                .await;
            let api = test_api(&server.uri());

            let wait = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Complete, |_| {});
            tokio::time::timeout(Duration::from_secs(1), wait)
                .await
                .expect_err("a hung request must not outlive the timeout");
        }

        #[tokio::test]
        async fn wait_reports_a_missing_run_immediately() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/api/v0/runs/BAD-ID"))
                .respond_with(ResponseTemplate::new(404).set_body_json(json!({"message": "nope"})))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());

            let err = wait_for_run(&api, "BAD-ID", FAST_POLL, WaitUntil::Complete, |_| {})
                .await
                .unwrap_err();
            assert_eq!(format!("{err:#}"), "run not found: BAD-ID");
        }

        #[tokio::test]
        async fn wait_passes_through_a_server_fault() {
            // Unlike a 404, a 500 must not be reshaped into "run not found".
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/api/v0/runs/run-w"))
                .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
                .mount(&server)
                .await;
            let api = test_api(&server.uri());

            let err = wait_for_run(&api, "run-w", FAST_POLL, WaitUntil::Complete, |_| {})
                .await
                .unwrap_err();
            assert_eq!(api_error_status(&err), Some(500));
        }

        /// Answer the count endpoint of `run_id` with `{"count": 3}`, or with
        /// the live endpoint's bare 404.
        async fn mount_count(server: &MockServer, run_id: &str, found: bool) {
            let response = if found {
                ResponseTemplate::new(200).set_body_json(json!({"count": 3}))
            } else {
                ResponseTemplate::new(404)
                    .set_body_raw(crate::testutils::MOCK_BARE_404_BODY, "application/json")
            };
            Mock::given(method("POST"))
                .and(path(format!("/api/v0/runs/{run_id}/events/search/count")))
                .respond_with(response)
                .mount(server)
                .await;
        }

        async fn request_methods(server: &MockServer) -> Vec<String> {
            let requests = server.received_requests().await.unwrap();
            requests.iter().map(|r| r.method.to_string()).collect()
        }

        async fn count_when_ready(api: &AntithesisApi, run_id: &str) -> Result<u64> {
            event_search::search_when_ready(api, run_id, FAST_POLL, || {
                api.count_run_events_query(run_id, "filter(ev => true)")
            })
            .await
        }

        #[tokio::test]
        async fn search_waits_until_the_run_is_ready() {
            let server = MockServer::start().await;
            let bodies = vec![
                run_body("starting"),
                run_body("in_progress"),
                ready_run_body(),
            ];
            mount_get_run_bodies(&server, bodies).await;
            mount_count(&server, "run-w", true).await;
            let api = test_api(&server.uri());

            let count = count_when_ready(&api, "run-w").await.unwrap();

            assert_eq!(count, 3);
            assert_eq!(
                request_methods(&server).await,
                ["GET", "GET", "GET", "POST"]
            );
        }

        #[tokio::test]
        async fn search_404_names_the_release_for_an_old_run() {
            let run_id = crate::testutils::MOCK_OLD_RELEASE_RUN;
            let server = MockServer::start().await;
            // A run from before release 64.0 has no sub-status, so it is
            // ready while in progress.
            let mut body = run_body("in_progress");
            body["run_id"] = json!(run_id);
            mount_get_run_bodies(&server, vec![body]).await;
            mount_count(&server, run_id, false).await;
            let api = test_api(&server.uri());

            let err = count_when_ready(&api, run_id).await.unwrap_err();

            assert_eq!(api_error_status(&err), Some(404));
            let report = format!("{err:?}");
            assert!(
                report.contains("tenant releases before 62.2 do not serve the events-search"),
                "got: {report}"
            );
            assert_eq!(request_methods(&server).await, ["GET", "POST", "GET"]);
        }

        #[tokio::test]
        async fn search_retries_a_404_while_a_new_run_is_ready() {
            let run_id = "0df9ac1f5155c14f88ea41f5ad503e07-64-0";
            let server = MockServer::start().await;
            let mut body = ready_run_body();
            body["run_id"] = json!(run_id);
            mount_get_run_bodies(&server, vec![body]).await;
            Mock::given(method("POST"))
                .and(path(format!("/api/v0/runs/{run_id}/events/search/count")))
                .respond_with(
                    ResponseTemplate::new(404)
                        .set_body_raw(crate::testutils::MOCK_BARE_404_BODY, "application/json"),
                )
                .up_to_n_times(1)
                .with_priority(1)
                .mount(&server)
                .await;
            mount_count(&server, run_id, true).await;
            let api = test_api(&server.uri());

            let count = count_when_ready(&api, run_id).await.unwrap();

            assert_eq!(count, 3);
            assert_eq!(
                request_methods(&server).await,
                ["GET", "POST", "GET", "POST"]
            );
        }

        #[tokio::test]
        async fn search_stops_retrying_once_the_run_ends() {
            let server = MockServer::start().await;
            let bodies = vec![ready_run_body(), ready_run_body(), run_body("completed")];
            mount_get_run_bodies(&server, bodies).await;
            mount_count(&server, "run-w", false).await;
            let api = test_api(&server.uri());

            let count = count_when_ready(&api, "run-w");
            let err = tokio::time::timeout(Duration::from_secs(5), count)
                .await
                .expect("an ended run must not keep the search waiting")
                .unwrap_err();

            assert_eq!(api_error_status(&err), Some(404));
            // A run from a release that serves the search gets no release hint.
            let report = format!("{err:?}");
            assert!(!report.contains("tenant releases before"), "got: {report}");
            assert_eq!(
                request_methods(&server).await,
                ["GET", "POST", "GET", "POST", "GET"]
            );
        }

        #[tokio::test]
        async fn ready_wait_follows_the_cache_headers() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/api/v0/runs/run-w"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .insert_header("cache-control", crate::testutils::CACHEABLE_CACHE_CONTROL)
                        .set_body_json(run_body("completed")),
                )
                .mount(&server)
                .await;
            let cache_dir = tempfile::tempdir().unwrap();
            let api = AntithesisApi::build(
                &Settings::for_test_base_url(&server.uri()),
                AuthenticationInfo::ApiKey {
                    api_key: FAKE_API_KEY_A.to_owned(),
                },
                false,
                crate::api::ResponseCache::Dir(cache_dir.path().to_path_buf()),
            )
            .unwrap();

            // The search stand-in reads the same cacheable run.
            for _ in 0..2 {
                event_search::search_when_ready(&api, "run-w", FAST_POLL, || api.get_run("run-w"))
                    .await
                    .unwrap();
            }

            // The completed run is cacheable, so only the first wait reaches
            // the server.
            assert_eq!(request_methods(&server).await, ["GET"]);
        }

        #[tokio::test]
        async fn search_of_an_unknown_run_says_run_not_found() {
            let server = MockServer::start().await;
            mount_count(&server, "BAD-ID", false).await;
            let api = test_api(&server.uri());

            let err = count_when_ready(&api, "BAD-ID").await.unwrap_err();

            assert_eq!(format!("{err:#}"), "run not found: BAD-ID");
            assert_eq!(request_methods(&server).await, ["GET"]);
        }

        const STARTED_AT: &str = "2025-03-20T02:00:00Z";

        /// A still-running `RunDetail`, started at [`STARTED_AT`], with the
        /// given `antithesis.duration` (minutes, or absent).
        fn active_run(duration_minutes: Option<&str>) -> RunDetail {
            let mut parameters = serde_json::Map::new();
            if let Some(d) = duration_minutes {
                parameters.insert("antithesis.duration".into(), json!(d));
            }
            serde_json::from_value(json!({
                "run_id": "run-w",
                "status": "in_progress",
                "created_at": STARTED_AT,
                "started_at": STARTED_AT,
                "launcher": "nightly",
                "parameters": parameters
            }))
            .unwrap()
        }

        fn minutes_after_start(minutes: i64) -> Timestamp {
            STARTED_AT.parse::<Timestamp>().unwrap() + SignedDuration::from_mins(minutes)
        }

        #[test]
        fn over_schedule_warns_past_twice_the_scheduled_duration() {
            let run = active_run(Some("30"));
            // Strictly past twice the schedule: exactly 2x does not warn.
            assert_eq!(over_schedule_warning(&run, minutes_after_start(60)), None);
            let warning = over_schedule_warning(&run, minutes_after_start(61)).unwrap();
            assert!(warning.contains("run run-w"), "got: {warning}");
            assert!(warning.contains("1h1m"), "got: {warning}");
            assert!(warning.contains("30m"), "got: {warning}");
        }

        #[test]
        fn over_schedule_needs_a_usable_schedule_and_a_start() {
            let far_out = minutes_after_start(1000);
            assert_eq!(over_schedule_warning(&active_run(None), far_out), None);
            assert_eq!(
                over_schedule_warning(&active_run(Some("bogus")), far_out),
                None
            );
            assert_eq!(over_schedule_warning(&active_run(Some("0")), far_out), None);

            // A run that hasn't started has no elapsed time to compare.
            let unstarted: RunDetail = serde_json::from_value(json!({
                "run_id": "run-w",
                "status": "starting",
                "created_at": STARTED_AT,
                "launcher": "nightly",
                "parameters": {"antithesis.duration": "30"}
            }))
            .unwrap();
            assert_eq!(over_schedule_warning(&unstarted, far_out), None);
        }
    }
}
