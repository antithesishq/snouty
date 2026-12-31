//! `find-run`: finds a run that suits a spec, through one index of the newest
//! completed runs that all the spec files of a staging run share.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::str::FromStr;
use std::time::Instant;

use color_eyre::eyre::OptionExt;
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use snouty::api::{AntithesisApi, CoverageModule, RunStatus, RunsFilterOptions};
use snouty::error::api_error_status;
use snouty::settings::Settings;
use snouty::testutils::uncached_api;
use testscript_rs::TestEnvironment;

use super::{
    COMMAND_TIMEOUT, block_on, err, is_staging, json_matches, record_time, wait_for_retry,
};

const INDEXED_RUNS: u64 = 100;
/// How many runs the index reads at the same time. Staging answers more reads
/// at once more slowly.
const PARALLEL_READS: usize = 8;
/// The most instances that the index counts of one module: one page of the
/// API.
const MAX_COUNTED_INSTANCES: usize = 1000;

/// A number that the index reads for a run. A run that has no such data does
/// not have the fact.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Fact {
    /// 1 for a run with build logs.
    BuildLogs,
    /// 1 for a run with a usage entry.
    Usage,
    /// The number of module instances, with at most [`MAX_COUNTED_INSTANCES`]
    /// of each module.
    Instances,
    /// The number of locations in the smallest module that lists two files or
    /// more. A module built without debug info lists one file, with no name.
    ModuleLocations,
}

impl FromStr for Fact {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, String> {
        match name {
            "build-logs" => Ok(Self::BuildLogs),
            "usage" => Ok(Self::Usage),
            "instances" => Ok(Self::Instances),
            "module-locations" => Ok(Self::ModuleLocations),
            _ => Err(format!(
                "unknown fact '{name}': expected build-logs, usage, instances or module-locations"
            )),
        }
    }
}

struct IndexedRun {
    run_id: String,
    /// The run as `runs list --json` prints it.
    json: serde_json::Value,
}

struct FoundRun {
    run_id: String,
    value: i64,
}

/// The first run whose value is at most `preferred`, or the first with a value
/// when `preferred` is not set. When each value is larger, the run with the
/// smallest one. Reads no more of `runs` than it needs.
async fn choose(
    runs: impl Stream<Item = color_eyre::Result<(String, Option<i64>)>>,
    preferred: Option<i64>,
) -> color_eyre::Result<Option<FoundRun>> {
    let mut runs = std::pin::pin!(runs);
    let mut smallest: Option<FoundRun> = None;
    while let Some((run_id, value)) = runs.try_next().await? {
        let Some(value) = value else {
            continue;
        };
        let found = FoundRun { run_id, value };
        if preferred.is_none_or(|preferred| value <= preferred) {
            return Ok(Some(found));
        }
        if smallest.as_ref().is_none_or(|s| value < s.value) {
            smallest = Some(found);
        }
    }
    Ok(smallest)
}

/// What the harness knows of the runs at one base URL. It reads each fact of
/// a run at most once, when a spec first needs it.
#[derive(Default)]
struct RunIndex {
    base_url: String,
    /// Newest first.
    runs: Vec<IndexedRun>,
    modules: RefCell<HashMap<String, Rc<[CoverageModule]>>>,
    facts: RefCell<HashMap<(Fact, String), Option<i64>>>,
}

impl RunIndex {
    async fn new(api: &AntithesisApi) -> color_eyre::Result<Self> {
        let options = RunsFilterOptions {
            status: Some(RunStatus::Completed),
            ..Default::default()
        };
        let runs = api
            .stream_runs_filtered(&options, INDEXED_RUNS.try_into()?)
            .and_then(async |run| {
                Ok(IndexedRun {
                    json: serde_json::to_value(&run)?,
                    run_id: run.run_id,
                })
            })
            .try_collect()
            .await?;
        Ok(Self {
            base_url: api.base_url().to_owned(),
            runs,
            ..Default::default()
        })
    }

    async fn modules(
        &self,
        api: &AntithesisApi,
        run_id: &str,
    ) -> color_eyre::Result<Rc<[CoverageModule]>> {
        if let Some(modules) = self.modules.borrow().get(run_id) {
            return Ok(Rc::clone(modules));
        }
        let modules: Vec<_> = match api.stream_run_modules(run_id).try_collect().await {
            Ok(modules) => modules,
            // `stream_run_modules` says this for a 404.
            Err(e) if e.to_string().ends_with("has no module list") => Vec::new(),
            Err(e) => return Err(e),
        };
        let modules: Rc<[_]> = modules.into();
        self.modules
            .borrow_mut()
            .insert(run_id.to_owned(), Rc::clone(&modules));
        Ok(modules)
    }

    async fn fact(
        &self,
        api: &AntithesisApi,
        fact: Fact,
        run_id: &str,
    ) -> color_eyre::Result<Option<i64>> {
        let key = (fact, run_id.to_owned());
        if let Some(&value) = self.facts.borrow().get(&key) {
            return Ok(value);
        }
        let value = match fact {
            Fact::BuildLogs => match api.get_run_build_logs(run_id).await {
                Ok(logs) => logs.untag().next().await.transpose()?.map(|_| 1),
                Err(e) if api_error_status(&e) == Some(404) => None,
                Err(e) => return Err(e),
            },
            Fact::Usage => api.get_usage(run_id).await?.map(|_| 1),
            Fact::Instances => {
                let mut instances = 0;
                for module in self.modules(api, run_id).await?.iter() {
                    instances += api
                        .stream_module_instances(run_id, &module.module_id)
                        .take(MAX_COUNTED_INSTANCES)
                        .try_fold(0, async |count, _| Ok(count + 1))
                        .await?;
                }
                (instances > 0).then_some(instances)
            }
            Fact::ModuleLocations => self
                .modules(api, run_id)
                .await?
                .iter()
                .filter(|module| module.num_files.is_some_and(|files| files >= 2))
                .map(|module| module.num_locations)
                .min(),
        };
        self.facts.borrow_mut().insert(key, value);
        Ok(value)
    }

    /// The run that [`choose`] takes of those that match `filters`, newest
    /// first, by their value of `fact`.
    async fn find(
        &self,
        api: &AntithesisApi,
        fact: Fact,
        preferred: Option<i64>,
        filters: &[String],
    ) -> color_eyre::Result<Option<FoundRun>> {
        let mut runs = Vec::new();
        for run in &self.runs {
            if json_matches(&run.json, filters)? {
                runs.push(run);
            }
        }
        let values = stream::iter(runs)
            .map(async |run| {
                let value = self.fact(api, fact, &run.run_id).await?;
                Ok((run.run_id.clone(), value))
            })
            .buffered(PARALLEL_READS);
        choose(values, preferred).await
    }
}

thread_local! {
    /// The staging specs run on one thread, so they share this index. Each
    /// mock server has a base URL of its own, and so an index of its own.
    static RUN_INDEX: RefCell<RunIndex> = RefCell::default();
}

/// A client for the server that the spec's snouty commands use.
fn api_client(env: &TestEnvironment) -> color_eyre::Result<AntithesisApi> {
    let settings = if is_staging() {
        Settings::resolve(None)?
    } else {
        Settings::default()
    };
    let base_url = match env.env_vars.get("ANTITHESIS_BASE_URL") {
        Some(url) => url.parse()?,
        None => settings.require_base_url()?,
    };
    let api_key = env
        .env_vars
        .get("ANTITHESIS_API_KEY")
        .ok_or_eyre("ANTITHESIS_API_KEY is not set; put mock-runs-server before find-run")?;
    uncached_api(&settings, &base_url, api_key.clone())
}

/// `find-run <fact> [-prefer <n>] [<filter>...]`: store the ID of the newest
/// completed run that has the fact and matches each filter as `$R_run_id`.
/// With `-prefer`, take the newest run whose value is at most `n`, or, when
/// there is none, the run with the smallest value.
pub fn cmd_find_run(env: &mut TestEnvironment, args: &[String]) -> testscript_rs::Result<()> {
    let label = format!("find-run {}", args.join(" "));
    let fail = |e: String| err(format!("{label}: {e}"));
    let (fact, preferred, filters) = match args {
        [fact, flag, n, filters @ ..] if flag == "-prefer" => {
            let n: i64 = n.parse().map_err(|e| fail(format!("'{n}': {e}")))?;
            (fact, Some(n), filters)
        }
        [fact, filters @ ..] => (fact, None, filters),
        [] => {
            return Err(fail(
                "requires <fact> [-prefer <n>] [<filter>...]".to_owned(),
            ));
        }
    };
    let fact: Fact = fact.parse().map_err(fail)?;
    let api = api_client(env).map_err(|e| fail(format!("{e:#}")))?;

    let start = Instant::now();
    RUN_INDEX.with_borrow_mut(|index| {
        let found = block_on(async {
            loop {
                let find = async {
                    if index.base_url != api.base_url() {
                        *index = RunIndex::new(&api).await?;
                    }
                    index.find(&api, fact, preferred, filters).await
                };
                match tokio::time::timeout(COMMAND_TIMEOUT, find).await {
                    Ok(found) => return found.map_err(|e| fail(format!("{e:#}"))),
                    // The index keeps each fact that it read before the stall.
                    Err(_) => {
                        wait_for_retry(&label, "    (find-run does not record them)\n").await?;
                    }
                }
            }
        })?;
        let Some(FoundRun { run_id, value }) = found else {
            return Err(fail(format!(
                "none of the newest {} completed runs has it",
                index.runs.len()
            )));
        };
        record_time(start.elapsed(), format!("{label}: {run_id} has {value}"));
        env.set_env_var("R_run_id", &run_id);
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chosen(values: &[(&str, Option<i64>)], preferred: Option<i64>) -> Option<(String, i64)> {
        let values = values.iter().map(|&(id, value)| Ok((id.to_owned(), value)));
        block_on(choose(stream::iter(values), preferred))
            .unwrap()
            .map(|found| (found.run_id, found.value))
    }

    #[test]
    fn choose_takes_the_newest_run_within_the_preference_else_the_smallest() {
        let runs = [
            ("none", None),
            ("large", Some(40)),
            ("medium", Some(30)),
            ("small", Some(9)),
            ("smaller", Some(5)),
        ];
        assert_eq!(chosen(&runs, None), Some(("large".to_owned(), 40)));
        assert_eq!(chosen(&runs, Some(30)), Some(("medium".to_owned(), 30)));
        assert_eq!(chosen(&runs, Some(1)), Some(("smaller".to_owned(), 5)));
        assert_eq!(chosen(&runs[..1], Some(1)), None);
    }
}
