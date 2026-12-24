mod support;

use std::net::TcpListener;
use std::time::{Duration, Instant};

use predicates::prelude::*;
use snouty::user_agent::user_agent_with;
use support::*;
use tempfile::TempDir;

#[test]
fn docs_search_returns_results() {
    snouty_docs()
        .args(["docs", "--offline", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"))
        .stdout(predicate::str::contains("Docker basics"));
}

#[test]
fn docs_update_sets_custom_user_agent() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .env("AI_AGENT", "test-harness_1-2-3")
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"));

    assert_eq!(
        mock_server.user_agent(),
        Some(user_agent_with(Some("test-harness/1.2.3")))
    );
}

#[test]
fn docs_update_user_agent_omits_agent_without_harness() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success();

    assert_eq!(mock_server.user_agent(), Some(user_agent_with(None)));
}

#[test]
fn docs_update_failure_with_cached_db_warns_and_uses_cache() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"));
    backdate_docs_check(&cache_dir);

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", "http://127.0.0.1:1")
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"))
        .stderr(predicate::str::contains(
            "Warning: failed to update docs, falling back to cached docs",
        ));
}

// The status of a failed download is a note under the error.
#[test]
fn docs_download_failure_notes_the_status() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            let _ =
                stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n");
        }
    });
    let cache_dir = TempDir::new().unwrap();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", url)
        .args(["docs", "search", "docker"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "Error: failed to download the documentation database",
        ))
        .stderr(predicate::str::contains(
            "Note: the documentation server answered 503 Service Unavailable",
        ));
}

#[test]
fn docs_update_goes_through_the_proxy() {
    let cache_dir = TempDir::new().unwrap();
    // Only the proxy, which is the docs server here, resolves the host.
    let proxy = MockDocsServer::start();
    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", "http://docs.invalid")
        .env("ANTITHESIS_HTTPS_PROXY", proxy.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"));
}

#[test]
fn docs_update_that_never_connects_times_out_and_uses_cache() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success();
    backdate_docs_check(&cache_dir);

    // The kernel accepts the TCP connection into the listener's backlog, and
    // nothing ever answers the TLS handshake, so the connect never completes.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();

    let start = Instant::now();
    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", format!("https://127.0.0.1:{port}"))
        // A second lasts 100 ms, so the 10 s connect timeout lasts 1 s.
        .env(snouty::testutils::TEST_SECOND_MS_VAR_NAME, "100")
        .args(["docs", "search", "docker"])
        .timeout(Duration::from_secs(60))
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"))
        .stderr(predicate::str::contains(
            "Warning: failed to update docs, falling back to cached docs",
        ))
        .stderr(predicate::str::contains("operation timed out"));
    let elapsed = start.elapsed();
    assert!(
        (Duration::from_secs(1)..Duration::from_secs(10)).contains(&elapsed),
        "the refresh gave up after {elapsed:?}, not after the connect timeout"
    );
}

#[test]
fn docs_auto_update_reuses_cached_db_until_etag_changes() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start_with_etag("test-etag-1");

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"));
    backdate_docs_check(&cache_dir);

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"));
    backdate_docs_check(&cache_dir);

    mock_server.set_etag("test-etag-2");

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success()
        .stdout(predicate::str::contains("/docs/guides/docker_basics/"));

    assert_eq!(
        mock_server.if_none_match_headers(),
        vec![
            None,
            Some("test-etag-1".to_string()),
            Some("test-etag-1".to_string())
        ]
    );

    let etag_path = cache_dir.path().join("snouty").join("docs.db.etag");
    assert_eq!(std::fs::read_to_string(etag_path).unwrap(), "test-etag-2");
}

fn docs_search(cache_dir: &TempDir, docs_url: &str) -> assert_cmd::assert::Assert {
    set_docs_cache_env(&mut snouty(), cache_dir)
        .env("ANTITHESIS_DOCS_URL", docs_url)
        .args(["docs", "search", "docker"])
        .assert()
        .success()
}

fn etag_mtime(cache_dir: &TempDir) -> std::time::SystemTime {
    std::fs::metadata(cached_docs_etag_path(cache_dir))
        .unwrap()
        .modified()
        .unwrap()
}

#[test]
fn docs_update_check_runs_at_most_once_per_interval() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    docs_search(&cache_dir, mock_server.url());
    docs_search(&cache_dir, mock_server.url());

    assert_eq!(mock_server.if_none_match_headers().len(), 1);
}

// An unchanged database (304) still counts as a check, so the next command
// within the interval skips the server.
#[test]
fn docs_unchanged_check_restarts_the_interval() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    docs_search(&cache_dir, mock_server.url());
    backdate_docs_check(&cache_dir);
    let backdated = etag_mtime(&cache_dir);
    docs_search(&cache_dir, mock_server.url());
    assert!(etag_mtime(&cache_dir) > backdated);
    docs_search(&cache_dir, mock_server.url());

    assert_eq!(mock_server.if_none_match_headers().len(), 2);
}

// A failed check leaves the last-check time alone, so the next command
// retries.
#[test]
fn docs_failed_check_does_not_restart_the_interval() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    docs_search(&cache_dir, mock_server.url());
    backdate_docs_check(&cache_dir);
    let backdated = etag_mtime(&cache_dir);
    docs_search(&cache_dir, "http://127.0.0.1:1").stderr(predicate::str::contains(
        "Warning: failed to update docs, falling back to cached docs",
    ));
    assert_eq!(etag_mtime(&cache_dir), backdated);

    docs_search(&cache_dir, mock_server.url());
    assert_eq!(mock_server.if_none_match_headers().len(), 2);
}

// A database the user deleted is downloaded again, even while its ETag file
// remains.
#[test]
fn docs_missing_db_is_downloaded_despite_a_leftover_etag() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    docs_search(&cache_dir, mock_server.url());
    std::fs::remove_file(cached_docs_db_path(&cache_dir)).unwrap();
    docs_search(&cache_dir, mock_server.url());

    assert_eq!(mock_server.if_none_match_headers(), vec![None, None]);
}

// A 304 whose check cannot be recorded is still a success: the cached docs
// are current.
#[cfg(unix)]
#[test]
fn docs_unchanged_check_in_a_read_only_cache_does_not_warn() {
    use std::os::unix::fs::PermissionsExt;

    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    docs_search(&cache_dir, mock_server.url());
    backdate_docs_check(&cache_dir);
    let etag = cached_docs_etag_path(&cache_dir);
    std::fs::set_permissions(&etag, std::fs::Permissions::from_mode(0o444)).unwrap();
    docs_search(&cache_dir, mock_server.url()).stderr(predicate::str::contains("Warning").not());

    assert_eq!(mock_server.if_none_match_headers().len(), 2);
}

#[test]
fn docs_check_time_in_the_future_is_stale() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    docs_search(&cache_dir, mock_server.url());
    std::fs::File::options()
        .write(true)
        .open(cached_docs_etag_path(&cache_dir))
        .unwrap()
        .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(3600))
        .unwrap();
    docs_search(&cache_dir, mock_server.url());

    assert_eq!(mock_server.if_none_match_headers().len(), 2);
}

#[test]
fn docs_downloaded_db_is_read_only() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .success();

    let metadata = std::fs::metadata(cached_docs_db_path(&cache_dir)).unwrap();
    assert!(metadata.permissions().readonly());
}

#[test]
fn docs_update_requires_etag_header() {
    let cache_dir = TempDir::new().unwrap();
    let mock_server = MockDocsServer::start_without_etag();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .env("ANTITHESIS_DOCS_URL", mock_server.url())
        .args(["docs", "search", "docker"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "server did not include an ETag header in the response",
        ));
}

#[test]
fn docs_search_json_flag() {
    let results = docs_search_json(&["sdk"]);
    assert!(!results.is_empty());

    let sdk_entry = results
        .iter()
        .find(|entry| entry.get("path").and_then(|v| v.as_str()) == Some("/docs/sdk/python_sdk/"));
    let sdk_entry = sdk_entry.expect("expected sdk result in JSON output");

    assert_eq!(
        sdk_entry.get("title").and_then(|v| v.as_str()),
        Some("Python SDK")
    );
    assert!(
        sdk_entry
            .get("snippet")
            .and_then(|v| v.as_str())
            .is_some_and(|snippet| snippet.contains("sdk-related result"))
    );
}

#[test]
fn docs_search_respects_limit() {
    let full_results = docs_search_json(&["test"]);
    assert!(full_results.len() > 2);

    let limited_output = snouty_docs()
        .args(["docs", "--offline", "search", "--json", "-n", "2", "test"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let limited_results = serde_json::from_slice::<serde_json::Value>(&limited_output)
        .unwrap()
        .as_array()
        .unwrap()
        .clone();

    assert_eq!(limited_results.len(), 2);
    assert_eq!(limited_results, full_results[..2]);
}

#[test]
fn docs_search_list_json_outputs_path_array() {
    snouty_docs()
        .args([
            "docs",
            "--offline",
            "search",
            "--list",
            "--json",
            "-n",
            "2",
            "test",
        ])
        .assert()
        .success()
        .stdout(concat!(
            "[\n",
            "  \"/docs/reference/test_patterns/\",\n",
            "  \"/docs/environment/fault_injection/\"\n",
            "]\n",
        ))
        .stderr(predicate::str::is_empty());
}

#[test]
fn docs_search_no_results() {
    snouty_docs()
        .args(["docs", "--offline", "search", "xyznonexistent999"])
        .assert()
        .success()
        .stderr(predicate::str::contains("No results found"));
}

#[test]
fn docs_search_json_no_results_returns_empty_array() {
    snouty_docs()
        .args(["docs", "--offline", "search", "--json", "xyznonexistent999"])
        .assert()
        .success()
        .stdout("[]\n")
        .stderr(predicate::str::is_empty());
}

#[test]
fn docs_search_list_json_no_results_returns_empty_array() {
    snouty_docs()
        .args([
            "docs",
            "--offline",
            "search",
            "--list",
            "--json",
            "xyznonexistent999",
        ])
        .assert()
        .success()
        .stdout("[]\n")
        .stderr(predicate::str::is_empty());
}

#[test]
fn docs_search_missing_db_with_offline_tells_user_to_remove_offline() {
    let cache_dir = TempDir::new().unwrap();

    set_docs_cache_env(&mut snouty(), &cache_dir)
        .args(["docs", "--offline", "search", "docker"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Documentation database not found"))
        .stderr(predicate::str::contains("remove --offline to download it"));
}

#[test]
fn docs_show_existing_page() {
    snouty_docs()
        .args(["docs", "--offline", "show", "getting_started"])
        .assert()
        .success()
        .stdout(predicate::str::contains("# Setup guide"))
        .stdout(predicate::str::contains("Docker Compose"));
}

#[test]
fn docs_show_strips_leading_slash() {
    snouty_docs()
        .args(["docs", "--offline", "show", "/getting_started/"])
        .assert()
        .success()
        .stdout(predicate::str::contains("# Setup guide"));
}

#[test]
fn docs_show_strips_docs_prefix() {
    snouty_docs()
        .args(["docs", "--offline", "show", "docs/getting_started"])
        .assert()
        .success()
        .stdout(predicate::str::contains("# Setup guide"));
}

#[test]
fn docs_show_accepts_full_antithesis_docs_url() {
    snouty_docs()
        .args([
            "docs",
            "--offline",
            "show",
            "https://antithesis.com/docs/getting_started/",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("# Setup guide"));
}

#[test]
fn docs_show_accepts_full_antithesis_docs_url_with_md_suffix() {
    snouty_docs()
        .args([
            "docs",
            "--offline",
            "show",
            "https://antithesis.com/docs/getting_started.md",
        ])
        .assert()
        .success()
        .stdout(predicate::str::contains("# Setup guide"));
}

#[test]
fn docs_show_missing_page_suggests() {
    snouty_docs()
        .args(["docs", "--offline", "show", "nonexistent_page"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "page not found: docs/nonexistent_page",
        ));
}

#[test]
fn docs_show_partial_match_suggests() {
    snouty_docs()
        .args(["docs", "--offline", "show", "sdk"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("did you mean"))
        .stderr(predicate::str::contains("/docs/sdk/python_sdk/"));
}

#[test]
fn docs_show_generated_sdk_page_points_at_language_index() {
    snouty_docs()
        .args([
            "docs",
            "--offline",
            "show",
            "/docs/generated/sdk/rust/antithesis_sdk/assert",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "the rust SDK reference docs are not part of the offline docs",
        ))
        .stderr(predicate::str::contains(
            "https://antithesis.com/docs/generated/sdk/rust/antithesis_sdk/",
        ))
        // Only the requested language is shown, not every SDK.
        .stderr(predicate::str::contains("golang").not());
}

#[test]
fn docs_show_generated_sdk_resolves_go_alias_to_golang() {
    // The human-facing SDK docs use `go`; the generated docs use `golang`.
    snouty_docs()
        .args(["docs", "--offline", "show", "generated/sdk/go/assert"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "the golang SDK reference docs are not part of the offline docs",
        ))
        .stderr(predicate::str::contains(
            "https://antithesis.com/docs/generated/sdk/golang/",
        ));
}

#[test]
fn docs_show_generated_sdk_unknown_language_uses_generic_hint() {
    // An unrecognized language (the alias table may be out of date) falls back
    // to the generic generated-page hint rather than a single SDK index.
    snouty_docs()
        .args(["docs", "--offline", "show", "generated/sdk/cpp/assert"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "generated pages (e.g. SDK references) are not included in the offline docs",
        ))
        .stderr(predicate::str::contains(
            "if this is a valid page, try https://antithesis.com/docs/generated/sdk/cpp/assert/",
        ));
}

#[test]
fn docs_show_generated_sdk_page_from_full_url_points_at_language_index() {
    snouty_docs()
        .args([
            "docs",
            "--offline",
            "show",
            "https://antithesis.com/docs/generated/sdk/golang/assert/",
        ])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "the golang SDK reference docs are not part of the offline docs",
        ))
        .stderr(predicate::str::contains(
            "https://antithesis.com/docs/generated/sdk/golang/",
        ));
}

#[test]
fn docs_show_generated_sdk_page_respects_custom_docs_url() {
    let mut cmd = snouty_docs();
    cmd.env("ANTITHESIS_DOCS_URL", "https://custom.example.com/docs");
    cmd.args(["docs", "--offline", "show", "generated/sdk/golang/assert"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "https://custom.example.com/docs/generated/sdk/golang/",
        ));
}

#[test]
fn docs_show_generated_root_hints_live_url() {
    snouty_docs()
        .args(["docs", "--offline", "show", "/docs/generated/"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "generated pages (e.g. SDK references) are not included in the offline docs",
        ))
        .stderr(predicate::str::contains(
            "if this is a valid page, try https://antithesis.com/docs/generated/",
        ));
}

#[test]
fn docs_show_non_generated_missing_page_no_generated_hint() {
    snouty_docs()
        .args(["docs", "--offline", "show", "nonexistent_page"])
        .assert()
        .failure()
        .stderr(predicate::str::contains("Generated pages").not());
}

#[test]
fn docs_tree_omits_docs_root_and_shows_titles() {
    snouty_docs()
        .args(["docs", "--offline", "tree"])
        .assert()
        .success()
        .stdout(predicate::str::contains("docs\n").not())
        .stdout(predicate::str::contains("guides\n"))
        .stdout(predicate::str::contains("docker_basics - Docker basics\n"))
        .stdout(predicate::str::contains(
            "multiverse_debugging - Multiverse debugging\n",
        ))
        .stdout(predicate::str::contains("overview - Overview\n"))
        .stdout(predicate::str::contains("python_sdk - Python SDK\n"))
        .stdout(predicate::str::contains("┗"))
        .stdout(predicate::str::contains("━"));
}

#[test]
fn docs_tree_depth_limits_output() {
    snouty_docs()
        .args(["docs", "--offline", "tree", "--depth", "1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("guides\n"))
        .stdout(predicate::str::contains(
            "multiverse_debugging - Multiverse debugging\n",
        ))
        .stdout(predicate::str::contains("docker_basics - Docker basics").not())
        .stdout(predicate::str::contains("overview - Overview").not());
}

#[test]
fn docs_tree_depth_short_flag_limits_output() {
    snouty_docs()
        .args(["docs", "--offline", "tree", "-d", "1"])
        .assert()
        .success()
        .stdout(predicate::str::contains("guides\n"))
        .stdout(predicate::str::contains(
            "multiverse_debugging - Multiverse debugging\n",
        ))
        .stdout(predicate::str::contains("docker_basics - Docker basics").not())
        .stdout(predicate::str::contains("overview - Overview").not());
}

#[test]
fn docs_tree_filter_matches_paths_and_preserves_ancestors() {
    snouty_docs()
        .args(["docs", "--offline", "tree", "overview"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "multiverse_debugging - Multiverse debugging\n",
        ))
        .stdout(predicate::str::contains("overview - Overview\n"))
        .stdout(predicate::str::contains("guides").not());
}

#[test]
fn docs_tree_filter_matches_titles_case_insensitively() {
    snouty_docs()
        .args(["docs", "--offline", "tree", "setup GUIDE"])
        .assert()
        .success()
        .stdout(predicate::str::contains("getting_started - Setup guide\n"))
        .stdout(predicate::str::contains("docker_basics").not());
}

#[test]
fn docs_tree_no_results_prints_message() {
    snouty_docs()
        .args(["docs", "--offline", "tree", "no-such-doc-page"])
        .assert()
        .success()
        .stderr(predicate::str::contains("No results found"));
}

#[test]
fn docs_sqlite_prints_path() {
    snouty_docs()
        .args(["docs", "--offline", "sqlite"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            docs_fixture_db_path().to_str().unwrap(),
        ));
}

#[test]
fn docs_search_multi_word_query() {
    snouty_docs()
        .args(["docs", "--offline", "search", "fault", "injection"])
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "/docs/environment/fault_injection/",
        ))
        .stdout(predicate::str::contains("Fault injection"));
}

#[test]
fn docs_search_conversational_query_prefers_content_terms() {
    let results = docs_search_json(&["what", "is", "antithesis"]);

    let first_path = results[0].get("path").and_then(|v| v.as_str());
    assert_ne!(first_path, Some("/docs/faq/what_is_a_poc/"));
}
