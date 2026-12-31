//! The HTTP client that every request starts from, and the text of an error
//! response.

use std::time::Duration;

use log::debug;
use reqwest::Client;

use crate::env::scaled_wait;
use crate::render::sanitize_multiline;

/// Caps connection setup (DNS, TCP, TLS) so no command hangs on an unreachable host.
/// Most callers set no read or total timeout: a connected request may run for a
/// long time. `snouty login` bounds its requests, because it must not hang.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// A reqwest builder with the connect timeout, and with a rustls crypto
/// provider installed: aws-lc-rs, unless another is already installed. reqwest
/// panics on `build` without one, so every client must start here.
#[allow(clippy::disallowed_methods)]
pub fn client_builder() -> reqwest::ClientBuilder {
    // Err means a provider is already installed, which is enough.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    Client::builder().connect_timeout(scaled_wait(CONNECT_TIMEOUT))
}

/// How much of an error response body to read. The events-search endpoint
/// echoes the full query in a rejection and puts the reason last (tenants
/// `orbitinghail` and a customer tenant), so a small limit cuts off the
/// reason and breaks the JSON. The limit stops a misbehaving proxy from making
/// snouty buffer an unbounded body.
const MAX_ERROR_BODY: usize = 64 * 1024;

/// Read up to [`MAX_ERROR_BODY`] of an error response, chunk by chunk, and drop
/// the rest. Truncating mid-character is fine — the result is only ever
/// displayed, and `from_utf8_lossy` renders a split character as `U+FFFD`.
pub async fn read_error_body(mut response: reqwest::Response) -> String {
    let mut body = Vec::new();
    while body.len() < MAX_ERROR_BODY {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = MAX_ERROR_BODY - body.len();
                body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            Ok(None) => break,
            Err(err) => return format!("<failed to read response body: {err}>"),
        }
    }
    String::from_utf8_lossy(&body).into_owned()
}

/// The human-readable text of an error response body.
///
/// The standard endpoints answer with `{"message": "…"}`, so unwrap that when
/// it's there. Anything else — an empty body, an HTML error page from an
/// intermediary, the launch endpoints' `{"statusCode", "runId"}` envelope, or a
/// shape the spec never described — is shown as it came, so the user still has
/// something to debug with. Echo the launch envelope: whether `runId` is
/// present shows if the test launcher or an intermediary made the rejection.
///
/// Runs of whitespace collapse to a single space in the unrecognized shapes,
/// so that an indented error page spends its characters on text rather than
/// on margins. A `message` keeps its own line breaks: the events-search
/// endpoint puts a caret line under the offending token.
pub fn error_body_message(body: &str) -> String {
    debug!("API error response body: {}", sanitize_multiline(body));
    let text = serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("message")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| body.split_whitespace().collect::<Vec<_>>().join(" "));

    // `render_report` splits the error from its `Note:`/`Suggestion:` tail at
    // the first blank line, so a message that carries one prints its tail twice.
    sanitize_multiline(text.trim())
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// Cut each line of `text` to 200 characters, so that an enormous error page
/// stays a usable note. Each line gets its own cut, because the last line of
/// a message often carries the reason.
pub fn cut_lines(text: &str) -> String {
    const MAX_LEN: usize = 200;
    text.lines()
        .map(|line| match line.char_indices().nth(MAX_LEN) {
            Some((offset, _)) => format!("{}…", &line[..offset]),
            None => line.to_string(),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use wiremock::{Mock, MockServer, ResponseTemplate, matchers};

    use super::*;

    async fn error_response(body: &str) -> reqwest::Response {
        let server = MockServer::start().await;
        Mock::given(matchers::any())
            .respond_with(ResponseTemplate::new(500).set_body_string(body))
            .mount(&server)
            .await;
        crate::testutils::http_get(server.uri()).await.unwrap()
    }

    // The read is bounded, so a proxy answering an error with a huge page cannot
    // make snouty buffer all of it just to print 200 characters.
    #[tokio::test]
    async fn read_error_body_stops_at_the_cap() {
        let response = error_response(&"x".repeat(MAX_ERROR_BODY * 3)).await;

        assert_eq!(read_error_body(response).await.len(), MAX_ERROR_BODY);
    }

    // A body under the cap is returned whole, so the bound never truncates a
    // real error message.
    #[tokio::test]
    async fn read_error_body_keeps_a_short_body_intact() {
        let response = error_response("upstream is down").await;

        assert_eq!(read_error_body(response).await, "upstream is down");
    }

    // The standard `{"message": …}` envelope is unwrapped; anything else is
    // shown verbatim so the user can still see what the server said.
    #[test]
    fn error_body_message_unwraps_the_standard_envelope() {
        assert_eq!(
            error_body_message(r#"{"message":"limit must be 1..100"}"#),
            "limit must be 1..100"
        );
        assert_eq!(
            error_body_message(r#"{"statusCode":404,"runId":null}"#),
            r#"{"statusCode":404,"runId":null}"#
        );
        assert_eq!(error_body_message(""), "");
    }

    // An intermediary's error page is multi-line and can be enormous;
    // collapse it onto one line, and the note caps it.
    #[test]
    fn an_html_page_becomes_one_capped_note_line() {
        let message = error_body_message(&format!(
            "<html>\n  <body>{}</body>\n</html>\n",
            "x".repeat(500)
        ));
        assert!(message.starts_with("<html> <body>xxx"), "got: {message}");
        assert!(!message.contains('\n'), "got: {message}");
        let note = cut_lines(&message);
        assert!(note.ends_with('…'), "got: {note}");
        assert_eq!(note.chars().count(), 201);
    }

    #[test]
    fn error_body_message_keeps_the_line_breaks_in_a_message() {
        assert_eq!(
            error_body_message(
                r#"{"message":"Event set DSL error: bogus_verb({x: \"y\"})\n^\ninvalid with_next"}"#
            ),
            "Event set DSL error: bogus_verb({x: \"y\"})\n^\ninvalid with_next"
        );
    }

    // A long first line would push the reason past a flat 200-character cut.
    // Each line gets the cap, so the reason still arrives.
    #[test]
    fn cut_lines_cuts_each_line() {
        let query = "y".repeat(500);
        let message = cut_lines(&format!("error: {query}\nat verb\ninvalid verb"));
        let lines: Vec<&str> = message.lines().collect();
        assert_eq!(lines.len(), 3, "got: {message}");
        assert!(lines[0].ends_with('…'), "got: {}", lines[0]);
        assert_eq!(lines[0].chars().count(), 201);
        assert_eq!(lines[1], "at verb");
        assert_eq!(lines[2], "invalid verb");
    }

    #[test]
    fn error_body_message_drops_a_blank_line() {
        assert_eq!(
            error_body_message(r#"{"message":"first\n\nsecond"}"#),
            "first\nsecond"
        );
    }

    // The body goes straight to the terminal, so it gets the same control-char
    // treatment as every other piece of untrusted API text: an escape sequence
    // in an intermediary's error page must not reach the user's terminal
    // unescaped.
    #[test]
    fn error_body_message_escapes_control_characters() {
        assert_eq!(
            error_body_message("oops\u{1b}[31m\u{7}"),
            r"oops\x1B[31m\x07"
        );
        // JSON-escaped inside the envelope, so it parses; the unwrapped message
        // is sanitized just like an unparsed body.
        assert_eq!(
            error_body_message(r#"{"message":"bad\u0007request"}"#),
            r"bad\x07request"
        );
    }
}
