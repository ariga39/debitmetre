use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, post};
use axum::Router;
use futures_util::{Stream, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use debitmetre::Gateway;

/// SHA-256 digest of the synthetic meter key `test-meter-key-machine-a`,
/// independently precomputed with `sha256sum` and OpenSSL `dgst -sha256`
/// (both tools agree); the gateway hashes the presented key at runtime.
const TEST_METER_KEY_DIGEST: &str =
    "82805ec33616c4aa802f141d3703fb17213fd8ced358f3a62348d8cf6e1ce051";

/// A synthetic Responses SSE terminal event with independently known token
/// counts (DESIGN.md §4): input_total=12, cache_read=4, cache_write=2,
/// output_total=5, reasoning=2, total=17, so uncached = 12-4-2 = 6 and the
/// accounting_quality is `complete`.
const STREAMING_RESPONSE_FIXTURE: &str = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-synthetic-01\",\"model\":\"synthetic-model-001\",\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4,\"cache_write_tokens\":2},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":17}}}\n\n";

/// A synthetic nonterminal SSE event (DESIGN.md §4.1): `response.output_text.delta`
/// is forwarded unchanged and is not a terminal event, so a stream reaching clean
/// EOF with only this event never observed `response.completed` or
/// `response.incomplete`.
const NONTERMINAL_SSE_FIXTURE: &str =
    "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"synthetic-delta-01\"}\n\n";

/// Parse the current JSONL usage-file content into records (audit seam).
fn read_jsonl(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

/// Poll the JSONL usage file until the background writer has flushed at least
/// `expected` records.
async fn wait_for_jsonl_records(path: &std::path::Path, expected: usize) -> Vec<serde_json::Value> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let records = read_jsonl(path);
        if records.len() >= expected {
            return records;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} JSONL records in {}; saw {}",
            path.display(),
            records.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Poll the JSONL usage file until the background writer has flushed a record.
async fn wait_for_jsonl_record(path: &std::path::Path) -> serde_json::Value {
    wait_for_jsonl_records(path, 1)
        .await
        .into_iter()
        .next()
        .expect("one JSONL record")
}

/// A synthetic `codex.rate_limits` SSE event as emitted by the official Codex
/// protocol. `rate_limits.secondary` is the weekly window
/// (`window_minutes = 10080`); `credits` carries the optional balance evidence.
fn quota_sse_event(secondary_used_percent: &str, secondary_reset_at: &str) -> String {
    format!(
        "event: codex.rate_limits\ndata: {{\"type\":\"codex.rate_limits\",\"plan_type\":\"pro\",\"rate_limits\":{{\"primary\":{{\"used_percent\":12.5,\"window_minutes\":300,\"reset_at\":1765000000}},\"secondary\":{{\"used_percent\":{secondary_used_percent},\"window_minutes\":10080,\"reset_at\":{secondary_reset_at}}}}},\"credits\":{{\"has_credits\":true,\"unlimited\":false,\"balance\":\"3.25\"}}}}\n\n"
    )
}

fn quota_sse_weekly_only(secondary_used_percent: &str, secondary_reset_at: &str) -> String {
    let used_percent: f64 = secondary_used_percent
        .parse()
        .expect("synthetic used percent");
    let reset_at: i64 = secondary_reset_at.parse().expect("synthetic reset time");
    let event = serde_json::json!({
        "type": "codex.rate_limits",
        "rate_limits": {
            "secondary": {
                "used_percent": used_percent,
                "window_minutes": 10080,
                "reset_at": reset_at
            }
        }
    });
    format!("event: codex.rate_limits\ndata: {event}\n\n")
}

fn quota_sse_credits_only(balance: &str) -> String {
    let event = serde_json::json!({
        "type": "codex.rate_limits",
        "credits": {
            "has_credits": true,
            "unlimited": false,
            "balance": balance
        }
    });
    format!("event: codex.rate_limits\ndata: {event}\n\n")
}

/// A synthetic terminal Responses SSE event whose body model is caller-supplied,
/// so parallel requests can be correlated with their own quota observations.
fn streaming_response_fixture(model: &str) -> String {
    format!(
        "event: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp-{model}\",\"model\":\"{model}\",\"usage\":{{\"input_tokens\":12,\"input_tokens_details\":{{\"cached_tokens\":4,\"cache_write_tokens\":2}},\"output_tokens\":5,\"output_tokens_details\":{{\"reasoning_tokens\":2}},\"total_tokens\":17}}}}}}\n\n"
    )
}

/// Upstream that splits a default-pool `codex.rate_limits` event across
/// transport chunks, follows it with an additional model-specific pool, then
/// waits before the terminal event. This exercises SSE chunk framing, the
/// default-pool identity rule, and the observation timestamp.
async fn chunked_quota_upstream_handler() -> Response {
    let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(4);
    tokio::spawn(async move {
        let default_event = quota_sse_event("100", "1765600000");
        let event_bytes = default_event.as_bytes();
        let split = event_bytes.len() / 2;
        let _ = tx
            .send(Ok(Bytes::from(event_bytes[..split].to_vec())))
            .await;
        let other_pool_event = "event: codex.rate_limits\ndata: {\"type\":\"codex.rate_limits\",\"metered_limit_name\":\"codex_other\",\"rate_limits\":{\"secondary\":{\"used_percent\":5,\"window_minutes\":10080,\"reset_at\":1765700000}}}\n\n";
        let mut second_chunk = event_bytes[split..].to_vec();
        second_chunk.extend_from_slice(other_pool_event.as_bytes());
        let _ = tx.send(Ok(Bytes::from(second_chunk))).await;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let _ = tx
            .send(Ok(Bytes::from(
                STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
            )))
            .await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(Body::from_stream(ReceiverStream::new(rx)))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[derive(Clone, Default)]
struct FakeUpstream {
    captured: Arc<Mutex<Vec<CapturedRequest>>>,
    received_body: Arc<Mutex<Option<Vec<u8>>>>,
    queue: Arc<Mutex<Vec<CannedResponse>>>,
    redirect_hits: Arc<Mutex<usize>>,
    dropped: Arc<Mutex<bool>>,
}

#[derive(Default)]
struct CannedResponse {
    status: StatusCode,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

#[derive(Default)]
struct CapturedRequest {
    method: String,
    path: String,
    body: Vec<u8>,
    headers: Vec<(String, String)>,
    query: Option<String>,
}

async fn fake_upstream_handler(
    State(upstream): State<FakeUpstream>,
    req: Request<Body>,
) -> Response {
    let method = req.method().to_string();
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(|q| q.to_string());
    let headers = req
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap_or_default().to_string(),
            )
        })
        .collect();
    let bytes = axum::body::to_bytes(req.into_body(), usize::MAX)
        .await
        .expect("fake upstream must read request body");
    upstream.captured.lock().unwrap().push(CapturedRequest {
        method,
        path,
        body: bytes.to_vec(),
        headers,
        query,
    });
    (StatusCode::CREATED, "opaque-upstream-body-01").into_response()
}

async fn spawn(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral listener");
    let addr = listener.local_addr().expect("resolved local address");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("server runs");
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn responses_route_authenticates_valid_key_and_forwards_to_fake_upstream() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(fake_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        &b"opaque-upstream-body-01"[..]
    );

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream received one request");
    assert_eq!(captured.method, "POST");
    assert_eq!(captured.path, "/responses");
    assert_eq!(captured.body, b"opaque-request-body-42");
}

/// A synthetic model-catalog response body: Codex model discovery
/// (`GET /v1/models?client_version=...`) returns a list JSON body that is not a
/// Responses usage shape, so it must be forwarded unchanged and never metered.
const MODELS_RESPONSE_FIXTURE: &str =
    "{\"object\":\"list\",\"data\":[{\"id\":\"gpt-5.2\"},{\"id\":\"o4-mini\"}]}";

#[tokio::test]
async fn get_v1_models_with_query_is_forwarded_to_fixed_upstream_with_semantics_intact() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .fallback(canned_upstream_handler)
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-semantic".to_string(),
                "models-semantic-01".to_string(),
            ),
        ],
        body: MODELS_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{gateway_url}/v1/models?client_version=0.149.1"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "model discovery must no longer be a local 404"
    );
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("models-semantic-01"),
        "upstream semantic headers preserved on model discovery"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        MODELS_RESPONSE_FIXTURE.as_bytes(),
        "model discovery body forwarded byte-for-byte"
    );

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream received the model-discovery request");
    assert_eq!(captured.method, "GET", "the caller's method is forwarded");
    assert_eq!(
        captured.path, "/models",
        "the path under /v1 maps below the fixed base"
    );
    assert_eq!(
        captured.query.as_deref(),
        Some("client_version=0.149.1"),
        "the caller's query is forwarded"
    );

    // A non-Responses provider endpoint is forwarded and lifecycle-logged, but
    // it is not a metering lifecycle: it must never write a canonical audit
    // record or invent usage (issue #29). Give any would-be writer a moment,
    // then require the usage file to still be empty.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        read_jsonl(&usage_file).is_empty(),
        "model discovery must not produce a canonical audit record"
    );
}

#[tokio::test]
async fn future_provider_path_is_forwarded_with_method_path_and_query_not_locally_404ed() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .fallback(canned_upstream_handler)
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![(
            "x-codex-semantic".to_string(),
            "future-path-semantic-01".to_string(),
        )],
        body: b"opaque-future-body-01".to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    // A path the current router has never enumerated: the generic /v1/* behavior
    // must forward it rather than answering a local 404 from a stale allowlist.
    let response = client
        .post(format!("{gateway_url}/v1/responses/batch?stream=false"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a future /v1/* path is forwarded, not locally 404ed"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        &b"opaque-future-body-01"[..],
        "future-path response body forwarded unchanged"
    );

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream received the future-path request");
    assert_eq!(captured.method, "POST");
    assert_eq!(captured.path, "/responses/batch");
    assert_eq!(captured.query.as_deref(), Some("stream=false"));
    assert_eq!(captured.body, b"opaque-request-body-42");
}

#[tokio::test]
async fn caller_request_target_cannot_escape_the_fixed_upstream_origin() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .fallback(canned_upstream_handler)
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![],
        body: b"opaque-origin-body-01".to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;
    let gateway_addr: SocketAddr = gateway_url
        .trim_start_matches("http://")
        .parse()
        .expect("gateway socket addr");

    // An absolute-form request target naming a hostile origin must still be
    // forwarded to the fixed upstream base, never to the attacker-controlled
    // scheme/host/port. The gateway builds its upstream URL only from the fixed
    // base plus the request's relative path.
    let request_head = b"GET http://attacker.example:9999/v1/models?client_version=1 HTTP/1.1\r\n\
Host: attacker.example\r\n\
X-Meter-Key: test-meter-key-machine-a\r\n\
Connection: close\r\n\
\r\n"
        .to_vec();

    let mut stream = TcpStream::connect(gateway_addr)
        .await
        .expect("connect to gateway");
    stream
        .write_all(&request_head)
        .await
        .expect("write absolute-form request");

    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("read response")
            .expect("read response byte");
        if n == 0 {
            break;
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n") {
            break;
        }
    }
    assert!(
        String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 200"),
        "an absolute-form target reaches the fixed upstream, got: {buf:?}"
    );

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("the fixed upstream observed the forwarded request");
    assert_eq!(captured.method, "GET");
    assert_eq!(captured.path, "/models");
    assert_eq!(captured.query.as_deref(), Some("client_version=1"));
}

#[tokio::test]
async fn accepted_streaming_response_is_forwarded_unchanged_and_records_known_usage() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "x-codex-semantic".to_string(),
                "synthetic-semantic-01".to_string(),
            ),
        ],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .header("authorization", "Bearer synthetic-oauth-token-01")
        .header("chatgpt-account-id", "synthetic-account-01")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("synthetic-semantic-01"),
        "caller-visible upstream headers preserved"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        STREAMING_RESPONSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream SSE"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        read_jsonl(&usage_file).len(),
        1,
        "exactly one audit record per accepted request"
    );
    assert_eq!(record["schema_version"], 1);
    assert_eq!(record["kind"], "request");
    assert!(
        record["event_id"].as_str().is_some_and(|id| !id.is_empty()),
        "a gateway-generated event_id exists"
    );
    assert!(
        record["timestamp"]
            .as_str()
            .is_some_and(|ts| ts.ends_with('Z')),
        "timestamp is a UTC RFC3339 string"
    );
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(
        record["account_hash"],
        "73f358e6a99bccc6cfbf76ea55b98146dc2800d138fd5b9fb9b2d2512824c0f6"
    );
    assert_eq!(record["operation"], "response");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(record["model"], "synthetic-model-001");
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);

    let serialized = serde_json::to_string(&record).expect("record serializes");
    for forbidden in [
        "test-meter-key-machine-a",
        "opaque-request-body-42",
        "resp-synthetic-01",
        "synthetic-oauth-token-01",
        "synthetic-account-01",
        "response.completed",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "usage record must never contain {forbidden:?} (privacy allowlist)"
        );
    }
}

/// The official Codex response-header rate-limit family carries the weekly
/// window as `x-codex-secondary-*` (`window_minutes = 10080`), plus optional
/// credit evidence. The gateway must record that observation as a separate
/// linked `kind=quota` record, leaving the request record's token facts intact.
#[tokio::test]
async fn weekly_quota_headers_are_recorded_as_a_linked_quota_observation() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "x-codex-primary-used-percent".to_string(),
                "42.5".to_string(),
            ),
            (
                "x-codex-primary-window-minutes".to_string(),
                "300".to_string(),
            ),
            (
                "x-codex-primary-reset-at".to_string(),
                "1765000000".to_string(),
            ),
            (
                "x-codex-secondary-used-percent".to_string(),
                "100".to_string(),
            ),
            (
                "x-codex-secondary-window-minutes".to_string(),
                "10080".to_string(),
            ),
            (
                "x-codex-secondary-reset-at".to_string(),
                "1765500000".to_string(),
            ),
            (
                "x-codex-credits-has-credits".to_string(),
                "true".to_string(),
            ),
            ("x-codex-credits-unlimited".to_string(), "false".to_string()),
            ("x-codex-credits-balance".to_string(), "12.5".to_string()),
        ],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .header("chatgpt-account-id", "synthetic-account-quota-01")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        STREAMING_RESPONSE_FIXTURE.as_bytes(),
        "quota observation never changes the forwarded response bytes"
    );

    let records = wait_for_jsonl_records(&usage_file, 2).await;
    assert_eq!(records.len(), 2, "one request record plus one quota record");
    let request = records
        .iter()
        .find(|record| record["kind"] == "request")
        .expect("request record");
    let quota = records
        .iter()
        .find(|record| record["kind"] == "quota")
        .expect("quota record");

    // Existing request accounting is unchanged.
    assert_eq!(request["usage"]["input_total"], 12);
    assert_eq!(request["usage"]["uncached"], 6);
    assert_eq!(request["usage"]["cache_read"], 4);
    assert_eq!(request["usage"]["cache_write"], 2);
    assert_eq!(request["usage"]["output_total"], 5);
    assert_eq!(request["usage"]["reasoning"], 2);
    assert_eq!(request["usage"]["total"], 17);

    assert_eq!(quota["schema_version"], 1);
    assert!(
        quota["event_id"].as_str().is_some_and(|id| !id.is_empty()),
        "the quota observation has its own record id"
    );
    assert_eq!(
        quota["request_event_id"], request["event_id"],
        "the quota observation is linked to the request record"
    );
    assert!(
        quota["timestamp"]
            .as_str()
            .is_some_and(|ts| ts.ends_with('Z')),
        "observation time is a UTC RFC3339 string"
    );
    assert_eq!(quota["machine_id"], "machine-a");
    assert_eq!(quota["account_hash"], request["account_hash"]);
    assert_eq!(quota["weekly"]["used_percent"], 100.0);
    assert_eq!(quota["weekly"]["window_minutes"], 10080);
    assert_eq!(quota["weekly"]["reset_at"], 1765500000);
    assert_eq!(quota["credits"]["has_credits"], true);
    assert_eq!(quota["credits"]["unlimited"], false);
    assert_eq!(quota["credits"]["balance"], 12.5);
    assert!(
        quota.get("usage").is_none(),
        "a quota observation carries no token usage and no per-request charge"
    );

    let serialized = serde_json::to_string(&quota).expect("quota record serializes");
    for forbidden in [
        "test-meter-key-machine-a",
        "synthetic-account-quota-01",
        "response.completed",
        "opaque-request-body-42",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "quota record must never contain {forbidden:?} (privacy allowlist)"
        );
    }
}

/// The official `codex.rate_limits` SSE event is also accepted as evidence and
/// supersedes an earlier header snapshot for the same request. The SSE event is
/// forwarded unchanged.
#[tokio::test]
async fn codex_rate_limits_sse_updates_the_linked_quota_observation() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let mut body = String::new();
    body.push_str(&quota_sse_event("100", "1765600000"));
    body.push_str(STREAMING_RESPONSE_FIXTURE);
    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            // An earlier header snapshot with a different weekly reading.
            (
                "x-codex-secondary-used-percent".to_string(),
                "80".to_string(),
            ),
            (
                "x-codex-secondary-window-minutes".to_string(),
                "10080".to_string(),
            ),
            (
                "x-codex-secondary-reset-at".to_string(),
                "1765500000".to_string(),
            ),
        ],
        body: body.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        body.as_bytes(),
        "the codex.rate_limits event is forwarded unchanged"
    );

    let records = wait_for_jsonl_records(&usage_file, 2).await;
    let request = records
        .iter()
        .find(|record| record["kind"] == "request")
        .expect("request record");
    let quota = records
        .iter()
        .find(|record| record["kind"] == "quota")
        .expect("quota record");
    assert_eq!(quota["request_event_id"], request["event_id"]);
    assert_eq!(quota["weekly"]["used_percent"], 100.0);
    assert_eq!(quota["weekly"]["window_minutes"], 10080);
    assert_eq!(quota["weekly"]["reset_at"], 1765600000);
    assert_eq!(quota["credits"]["balance"], 3.25);
}

/// Credits are retained only when the same event also carries the weekly
/// reading. Both event orders are covered: credits-only then weekly-only, and
/// weekly-only then credits-only. Neither quota record may inherit the other
/// event's balance.
#[tokio::test]
async fn credits_stay_with_the_weekly_event_they_were_observed_with() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let credits_first_model = "synthetic-credits-first";
    let mut credits_first = String::new();
    credits_first.push_str(&quota_sse_credits_only("11.5"));
    credits_first.push_str(&quota_sse_weekly_only("61", "1765810000"));
    credits_first.push_str(&streaming_response_fixture(credits_first_model));
    let credits_first_body = credits_first.into_bytes();
    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![("content-type".to_string(), "text/event-stream".to_string())],
        body: credits_first_body.clone(),
    });

    let weekly_first_model = "synthetic-weekly-first";
    let mut weekly_first = String::new();
    weekly_first.push_str(&quota_sse_weekly_only("62", "1765820000"));
    weekly_first.push_str(&quota_sse_credits_only("22.5"));
    weekly_first.push_str(&streaming_response_fixture(weekly_first_model));
    let weekly_first_body = weekly_first.into_bytes();
    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![("content-type".to_string(), "text/event-stream".to_string())],
        body: weekly_first_body.clone(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;
    let client = reqwest::Client::new();

    for expected_body in [credits_first_body, weekly_first_body] {
        let response = client
            .post(format!("{gateway_url}/v1/responses"))
            .header("x-meter-key", "test-meter-key-machine-a")
            .body("opaque-request-body-42")
            .send()
            .await
            .expect("caller reaches gateway");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .bytes()
                .await
                .expect("gateway response body")
                .as_ref(),
            expected_body.as_slice(),
            "quota events are forwarded unchanged"
        );
    }

    let records = wait_for_jsonl_records(&usage_file, 4).await;
    assert_eq!(
        records.len(),
        4,
        "two request records and two quota records"
    );
    let requests: Vec<_> = records
        .iter()
        .filter(|record| record["kind"] == "request")
        .collect();
    let quotas: Vec<_> = records
        .iter()
        .filter(|record| record["kind"] == "quota")
        .collect();
    assert_eq!(requests.len(), 2);
    assert_eq!(quotas.len(), 2);

    for (model, used_percent, reset_at) in [
        (credits_first_model, 61.0, 1765810000),
        (weekly_first_model, 62.0, 1765820000),
    ] {
        let request = requests
            .iter()
            .find(|record| record["model"] == model)
            .expect("request with the model");
        let quota = quotas
            .iter()
            .find(|record| record["request_event_id"] == request["event_id"])
            .expect("quota linked to its own request");
        assert_eq!(quota["weekly"]["used_percent"], used_percent);
        assert_eq!(quota["weekly"]["reset_at"], reset_at);
        assert!(
            quota["credits"].is_null(),
            "credits from a separate event must not attach to this weekly reading"
        );
    }

    let serialized = serde_json::to_string(&quotas).expect("quota records serialize");
    for balance in ["11.5", "22.5"] {
        assert!(
            !serialized.contains(balance),
            "separate credits-only event balance {balance:?} must not enter any quota record"
        );
    }
}

/// A quota event split across transport chunks is still observed, and its
/// timestamp is the chunk arrival time rather than the later request finish. An
/// additional model-specific pool is ignored so it cannot overwrite the
/// subscription weekly state.
#[tokio::test]
async fn chunked_codex_rate_limits_uses_event_time_and_default_pool_only() {
    let fake_app = Router::new().route("/responses", post(chunked_quota_upstream_handler));
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.expect("gateway response body");

    let records = wait_for_jsonl_records(&usage_file, 2).await;
    let request = records
        .iter()
        .find(|record| record["kind"] == "request")
        .expect("request record");
    let quota = records
        .iter()
        .find(|record| record["kind"] == "quota")
        .expect("quota record");
    assert_eq!(
        quota["weekly"]["used_percent"], 100.0,
        "default codex pool wins over the model-specific pool"
    );
    assert_eq!(quota["weekly"]["reset_at"], 1765600000);
    assert!(
        quota["timestamp"].as_str().expect("quota timestamp")
            < request["timestamp"].as_str().expect("request timestamp"),
        "quota timestamp is the event arrival time, not request finalization"
    );
}

/// Missing protocol fields stay missing: a weekly window without `reset_at`
/// records a null reset, and a non-numeric credit balance is discarded rather
/// than copied into the audit. A missing weekly window records no quota
/// observation at all, even when credits are available.
#[tokio::test]
async fn absent_quota_fields_are_never_invented() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    // Header-only weekly window with no reset timestamp and arbitrary text in
    // the balance header, which must never reach the audit.
    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "x-codex-secondary-used-percent".to_string(),
                "100".to_string(),
            ),
            (
                "x-codex-secondary-window-minutes".to_string(),
                "10080".to_string(),
            ),
            (
                "x-codex-credits-has-credits".to_string(),
                "true".to_string(),
            ),
            ("x-codex-credits-unlimited".to_string(), "false".to_string()),
            (
                "x-codex-credits-balance".to_string(),
                "not-a-number-SECRET".to_string(),
            ),
        ],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });
    // Only a 5h window plus credits: no weekly evidence, so no quota record.
    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "x-codex-primary-used-percent".to_string(),
                "42.5".to_string(),
            ),
            (
                "x-codex-primary-window-minutes".to_string(),
                "300".to_string(),
            ),
            (
                "x-codex-credits-has-credits".to_string(),
                "true".to_string(),
            ),
            ("x-codex-credits-unlimited".to_string(), "false".to_string()),
        ],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;
    let client = reqwest::Client::new();

    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.expect("gateway response body");

    let records = wait_for_jsonl_records(&usage_file, 2).await;
    let quota = records
        .iter()
        .find(|record| record["kind"] == "quota")
        .expect("weekly header produced a quota record");
    assert!(quota["weekly"]["reset_at"].is_null());
    assert_eq!(quota["credits"]["has_credits"], true);
    assert!(quota["credits"]["balance"].is_null());
    assert!(
        !serde_json::to_string(&quota)
            .expect("quota record serializes")
            .contains("not-a-number-SECRET"),
        "arbitrary balance header text must never enter the audit"
    );

    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.expect("gateway response body");

    let records = wait_for_jsonl_records(&usage_file, 3).await;
    assert_eq!(records.len(), 3, "second request records no quota line");
    assert_eq!(
        records
            .iter()
            .filter(|record| record["kind"] == "quota")
            .count(),
        1,
        "credits without a weekly window are not a weekly observation"
    );
}

/// A quota observation is attached even when the upstream rejects the request:
/// an exhausted weekly window commonly surfaces on a 429 response.
#[tokio::test]
async fn upstream_error_response_still_records_the_observed_weekly_quota() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::TOO_MANY_REQUESTS,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-secondary-used-percent".to_string(),
                "100".to_string(),
            ),
            (
                "x-codex-secondary-window-minutes".to_string(),
                "10080".to_string(),
            ),
            (
                "x-codex-secondary-reset-at".to_string(),
                "1765700000".to_string(),
            ),
        ],
        body: b"{\"error\":\"synthetic-rate-limit\"}".to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        b"{\"error\":\"synthetic-rate-limit\"}",
        "the upstream error body is forwarded unchanged"
    );

    let records = wait_for_jsonl_records(&usage_file, 2).await;
    let request = records
        .iter()
        .find(|record| record["kind"] == "request")
        .expect("request record");
    let quota = records
        .iter()
        .find(|record| record["kind"] == "quota")
        .expect("quota record");
    assert_eq!(request["outcome"], "upstream_error");
    assert!(request["usage"].is_null());
    assert_eq!(quota["request_event_id"], request["event_id"]);
    assert_eq!(quota["weekly"]["used_percent"], 100.0);
    assert_eq!(quota["weekly"]["reset_at"], 1765700000);
}

/// Two requests with different weekly observations and accounts keep their own
/// correlation: each quota record joins the request record it was observed
/// during, never another request's state.
#[tokio::test]
async fn quota_observations_correlate_with_their_own_request() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    for (model, used, reset) in [
        ("synthetic-model-001", "40", "1765800000"),
        ("synthetic-model-002", "100", "1765900000"),
    ] {
        upstream.queue.lock().unwrap().push(CannedResponse {
            status: StatusCode::OK,
            headers: vec![
                ("content-type".to_string(), "text/event-stream".to_string()),
                (
                    "x-codex-secondary-used-percent".to_string(),
                    used.to_string(),
                ),
                (
                    "x-codex-secondary-window-minutes".to_string(),
                    "10080".to_string(),
                ),
                ("x-codex-secondary-reset-at".to_string(), reset.to_string()),
            ],
            body: streaming_response_fixture(model).into_bytes(),
        });
    }

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;
    let client = reqwest::Client::new();

    for (account, model) in [
        ("synthetic-account-a", "synthetic-model-001"),
        ("synthetic-account-b", "synthetic-model-002"),
    ] {
        let response = client
            .post(format!("{gateway_url}/v1/responses"))
            .header("x-meter-key", "test-meter-key-machine-a")
            .header("chatgpt-account-id", account)
            .body("opaque-request-body-42")
            .send()
            .await
            .expect("caller reaches gateway");
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.bytes().await.expect("gateway response body");
        assert_eq!(body.as_ref(), streaming_response_fixture(model).as_bytes());
    }

    let records = wait_for_jsonl_records(&usage_file, 4).await;
    assert_eq!(
        records.len(),
        4,
        "two request records and two quota records"
    );
    let requests: Vec<_> = records
        .iter()
        .filter(|record| record["kind"] == "request")
        .collect();
    let quotas: Vec<_> = records
        .iter()
        .filter(|record| record["kind"] == "quota")
        .collect();
    assert_eq!(requests.len(), 2);
    assert_eq!(quotas.len(), 2);

    for (model, used, reset) in [
        ("synthetic-model-001", 40.0, 1765800000),
        ("synthetic-model-002", 100.0, 1765900000),
    ] {
        let request = requests
            .iter()
            .find(|record| record["model"] == model)
            .expect("request with the model");
        let quota = quotas
            .iter()
            .find(|record| record["request_event_id"] == request["event_id"])
            .expect("quota linked to its own request");
        assert_eq!(quota["weekly"]["used_percent"], used);
        assert_eq!(quota["weekly"]["reset_at"], reset);
        assert_eq!(
            quota["account_hash"], request["account_hash"],
            "quota observation carries the request's account correlation"
        );
    }
}

/// A real Codex `/v1/responses` request declares its reasoning effort inside the
/// JSON body (`reasoning.effort`, verified against the installed client); the
/// canonical record copies that value verbatim, while the request body stays
/// forwarded byte-for-byte and the token facts are unchanged (issue #36).
#[tokio::test]
async fn accepted_request_declared_reasoning_effort_is_recorded_verbatim() {
    const REQUEST_WITH_EFFORT: &str = "{\"model\":\"synthetic-model-001\",\"input\":\"synthetic-input-01\",\"reasoning\":{\"effort\":\"xhigh\"}}";

    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![("content-type".to_string(), "text/event-stream".to_string())],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body(REQUEST_WITH_EFFORT)
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.expect("gateway response body");

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream received the request");
    assert_eq!(
        captured.body,
        REQUEST_WITH_EFFORT.as_bytes(),
        "the request body is forwarded byte-for-byte"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["operation"], "response");
    assert_eq!(
        record["reasoning_effort"], "xhigh",
        "the declared effort is copied verbatim into the canonical record"
    );
    // Annotation only: token facts and accounting quality are unchanged.
    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
    assert_eq!(record["accounting_quality"], "complete");
}

/// A request that declares no reasoning effort carries an explicit `null` in
/// the canonical record — no invented default — and is still forwarded and
/// metered exactly as before (issue #36).
#[tokio::test]
async fn accepted_request_without_declared_effort_records_absent_and_meters_unchanged() {
    const REQUEST_WITHOUT_EFFORT: &str =
        "{\"model\":\"synthetic-model-001\",\"input\":\"synthetic-input-01\"}";

    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![("content-type".to_string(), "text/event-stream".to_string())],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body(REQUEST_WITHOUT_EFFORT)
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.expect("gateway response body");

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream received the request");
    assert_eq!(
        captured.body,
        REQUEST_WITHOUT_EFFORT.as_bytes(),
        "the request body is forwarded byte-for-byte"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record.get("account_hash"), Some(&serde_json::Value::Null));
    assert!(
        record.get("reasoning_effort").is_some(),
        "the record carries the annotation field"
    );
    assert!(
        record["reasoning_effort"].is_null(),
        "no effort is invented when the request declares none"
    );
    assert_eq!(record["accounting_quality"], "complete");
    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["total"], 17);
}

/// A real Codex client can send the Responses request body Zstd-compressed
/// (`Content-Encoding: zstd`). The gateway forwards the exact compressed bytes
/// and header unchanged, while the observer-side mirror decodes a *copy* to read
/// the declared effort (issue #36). Usage and accounting quality are unchanged.
#[tokio::test]
async fn accepted_zstd_request_records_declared_effort_while_forwarding_compressed_bytes() {
    const REQUEST_JSON: &str = "{\"model\":\"synthetic-model-001\",\"input\":\"synthetic-input-01\",\"reasoning\":{\"effort\":\"xhigh\"}}";
    let compressed = zstd::stream::encode_all(REQUEST_JSON.as_bytes(), 3)
        .expect("zstd-encode the synthetic request body");

    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![("content-type".to_string(), "text/event-stream".to_string())],
        body: STREAMING_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .header("content-encoding", "zstd")
        .body(compressed.clone())
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);
    let _ = response.bytes().await.expect("gateway response body");

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream received the request");
    assert_eq!(
        captured.body, compressed,
        "the compressed request bytes are forwarded byte-for-byte"
    );
    assert_eq!(
        captured
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("content-encoding"))
            .map(|(_, value)| value.as_str()),
        Some("zstd"),
        "the Content-Encoding header is forwarded unchanged"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        record["reasoning_effort"], "xhigh",
        "the declared effort is read from the decoded observer-side copy"
    );
    // Annotation only: the token facts and accounting quality are unchanged.
    assert_eq!(record["accounting_quality"], "complete");
    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

/// A synthetic Responses SSE terminal event under a body labeled
/// `application/json` (issue #20): the real Codex Responses client feeds the
/// response byte stream to its SSE parser regardless of the upstream
/// Content-Type, so an SSE-framed `response.completed` can arrive with a JSON
/// Content-Type. Token counts are the known ones from
/// `STREAMING_RESPONSE_FIXTURE`: input_total=12, cache_read=4, cache_write=2,
/// output_total=5, reasoning=2, total=17, so uncached = 12-4-2 = 6 and the
/// accounting_quality is `complete`.
const JSON_LABELED_SSE_RESPONSE_FIXTURE: &str = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-synthetic-json-label\",\"model\":\"synthetic-model-001\",\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4,\"cache_write_tokens\":2},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":17}}}\n\n";

#[tokio::test]
async fn json_labeled_sse_response_is_forwarded_unchanged_and_records_known_usage() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-semantic".to_string(),
                "json-label-semantic-01".to_string(),
            ),
        ],
        body: JSON_LABELED_SSE_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("json-label-semantic-01"),
        "caller-visible upstream headers preserved"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        JSON_LABELED_SSE_RESPONSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream SSE body"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        read_jsonl(&usage_file).len(),
        1,
        "exactly one audit record per accepted request"
    );
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(record["model"], "synthetic-model-001");
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

/// A synthetic non-streaming Responses JSON body that contains a blank line
/// (`\n\n`) as insignificant JSON whitespace between fields (issue #20 PR
/// review): a valid JSON document must not be misread as an SSE stream just
/// because it happens to contain a blank line. Token counts are the known ones
/// from `STREAMING_RESPONSE_FIXTURE`: input_total=12, cache_read=4,
/// cache_write=2, output_total=5, reasoning=2, total=17, so uncached = 6 and
/// the accounting_quality is `complete`.
const BLANKLINE_JSON_RESPONSE_FIXTURE: &str = "{\n  \"id\": \"resp-synthetic-blankline\",\n  \"object\": \"response\",\n  \"model\": \"synthetic-model-001\",\n\n  \"usage\": {\n    \"input_tokens\": 12,\n    \"input_tokens_details\": {\n      \"cached_tokens\": 4,\n      \"cache_write_tokens\": 2\n    },\n    \"output_tokens\": 5,\n    \"output_tokens_details\": {\n      \"reasoning_tokens\": 2\n    },\n    \"total_tokens\": 17\n  }\n}";

#[tokio::test]
async fn genuine_json_with_blank_line_whitespace_is_forwarded_and_records_known_usage() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-semantic".to_string(),
                "blankline-json-semantic-01".to_string(),
            ),
        ],
        body: BLANKLINE_JSON_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("blankline-json-semantic-01"),
        "caller-visible upstream headers preserved"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        BLANKLINE_JSON_RESPONSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream JSON body"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        read_jsonl(&usage_file).len(),
        1,
        "exactly one audit record per accepted request"
    );
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(record["model"], "synthetic-model-001");
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

/// A synthetic Responses SSE terminal event whose event-data JSON carries no
/// `model` field (issue #20 clarified decision): the pinned official Codex
/// client reports the model via the `openai-model` response header, so a valid
/// header must supply a non-null audit model even though the terminal body omits
/// it. Token counts are the known ones from `STREAMING_RESPONSE_FIXTURE`.
const HEADER_MODEL_SSE_FIXTURE: &str = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-header-model\",\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4,\"cache_write_tokens\":2},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":17}}}\n\n";

/// A synthetic non-streaming Responses JSON body without a `model` field: a
/// valid `openai-model` response header must supply the audit model.
const HEADER_MODEL_JSON_FIXTURE: &str = "{\"id\":\"resp-header-json\",\"object\":\"response\",\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4,\"cache_write_tokens\":2},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":17}}";

/// A synthetic Responses SSE terminal event carrying a body `model` that
/// conflicts with the `openai-model` response header (issue #20 clarified
/// decision): the server-reported header is primary and wins deterministically.
const HEADER_WINS_SSE_FIXTURE: &str = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-header-conflict\",\"model\":\"synthetic-body-model-001\",\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4,\"cache_write_tokens\":2},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":17}}}\n\n";

#[tokio::test]
async fn openai_model_header_supplies_model_for_terminal_sse_without_body_model() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "openai-model".to_string(),
                "synthetic-header-model-001".to_string(),
            ),
            (
                "x-codex-semantic".to_string(),
                "header-model-sse-semantic-01".to_string(),
            ),
        ],
        body: HEADER_MODEL_SSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("openai-model")
            .and_then(|v| v.to_str().ok()),
        Some("synthetic-header-model-001"),
        "the upstream openai-model header is preserved for the caller"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        HEADER_MODEL_SSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream SSE"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(
        record["model"], "synthetic-header-model-001",
        "the valid openai-model header is the server-reported model when the terminal body omits it"
    );
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

#[tokio::test]
async fn openai_model_header_supplies_model_for_genuine_json_without_body_model() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "openai-model".to_string(),
                "synthetic-header-model-001".to_string(),
            ),
            (
                "x-codex-semantic".to_string(),
                "header-model-json-semantic-01".to_string(),
            ),
        ],
        body: HEADER_MODEL_JSON_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        HEADER_MODEL_JSON_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream JSON"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(
        record["model"], "synthetic-header-model-001",
        "the valid openai-model header is the server-reported model when the JSON body omits it"
    );
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

#[tokio::test]
async fn openai_model_header_wins_over_conflicting_terminal_body_model() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "openai-model".to_string(),
                "synthetic-header-model-001".to_string(),
            ),
            (
                "x-codex-semantic".to_string(),
                "header-wins-semantic-01".to_string(),
            ),
        ],
        body: HEADER_WINS_SSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        HEADER_WINS_SSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream SSE"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(
        record["model"], "synthetic-header-model-001",
        "the openai-model header deterministically wins over a conflicting terminal-body model"
    );
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

/// A synthetic Responses SSE terminal event whose token counters make the
/// input-token relationship overflow (issue #20 PR review): input_total and
/// cached_tokens are both u64::MAX and cache_write_tokens is 1, so
/// cache_read + cache_write overflows u64. The upstream counters must be
/// recorded unchanged with `uncached=null` and `accounting_quality=inconsistent`.
const OVERFLOW_INPUT_USAGE_FIXTURE: &str = "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp-overflow-01\",\"model\":\"synthetic-model-001\",\"usage\":{\"input_tokens\":18446744073709551615,\"input_tokens_details\":{\"cached_tokens\":18446744073709551615,\"cache_write_tokens\":1},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":18446744073709551615}}}\n\n";

#[tokio::test]
async fn overflowing_input_token_relationship_is_forwarded_and_records_inconsistent() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "x-codex-semantic".to_string(),
                "overflow-input-semantic-01".to_string(),
            ),
        ],
        body: OVERFLOW_INPUT_USAGE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        OVERFLOW_INPUT_USAGE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream SSE"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(record["model"], "synthetic-model-001");
    assert_eq!(record["accounting_quality"], "inconsistent");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 18446744073709551615_u64);
    assert!(
        usage["uncached"].is_null(),
        "an overflowing input relationship never fabricates uncached"
    );
    assert_eq!(usage["cache_read"], 18446744073709551615_u64);
    assert_eq!(usage["cache_write"], 1);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 18446744073709551615_u64);
}

/// A complete malformed non-streaming JSON body (issue #20 PR review): clean EOF
/// with an honest metering parse failure records `completed`, not
/// `upstream_interrupted`. The caller-visible bytes stay unchanged.
#[tokio::test]
async fn malformed_json_body_is_completed_with_missing_usage() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let body = "{\"id\":\"resp-malformed\",\"usage\":{\"input_tokens\":12,";
    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-semantic".to_string(),
                "malformed-json-semantic-01".to_string(),
            ),
        ],
        body: body.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("malformed-json-semantic-01"),
        "caller-visible upstream headers preserved"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        body.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream body"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(
        record["outcome"], "completed",
        "a malformed non-streaming body that reached clean EOF is completed, \
         not upstream_interrupted"
    );
    assert!(record["usage"].is_null());
    assert_eq!(record["accounting_quality"], "unavailable");
    assert_eq!(record["metering_error"], "missing_usage");
}

/// A synthetic non-streaming compact response (DESIGN.md §11: the real compact
/// response shape is pending PoC, so this uses a conservative JSON body) with
/// only `input_total` and `output_total` present: the absent counters must stay
/// absent and the accounting quality is `partial`.
const COMPACT_RESPONSE_FIXTURE: &str =
    "{\"id\":\"comp-synthetic-01\",\"object\":\"response\",\"model\":\"synthetic-model-001\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}";

/// A synthetic non-streaming Responses JSON body whose top-level `status`
/// (ResponseStatus) is `incomplete`, with `incomplete_details` giving the
/// reason (DESIGN.md §4.1 treats `response.incomplete` as a terminal event; a
/// non-streaming body signals the same lifecycle via the response object's
/// `status` field). `incomplete_details` is context, not lifecycle authority.
/// Token counts are the known ones from `STREAMING_RESPONSE_FIXTURE`:
/// input_total=12, cache_read=4, cache_write=2, output_total=5, reasoning=2,
/// total=17, so uncached = 12-4-2 = 6 and the accounting_quality is `complete`.
const INCOMPLETE_JSON_RESPONSE_FIXTURE: &str = "{\"id\":\"resp-synthetic-incomplete-01\",\"object\":\"response\",\"model\":\"synthetic-model-001\",\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"input_tokens\":12,\"input_tokens_details\":{\"cached_tokens\":4,\"cache_write_tokens\":2},\"output_tokens\":5,\"output_tokens_details\":{\"reasoning_tokens\":2},\"total_tokens\":17}}";

#[tokio::test]
async fn accepted_compact_request_records_its_own_line_with_absent_counters_absent() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses/compact", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![("content-type".to_string(), "application/json".to_string())],
        body: COMPACT_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses/compact"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-compact-body-07")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        COMPACT_RESPONSE_FIXTURE.as_bytes(),
        "compact response bytes are forwarded unchanged"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "compaction");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "completed");
    assert_eq!(record["model"], "synthetic-model-001");
    assert_eq!(record["accounting_quality"], "partial");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 3);
    assert_eq!(usage["output_total"], 1);
    assert!(
        usage["uncached"].is_null()
            && usage["cache_read"].is_null()
            && usage["cache_write"].is_null()
            && usage["reasoning"].is_null()
            && usage["total"].is_null(),
        "absent upstream counters remain null, never guessed or zeroed"
    );
}

#[tokio::test]
async fn successful_json_responses_body_with_incomplete_status_is_forwarded_and_records_incomplete()
{
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-semantic".to_string(),
                "incomplete-semantic-01".to_string(),
            ),
        ],
        body: INCOMPLETE_JSON_RESPONSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("incomplete-semantic-01"),
        "caller-visible upstream headers preserved"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        INCOMPLETE_JSON_RESPONSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream JSON"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        read_jsonl(&usage_file).len(),
        1,
        "exactly one audit record per accepted request"
    );
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "incomplete");
    assert_eq!(record["model"], "synthetic-model-001");
    assert_eq!(record["accounting_quality"], "complete");
    assert!(record["metering_error"].is_null());

    let usage = &record["usage"];
    assert_eq!(usage["input_total"], 12);
    assert_eq!(usage["uncached"], 6);
    assert_eq!(usage["cache_read"], 4);
    assert_eq!(usage["cache_write"], 2);
    assert_eq!(usage["output_total"], 5);
    assert_eq!(usage["reasoning"], 2);
    assert_eq!(usage["total"], 17);
}

#[tokio::test]
async fn successful_stream_with_only_nonterminal_event_records_upstream_interrupted() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("content-type".to_string(), "text/event-stream".to_string()),
            (
                "x-codex-semantic".to_string(),
                "nonterminal-semantic-01".to_string(),
            ),
        ],
        body: NONTERMINAL_SSE_FIXTURE.as_bytes().to_vec(),
    });

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("nonterminal-semantic-01"),
        "caller-visible upstream headers preserved"
    );
    assert_eq!(
        response
            .bytes()
            .await
            .expect("gateway response body")
            .as_ref(),
        NONTERMINAL_SSE_FIXTURE.as_bytes(),
        "caller-visible response bytes are byte-for-byte the upstream SSE"
    );

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        read_jsonl(&usage_file).len(),
        1,
        "exactly one audit record per accepted request"
    );
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(record["outcome"], "upstream_interrupted");
    assert_eq!(record["model"], serde_json::Value::Null);
    assert_eq!(record["accounting_quality"], "unavailable");
    assert!(record["usage"].is_null());
}

fn raw_request_head(extra_header_bytes: &[u8]) -> Vec<u8> {
    let mut head =
        b"POST /v1/responses HTTP/1.1\r\nHost: gateway\r\nConnection: close\r\n".to_vec();
    head.extend_from_slice(extra_header_bytes);
    head.extend_from_slice(b"Content-Length: 100000\r\n\r\n");
    head
}

async fn raw_request_with_incomplete_body(addr: SocketAddr, request_head: Vec<u8>) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.expect("connect to gateway");
    stream
        .write_all(&request_head)
        .await
        .expect("write request head");
    stream
        .write_all(b"partial-body-")
        .await
        .expect("write partial body");

    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("gateway must answer without the full body")
            .expect("read response byte");
        if n == 0 {
            break;
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n") {
            break;
        }
    }
    buf
}

#[tokio::test]
async fn invalid_x_meter_key_forms_are_rejected_with_uniform_401_before_upstream() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(fake_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;
    let gateway_addr: SocketAddr = gateway_url
        .trim_start_matches("http://")
        .parse()
        .expect("gateway socket addr");

    let client = reqwest::Client::new();

    let mut duplicate_headers = HeaderMap::new();
    duplicate_headers.append(
        "x-meter-key",
        HeaderValue::from_static("test-meter-key-machine-a"),
    );
    duplicate_headers.append(
        "x-meter-key",
        HeaderValue::from_static("intruder-duplicate"),
    );

    let mut malformed_headers = HeaderMap::new();
    malformed_headers.append(
        "x-meter-key",
        HeaderValue::from_bytes(&[0xff, 0xfe]).expect("non-utf8 header value"),
    );

    let mut unknown_headers = HeaderMap::new();
    unknown_headers.append("x-meter-key", HeaderValue::from_static("intruder-unknown"));

    let forms: [(&str, Option<HeaderMap>); 4] = [
        ("missing", None),
        ("duplicate", Some(duplicate_headers)),
        ("malformed", Some(malformed_headers)),
        ("unknown", Some(unknown_headers)),
    ];

    for (name, headers) in forms {
        let mut request = client.post(format!("{gateway_url}/v1/responses"));
        if let Some(headers) = headers {
            request = request.headers(headers);
        }
        let response = request
            .body("opaque-request-body-42")
            .send()
            .await
            .unwrap_or_else(|err| panic!("{name}: caller reaches gateway: {err}"));

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{name} status");
        assert_eq!(
            response.bytes().await.expect("read 401 body").as_ref(),
            &b"unauthorized"[..],
            "{name} body"
        );
    }

    for (name, request_head) in [
        ("missing", raw_request_head(b"")),
        (
            "duplicate",
            raw_request_head(
                b"X-Meter-Key: test-meter-key-machine-a\r\nX-Meter-Key: intruder-duplicate\r\n",
            ),
        ),
        ("malformed", raw_request_head(b"X-Meter-Key: \xff\xfe\r\n")),
        (
            "unknown",
            raw_request_head(b"X-Meter-Key: intruder-unknown\r\n"),
        ),
    ] {
        let status_line = raw_request_with_incomplete_body(gateway_addr, request_head).await;
        assert!(
            status_line.starts_with(b"HTTP/1.1 401"),
            "{name}: uniform 401 without consuming the body, got {status_line:?}"
        );
    }

    assert!(
        upstream.captured.lock().unwrap().is_empty(),
        "fake upstream must observe no request for any invalid form"
    );
}

#[tokio::test]
async fn every_v1_provider_path_and_method_is_forwarded_while_non_v1_stays_local() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .fallback(fake_upstream_handler)
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let valid_key = "test-meter-key-machine-a";

    // Every path under /v1 — known, future/unknown, and any method — is
    // forwarded below the fixed upstream base rather than answered from a stale
    // local allowlist.
    let cases: [(&str, reqwest::Method, &str); 5] = [
        (
            "/v1/responses",
            reqwest::Method::POST,
            "opaque-request-body-42",
        ),
        (
            "/v1/responses/compact",
            reqwest::Method::POST,
            "opaque-compact-body-07",
        ),
        (
            "/v1/unknown",
            reqwest::Method::POST,
            "opaque-request-body-42",
        ),
        (
            "/v1/responses/other",
            reqwest::Method::POST,
            "opaque-request-body-42",
        ),
        ("/v1/responses", reqwest::Method::GET, ""),
    ];
    for (path, method, body) in cases {
        let response = client
            .request(method.clone(), format!("{gateway_url}{path}"))
            .header("x-meter-key", valid_key)
            .body(body)
            .send()
            .await
            .unwrap_or_else(|err| panic!("{path}: caller reaches gateway: {err}"));

        assert_eq!(
            response.status(),
            StatusCode::CREATED,
            "{path} {method} status"
        );
        assert_eq!(
            response.bytes().await.expect("read upstream body").as_ref(),
            &b"opaque-upstream-body-01"[..],
            "{path} body"
        );
    }

    {
        let captured = upstream.captured.lock().unwrap();
        assert_eq!(captured.len(), 5, "every /v1 request reaches upstream");
        assert_eq!(captured[0].method, "POST");
        assert_eq!(captured[0].path, "/responses");
        assert_eq!(captured[1].method, "POST");
        assert_eq!(captured[1].path, "/responses/compact");
        assert_eq!(captured[2].method, "POST");
        assert_eq!(captured[2].path, "/unknown");
        assert_eq!(captured[3].method, "POST");
        assert_eq!(captured[3].path, "/responses/other");
        assert_eq!(captured[4].method, "GET");
        assert_eq!(captured[4].path, "/responses");
    }

    // A path outside the /v1 provider prefix is not provider traffic and stays
    // a local 404, never reaching the upstream.
    for path in ["/nope", "/v2/responses"] {
        let response = client
            .post(format!("{gateway_url}{path}"))
            .header("x-meter-key", valid_key)
            .body("opaque-request-body-42")
            .send()
            .await
            .unwrap_or_else(|err| panic!("{path}: caller reaches gateway: {err}"));

        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path} status");
    }

    assert_eq!(
        upstream.captured.lock().unwrap().len(),
        5,
        "only /v1 provider traffic reaches upstream"
    );
}

async fn raw_post_complete(addr: SocketAddr, request_head: Vec<u8>, body: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.expect("connect to gateway");
    stream
        .write_all(&request_head)
        .await
        .expect("write request head");
    stream.write_all(body).await.expect("write request body");

    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut byte))
            .await
            .expect("read response")
            .expect("read response byte");
        if n == 0 {
            break;
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n") {
            break;
        }
    }
    buf
}

#[tokio::test]
async fn request_header_policy_strips_privacy_and_hop_headers_before_upstream() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(fake_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;
    let gateway_addr: SocketAddr = gateway_url
        .trim_start_matches("http://")
        .parse()
        .expect("gateway socket addr");

    let request_head = b"POST /v1/responses HTTP/1.1\r\n\
Host: caller-host.example\r\n\
Connection: X-Synthetic-Hop\r\n\
X-Synthetic-Hop: hop-value\r\n\
Cookie: session=secret\r\n\
Keep-Alive: timeout=5\r\n\
Forwarded: for=192.0.2.1\r\n\
Via: 1.0 proxy\r\n\
X-Forwarded-For: 192.0.2.1\r\n\
X-Forwarded-Host: example.com\r\n\
X-Forwarded-Proto: https\r\n\
X-Forwarded-Port: 443\r\n\
X-Forwarded-Prefix: /codex\r\n\
X-Forwarded-Client-Cert: synthetic-client-cert\r\n\
X-Real-IP: 192.0.2.1\r\n\
TE: trailers\r\n\
Upgrade: h2c\r\n\
Proxy-Connection: keep-alive\r\n\
Proxy-Authenticate: Basic realm=gw\r\n\
Proxy-Authorization: Basic c3ludGhldGlj\r\n\
X-Meter-Key: test-meter-key-machine-a\r\n\
Authorization: Bearer clearly-invalid-synthetic-token\r\n\
ChatGPT-Account-ID: synthetic-account-01\r\n\
X-Codex-Custom: synthetic-value\r\n\
Content-Length: 8\r\n\
\r\n"
        .to_vec();

    let status_line = raw_post_complete(gateway_addr, request_head, b"opaque-1").await;
    assert!(
        status_line.starts_with(b"HTTP/1.1 201"),
        "valid key request reaches upstream, got {status_line:?}"
    );

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream observed one request");
    let upstream_headers: BTreeMap<String, String> = captured.headers.into_iter().collect();

    assert_eq!(
        upstream_headers.get("authorization").map(String::as_str),
        Some("Bearer clearly-invalid-synthetic-token"),
        "Authorization must reach upstream uninterpreted"
    );
    assert_eq!(
        upstream_headers
            .get("chatgpt-account-id")
            .map(String::as_str),
        Some("synthetic-account-01"),
        "ChatGPT-Account-ID must reach upstream"
    );
    assert_eq!(
        upstream_headers.get("x-codex-custom").map(String::as_str),
        Some("synthetic-value"),
        "unknown Codex header must reach upstream"
    );

    for name in [
        "connection",
        "x-synthetic-hop",
        "cookie",
        "x-meter-key",
        "keep-alive",
        "forwarded",
        "via",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
        "x-forwarded-port",
        "x-forwarded-prefix",
        "x-forwarded-client-cert",
        "x-real-ip",
        "te",
        "upgrade",
        "proxy-connection",
        "proxy-authenticate",
        "proxy-authorization",
    ] {
        assert!(
            !upstream_headers.contains_key(name),
            "{name} must be stripped before upstream"
        );
    }

    assert_ne!(
        upstream_headers.get("host").map(String::as_str),
        Some("caller-host.example"),
        "caller Host must not reach upstream"
    );
}

fn event_for_sentinel(rest: &[u8]) -> Option<(usize, &'static [u8])> {
    let pos = rest.windows(3).position(|w| w == b"|A|" || w == b"|B|")?;
    let event = if &rest[pos..pos + 3] == b"|A|" {
        b"data: A\n\n"
    } else {
        b"data: B\n\n"
    };
    Some((pos, event))
}

async fn streaming_upstream_handler(
    State(upstream): State<FakeUpstream>,
    req: Request<Body>,
) -> Response {
    let mut request_stream = req.into_body().into_data_stream();
    let store = upstream.received_body.clone();
    let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(8);
    tokio::spawn(async move {
        let mut received: Vec<u8> = Vec::new();
        let mut scan = 0usize;
        while let Some(chunk) = request_stream.next().await {
            let Ok(bytes) = chunk else { break };
            received.extend_from_slice(&bytes);
            while let Some((rel, event)) = event_for_sentinel(&received[scan..]) {
                scan += rel + 3;
                if tx.send(Ok(Bytes::from_static(event))).await.is_err() {
                    return;
                }
            }
        }
        let _ = tx.send(Ok(Bytes::from_static(b"data: done\n\n"))).await;
        *store.lock().unwrap() = Some(received);
    });
    Response::new(axum::body::Body::from_stream(ReceiverStream::new(rx)))
}

async fn read_response_until(
    stream: &mut (impl Stream<Item = Result<Bytes, reqwest::Error>> + Unpin),
    body: &mut Vec<u8>,
    needle: &[u8],
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !body.windows(needle.len()).any(|w| w == needle) {
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out waiting for {needle:?}; response body so far: {:?}",
                String::from_utf8_lossy(body)
            );
        }
        let chunk = tokio::time::timeout(deadline - tokio::time::Instant::now(), stream.next())
            .await
            .expect("read response chunk")
            .expect("response body still open")
            .expect("response body chunk");
        body.extend_from_slice(&chunk);
    }
}

#[tokio::test]
async fn opaque_bidirectional_streaming_relays_progress_in_order() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(streaming_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(8);
    let request_body = reqwest::Body::wrap_stream(ReceiverStream::new(rx));

    let response = tokio::time::timeout(
        Duration::from_secs(3),
        client
            .post(format!("{gateway_url}/v1/responses"))
            .header("x-meter-key", "test-meter-key-machine-a")
            .body(request_body)
            .send(),
    )
    .await
    .expect("caller receives gateway response without finishing the request body")
    .expect("caller reaches gateway");
    assert_eq!(response.status(), StatusCode::OK);

    tx.send(Ok(Bytes::from_static(b"part-A|A|")))
        .await
        .expect("caller streams part A");

    let mut body: Vec<u8> = Vec::new();
    let mut response_stream = response.bytes_stream();
    read_response_until(&mut response_stream, &mut body, b"data: A\n\n").await;
    assert_eq!(
        body, b"data: A\n\n",
        "upstream observed request progress and caller observed response progress"
    );

    tx.send(Ok(Bytes::from_static(b"part-B|B|")))
        .await
        .expect("caller streams part B");
    drop(tx);

    read_response_until(&mut response_stream, &mut body, b"data: done\n\n").await;
    assert_eq!(
        body, b"data: A\n\ndata: B\n\ndata: done\n\n",
        "response bytes remain in order"
    );

    let received = upstream
        .received_body
        .lock()
        .unwrap()
        .clone()
        .expect("upstream read the request body");
    assert_eq!(
        received, b"part-A|A|part-B|B|",
        "request bytes remain in order"
    );
}

async fn canned_upstream_handler(
    State(upstream): State<FakeUpstream>,
    req: Request<Body>,
) -> Response {
    let method = req.method().to_string();
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(|q| q.to_string());
    let headers = req
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap_or_default().to_string(),
            )
        })
        .collect();
    let bytes = axum::body::to_bytes(req.into_body(), usize::MAX)
        .await
        .expect("fake upstream reads request body");
    upstream.captured.lock().unwrap().push(CapturedRequest {
        method,
        path,
        body: bytes.to_vec(),
        headers,
        query,
    });
    let canned = upstream.queue.lock().unwrap().remove(0);
    let mut builder = Response::builder().status(canned.status);
    for (name, value) in canned.headers {
        builder = builder.header(name, value);
    }
    builder
        .body(Body::from(canned.body))
        .expect("canned response")
}

async fn redirect_target_handler(State(upstream): State<FakeUpstream>) -> Response {
    *upstream.redirect_hits.lock().unwrap() += 1;
    (StatusCode::OK, "redirect-target-hit").into_response()
}

#[tokio::test]
async fn upstream_response_semantics_preserved_without_redirect_following() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .route("/responses/compact", post(canned_upstream_handler))
        .route("/redirect-target", any(redirect_target_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("caller client");

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::FOUND,
        headers: vec![
            ("location".to_string(), "/redirect-target".to_string()),
            (
                "x-codex-semantic".to_string(),
                "redirect-semantic-01".to_string(),
            ),
            ("content-type".to_string(), "text/plain".to_string()),
            ("connection".to_string(), "X-Synthetic-Hop".to_string()),
            ("x-synthetic-hop".to_string(), "hop-value".to_string()),
            ("keep-alive".to_string(), "timeout=5".to_string()),
        ],
        body: b"redirect-body-01".to_vec(),
    });

    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(
        *upstream.redirect_hits.lock().unwrap(),
        0,
        "redirect target must never be requested"
    );
    assert_eq!(
        response.status(),
        StatusCode::FOUND,
        "3xx status passes through"
    );
    assert_eq!(
        response
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok()),
        Some("/redirect-target"),
        "Location preserved"
    );
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("redirect-semantic-01"),
        "unknown Codex header preserved"
    );
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("text/plain"),
        "content-type preserved"
    );
    assert!(
        !response.headers().contains_key("connection"),
        "connection stripped"
    );
    assert!(
        !response.headers().contains_key("x-synthetic-hop"),
        "connection-nominated header stripped"
    );
    assert!(
        !response.headers().contains_key("keep-alive"),
        "hop-by-hop keep-alive stripped"
    );
    assert_eq!(
        response.bytes().await.expect("redirect body").as_ref(),
        &b"redirect-body-01"[..],
        "redirect body bytes preserved"
    );

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::TOO_MANY_REQUESTS,
        headers: vec![
            ("retry-after".to_string(), "7".to_string()),
            ("content-type".to_string(), "application/json".to_string()),
            (
                "x-codex-semantic".to_string(),
                "rate-limit-semantic-02".to_string(),
            ),
        ],
        body: b"{\"error\":\"opaque-rate-limit\"}".to_vec(),
    });

    let response = client
        .post(format!("{gateway_url}/v1/responses/compact"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-compact-body-07")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(
        response.status(),
        StatusCode::TOO_MANY_REQUESTS,
        "429 status passes through"
    );
    assert_eq!(
        response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok()),
        Some("7"),
        "Retry-After preserved"
    );
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json"),
        "content-type preserved on non-2xx"
    );
    assert_eq!(
        response
            .headers()
            .get("x-codex-semantic")
            .and_then(|v| v.to_str().ok()),
        Some("rate-limit-semantic-02"),
        "unknown Codex header preserved on non-2xx"
    );
    assert_eq!(
        response.bytes().await.expect("429 body").as_ref(),
        &b"{\"error\":\"opaque-rate-limit\"}"[..],
        "429 body bytes preserved"
    );
}

#[tokio::test]
async fn response_header_policy_strips_only_hop_by_hop() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("caller client");

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::OK,
        headers: vec![
            ("via".to_string(), "1.1 synthetic-via".to_string()),
            ("forwarded".to_string(), "for=192.0.2.1".to_string()),
            (
                "x-meter-upstream".to_string(),
                "upstream-meter-01".to_string(),
            ),
            ("cookie".to_string(), "upstream-cookie=1".to_string()),
            ("set-cookie".to_string(), "session=synthetic".to_string()),
            (
                "x-codex-custom".to_string(),
                "response-custom-01".to_string(),
            ),
            ("connection".to_string(), "X-Response-Hop".to_string()),
            ("x-response-hop".to_string(), "hop-value".to_string()),
            ("keep-alive".to_string(), "timeout=5".to_string()),
            ("proxy-connection".to_string(), "keep-alive".to_string()),
        ],
        body: b"opaque-response-body-09".to_vec(),
    });

    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(
        response.headers().get("via").and_then(|v| v.to_str().ok()),
        Some("1.1 synthetic-via"),
        "Via preserved on response (request-only strip name)"
    );
    assert_eq!(
        response
            .headers()
            .get("forwarded")
            .and_then(|v| v.to_str().ok()),
        Some("for=192.0.2.1"),
        "Forwarded preserved on response (request-only strip name)"
    );
    assert_eq!(
        response
            .headers()
            .get("x-meter-upstream")
            .and_then(|v| v.to_str().ok()),
        Some("upstream-meter-01"),
        "X-Meter-* preserved on response (request-only strip name)"
    );
    assert_eq!(
        response
            .headers()
            .get("cookie")
            .and_then(|v| v.to_str().ok()),
        Some("upstream-cookie=1"),
        "Cookie preserved on response (request-only strip name)"
    );
    assert_eq!(
        response
            .headers()
            .get("set-cookie")
            .and_then(|v| v.to_str().ok()),
        Some("session=synthetic"),
        "Set-Cookie preserved"
    );
    assert_eq!(
        response
            .headers()
            .get("x-codex-custom")
            .and_then(|v| v.to_str().ok()),
        Some("response-custom-01"),
        "unknown Codex header preserved"
    );

    assert!(
        !response.headers().contains_key("connection"),
        "connection stripped"
    );
    assert!(
        !response.headers().contains_key("x-response-hop"),
        "Connection-nominated header stripped"
    );
    assert!(
        !response.headers().contains_key("keep-alive"),
        "hop-by-hop keep-alive stripped"
    );
    assert!(
        !response.headers().contains_key("proxy-connection"),
        "hop-by-hop proxy-connection stripped"
    );

    assert_eq!(
        response.bytes().await.expect("response body").as_ref(),
        &b"opaque-response-body-09"[..],
        "response body preserved"
    );
}

#[tokio::test]
async fn missing_authorization_still_reaches_upstream_which_owns_its_401() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(canned_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();

    upstream.queue.lock().unwrap().push(CannedResponse {
        status: StatusCode::UNAUTHORIZED,
        headers: vec![
            (
                "www-authenticate".to_string(),
                "Bearer realm=codex".to_string(),
            ),
            (
                "x-codex-semantic".to_string(),
                "upstream-auth-401".to_string(),
            ),
        ],
        body: b"{\"error\":\"upstream-owned-401\"}".to_vec(),
    });

    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "upstream owns its 401 status"
    );
    assert_eq!(
        response
            .headers()
            .get("www-authenticate")
            .and_then(|v| v.to_str().ok()),
        Some("Bearer realm=codex"),
        "upstream semantic 401 header preserved"
    );
    assert_eq!(
        response.bytes().await.expect("401 body").as_ref(),
        &b"{\"error\":\"upstream-owned-401\"}"[..],
        "upstream owns its 401 body"
    );

    let captured = upstream
        .captured
        .lock()
        .unwrap()
        .pop()
        .expect("fake upstream saw the forwarded request");
    assert_eq!(captured.path, "/responses");
    assert_eq!(captured.body, b"opaque-request-body-42");
    assert!(
        captured
            .headers
            .iter()
            .all(|(name, _)| name != "authorization"),
        "no Authorization header reaches upstream"
    );
}

async fn cancellation_upstream_handler(
    State(upstream): State<FakeUpstream>,
    req: Request<Body>,
) -> Response {
    let mut request_stream = req.into_body().into_data_stream();
    let dropped = upstream.dropped.clone();
    let (tx, rx) = mpsc::channel::<Result<Bytes, Infallible>>(8);
    tokio::spawn(async move {
        let mut sent_first = false;
        loop {
            match request_stream.next().await {
                Some(Ok(bytes)) => {
                    if !sent_first {
                        sent_first = true;
                        if tx
                            .send(Ok(Bytes::from_static(b"data: first\n\n")))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    let _ = bytes;
                }
                _ => {
                    *dropped.lock().unwrap() = true;
                    return;
                }
            }
        }
    });
    Response::new(axum::body::Body::from_stream(ReceiverStream::new(rx)))
}

async fn read_raw_until(stream: &mut TcpStream, acc: &mut Vec<u8>, needle: &[u8]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !acc.windows(needle.len()).any(|w| w == needle) {
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "timed out waiting for {needle:?}; received so far: {:?}",
                String::from_utf8_lossy(acc)
            );
        }
        let mut byte = [0u8; 1];
        let n = tokio::time::timeout(
            deadline - tokio::time::Instant::now(),
            stream.read(&mut byte),
        )
        .await
        .expect("read byte")
        .expect("connection open");
        if n == 0 {
            panic!("connection closed waiting for {needle:?}");
        }
        acc.extend_from_slice(&byte);
    }
}

#[tokio::test]
async fn transport_failure_returns_safe_generic_502() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral listener");
    let dead_addr = listener.local_addr().expect("resolved address");
    drop(listener);

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&format!("http://{dead_addr}")).expect("dead upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway");

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);

    let body = response.bytes().await.expect("502 body");
    let body_text = String::from_utf8_lossy(&body);
    assert_eq!(
        body.as_ref(),
        &b"upstream unreachable"[..],
        "generic safe 502 body"
    );
    assert!(
        !body_text.contains(&dead_addr.to_string()),
        "502 must not expose the upstream address"
    );
    assert!(
        !body_text.contains("test-meter-key-machine-a"),
        "502 must not expose credentials"
    );
    assert!(
        !body_text.contains("machine-a"),
        "502 must not expose machine identity"
    );
}

#[tokio::test]
async fn caller_cancellation_stops_upstream_pumping() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/responses", post(cancellation_upstream_handler))
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;
    let gateway_addr: SocketAddr = gateway_url
        .trim_start_matches("http://")
        .parse()
        .expect("gateway socket addr");

    let mut stream = TcpStream::connect(gateway_addr)
        .await
        .expect("connect to gateway");
    stream
        .write_all(
            b"POST /v1/responses HTTP/1.1\r\n\
Host: gateway\r\n\
Transfer-Encoding: chunked\r\n\
X-Meter-Key: test-meter-key-machine-a\r\n\
\r\n",
        )
        .await
        .expect("write request head");
    stream
        .write_all(b"6\r\npart-A\r\n")
        .await
        .expect("write part A");

    let mut raw = Vec::new();
    read_raw_until(&mut stream, &mut raw, b"data: first\n\n").await;
    assert!(
        String::from_utf8_lossy(&raw).contains("data: first\n\n"),
        "streaming has begun before cancellation"
    );

    drop(stream);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if *upstream.dropped.lock().unwrap() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("gateway kept pumping upstream after caller cancelled");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A raw-TCP fake upstream that reads the full request head, answers with a
/// successful `text/event-stream` response head, and then stays quiet forever.
/// It passively observes the gateway's upstream connection and flips `dropped`
/// only when that connection closes — never because the request body ended, so
/// it cannot be fooled by request completion.
async fn spawn_quiet_tcp_upstream(dropped: Arc<Mutex<bool>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind quiet upstream listener");
    let addr = listener.local_addr().expect("resolved address");
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(_) => return,
            };
            let dropped = dropped.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\n\
                        Content-Type: text/event-stream\r\n\
                        Transfer-Encoding: chunked\r\n\
                        \r\n",
                    )
                    .await
                    .expect("write quiet upstream response head");
                let mut byte = [0u8; 1];
                loop {
                    match stream.read(&mut byte).await {
                        Ok(0) | Err(_) => {
                            *dropped.lock().unwrap() = true;
                            return;
                        }
                        Ok(_) => {}
                    }
                }
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn caller_disconnect_after_response_head_records_client_cancelled_with_quiet_upstream() {
    let dropped = Arc::new(Mutex::new(false));
    let upstream_url = spawn_quiet_tcp_upstream(dropped.clone()).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let usage_file = usage_dir.path().join("usage.jsonl");
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&upstream_url).expect("fake upstream url"),
        machine_keys,
        &usage_file,
    );
    let gateway_url = spawn(gateway.router()).await;
    let gateway_addr: SocketAddr = gateway_url
        .trim_start_matches("http://")
        .parse()
        .expect("gateway socket addr");

    let mut stream = TcpStream::connect(gateway_addr)
        .await
        .expect("connect to gateway");
    stream
        .write_all(
            b"POST /v1/responses HTTP/1.1\r\n\
            Host: gateway\r\n\
            Content-Length: 8\r\n\
            X-Meter-Key: test-meter-key-machine-a\r\n\
            \r\n\
            opaque-1",
        )
        .await
        .expect("write complete request");

    let mut raw = Vec::new();
    read_raw_until(&mut stream, &mut raw, b"\r\n\r\n").await;
    assert!(
        String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"),
        "caller receives the upstream response head"
    );

    drop(stream);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if *dropped.lock().unwrap() {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "quiet upstream did not observe connection closure after caller disconnect \
                 without another upstream body chunk"
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let record = wait_for_jsonl_record(&usage_file).await;
    assert_eq!(
        read_jsonl(&usage_file).len(),
        1,
        "exactly one audit record per accepted request"
    );
    assert_eq!(record["kind"], "request");
    assert_eq!(record["operation"], "response");
    assert_eq!(record["machine_id"], "machine-a");
    assert_eq!(record["upstream_status"], 200);
    assert_eq!(
        record["outcome"], "client_cancelled",
        "caller disconnect must classify as client_cancelled, never upstream_interrupted"
    );
    assert_eq!(record["accounting_quality"], "unavailable");
    assert!(
        record["usage"].is_null(),
        "no terminal usage was received, so usage must stay null without guessed counters"
    );
}

#[tokio::test]
async fn prefixed_upstream_base_preserves_codex_prefix_on_both_routes() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .route("/backend-api/codex/responses", post(fake_upstream_handler))
        .route(
            "/backend-api/codex/responses/compact",
            post(fake_upstream_handler),
        )
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&format!("{upstream_url}/backend-api/codex/"))
            .expect("prefixed fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();

    let response = client
        .post(format!("{gateway_url}/v1/responses"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-request-body-42")
        .send()
        .await
        .expect("caller reaches gateway for responses");
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "/v1/responses reaches the prefixed upstream path"
    );

    let response = client
        .post(format!("{gateway_url}/v1/responses/compact?debug=1"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .body("opaque-compact-body-07")
        .send()
        .await
        .expect("caller reaches gateway for compact");
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "/v1/responses/compact reaches the prefixed upstream path"
    );

    {
        let captured = upstream.captured.lock().unwrap();
        assert_eq!(captured.len(), 2, "both routes reach the prefixed upstream");
        assert_eq!(captured[0].method, "POST");
        assert_eq!(captured[0].path, "/backend-api/codex/responses");
        assert_eq!(captured[0].body, b"opaque-request-body-42");
        assert_eq!(captured[0].query, None);
        assert_eq!(captured[1].method, "POST");
        assert_eq!(captured[1].path, "/backend-api/codex/responses/compact");
        assert_eq!(captured[1].query.as_deref(), Some("debug=1"));
        assert_eq!(captured[1].body, b"opaque-compact-body-07");
    }
}

#[tokio::test]
async fn parent_path_segment_cannot_cause_request_outside_the_fixed_upstream_base() {
    let upstream = FakeUpstream::default();
    let fake_app = Router::new()
        .fallback(fake_upstream_handler)
        .with_state(upstream.clone());
    let upstream_url = spawn(fake_app).await;

    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse(&format!("{upstream_url}/backend-api/codex/"))
            .expect("prefixed fake upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;
    let gateway_addr: SocketAddr = gateway_url
        .trim_start_matches("http://")
        .parse()
        .expect("gateway socket addr");

    let client = reqwest::Client::new();

    // Control: a normal path still forwards below the fixed base prefix.
    let response = client
        .get(format!("{gateway_url}/v1/models"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "a normal /v1 path still forwards to the fixed base prefix"
    );

    // Control: a percent-encoded non-dot path is preserved for transparent
    // forwarding (never decoded, rewritten, or rejected).
    let response = client
        .get(format!("{gateway_url}/v1/models%2Fsub"))
        .header("x-meter-key", "test-meter-key-machine-a")
        .send()
        .await
        .expect("caller reaches gateway");
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "a percent-encoded non-dot path still forwards"
    );

    // Dot-segment targets are sent via raw TCP so the gateway observes the raw
    // request target (an HTTP client would normalize parent segments away
    // before the gateway ever sees them). Both escaping and in-base, and both
    // literal and percent-encoded parent segments, must be rejected locally and
    // never reach the upstream.
    for target in [
        "GET /v1/../outside HTTP/1.1",
        "GET /v1/foo/../models HTTP/1.1",
        "GET /v1/%2e%2e/outside HTTP/1.1",
        "GET /v1/foo/%2e%2e/models HTTP/1.1",
    ] {
        let status_line = raw_post_complete(
            gateway_addr,
            format!(
                "{target}\r\nHost: gateway\r\nConnection: close\r\nX-Meter-Key: test-meter-key-machine-a\r\n\r\n"
            )
            .into_bytes(),
            b"",
        )
        .await;
        assert!(
            String::from_utf8_lossy(&status_line).starts_with("HTTP/1.1 4"),
            "a dot-segment target must be rejected locally, got: {status_line:?}"
        );
    }

    // The fake upstream must only ever have observed the normal and
    // percent-encoded non-dot control requests below the fixed base prefix —
    // never a normalized or escaped path.
    {
        let captured = upstream.captured.lock().unwrap();
        assert_eq!(
            captured.len(),
            2,
            "only the normal paths reach upstream; dot-segment targets never do"
        );
        assert_eq!(captured[0].path, "/backend-api/codex/models");
        assert_eq!(captured[1].path, "/backend-api/codex/models%2Fsub");
    }
}

#[tokio::test]
async fn healthz_returns_200_without_authentication_and_rejects_other_methods() {
    let usage_dir = tempfile::TempDir::new().unwrap();
    let machine_keys =
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), String::from("machine-a"))]);
    let gateway = Gateway::for_tests(
        reqwest::Url::parse("http://127.0.0.1:9").expect("unused upstream url"),
        machine_keys,
        usage_dir.path().join("usage.jsonl"),
    );
    let gateway_url = spawn(gateway.router()).await;

    let client = reqwest::Client::new();

    let response = client
        .get(format!("{gateway_url}/healthz"))
        .send()
        .await
        .expect("healthz is reachable without a meter key");
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "healthz returns 200 without authentication"
    );

    let response = client
        .post(format!("{gateway_url}/healthz"))
        .send()
        .await
        .expect("wrong method reaches the gateway");
    assert_eq!(
        response.status(),
        StatusCode::METHOD_NOT_ALLOWED,
        "wrong method on a known path returns 405 and is never forwarded"
    );
}

fn websocket_request(url: &str) -> axum::http::Request<()> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut req = format!("{}/v1/responses?test=1", url.replace("http:", "ws:"))
        .into_client_request()
        .unwrap();
    for (name, value) in [
        ("x-meter-key", "test-meter-key-machine-a"),
        ("authorization", "Bearer synthetic"),
        ("openai-beta", "responses_websockets=2026-02-06"),
        ("cookie", "private"),
    ] {
        req.headers_mut().insert(name, value.parse().unwrap());
    }
    req
}

async fn websocket_gateway(app: Router, dir: &std::path::Path) -> String {
    let url = spawn(app).await;
    let gateway = Gateway::for_tests(
        format!("{url}/backend/").parse().unwrap(),
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), "machine-a".into())]),
        dir.join("usage.jsonl"),
    );
    spawn(gateway.router()).await
}

#[tokio::test]
async fn websocket_preserves_codex_handshake_and_messages() {
    use axum::extract::WebSocketUpgrade;
    use futures_util::SinkExt;
    let app = Router::new().route(
        "/backend/responses",
        any(
            |ws: WebSocketUpgrade, headers: HeaderMap, uri: axum::http::Uri| async move {
                assert_eq!(uri.query(), Some("test=1"));
                assert_eq!(headers["authorization"], "Bearer synthetic");
                assert_eq!(headers["openai-beta"], "responses_websockets=2026-02-06");
                assert!(!headers.contains_key("x-meter-key"));
                assert!(!headers.contains_key("cookie"));
                let mut response = ws.on_upgrade(|mut socket| async move {
                    while let Some(Ok(message)) = socket.recv().await {
                        if socket.send(message).await.is_err() {
                            break;
                        }
                    }
                });
                response
                    .headers_mut()
                    .insert("x-codex-turn-state", "synthetic".parse().unwrap());
                response
            },
        ),
    );
    let dir = tempfile::tempdir().unwrap();
    let url = websocket_gateway(app, dir.path()).await;
    let mut denied = websocket_request(&url);
    denied.headers_mut().remove("x-meter-key");
    assert!(
        matches!(tokio_tungstenite::connect_async(denied).await,Err(tokio_tungstenite::tungstenite::Error::Http(r)) if r.status()==401)
    );
    let (mut socket, response) = tokio_tungstenite::connect_async(websocket_request(&url))
        .await
        .unwrap();
    assert_eq!(response.headers()["x-codex-turn-state"], "synthetic");
    for message in [
        r#"{"type":"response.create","input":[]}"#,
        r#"{"type":"response.cancel"}"#,
    ] {
        socket.send(message.into()).await.unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap().into_text().unwrap(),
            message
        );
    }
}

#[tokio::test]
async fn websocket_meters_each_create_before_disconnect_and_finalizes_pending_turns() {
    use axum::extract::{ws::Message, WebSocketUpgrade};
    use futures_util::SinkExt;
    let app = Router::new().route(
        "/backend/responses",
        any(|ws: WebSocketUpgrade| async move {
            ws.on_upgrade(|mut socket| async move {
                let completed = STREAMING_RESPONSE_FIXTURE
                    .lines()
                    .nth(1)
                    .unwrap()
                    .strip_prefix("data: ")
                    .unwrap();
                for reply in [
                    completed,
                    r#"{"type":"response.incomplete","response":{"model":"second"}}"#,
                    r#"{"type":"response.created"}"#,
                ] {
                    socket.recv().await.unwrap().unwrap();
                    socket.send(Message::Text(reply.into())).await.unwrap();
                }
                socket.recv().await;
            })
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let url = websocket_gateway(app, dir.path()).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(websocket_request(&url))
        .await
        .unwrap();
    for request in [
        r#"{"type":"response.create","reasoning":{"effort":"high"},"input":"private prompt"}"#,
        r#"{"type":"response.create","previous_response_id":"resp-synthetic-01"}"#,
        r#"{"type":"response.create"}"#,
    ] {
        socket.send(request.into()).await.unwrap();
        socket.next().await.unwrap().unwrap();
    }
    let path = dir.path().join("usage.jsonl");
    let rows = wait_for_jsonl_records(&path, 2).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["machine_id"], "machine-a");
    assert_eq!(rows[0]["usage"]["input_total"], 12);
    assert_eq!(rows[0]["reasoning_effort"], "high");
    assert_eq!(rows[0]["outcome"], "completed");
    assert_eq!(rows[1]["outcome"], "incomplete");
    assert_eq!(rows[1]["model"], "second");
    assert!(rows[1]["reasoning_effort"].is_null());
    assert!(rows[1]["usage"].is_null());
    socket.close(None).await.unwrap();
    let rows = wait_for_jsonl_records(&path, 3).await;
    assert_eq!(rows[2]["outcome"], "client_cancelled");
    assert_eq!(rows[2]["metering_error"], "missing_usage");
    assert!(!std::fs::read_to_string(path)
        .unwrap()
        .contains("private prompt"));
}

#[tokio::test]
async fn websocket_interruption_retains_model_and_linked_quota() {
    use axum::extract::{ws::Message, WebSocketUpgrade};
    use futures_util::SinkExt;
    let app = Router::new().route("/backend/responses", any(|ws: WebSocketUpgrade| async move {
        let mut response = ws.on_upgrade(|mut socket| async move {
            socket.recv().await.unwrap().unwrap();
            let event = r#"{"type":"codex.rate_limits","rate_limits":{"secondary":{"used_percent":43,"window_minutes":10080}},"credits":{"has_credits":true,"unlimited":false,"balance":"3.25"}}"#;
            socket.send(Message::Text(event.into())).await.unwrap();
            socket.send(Message::Close(None)).await.unwrap();
        });
        for (name, value) in [
            ("openai-model", "synthetic-model"),
            ("x-codex-secondary-used-percent", "42"),
            ("x-codex-secondary-window-minutes", "10080"),
        ] {
            response.headers_mut().insert(name, value.parse().unwrap());
        }
        response
    }));
    let dir = tempfile::tempdir().unwrap();
    let url = websocket_gateway(app, dir.path()).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(websocket_request(&url))
        .await
        .unwrap();
    socket
        .send(r#"{"type":"response.create"}"#.into())
        .await
        .unwrap();
    assert!(socket.next().await.unwrap().unwrap().is_text());
    assert!(socket.next().await.unwrap().unwrap().is_close());
    let path = dir.path().join("usage.jsonl");
    let request = wait_for_jsonl_record(&path).await;
    assert_eq!(request["outcome"], "upstream_interrupted");
    assert_eq!(request["model"], "synthetic-model");
    assert_eq!(request["metering_error"], "missing_usage");
    assert!(request["usage"].is_null());
    let rows = wait_for_jsonl_records(&path, 2).await;
    assert_eq!(rows[1]["kind"], "quota");
    assert_eq!(rows[1]["request_event_id"], request["event_id"]);
    assert_eq!(rows[1]["weekly"]["used_percent"], 43.0);
    assert_eq!(rows[1]["credits"]["balance"], 3.25);
}

#[tokio::test]
async fn websocket_preserves_upstream_handshake_rejection() {
    let app = Router::new().route(
        "/backend/responses",
        any(|| async {
            (
                StatusCode::UPGRADE_REQUIRED,
                [("x-request-id", "synthetic")],
                "use HTTP",
            )
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let url = websocket_gateway(app, dir.path()).await;
    let Err(tokio_tungstenite::tungstenite::Error::Http(response)) =
        tokio_tungstenite::connect_async(websocket_request(&url)).await
    else {
        panic!("expected an HTTP rejection");
    };
    assert_eq!(response.status(), 426);
    assert_eq!(response.headers()["x-request-id"], "synthetic");
    assert_eq!(response.body().as_deref(), Some(b"use HTTP".as_slice()));
    let row = wait_for_jsonl_record(&dir.path().join("usage.jsonl")).await;
    assert_eq!(row["machine_id"], "machine-a");
    assert_eq!(row["operation"], "response");
    assert_eq!(row["outcome"], "upstream_error");
    assert_eq!(row["upstream_status"], 426);
    assert!(row["usage"].is_null());
}

#[tokio::test]
async fn websocket_bad_gateway_records_whether_upstream_responded() {
    for invalid_upgrade in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            while !buf.ends_with(b"\r\n\r\n") {
                buf.push(stream.read_u8().await.unwrap());
            }
            if invalid_upgrade {
                stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: invalid\r\n\r\n").await.unwrap();
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("usage.jsonl");
        let gateway = Gateway::for_tests(
            format!("http://{addr}/").parse().unwrap(),
            BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), "machine-a".into())]),
            &path,
        );
        let url = spawn(gateway.router()).await;
        let result = tokio_tungstenite::connect_async(websocket_request(&url)).await;
        assert!(
            matches!(result, Err(tokio_tungstenite::tungstenite::Error::Http(r)) if r.status() == 502)
        );
        let row = wait_for_jsonl_record(&path).await;
        assert_eq!(row["operation"], "response");
        assert!(row["usage"].is_null());
        if invalid_upgrade {
            assert_eq!(row["outcome"], "upstream_error");
            assert_eq!(row["upstream_status"], 101);
        } else {
            assert_eq!(row["outcome"], "transport_error");
            assert!(row["upstream_status"].is_null());
        }
    }
}

#[tokio::test]
async fn websocket_bounds_pending_turns_and_discards_oversized_effort() {
    use axum::extract::WebSocketUpgrade;
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::{protocol::frame::coding::CloseCode, Message};

    let upstream_received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream_counter = Arc::clone(&upstream_received);
    let app = Router::new().route(
        "/backend/responses",
        any(move |ws: WebSocketUpgrade| {
            let counter = Arc::clone(&upstream_counter);
            async move {
                ws.on_upgrade(move |mut socket| async move {
                    while let Some(Ok(msg)) = socket.recv().await {
                        if matches!(msg, axum::extract::ws::Message::Text(_)) {
                            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                })
            }
        }),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage.jsonl");
    let url = websocket_gateway(app, dir.path()).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(websocket_request(&url))
        .await
        .unwrap();

    let oversized_effort = format!("DEBITMETRE_WS_PENDING_MARKER_{}", "A".repeat(32_768));
    for i in 0..500 {
        let msg = serde_json::json!({
            "type": "response.create",
            "stream_id": format!("stream-{i}"),
            "reasoning": { "effort": oversized_effort },
        })
        .to_string();
        if socket.send(Message::Text(msg)).await.is_err() {
            break;
        }
    }
    let _ = socket.close(None).await;

    let mut saw_policy_close = false;
    while let Ok(Some(frame)) = tokio::time::timeout(Duration::from_secs(2), socket.next()).await {
        match frame {
            Ok(Message::Close(Some(cf))) if cf.code == CloseCode::Policy => {
                saw_policy_close = true;
                break;
            }
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(_) => {}
        }
    }
    assert!(
        saw_policy_close,
        "gateway should close with CloseCode::Policy when pending turn cap is exceeded"
    );

    let _ = wait_for_jsonl_records(&path, 64).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let rows = read_jsonl(&path);
    assert_eq!(
        rows.len(),
        64,
        "pending turn cap must bound flushed records to 64 instead of 500"
    );
    assert!(
        upstream_received.load(std::sync::atomic::Ordering::SeqCst) <= 64,
        "excess response.create frames past the cap must not be forwarded upstream"
    );
    for row in &rows {
        assert_eq!(row["outcome"], "client_cancelled");
        assert!(
            row["reasoning_effort"].is_null(),
            "oversized reasoning.effort must be discarded as null"
        );
    }
    let raw = std::fs::read_to_string(&path).unwrap();
    assert!(
        !raw.contains("DEBITMETRE_WS_PENDING_MARKER_"),
        "oversized reasoning.effort marker must never be written to usage.jsonl"
    );
    assert!(
        raw.len() < 64 * 1024,
        "usage.jsonl must stay bounded in size, got {} bytes",
        raw.len()
    );
}

#[tokio::test]
async fn websocket_handles_oversized_stream_id_and_preserves_normal_turns() {
    use axum::extract::{ws::Message, WebSocketUpgrade};
    use futures_util::SinkExt;

    let completed_base: serde_json::Value = serde_json::from_str(
        STREAMING_RESPONSE_FIXTURE
            .lines()
            .nth(1)
            .unwrap()
            .strip_prefix("data: ")
            .unwrap(),
    )
    .unwrap();

    let app = Router::new().route(
        "/backend/responses",
        any(move |ws: WebSocketUpgrade| {
            let completed_base = completed_base.clone();
            async move {
                ws.on_upgrade(move |mut socket| async move {
                    while let Some(Ok(Message::Text(text))) = socket.recv().await {
                        let req: serde_json::Value = serde_json::from_str(&text).unwrap();
                        let mut reply = completed_base.clone();
                        if let Some(id) = req.get("stream_id") {
                            reply["stream_id"] = id.clone();
                        }
                        socket.send(Message::Text(reply.to_string())).await.unwrap();
                    }
                })
            }
        }),
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage.jsonl");
    let url = websocket_gateway(app, dir.path()).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(websocket_request(&url))
        .await
        .unwrap();

    let oversized_stream_id = "s".repeat(512);
    let oversized_effort = "e".repeat(256);
    let requests = [
        serde_json::json!({
            "type": "response.create",
            "stream_id": "stream-normal",
            "reasoning": { "effort": "high" },
        }),
        serde_json::json!({
            "type": "response.create",
            "stream_id": oversized_stream_id,
            "reasoning": { "effort": oversized_effort },
        }),
        serde_json::json!({
            "type": "response.create",
            "reasoning": { "effort": "low" },
        }),
    ];

    for req in &requests {
        socket.send(req.to_string().into()).await.unwrap();
        let reply = socket.next().await.unwrap().unwrap();
        assert!(reply.is_text());
    }

    let rows = wait_for_jsonl_records(&path, 3).await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["outcome"], "completed");
    assert_eq!(rows[0]["reasoning_effort"], "high");
    assert_eq!(rows[0]["usage"]["input_total"], 12);
    assert_eq!(rows[1]["outcome"], "completed");
    assert!(rows[1]["reasoning_effort"].is_null());
    assert_eq!(rows[1]["usage"]["input_total"], 12);
    assert_eq!(rows[2]["outcome"], "completed");
    assert_eq!(rows[2]["reasoning_effort"], "low");
    assert_eq!(rows[2]["usage"]["input_total"], 12);

    socket.close(None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        read_jsonl(&path).len(),
        3,
        "completed oversized stream_id turn must be popped cleanly without leaking"
    );
}

#[tokio::test]
async fn websocket_rejects_oversized_message_frame() {
    use axum::extract::WebSocketUpgrade;
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let upstream_received = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let upstream_flag = Arc::clone(&upstream_received);
    let app = Router::new().route(
        "/backend/responses",
        any(move |ws: WebSocketUpgrade| {
            let flag = Arc::clone(&upstream_flag);
            async move {
                ws.on_upgrade(move |mut socket| async move {
                    while let Some(Ok(msg)) = socket.recv().await {
                        if matches!(msg, axum::extract::ws::Message::Text(_)) {
                            flag.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                })
            }
        }),
    );

    let dir = tempfile::tempdir().unwrap();
    let url = websocket_gateway(app, dir.path()).await;
    let (mut socket, _) = tokio_tungstenite::connect_async(websocket_request(&url))
        .await
        .unwrap();

    // Exceeds the 4 MiB gateway WebSocket message/frame cap.
    let oversized_payload = "x".repeat(5 * 1024 * 1024);
    let _ = socket.send(Message::Text(oversized_payload)).await;

    let terminated = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match socket.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return true,
                Some(Ok(_)) => {}
            }
        }
    })
    .await
    .unwrap_or(false);
    assert!(
        terminated,
        "gateway must reject and terminate connection on oversized WebSocket frame"
    );
    assert!(
        !upstream_received.load(std::sync::atomic::Ordering::SeqCst),
        "oversized WebSocket frame must never reach upstream"
    );
}

#[tokio::test]
#[ignore = "requires a signed-in Codex CLI and consumes real upstream tokens"]
async fn real_codex_websocket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage.jsonl");
    let gateway = Gateway::production(
        BTreeMap::from([(TEST_METER_KEY_DIGEST.to_string(), "machine-a".into())]),
        &path,
    )
    .unwrap();
    let url = spawn(gateway.router()).await;
    let mut command = tokio::process::Command::new("codex");
    command
        .stdin(std::process::Stdio::null())
        .current_dir(dir.path())
        .kill_on_drop(true)
        .args([
            "exec",
            "--ephemeral",
            "--skip-git-repo-check",
            "--ignore-user-config",
            "--sandbox",
            "read-only",
            "-c",
            r#"model_provider="debitmetre""#,
            "-c",
            r#"model_providers.debitmetre.name="debitmetre""#,
            "-c",
            &format!(r#"model_providers.debitmetre.base_url="{url}/v1""#),
            "-c",
            r#"model_providers.debitmetre.wire_api="responses""#,
            "-c",
            "model_providers.debitmetre.requires_openai_auth=true",
            "-c",
            "model_providers.debitmetre.supports_websockets=true",
            "-c",
            "model_providers.debitmetre.stream_max_retries=1",
            "-c",
            r#"model_providers.debitmetre.http_headers={"X-Meter-Key"="test-meter-key-machine-a"}"#,
            "Reply with exactly WS_OK. Do not use tools.",
        ]);
    let output = tokio::time::timeout(Duration::from_secs(90), command.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "Codex exited with {}",
        output.status
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "WS_OK");
    wait_for_jsonl_record(&path).await;
    assert!(
        read_jsonl(&path).iter().any(|row| row["kind"] == "request"
            && row["upstream_status"] == 101
            && row["outcome"] == "completed"
            && row["usage"]["total"].as_u64().is_some_and(|n| n > 0)),
        "no metered WebSocket completion (check for HTTP fallback)"
    );
}
