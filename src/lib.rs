use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::Router;
use futures_util::{Stream, StreamExt};
use sha2::{Digest, Sha256};

pub mod config;
pub mod summary;
mod usage;
mod websocket;

use usage::{
    AccountingQuality, AuditLine, AuditRecord, Operation, Outcome, QuotaObservation, QuotaRecord,
    RequestEffort, StreamUsageParser,
};

#[cfg(all(not(test), target_os = "linux"))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// SHA-256 digest (hex) -> stable machine id mapping, loaded at construction.
pub type MachineKeys = BTreeMap<String, String>;

/// Fixed production upstream base for the closed route set. Never contacted by
/// tests; supplied only by [`Gateway::production`].
pub const PRODUCTION_UPSTREAM_BASE: &str = "https://chatgpt.com/backend-api/codex/";

/// Central transparent proxy gateway.
///
/// Constructed in-process with the server-side key mapping and the append-only
/// usage file; the returned router exposes the fixed route set. The injectable
/// upstream base is a test seam ([`Gateway::for_tests`]); production uses
/// [`Gateway::production`]. Each accepted request streams its upstream response
/// to the caller unchanged while the observer mirrors the bytes and extracts
/// usage at lifecycle finalization, producing one canonical JSONL record
/// (DESIGN.md §5, §10 audit seam).
#[derive(Clone)]
pub struct Gateway {
    client: reqwest::Client,
    upstream_base: reqwest::Url,
    machine_keys: MachineKeys,
    audit: Arc<usage::AuditWriter>,
}

impl Gateway {
    /// Test seam: injectable upstream base URL pointing at a fake upstream in
    /// tests, and a usage file for the audit seam. This is not a production
    /// configuration option; production is built with [`Gateway::production`].
    /// Opening the usage file fails fast (startup fail-closed).
    pub fn for_tests(
        upstream_base: reqwest::Url,
        machine_keys: MachineKeys,
        usage_file: impl AsRef<Path>,
    ) -> Self {
        let audit = usage::AuditWriter::start(usage_file).expect("open test usage file");
        Self {
            client: build_client(),
            upstream_base,
            machine_keys,
            audit: Arc::new(audit),
        }
    }

    /// Production constructor: fixed upstream base with redirects disabled and
    /// the configured usage file opened fail-closed.
    pub fn production(
        machine_keys: MachineKeys,
        usage_file: impl AsRef<Path>,
    ) -> Result<Self, std::io::Error> {
        let audit = usage::AuditWriter::start(usage_file)?;
        Ok(Self {
            client: build_client(),
            upstream_base: reqwest::Url::parse(PRODUCTION_UPSTREAM_BASE)
                .expect("fixed production upstream base is valid"),
            machine_keys,
            audit: Arc::new(audit),
        })
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/v1/*path", any(handle_v1))
            .route("/healthz", get(healthz))
            .with_state(self.clone())
    }
}

fn build_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build upstream client")
}

fn digest_hex(key: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(key);
    hex::encode(hasher.finalize())
}

fn unauthorized() -> Response {
    (StatusCode::UNAUTHORIZED, "unauthorized").into_response()
}

/// A caller-controlled request target that resolves outside the fixed upstream
/// base (or is not a valid URL) is rejected locally and never forwarded.
fn bad_request() -> Response {
    (StatusCode::BAD_REQUEST, "bad request").into_response()
}

/// Shared hop-by-hop predicate: a header is per-connection when it is nominated
/// by `Connection` or is a standard hop-by-hop name (including the de-facto
/// `Proxy-Connection`). Used by both request and response policies.
fn hop_by_hop_is_stripped(name: &HeaderName, connection_nominated: &HashSet<HeaderName>) -> bool {
    connection_nominated.contains(name)
        || matches!(
            name.as_str(),
            "connection"
                | "keep-alive"
                | "proxy-connection"
                | "proxy-authenticate"
                | "proxy-authorization"
                | "te"
                | "trailer"
                | "transfer-encoding"
                | "upgrade"
        )
}

/// A request header must not be forwarded upstream when it is a hop-by-hop
/// header, a privacy/proxy-chain header, or a gateway meter header.
fn request_header_is_stripped(
    name: &HeaderName,
    connection_nominated: &HashSet<HeaderName>,
) -> bool {
    if hop_by_hop_is_stripped(name, connection_nominated) {
        return true;
    }
    match name.as_str() {
        "host" | "cookie" | "forwarded" | "via" | "x-real-ip" => true,
        other => other.starts_with("x-meter-") || other.starts_with("x-forwarded-"),
    }
}

/// A response header is stripped only when it is a hop-by-hop header; every
/// other upstream response header is preserved, even if the request policy
/// would strip it.
fn response_header_is_stripped(
    name: &HeaderName,
    connection_nominated: &HashSet<HeaderName>,
) -> bool {
    hop_by_hop_is_stripped(name, connection_nominated)
}

fn connection_nominated_headers(headers: &HeaderMap) -> HashSet<HeaderName> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter_map(|token| HeaderName::from_bytes(token.as_bytes()).ok())
        .collect()
}

async fn handle_v1(State(gateway): State<Gateway>, req: Request<Body>) -> Response {
    route_v1(gateway, req).await
}

/// Minimal health endpoint (see DESIGN.md §2): no authentication required;
/// returns 200 once a valid configuration is loaded and the listener is ready.
async fn healthz() -> StatusCode {
    tracing::debug!("health check");
    StatusCode::OK
}

/// Forward an authenticated request under the `/v1` provider prefix to the
/// fixed upstream base.
///
/// The caller's original HTTP method, relative path below `/v1`, query, and
/// (per the header policy) headers and streaming body are forwarded unchanged.
/// The upstream scheme/host/port/base prefix are never caller-controlled: the
/// upstream URL is built only from the fixed [`Gateway::upstream_base`] plus
/// the caller's relative path below `/v1` (DESIGN.md §2, SSRF prevention).
///
/// `/v1/responses` and `/v1/responses/compact` retain their existing usage
/// observation and canonical records; every other provider path is forwarded
/// and lifecycle-logged without inventing usage (issue #29).
async fn route_v1(gateway: Gateway, req: Request<Body>) -> Response {
    let mut keys = req.headers().get_all("x-meter-key").iter();
    let (Some(key), None) = (keys.next(), keys.next()) else {
        return unauthorized();
    };
    let Some(key) = key.to_str().ok() else {
        return unauthorized();
    };
    let digest = digest_hex(key.as_bytes());
    let Some(machine_id) = gateway.machine_keys.get(&digest) else {
        tracing::info!("request rejected: missing or invalid meter key");
        return unauthorized();
    };
    let method = req.method().clone();
    tracing::info!(
        method = method.as_str(),
        machine_id = machine_id.as_str(),
        "request accepted"
    );

    // The route label used for lifecycle logs preserves the historical
    // `responses` / `responses/compact` values for the metered paths and names
    // any other provider path by its relative path below `/v1`.
    let path = req.uri().path();
    let suffix = path.strip_prefix("/v1").unwrap_or(path);
    let route_label = suffix.trim_start_matches('/').to_string();
    // Only the Responses and compact endpoints carry canonical usage
    // observation (issue #29); every other `/v1` provider path is forwarded and
    // lifecycle-logged via tracing without producing a canonical audit record.
    let operation = match path {
        "/v1/responses" => Some(Operation::Response),
        "/v1/responses/compact" => Some(Operation::Compaction),
        _ => None,
    };
    let meter = operation.is_some();
    // The metered Responses paths mirror the forwarded request body to observe
    // the single declared-effort fact (issue #36). The body is still forwarded
    // chunk-by-chunk unchanged, so opaque request streaming is preserved and
    // nothing waits for the body to finish before the upstream is contacted.
    // The observer's private decode hint is the forwarded Content-Encoding; it
    // is read from the caller's headers and never altered when forwarding.
    let declared_effort: Option<Arc<StdMutex<RequestEffort>>> = meter.then(|| {
        let encoding = req
            .headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        Arc::new(StdMutex::new(RequestEffort::new(encoding)))
    });

    // Build the upstream URL from the fixed base plus the caller's relative
    // path below `/v1`, preserving the caller's raw (including percent-encoded
    // non-dot) path bytes for transparent forwarding. The complete candidate is
    // parsed and normalized by the URL library (which resolves ordinary and
    // percent-encoded dot segments); before sending, the normalized path must
    // be byte-for-byte the raw candidate path and the origin must still be the
    // fixed origin. Any caller-controlled dot segment — whether it would escape
    // the fixed base prefix or merely rewrite an in-base path — makes the parsed
    // path differ from the candidate and is rejected locally, never reaching the
    // upstream (SSRF/path-escape prevention and transparent forwarding).
    let base_path = gateway.upstream_base.path().trim_end_matches('/');
    let candidate_path = if suffix.is_empty() {
        base_path.to_string()
    } else {
        format!("{base_path}{suffix}")
    };
    let query_part = req
        .uri()
        .query()
        .map(|q| format!("?{q}"))
        .unwrap_or_default();
    let origin = {
        let mut base = gateway.upstream_base.clone();
        base.set_path("");
        base.set_query(None);
        base.set_fragment(None);
        base.to_string().trim_end_matches('/').to_string()
    };
    let mut parsed = match reqwest::Url::parse(&format!("{origin}{candidate_path}{query_part}")) {
        Ok(url) => url,
        Err(_) => {
            tracing::warn!("request rejected: invalid upstream URL");
            return bad_request();
        }
    };
    let origin_fixed = parsed.scheme() == gateway.upstream_base.scheme()
        && parsed.host_str() == gateway.upstream_base.host_str();
    // Transparent path forwarding requires the normalized parsed path to be
    // byte-for-byte the raw candidate path. The URL library resolves ordinary
    // and percent-encoded dot segments during parsing, so any such segment
    // (whether it would escape the base or only rewrite an in-base path) makes
    // the parsed path differ from the candidate and is rejected locally.
    let normalized_path = parsed.path();
    if !origin_fixed || normalized_path != candidate_path {
        tracing::warn!("request rejected: path is not preserved under the fixed upstream base");
        return bad_request();
    }
    if let Some(query) = req.uri().query() {
        parsed.set_query(Some(query));
    }

    let connection_nominated = connection_nominated_headers(req.headers());
    let mut account_ids = req.headers().get_all("chatgpt-account-id").iter();
    let account_hash = account_ids
        .next()
        .filter(|id| {
            meter
                && !connection_nominated.contains("chatgpt-account-id")
                && account_ids.next().is_none()
                && !id.as_bytes().is_empty()
        })
        .map(|id| digest_hex(id.as_bytes()));

    let mut builder = gateway.client.request(method.clone(), parsed);
    for (name, value) in req.headers().iter() {
        if request_header_is_stripped(name, &connection_nominated) {
            continue;
        }
        builder = builder.header(name, value);
    }

    if path == "/v1/responses"
        && method == "GET"
        && req
            .headers()
            .get(header::UPGRADE)
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
    {
        return websocket::upgrade(
            req,
            builder,
            gateway.audit,
            machine_id.clone(),
            account_hash,
        )
        .await;
    }

    let request_body =
        RequestMirrorStream::new(req.into_body().into_data_stream(), declared_effort.clone());
    match builder
        .body(reqwest::Body::wrap_stream(request_body))
        .send()
        .await
    {
        Ok(upstream) => {
            let status = upstream.status();
            let machine_id = machine_id.to_string();
            if status.is_success() {
                tracing::info!(
                    event = "upstream_response",
                    route = route_label,
                    method = method.as_str(),
                    machine_id = machine_id.as_str(),
                    status = status.as_u16(),
                    "upstream response"
                );
            } else {
                tracing::warn!(
                    event = "upstream_http_error",
                    route = route_label,
                    method = method.as_str(),
                    machine_id = machine_id.as_str(),
                    status = status.as_u16(),
                    "upstream error"
                );
            }
            let connection_nominated = connection_nominated_headers(upstream.headers());
            let mut filtered_headers: Vec<(HeaderName, header::HeaderValue)> = Vec::new();
            for (name, value) in upstream.headers().iter() {
                if response_header_is_stripped(name, &connection_nominated) {
                    continue;
                }
                filtered_headers.push((name.clone(), value.clone()));
            }

            let (tx, rx) =
                tokio::sync::mpsc::channel::<Result<Bytes, std::convert::Infallible>>(16);
            let client_gone = Arc::new(tokio::sync::Notify::new());
            let task_gone = Arc::clone(&client_gone);
            let audit = Arc::clone(&gateway.audit);
            let status_u16 = status.as_u16();
            let is_success = status.is_success();
            // The valid `openai-model` response header is the primary
            // server-reported model, mirroring the pinned codex-cli 0.149.0
            // `ServerModel` event; the terminal-body model is only the fallback.
            let header_model = upstream
                .headers()
                .get("openai-model")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let effort_observer = declared_effort.clone();
            tokio::spawn(async move {
                // For the metered Responses paths the observer is independent
                // of the upstream Content-Type: the Codex Responses client feeds
                // the same byte stream to its own SSE parser
                // (`eventsource-stream` 0.2.3), and real responses can be
                // SSE-framed even under a JSON Content-Type (issue #20). The
                // pump mirrors every forwarded byte and the observer parses the
                // mirror once at lifecycle finalization; a body that never
                // frames as SSE is extracted as complete JSON (see
                // `usage::StreamUsageParser`). Other provider paths are pumped
                // unchanged and lifecycle-logged without metering.
                let header_quota = if meter {
                    QuotaObservation::from_headers(upstream.headers())
                } else {
                    QuotaObservation::default()
                };
                let mut parser = meter.then(|| StreamUsageParser::new(header_model, header_quota));
                let mut outcome = Outcome::Completed;
                let mut stream = upstream.bytes_stream();
                // The response body is wrapped in `DropNotifyStream`, so this
                // notification fires once the caller abandons the response body
                // — even when the upstream is silent (DESIGN.md §5
                // client_cancelled). Racing the pump against it stops upstream
                // pumping immediately on caller disconnect instead of waiting
                // for the next upstream chunk.
                let pump = async {
                    loop {
                        match stream.next().await {
                            Some(Ok(bytes)) => {
                                if let Some(parser) = &mut parser {
                                    parser.push(&bytes);
                                }
                                if tx.send(Ok(bytes)).await.is_err() {
                                    // Caller dropped the response body: stop
                                    // pumping upstream (DESIGN.md §5
                                    // client_cancelled).
                                    return false;
                                }
                            }
                            Some(Err(_)) => {
                                outcome = Outcome::UpstreamInterrupted;
                                return true;
                            }
                            None => return true,
                        }
                    }
                };
                let completed = tokio::select! {
                    _ = task_gone.notified() => false,
                    done = pump => done,
                };
                if !completed {
                    outcome = Outcome::ClientCancelled;
                }
                // Close the response channel before parsing the mirror: the
                // caller's `ReceiverStream` produces EOF only once the sender is
                // dropped, so leaving `tx` alive until after `finalize` would
                // delay caller-visible EOF behind the whole-body parse.
                drop(tx);
                // Only the metered Responses/compact paths record a canonical
                // audit line; other provider paths are forwarded and
                // lifecycle-logged via tracing without inventing usage.
                if let (Some(parser), Some(operation)) = (&mut parser, operation) {
                    parser.finalize().await;
                    // Read the mirrored request fact at finalization: in the
                    // normal accepted flow the request body completes before
                    // the terminal response, so the mirror is parsed once here
                    // off the Tokio worker thread and the declared effort is
                    // attached to whichever terminal record this lifecycle
                    // produces (issue #36).
                    let reasoning_effort = finalize_reasoning_effort(effort_observer).await;
                    record_audit(
                        &audit,
                        &machine_id,
                        account_hash,
                        operation,
                        status_u16,
                        is_success,
                        outcome,
                        parser,
                        reasoning_effort,
                    );
                }
            });

            let mut response = Response::builder().status(status);
            for (name, value) in filtered_headers {
                response = response.header(name, value);
            }
            response
                .body(axum::body::Body::from_stream(DropNotifyStream::new(
                    tokio_stream::wrappers::ReceiverStream::new(rx),
                    client_gone,
                )))
                .unwrap_or_else(|_| unauthorized())
        }
        Err(_) => {
            if let Some(operation) = operation {
                let mut record = AuditRecord::new(machine_id.to_string(), operation, account_hash);
                record.upstream_status = None;
                record.outcome = Outcome::TransportError;
                // The declared effort is attached whenever the request body was
                // fully mirrored before the transport failed; a body the
                // connection failed before reading is unobserved and carries no
                // effort (issue #36).
                record.reasoning_effort = finalize_reasoning_effort(declared_effort).await;
                gateway.audit.try_record(AuditLine::Request(record));
            }
            tracing::error!(
                event = "upstream_transport_error",
                route = route_label,
                method = method.as_str(),
                machine_id = machine_id.as_str(),
                "upstream transport error"
            );
            (StatusCode::BAD_GATEWAY, "upstream unreachable").into_response()
        }
    }
}

/// Finalize the mirrored request observer off the Tokio worker thread so
/// decoding up to the bounded mirror ceiling never stalls async request
/// forwarding.
async fn finalize_reasoning_effort(
    observer: Option<Arc<StdMutex<RequestEffort>>>,
) -> Option<String> {
    let observer = observer?;
    tokio::task::spawn_blocking(move || {
        let mut observer = observer.lock().unwrap();
        observer.finish();
        observer.effort()
    })
    .await
    .ok()
    .flatten()
}

/// Record the canonical audit line for an accepted request at its terminal
/// state (DESIGN.md §5 scenario mapping). Non-2xx responses record
/// `upstream_error` and never meter usage; for 2xx responses the observer
/// supplies model/usage/quality or an explicit metering error.
#[allow(clippy::too_many_arguments)]
fn record_audit(
    audit: &usage::AuditWriter,
    machine_id: &str,
    account_hash: Option<String>,
    operation: Operation,
    upstream_status: u16,
    is_success: bool,
    outcome: Outcome,
    parser: &StreamUsageParser,
    reasoning_effort: Option<String>,
) {
    let mut record = AuditRecord::new(machine_id.to_string(), operation, account_hash.clone());
    record.upstream_status = Some(upstream_status);
    record.reasoning_effort = reasoning_effort;
    record.outcome = if !is_success {
        Outcome::UpstreamError
    } else if outcome == Outcome::Completed && parser.incomplete() {
        Outcome::Incomplete
    } else if outcome == Outcome::Completed && !parser.terminal_seen() {
        // A successful stream that ended without observing a terminal event
        // never reached a completed lifecycle (DESIGN.md §4.1, §5).
        Outcome::UpstreamInterrupted
    } else {
        outcome
    };
    let result = parser.finish();
    let quota_evidence = result.quota;
    if is_success {
        record.model = result.model;
        record.usage = result.usage;
        record.accounting_quality = result.quality;
        record.metering_error = result.metering_error;
        // A successful upstream response whose usage could not be extracted is
        // metering failure (DESIGN.md §6): the caller-visible response stays
        // unchanged, and the operator gets one concise sanitized warning. Only
        // the safe enum field is logged — never machine id, path, headers,
        // credentials, body, or raw usage.
        if let Some(metering_error) = result.metering_error {
            tracing::warn!(
                metering_error = ?metering_error,
                "usage metering failed; the upstream response is unaffected"
            );
        }
    } else {
        record.usage = None;
        record.accounting_quality = AccountingQuality::Unavailable;
        record.metering_error = None;
    }
    let request_event_id = record.event_id.clone();
    audit.try_record(AuditLine::Request(record));
    // A separate allowlisted observation carries only genuinely observed weekly
    // quota evidence. It is linked to the request record above and never alters
    // the request's token accounting (DESIGN.md §5.1).
    let weekly_observed_at = quota_evidence.weekly_observed_at();
    if let Some(weekly) = quota_evidence.weekly {
        let mut quota = QuotaRecord::new(
            machine_id.to_string(),
            account_hash,
            request_event_id,
            weekly_observed_at,
            weekly,
        );
        quota.credits = quota_evidence.credits;
        audit.try_record(AuditLine::Quota(quota));
    }
}

/// Mirrors a forwarded request body for the single declared reasoning-effort
/// fact (issue #36) while leaving every chunk byte-for-byte unchanged and
/// preserving incremental streaming: a chunk is observed and handed on without
/// waiting for the rest of the body. Mirroring happens only when an observer is
/// supplied (the metered Responses paths); the mirror is decoded (per the
/// forwarded `Content-Encoding`) and parsed exactly once by
/// [`usage::RequestEffort`] when the audit lifecycle finalizes, never on the
/// forwarding path, and is not retained here after that.
struct RequestMirrorStream<S> {
    inner: S,
    effort: Option<Arc<StdMutex<RequestEffort>>>,
}

impl<S> RequestMirrorStream<S> {
    fn new(inner: S, effort: Option<Arc<StdMutex<RequestEffort>>>) -> Self {
        RequestMirrorStream { inner, effort }
    }
}

impl<S, E> Stream for RequestMirrorStream<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
{
    type Item = Result<Bytes, E>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let effort = self.effort.clone();
        match Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(bytes))) => {
                if let Some(effort) = &effort {
                    effort.lock().unwrap().observe(&bytes);
                }
                std::task::Poll::Ready(Some(Ok(bytes)))
            }
            std::task::Poll::Ready(Some(Err(err))) => std::task::Poll::Ready(Some(Err(err))),
            // Request EOF is forwarded immediately: no decode or parse runs on
            // the forwarding path. The mirrored fact is extracted only when the
            // audit lifecycle finalizes, after the caller's bytes are already
            // delivered (issue #36 review). This also matches a request body
            // with a known Content-Length, which the HTTP stack need not poll to
            // EOF at all.
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Fires `notify` once when the wrapped stream is dropped — i.e. when the
/// caller abandons the response body, even while the upstream is silent. The
/// response pump races this notification against the upstream stream so that
/// caller disconnect stops upstream pumping without waiting for another body
/// chunk (DESIGN.md §5 client_cancelled).
///
/// Adapted from `src/gateway.rs` in [ariga39/orihsus] (MIT OR Apache-2.0,
/// Copyright (c) 2026 Kagami) at revision
/// `7285dd5c6a7ec5f1c0e521c6ee71f70e659d6220`; see THIRD-PARTY-NOTICES.md.
///
/// [ariga39/orihsus]: https://github.com/ariga39/orihsus
struct DropNotifyStream<S> {
    inner: S,
    notify: Arc<tokio::sync::Notify>,
}

impl<S> DropNotifyStream<S> {
    fn new(inner: S, notify: Arc<tokio::sync::Notify>) -> Self {
        DropNotifyStream { inner, notify }
    }
}

impl<S> Drop for DropNotifyStream<S> {
    fn drop(&mut self) {
        self.notify.notify_one();
    }
}

impl<S: Stream + Unpin> Stream for DropNotifyStream<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<S::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}
