//! Canonical JSONL usage audit: the record schema (DESIGN.md §5), the
//! library-based SSE/JSON usage observer (§4), and a bounded fail-open JSONL
//! writer (§7).
//!
//! The response-body observer mirrors every forwarded byte and parses the mirror
//! once at lifecycle finalization: the whole mirrored body is framed as SSE with
//! `eventsource-stream` 0.2.3 — the same mature crate used by the pinned
//! openai/codex 0.149.0 client, which drives `stream.eventsource()` regardless
//! of Content-Type — and a supported terminal `response.completed` /
//! `response.incomplete` is selected from the event-data JSON. A body that never
//! framed as SSE is parsed as one complete JSON document. The bounded
//! A metered response can also yield at most one separate `kind=quota`
//! snapshot of the upstream weekly quota window, linked to the request record.
//! It is point-in-time evidence from the official headers / `codex.rate_limits`
//! SSE protocol; it never alters request usage or infers a per-request charge.
//! The bounded single-writer JSONL audit writer is adapted from `src/audit.rs` in
//! [ariga39/orihsus] (MIT OR Apache-2.0, Copyright (c) 2026 Kagami) at revision
//! `7285dd5c6a7ec5f1c0e521c6ee71f70e659d6220`; see THIRD-PARTY-NOTICES.md.
//! orihsus's key-pool/retry/quota/product semantics are not imported. The
//! token-accounting basis (mutually exclusive input buckets, derived `uncached`,
//! non-negativity) follows DESIGN.md §4.
//!
//! [ariga39/orihsus]: https://github.com/ariga39/orihsus

use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use axum::http::HeaderMap;
use chrono::{DateTime, SecondsFormat, Utc};
use eventsource_stream::{Event, Eventsource};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Bounded audit queue capacity (DESIGN.md §8). At most this many records wait
/// in memory for the single background writer; further records are dropped
/// (fail-open) instead of ever blocking the proxy.
const AUDIT_QUEUE_CAPACITY: usize = 2048;

/// `kind` is fixed by the canonical request schema (DESIGN.md §5).
pub(crate) const KIND: &str = "request";

/// `kind` of a separate upstream quota observation linked to a request
/// (DESIGN.md §5.1). It is never packed into a `kind=request` usage line.
pub(crate) const QUOTA_KIND: &str = "quota";

/// `schema_version` is fixed by the canonical schema (DESIGN.md §5).
pub(crate) const SCHEMA_VERSION: u8 = 1;

/// The official Codex protocol identifies window durations by minutes. The
/// weekly window is 7 days; the official client accepts an approximate match
/// (95%..105%) when labelling a window, so the same tolerance is used here.
const WEEKLY_WINDOW_MINUTES: i64 = 7 * 24 * 60;

/// Bound for the optional credit balance evidence. The upstream reports a
/// decimal amount, never free text; anything outside this finite range is
/// discarded so arbitrary header content cannot enter the public audit.
const MAX_CREDITS_BALANCE: f64 = 1_000_000_000.0;

/// Static, sanitized one-shot warning printed to stderr on the first audit
/// write failure. No path, machine, request, or credential detail is echoed.
const AUDIT_WRITE_FAILED: &str = "debitmetre: audit_write_failed: usage record write failed; \
the usage file may be incomplete (further failures are only counted)";

/// Static, sanitized one-shot warning printed to stderr on the first dropped
/// audit record. No request detail or value is ever echoed.
const AUDIT_DROPPED: &str = "debitmetre: audit_dropped: usage record dropped; the audit queue is \
full (further drops are only counted)";

/// Operation category of an accepted request (DESIGN.md §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Operation {
    Response,
    Compaction,
}

/// Terminal-state classification of a request lifecycle (DESIGN.md §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outcome {
    Completed,
    Incomplete,
    UpstreamError,
    TransportError,
    UpstreamInterrupted,
    ClientCancelled,
}

/// Marker of how trustworthy a usage datum is (DESIGN.md §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AccountingQuality {
    Complete,
    Partial,
    Inconsistent,
    #[default]
    Unavailable,
}

/// Why usage could not be recorded (DESIGN.md §5). `null` when usage is
/// recorded normally or when a non-success response made metering inapplicable.
/// `event_too_large` remains a valid schema value for records written before the
/// library-based observer replaced the per-event-capped parser; the current
/// observer never produces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MeteringError {
    MissingUsage,
    MalformedUsage,
    EventTooLarge,
}

/// Canonical token counters (DESIGN.md §4). Missing fields stay missing (JSON
/// `null`); a missing value is never disguised as 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Usage {
    pub(crate) input_total: Option<u64>,
    pub(crate) uncached: Option<u64>,
    pub(crate) cache_read: Option<u64>,
    pub(crate) cache_write: Option<u64>,
    pub(crate) output_total: Option<u64>,
    pub(crate) reasoning: Option<u64>,
    pub(crate) total: Option<u64>,
}

/// One canonical JSONL audit line (DESIGN.md §5). Only allowlisted fields;
/// bodies, credentials, meter keys, raw headers, and raw usage JSON never enter
/// a record. Also deserializable so the local `summary` command can read the
/// recorded facts back from the usage file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct AuditRecord {
    pub(crate) schema_version: u8,
    pub(crate) kind: String,
    pub(crate) event_id: String,
    pub(crate) timestamp: String,
    pub(crate) machine_id: String,
    pub(crate) account_hash: Option<String>,
    pub(crate) operation: Operation,
    pub(crate) upstream_status: Option<u16>,
    pub(crate) outcome: Outcome,
    pub(crate) model: Option<String>,
    pub(crate) accounting_quality: AccountingQuality,
    pub(crate) metering_error: Option<MeteringError>,
    /// The reasoning effort the caller declared in the request body verbatim
    /// (`reasoning.effort`), if it declared one (issue #36). Absent stays `null`;
    /// the gateway never invents or default-fills an effort. `#[serde(default)]`
    /// keeps records written before this field readable.
    #[serde(default)]
    pub(crate) reasoning_effort: Option<String>,
    pub(crate) usage: Option<Usage>,
}

impl AuditRecord {
    /// Start a record for an accepted request with the gateway-generated
    /// identity and timestamp anchored to the moment the record is produced
    /// (end of the request lifecycle). Callers fill in the terminal fields.
    pub(crate) fn new(
        machine_id: String,
        operation: Operation,
        account_hash: Option<String>,
    ) -> Self {
        AuditRecord {
            schema_version: SCHEMA_VERSION,
            kind: KIND.to_string(),
            event_id: Uuid::new_v4().to_string(),
            timestamp: now_timestamp(),
            machine_id,
            account_hash,
            operation,
            upstream_status: None,
            outcome: Outcome::Completed,
            model: None,
            accounting_quality: AccountingQuality::Unavailable,
            metering_error: None,
            reasoning_effort: None,
            usage: None,
        }
    }
}

fn now_timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// One weekly quota window exactly as observed upstream. `used_percent` may
/// exceed 100 (the official protocol documents overage); it is never clamped or
/// converted into a per-request charge. `reset_at` is the upstream Unix-second
/// reset timestamp, or `null` when that field was absent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct WeeklyQuota {
    pub(crate) used_percent: f64,
    pub(crate) window_minutes: i64,
    pub(crate) reset_at: Option<i64>,
}

/// Available subscription-credit evidence reported by the official protocol.
/// `has_credits`/`unlimited` are availability booleans, not charges. `balance`
/// is a bounded numeric amount; arbitrary text is never retained.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct CreditsQuota {
    pub(crate) has_credits: bool,
    pub(crate) unlimited: bool,
    pub(crate) balance: Option<f64>,
}

/// In-memory evidence assembled from the upstream response headers and any
/// `codex.rate_limits` SSE events in the mirrored body. Only a genuine weekly
/// window (approx. 10080 minutes) makes this a quota observation; absent fields
/// stay absent. `weekly_observed_at` is the time the weekly evidence itself was
/// received, not the end of the request lifecycle.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct QuotaObservation {
    pub(crate) weekly: Option<WeeklyQuota>,
    pub(crate) credits: Option<CreditsQuota>,
    weekly_observed_at: Option<String>,
}

impl QuotaObservation {
    /// Parse the official default `x-codex-*` rate-limit header family. The
    /// weekly window is the one whose `window-minutes` is approximately 10080;
    /// a 5-hour-only header set therefore produces no weekly evidence.
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        let weekly = weekly_from_headers(headers);
        // Credits describe the same observed snapshot as the weekly reading.
        // A credits-only header set is not attached to a later weekly event.
        let credits = if weekly.is_some() {
            credits_from_headers(headers)
        } else {
            None
        };
        let weekly_observed_at = weekly.as_ref().map(|_| now_timestamp());
        QuotaObservation {
            weekly,
            credits,
            weekly_observed_at,
        }
    }

    /// Later evidence replaces the retained weekly snapshot as a whole: its
    /// timestamp and its optional credits. A sparse rolling event without a
    /// weekly window does not erase an existing weekly reading, and credits from
    /// a separate event are never attached to another event's weekly reading.
    fn merge(&mut self, update: QuotaObservation) {
        if let Some(weekly) = update.weekly {
            self.weekly = Some(weekly);
            self.weekly_observed_at = update.weekly_observed_at;
            self.credits = update.credits;
        }
    }

    /// The time the retained weekly evidence was received. No string is
    /// allocated when there is no retained weekly observation.
    pub(crate) fn weekly_observed_at(&self) -> Option<String> {
        self.weekly_observed_at.clone()
    }
}

/// One canonical `kind=quota` JSONL line (DESIGN.md §5.1). It is linked to the
/// request record it was observed during by `request_event_id`, so consumers can
/// join the quota state to metered usage without treating the balance as a
/// per-request charge.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct QuotaRecord {
    pub(crate) schema_version: u8,
    pub(crate) kind: String,
    pub(crate) event_id: String,
    pub(crate) request_event_id: String,
    pub(crate) timestamp: String,
    pub(crate) machine_id: String,
    pub(crate) account_hash: Option<String>,
    pub(crate) weekly: Option<WeeklyQuota>,
    pub(crate) credits: Option<CreditsQuota>,
}

impl QuotaRecord {
    pub(crate) fn new(
        machine_id: String,
        account_hash: Option<String>,
        request_event_id: String,
        observed_at: Option<String>,
        weekly: WeeklyQuota,
    ) -> Self {
        QuotaRecord {
            schema_version: SCHEMA_VERSION,
            kind: QUOTA_KIND.to_string(),
            event_id: Uuid::new_v4().to_string(),
            request_event_id,
            timestamp: observed_at.unwrap_or_else(now_timestamp),
            machine_id,
            account_hash,
            weekly: Some(weekly),
            credits: None,
        }
    }
}

/// Canonical audit line: an untagged enum keeps both record kinds in the same
/// bounded JSONL writer while preserving the exact existing line shape.
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub(crate) enum AuditLine {
    Request(AuditRecord),
    Quota(QuotaRecord),
}

fn is_weekly_window(window_minutes: i64) -> bool {
    let minutes = window_minutes as f64;
    let expected = WEEKLY_WINDOW_MINUTES as f64;
    minutes >= expected * 0.95 && minutes <= expected * 1.05
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn header_f64(headers: &HeaderMap, name: &str) -> Option<f64> {
    header_str(headers, name)?
        .parse::<f64>()
        .ok()
        .filter(|value| value.is_finite())
}

fn header_i64(headers: &HeaderMap, name: &str) -> Option<i64> {
    header_str(headers, name)?.parse::<i64>().ok()
}

fn header_bool(headers: &HeaderMap, name: &str) -> Option<bool> {
    let raw = header_str(headers, name)?;
    if raw.eq_ignore_ascii_case("true") || raw == "1" {
        Some(true)
    } else if raw.eq_ignore_ascii_case("false") || raw == "0" {
        Some(false)
    } else {
        None
    }
}

/// Read one `x-codex-<slot>-*` window. `used_percent` and `window_minutes` are
/// both required to classify it as weekly; `reset_at` remains optional.
fn window_from_headers(headers: &HeaderMap, slot: &str) -> Option<(f64, i64, Option<i64>)> {
    let used_percent = header_f64(headers, &format!("x-codex-{slot}-used-percent"))?;
    let window_minutes = header_i64(headers, &format!("x-codex-{slot}-window-minutes"))?;
    let reset_at = header_i64(headers, &format!("x-codex-{slot}-reset-at"));
    Some((used_percent, window_minutes, reset_at))
}

fn weekly_from_headers(headers: &HeaderMap) -> Option<WeeklyQuota> {
    // The official account weekly window is normally `secondary`; inspect
    // `primary` too because some plans expose only one (weekly) window.
    for slot in ["secondary", "primary"] {
        if let Some((used_percent, window_minutes, reset_at)) = window_from_headers(headers, slot) {
            if is_weekly_window(window_minutes) {
                return Some(WeeklyQuota {
                    used_percent,
                    window_minutes,
                    reset_at,
                });
            }
        }
    }
    None
}

/// The upstream balance is a decimal amount. Only a short, finite, bounded
/// numeric value is accepted; any arbitrary header text is discarded.
fn parse_bounded_balance(raw: &str) -> Option<f64> {
    let raw = raw.trim();
    if raw.is_empty() || raw.len() > 32 {
        return None;
    }
    let value = raw.parse::<f64>().ok()?;
    bounded_balance(value)
}

fn bounded_balance(value: f64) -> Option<f64> {
    (value.is_finite() && value.abs() <= MAX_CREDITS_BALANCE).then_some(value)
}

fn credits_from_headers(headers: &HeaderMap) -> Option<CreditsQuota> {
    let has_credits = header_bool(headers, "x-codex-credits-has-credits")?;
    let unlimited = header_bool(headers, "x-codex-credits-unlimited")?;
    let balance = header_str(headers, "x-codex-credits-balance").and_then(parse_bounded_balance);
    Some(CreditsQuota {
        has_credits,
        unlimited,
        balance,
    })
}

/// The official event names the metered limit pool. Only the default `codex`
/// pool represents the subscription weekly state; an additional model-specific
/// pool must never overwrite it. A missing name means the default pool, as in
/// the official client parser.
fn is_default_codex_pool(value: &serde_json::Value) -> bool {
    let name = value
        .get("metered_limit_name")
        .and_then(serde_json::Value::as_str)
        .or_else(|| value.get("limit_name").and_then(serde_json::Value::as_str));
    match name {
        None => true,
        Some(name) => name.trim().to_ascii_lowercase().replace('-', "_") == "codex",
    }
}

/// Parse the official `codex.rate_limits` SSE event. The event may report only
/// one window; absent fields are not invented. `observed_at` is the chunk time
/// at which the event completed, not the request finalization time; its string
/// form is only allocated when weekly evidence is actually present.
fn quota_event_from_value(
    value: &serde_json::Value,
    observed_at: DateTime<Utc>,
) -> Option<QuotaObservation> {
    if value.get("type").and_then(serde_json::Value::as_str) != Some("codex.rate_limits") {
        return None;
    }
    if !is_default_codex_pool(value) {
        return None;
    }
    let weekly = value
        .get("rate_limits")
        .and_then(serde_json::Value::as_object)
        .and_then(|details| {
            ["secondary", "primary"]
                .into_iter()
                .find_map(|slot| details.get(slot).and_then(weekly_from_event_window))
        })?;
    // Credits are retained only when this same event also carries the weekly
    // reading they describe. A credits-only event never attaches to another
    // event's weekly snapshot.
    Some(QuotaObservation {
        weekly: Some(weekly),
        credits: value.get("credits").and_then(credits_from_event),
        weekly_observed_at: Some(observed_at.to_rfc3339_opts(SecondsFormat::Secs, true)),
    })
}

fn weekly_from_event_window(value: &serde_json::Value) -> Option<WeeklyQuota> {
    let used_percent = value
        .get("used_percent")
        .and_then(serde_json::Value::as_f64)
        .filter(|value| value.is_finite())?;
    let window_minutes = value
        .get("window_minutes")
        .and_then(serde_json::Value::as_i64)?;
    if !is_weekly_window(window_minutes) {
        return None;
    }
    let reset_at = value.get("reset_at").and_then(serde_json::Value::as_i64);
    Some(WeeklyQuota {
        used_percent,
        window_minutes,
        reset_at,
    })
}

fn credits_from_event(value: &serde_json::Value) -> Option<CreditsQuota> {
    let has_credits = value
        .get("has_credits")
        .and_then(serde_json::Value::as_bool)?;
    let unlimited = value
        .get("unlimited")
        .and_then(serde_json::Value::as_bool)?;
    let balance = value.get("balance").and_then(|balance| match balance {
        serde_json::Value::String(raw) => parse_bounded_balance(raw),
        serde_json::Value::Number(number) => number.as_f64().and_then(bounded_balance),
        _ => None,
    });
    Some(CreditsQuota {
        has_credits,
        unlimited,
        balance,
    })
}

/// Maximum request body bytes mirrored for `reasoning.effort` observation.
/// Larger request bodies continue forwarding unchanged while their effort
/// annotation is left unobserved (`None`).
const MAX_REQUEST_MIRROR_BYTES: usize = 4 * 1024 * 1024;

/// Maximum decompressed bytes read from a `Content-Encoding: zstd` request
/// mirror when extracting `reasoning.effort`.
const MAX_DECOMPRESSED_EFFORT_BYTES: u64 = 4 * 1024 * 1024;

/// Maximum byte length of a retained `reasoning.effort` string.
const MAX_REASONING_EFFORT_BYTES: usize = 64;

/// Shared observation of the caller's request body for the single declared
/// reasoning-effort fact (issue #36). A streaming observer mirrors the forwarded
/// request bytes without changing them; once the lifecycle finalizes the mirror
/// is decoded (when the request declared a supported `Content-Encoding`) and
/// parsed exactly once, and only the verbatim `reasoning.effort` string leaves
/// this observer. The mirror is released on parse, and a compressed body is
/// streamed through the decoder so no full decompressed copy is materialized.
///
/// Forwarding is never affected: the original compressed bytes and the
/// `Content-Encoding` header are forwarded unchanged, and decoding happens only
/// on the observer's private copy. Supported observation encodings are
/// `identity`/none and `zstd` (the encoding the Codex client enables for
/// Responses requests); any other or layered encoding is *unobserved* — the
/// effort cannot be read and is recorded absent, never invented. A request body
/// that is genuinely not received (early failure or cancellation) is likewise
/// unobserved, by design: the gateway never delays or prereads the forwarded
/// stream to recover bytes it did not receive.
pub(crate) struct RequestEffort {
    encoding: Option<String>,
    mirror: Vec<u8>,
    effort: Option<String>,
    parsed: bool,
    overflowed: bool,
}

impl RequestEffort {
    pub(crate) fn new(encoding: Option<String>) -> Self {
        RequestEffort {
            encoding,
            mirror: Vec::new(),
            effort: None,
            parsed: false,
            overflowed: false,
        }
    }

    /// Mirror one forwarded request chunk; the caller's bytes are untouched.
    /// Each byte is retained once up to `MAX_REQUEST_MIRROR_BYTES` and the
    /// whole mirror is decoded and parsed a single time by
    /// [`RequestEffort::finish`]; there is no per-chunk reparse. Once the
    /// ceiling is exceeded the mirror buffer is released immediately and
    /// further chunks are ignored while forwarding continues unchanged.
    pub(crate) fn observe(&mut self, chunk: &[u8]) {
        if self.parsed || self.overflowed {
            return;
        }
        if self.mirror.len().saturating_add(chunk.len()) > MAX_REQUEST_MIRROR_BYTES {
            self.overflowed = true;
            self.mirror = Vec::new();
            return;
        }
        self.mirror.extend_from_slice(chunk);
    }

    /// Decode and parse the mirror exactly once at audit finalization (the
    /// normal accepted flow completes the request body before the terminal
    /// response); later calls are no-ops. It never runs on the forwarding path,
    /// so request EOF is not delayed. A partial mirror from an early
    /// failure/cancel or an overflowed mirror records no effort.
    pub(crate) fn finish(&mut self) {
        if self.parsed {
            return;
        }
        self.parsed = true;
        if self.overflowed {
            return;
        }
        let mirror = std::mem::take(&mut self.mirror);
        self.effort = declared_effort_from(&mirror, self.encoding.as_deref());
    }

    /// The declared effort copied verbatim, if the decoded body parsed as JSON
    /// and declared one; `None` when the fact was not observed (no declaration,
    /// or a body/encoding the gateway does not decode).
    pub(crate) fn effort(&self) -> Option<String> {
        self.effort.clone()
    }
}

/// The supported request-body content encodings for effort observation. `zstd`
/// is the encoding the Codex Responses client enables; `identity`/none is the
/// documented custom-provider flow. Anything else (or a layered encoding) is
/// left unobserved rather than guessed at.
enum EncodingKind {
    Identity,
    Zstd,
    Unsupported,
}

fn encoding_kind(encoding: Option<&str>) -> EncodingKind {
    let Some(value) = encoding else {
        return EncodingKind::Identity;
    };
    let mut tokens = value
        .split(',')
        .map(|token| token.trim().to_ascii_lowercase())
        .filter(|token| !token.is_empty());
    match (tokens.next(), tokens.next()) {
        (None, _) => EncodingKind::Identity,
        (Some(token), None) if token == "identity" => EncodingKind::Identity,
        (Some(token), None) if token == "zstd" => EncodingKind::Zstd,
        _ => EncodingKind::Unsupported,
    }
}

/// The minimal shape needed to read the declared effort. Serde ignores every
/// other field, so the whole request body is never retained as a JSON value.
#[derive(Deserialize)]
struct DeclaredReasoning {
    reasoning: Option<DeclaredReasoningDetail>,
}

#[derive(Deserialize)]
struct DeclaredReasoningDetail {
    effort: Option<String>,
}

/// Read the declared effort from the observer's private mirror according to the
/// forwarded `Content-Encoding`; the original forwarded bytes are never touched.
/// For none/`identity` the bytes are parsed in place. For `zstd` the established
/// decoder is streamed straight into serde, so the full decompressed prompt is
/// never materialized as a buffer. Any other or layered encoding is unobserved.
fn declared_effort_from(raw: &[u8], encoding: Option<&str>) -> Option<String> {
    let declared: DeclaredReasoning = match encoding_kind(encoding) {
        EncodingKind::Identity => serde_json::from_slice(raw).ok()?,
        EncodingKind::Zstd => {
            let decoder = zstd::stream::read::Decoder::new(raw).ok()?;
            let mut limited = decoder.take(MAX_DECOMPRESSED_EFFORT_BYTES + 1);
            let declared = serde_json::from_reader(&mut limited).ok()?;
            if limited.limit() == 0 {
                return None;
            }
            declared
        }
        EncodingKind::Unsupported => return None,
    };
    let effort = declared.reasoning?.effort?;
    if effort.len() > MAX_REASONING_EFFORT_BYTES
        || effort.bytes().any(|byte| byte.is_ascii_control())
    {
        return None;
    }
    Some(effort)
}

/// Result of extracting usage from a completed stream.
#[derive(Debug, Clone, Default)]
pub(crate) struct AuditResult {
    pub(crate) model: Option<String>,
    pub(crate) usage: Option<Usage>,
    pub(crate) quality: AccountingQuality,
    pub(crate) metering_error: Option<MeteringError>,
    pub(crate) quota: QuotaObservation,
}

/// Terminal-state facts derived from one mirrored response body.
#[derive(Debug, Clone)]
struct ParsedBody {
    audit: AuditResult,
    terminal_seen: bool,
    incomplete: bool,
}

/// Library-based, functional-first response-body usage observer.
///
/// Mirrors every forwarded byte and parses the mirror once at lifecycle
/// finalization (DESIGN.md §4, §5): the whole mirror is framed as SSE with
/// `eventsource-stream` 0.2.3 regardless of Content-Type (the pinned Codex
/// client feeds the same bytes to its own SSE parser), and a supported terminal
/// `response.completed` / `response.incomplete` is selected from the event-data
/// JSON. A body that never framed as SSE (the library emitted no SSE data event)
/// is parsed as one complete JSON document. The valid `openai-model` response
/// header is the primary server-reported model, mirroring the pinned Codex
/// client's `ServerModel` event; the terminal-body model is only the fallback.
/// The observer never delays or alters forwarding: it only reads the mirror at
/// finalization, and no per-event cap or oversized-event recovery is applied
/// (memory is not optimized before measurement).
pub(crate) struct StreamUsageParser {
    header_model: Option<String>,
    header_quota: QuotaObservation,
    mirror: Vec<u8>,
    /// Cumulative mirror length and arrival time after each forwarded chunk.
    /// Used only at finalization to timestamp an SSE quota event when its bytes
    /// actually arrived, even if the request finishes much later.
    chunk_times: Vec<(usize, DateTime<Utc>)>,
    parsed: Option<ParsedBody>,
}

impl StreamUsageParser {
    pub(crate) fn new(header_model: Option<String>, header_quota: QuotaObservation) -> Self {
        StreamUsageParser {
            header_model,
            header_quota,
            mirror: Vec::new(),
            chunk_times: Vec::new(),
            parsed: None,
        }
    }

    pub(crate) fn websocket_event(&mut self, event: &serde_json::Value) -> Option<Outcome> {
        if let Some(update) = quota_event_from_value(event, Utc::now()) {
            self.header_quota.merge(update);
        }
        let kind = event["type"].as_str()?;
        let outcome = match kind {
            "response.completed" | "response.incomplete" => Outcome::Completed,
            "response.failed" | "error" => Outcome::UpstreamError,
            "response.cancelled" => Outcome::ClientCancelled,
            _ => return None,
        };
        let (mut audit, _) = parse_response(&event["response"], &self.header_model);
        audit.quota = std::mem::take(&mut self.header_quota);
        self.parsed = Some(ParsedBody {
            audit,
            terminal_seen: true,
            incomplete: kind == "response.incomplete",
        });
        Some(outcome)
    }

    /// Mirror one forwarded chunk; the pump keeps forwarding bytes unchanged.
    pub(crate) fn push(&mut self, chunk: &[u8]) {
        self.mirror.extend_from_slice(chunk);
        if !chunk.is_empty() {
            self.chunk_times.push((self.mirror.len(), Utc::now()));
        }
    }

    /// Parse the mirrored body once the lifecycle reaches its terminal state.
    pub(crate) async fn finalize(&mut self) {
        if self.parsed.is_none() {
            let parsed = parse_mirror(
                &self.mirror,
                &self.header_model,
                self.header_quota.clone(),
                &self.chunk_times,
            )
            .await;
            self.parsed = Some(parsed);
        }
    }

    /// Whether the mirrored body signaled an incomplete lifecycle: a terminal
    /// `response.incomplete` SSE event, or a non-streaming JSON body whose
    /// top-level `status` is `incomplete`.
    pub(crate) fn incomplete(&self) -> bool {
        self.parsed.as_ref().is_some_and(|parsed| parsed.incomplete)
    }

    /// Whether the mirrored body reached a grounded terminal state: a supported
    /// terminal SSE event, or a body that never framed as SSE and reached clean
    /// EOF (a completed non-streaming body, regardless of whether its metering
    /// parse succeeded).
    pub(crate) fn terminal_seen(&self) -> bool {
        self.parsed
            .as_ref()
            .is_some_and(|parsed| parsed.terminal_seen)
    }

    pub(crate) fn finish(&self) -> AuditResult {
        self.parsed
            .as_ref()
            .map(|parsed| parsed.audit.clone())
            .unwrap_or_default()
    }
}

/// Replay the mirrored body as the original transport chunks, each with its
/// arrival time. `chunk_times` holds the cumulative end offset of every
/// non-empty forwarded chunk.
fn chunk_slices<'a>(
    mirror: &'a [u8],
    chunk_times: &'a [(usize, DateTime<Utc>)],
) -> impl Iterator<Item = (&'a [u8], DateTime<Utc>)> + 'a {
    let mut start = 0usize;
    chunk_times.iter().map(move |(end, timestamp)| {
        let chunk = &mirror[start..*end];
        start = *end;
        (chunk, *timestamp)
    })
}

/// Frame the whole mirror as SSE with `eventsource-stream` 0.2.3 and return
/// every event with the arrival time of the last transport chunk consumed to
/// produce it. The crate emits only events whose `data` field is non-empty (an
/// event with empty data is dropped at dispatch), so a non-streaming JSON body —
/// including one with blank-line whitespace — yields no events here, which is
/// how a terminal-less SSE EOF is told apart from a completed non-SSE body.
async fn sse_events(
    mirror: &[u8],
    chunk_times: &[(usize, DateTime<Utc>)],
) -> Vec<(Event, DateTime<Utc>)> {
    let last_chunk_time = std::sync::Mutex::new(None::<DateTime<Utc>>);
    let stream =
        futures_util::stream::iter(chunk_slices(mirror, chunk_times).map(|(chunk, timestamp)| {
            *last_chunk_time.lock().unwrap() = Some(timestamp);
            Ok::<&[u8], std::convert::Infallible>(chunk)
        }));
    let mut eventsource = stream.eventsource();
    let mut events = Vec::new();
    while let Some(event) = eventsource.next().await {
        let Ok(event) = event else { break };
        if let Some(timestamp) = *last_chunk_time.lock().unwrap() {
            events.push((event, timestamp));
        }
    }
    events
}

async fn parse_mirror(
    mirror: &[u8],
    header_model: &Option<String>,
    header_quota: QuotaObservation,
    chunk_times: &[(usize, DateTime<Utc>)],
) -> ParsedBody {
    let mut terminal_seen = false;
    let mut terminal_incomplete = false;
    let mut body_model: Option<String> = None;
    let mut usage: Option<(Usage, AccountingQuality)> = None;
    let mut usage_malformed = false;
    let mut quota = header_quota;

    let events = sse_events(mirror, chunk_times).await;
    for (event, observed_at) in &events {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&event.data) else {
            continue;
        };
        // Quota evidence is independent of the terminal event: a
        // `codex.rate_limits` event may appear anywhere in the stream. The
        // timestamp is the arrival time of the chunk that completed it.
        if let Some(update) = quota_event_from_value(&value, *observed_at) {
            quota.merge(update);
        }
        let Some(kind) = value.get("type").and_then(serde_json::Value::as_str) else {
            continue;
        };
        // Only the documented terminal events carry the final usage (DESIGN.md
        // §4.1); `response.done` is not treated as terminal until a manual
        // protocol PoC proves it exists. All other SSE events are forwarded
        // unchanged and ignored here.
        if !matches!(kind, "response.completed" | "response.incomplete") {
            continue;
        }
        terminal_seen = true;
        if kind == "response.incomplete" {
            terminal_incomplete = true;
        }
        let Some(response) = value.get("response").and_then(serde_json::Value::as_object) else {
            continue;
        };
        if let Some(model) = response.get("model").and_then(serde_json::Value::as_str) {
            body_model = Some(model.to_string());
        }
        match response.get("usage") {
            None | Some(serde_json::Value::Null) => {}
            Some(usage_value) if usage_value.is_object() => {
                usage = Some(canonicalize(extract_raw_usage(usage_value)));
            }
            Some(_) => usage_malformed = true,
        }
    }

    if terminal_seen {
        return ParsedBody {
            audit: AuditResult {
                model: effective_model(header_model, &body_model),
                usage: usage.map(|(value, _)| value),
                quality: usage
                    .map(|(_, quality)| quality)
                    .unwrap_or(AccountingQuality::Unavailable),
                metering_error: match usage {
                    Some(_) => None,
                    None if usage_malformed => Some(MeteringError::MalformedUsage),
                    None => Some(MeteringError::MissingUsage),
                },
                quota,
            },
            terminal_seen: true,
            incomplete: terminal_incomplete,
        };
    }

    // A body that framed as SSE but ended without a supported terminal event
    // never reached a completed lifecycle (DESIGN.md §4.1, §5): the caller
    // classifies the outcome as `upstream_interrupted`, and no terminal usage
    // exists to record.
    if !events.is_empty() {
        return ParsedBody {
            audit: AuditResult {
                model: header_model.clone(),
                quality: AccountingQuality::Unavailable,
                metering_error: Some(MeteringError::MissingUsage),
                quota,
                ..AuditResult::default()
            },
            terminal_seen: false,
            incomplete: false,
        };
    }

    // No SSE data event was observed: the body never framed as SSE, so it is
    // read as one complete non-streaming JSON document. Quota evidence came from
    // the response headers only.
    let (mut audit, incomplete) = parse_json_body(mirror, header_model);
    audit.quota = quota;
    ParsedBody {
        audit,
        terminal_seen: true,
        incomplete,
    }
}

/// Parse the mirrored body as one complete non-streaming JSON document. The
/// lifecycle is incomplete when the top-level Responses `status` is exactly
/// `incomplete`; a separate `incomplete_details` object is context, not
/// lifecycle authority. A body that is not complete JSON records null usage.
fn parse_json_body(mirror: &[u8], header_model: &Option<String>) -> (AuditResult, bool) {
    let root = serde_json::from_slice(mirror).unwrap_or_default();
    parse_response(&root, header_model)
}

fn parse_response(root: &serde_json::Value, header_model: &Option<String>) -> (AuditResult, bool) {
    let missing = AuditResult {
        quality: AccountingQuality::Unavailable,
        metering_error: Some(MeteringError::MissingUsage),
        ..AuditResult::default()
    };
    let Some(root) = root.as_object() else {
        return (missing, false);
    };
    let incomplete = root.get("status").and_then(serde_json::Value::as_str) == Some("incomplete");
    let body_model = root
        .get("model")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let model = effective_model(header_model, &body_model);
    let audit = match root.get("usage") {
        None | Some(serde_json::Value::Null) => AuditResult {
            model,
            quality: AccountingQuality::Unavailable,
            metering_error: Some(MeteringError::MissingUsage),
            ..AuditResult::default()
        },
        Some(usage) if usage.is_object() => {
            let (usage, quality) = canonicalize(extract_raw_usage(usage));
            AuditResult {
                model,
                usage: Some(usage),
                quality,
                metering_error: None,
                ..AuditResult::default()
            }
        }
        Some(_) => AuditResult {
            model,
            quality: AccountingQuality::Unavailable,
            metering_error: Some(MeteringError::MalformedUsage),
            ..AuditResult::default()
        },
    };
    (audit, incomplete)
}

/// Primary server-reported model with deterministic precedence: a valid
/// `openai-model` response header wins (the pinned Codex client emits it as its
/// `ServerModel` event), and the terminal-body model is only the fallback. A
/// conflicting pair resolves to the header, with a sanitized diagnostic that
/// never echoes values.
fn effective_model(header_model: &Option<String>, body_model: &Option<String>) -> Option<String> {
    match (header_model, body_model) {
        (Some(header), Some(body)) => {
            if header != body {
                tracing::trace!("openai-model response header overrides the terminal-body model");
            }
            Some(header.clone())
        }
        (Some(header), None) => Some(header.clone()),
        (None, body) => body.clone(),
    }
}

/// Raw counters exactly as reported upstream; missing fields stay missing.
#[derive(Debug, Clone, Copy, Default)]
struct RawUsage {
    input_total: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
    output_total: Option<u64>,
    reasoning: Option<u64>,
    total: Option<u64>,
}

/// Read the token counters from a Responses terminal `usage` object. Candidate
/// field names cover the Responses API shape observed in the OpenAI Codex
/// source and the community chat-completion legacy names; absent fields stay
/// absent (never defaulted to 0).
fn extract_raw_usage(usage: &serde_json::Value) -> RawUsage {
    let nested = |path: &[&str]| {
        let mut cur = usage;
        for key in path {
            cur = cur.get(key)?;
        }
        cur.as_u64()
    };
    RawUsage {
        input_total: usage
            .get("input_tokens")
            .or_else(|| usage.get("prompt_tokens"))
            .and_then(serde_json::Value::as_u64),
        cache_read: nested(&["input_tokens_details", "cached_tokens"])
            .or_else(|| {
                usage
                    .get("prompt_cache_hit_tokens")
                    .and_then(serde_json::Value::as_u64)
            })
            .or_else(|| {
                usage
                    .get("cache_read_input_tokens")
                    .and_then(serde_json::Value::as_u64)
            }),
        cache_write: nested(&["input_tokens_details", "cache_write_tokens"])
            .or_else(|| {
                usage
                    .get("cache_write_input_tokens")
                    .and_then(serde_json::Value::as_u64)
            })
            .or_else(|| {
                usage
                    .get("cache_write_tokens")
                    .and_then(serde_json::Value::as_u64)
            })
            .or_else(|| {
                usage
                    .get("cache_creation_input_tokens")
                    .and_then(serde_json::Value::as_u64)
            })
            .or_else(|| nested(&["prompt_tokens_details", "cache_write_tokens"])),
        output_total: usage
            .get("output_tokens")
            .or_else(|| usage.get("completion_tokens"))
            .and_then(serde_json::Value::as_u64),
        reasoning: nested(&["output_tokens_details", "reasoning_tokens"])
            .or_else(|| nested(&["completion_tokens_details", "reasoning_tokens"]))
            .or_else(|| {
                usage
                    .get("reasoning_tokens")
                    .and_then(serde_json::Value::as_u64)
            }),
        total: usage
            .get("total_tokens")
            .and_then(serde_json::Value::as_u64),
    }
}

/// Canonicalize upstream counters into the DESIGN.md §4 accounting basis:
/// `input_total = uncached + cache_read + cache_write` with mutually exclusive
/// buckets. `uncached` is derived only when all required input details are
/// present and satisfy the non-negativity invariant; otherwise it is null.
/// Contradictory data keeps the upstream value and is marked `inconsistent`.
fn canonicalize(raw: RawUsage) -> (Usage, AccountingQuality) {
    let (uncached, quality) = match (raw.input_total, raw.cache_read, raw.cache_write) {
        (Some(input), Some(read), Some(write)) => {
            match read
                .checked_add(write)
                .and_then(|sum| input.checked_sub(sum))
            {
                Some(uncached) => (Some(uncached), AccountingQuality::Complete),
                None => (None, AccountingQuality::Inconsistent),
            }
        }
        _ => (None, AccountingQuality::Partial),
    };
    (
        Usage {
            input_total: raw.input_total,
            uncached,
            cache_read: raw.cache_read,
            cache_write: raw.cache_write,
            output_total: raw.output_total,
            reasoning: raw.reasoning,
            total: raw.total,
        },
        quality,
    )
}

/// Handle to an asynchronous append-only JSONL usage writer.
///
/// [`AuditWriter::start`] opens the file synchronously at startup: an invalid
/// or unwritable path fails here (startup fail-closed, DESIGN.md §6).
/// `try_record` never blocks on file I/O; accepted records are appended by a
/// single background thread, and a transient write failure only warns once
/// (runtime fail-open) without affecting the proxy. Dropping the writer
/// detaches the thread best-effort, so a stuck filesystem never hangs shutdown.
pub(crate) struct AuditWriter {
    tx: Option<SyncSender<Box<AuditLine>>>,
    drop_warned: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl AuditWriter {
    /// Open `path` for appending (creating it if needed) and start the bounded
    /// background writer. Failure to open returns an `io::Error` so startup can
    /// fail closed.
    pub(crate) fn start(path: impl AsRef<Path>) -> std::io::Result<AuditWriter> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path.as_ref())?;
        Ok(spawn(file))
    }

    /// Offer a record to the writer. Never blocks; a full or gone writer drops
    /// the record and warns once (fail-open).
    pub(crate) fn try_record(&self, record: AuditLine) {
        let Some(tx) = &self.tx else {
            warn_once(&self.drop_warned, AUDIT_DROPPED);
            return;
        };
        if let Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) =
            tx.try_send(Box::new(record))
        {
            warn_once(&self.drop_warned, AUDIT_DROPPED);
        }
    }
}

impl Drop for AuditWriter {
    fn drop(&mut self) {
        // Never join the writer thread here: a writer stuck on I/O must not
        // hang whatever drops the last handle. Drop the command sender so the
        // writer drains what it has and exits on its own, and detach.
        if let Some(tx) = self.tx.take() {
            drop(tx);
        }
        self.handle.take();
    }
}

fn spawn(file: std::fs::File) -> AuditWriter {
    let (tx, rx) = sync_channel(AUDIT_QUEUE_CAPACITY);
    let drop_warned = Arc::new(AtomicBool::new(false));
    let write_warned = Arc::new(AtomicBool::new(false));
    let ww = Arc::clone(&write_warned);
    let handle = thread::spawn(move || write_loop(file, rx, ww));
    AuditWriter {
        tx: Some(tx),
        drop_warned,
        handle: Some(handle),
    }
}

fn write_loop(
    mut file: std::fs::File,
    rx: Receiver<Box<AuditLine>>,
    write_warned: Arc<AtomicBool>,
) {
    while let Ok(record) = rx.recv() {
        let Ok(mut line) = serde_json::to_vec(&record) else {
            continue;
        };
        line.push(b'\n');
        if file.write_all(&line).is_err() {
            warn_once(&write_warned, AUDIT_WRITE_FAILED);
        }
    }
}

/// One-shot stderr warning guard: prints `message` on the first call, stays
/// silent afterwards so a failing writer never floods stderr.
fn warn_once(flag: &AtomicBool, message: &str) -> bool {
    if flag.swap(true, Ordering::Relaxed) {
        return false;
    }
    eprintln!("{message}");
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zstd_raw_block(data: &[u8], last: bool) -> Vec<u8> {
        let header = ((data.len() as u32) << 3) | u32::from(last);
        let mut out = Vec::with_capacity(3 + data.len());
        out.extend_from_slice(&header.to_le_bytes()[..3]);
        out.extend_from_slice(data);
        out
    }

    fn zstd_rle_block(byte: u8, repeat: usize, last: bool) -> Vec<u8> {
        let header = ((repeat as u32) << 3) | (1 << 1) | u32::from(last);
        let mut out = Vec::with_capacity(4);
        out.extend_from_slice(&header.to_le_bytes()[..3]);
        out.push(byte);
        out
    }

    #[test]
    fn request_effort_observes_normal_identity_and_zstd_bodies() {
        for effort in ["low", "medium", "high", "xhigh"] {
            let payload = format!(r#"{{"model":"gpt-5.2","reasoning":{{"effort":"{effort}"}}}}"#);

            let mut identity = RequestEffort::new(None);
            identity.observe(payload.as_bytes());
            identity.finish();
            assert_eq!(identity.effort().as_deref(), Some(effort));

            let compressed = zstd::stream::encode_all(payload.as_bytes(), 3).unwrap();
            let mut zstd_obs = RequestEffort::new(Some("zstd".to_string()));
            zstd_obs.observe(&compressed);
            zstd_obs.finish();
            assert_eq!(zstd_obs.effort().as_deref(), Some(effort));
        }
    }

    #[test]
    fn request_effort_mirror_caps_size_and_releases_buffer_on_overflow() {
        let prefix = br#"{"reasoning":{"effort":"high"},"pad":""#;
        let suffix = br#""}"#;
        let exact_pad_len = MAX_REQUEST_MIRROR_BYTES - prefix.len() - suffix.len();
        let mut exact = Vec::with_capacity(MAX_REQUEST_MIRROR_BYTES);
        exact.extend_from_slice(prefix);
        exact.resize(prefix.len() + exact_pad_len, b'a');
        exact.extend_from_slice(suffix);
        assert_eq!(exact.len(), MAX_REQUEST_MIRROR_BYTES);

        let mut at_limit = RequestEffort::new(None);
        at_limit.observe(&exact[..1024]);
        at_limit.observe(&exact[1024..]);
        at_limit.finish();
        assert_eq!(at_limit.effort().as_deref(), Some("high"));

        let mut over_limit = RequestEffort::new(None);
        over_limit.observe(&exact[..1024]);
        over_limit.observe(&exact[1024..]);
        over_limit.observe(b" ");
        assert!(over_limit.overflowed);
        assert_eq!(over_limit.mirror.len(), 0);
        assert_eq!(over_limit.mirror.capacity(), 0);
        // Subsequent chunks are ignored after overflow.
        over_limit.observe(br#"{"reasoning":{"effort":"low"}}"#);
        assert_eq!(over_limit.mirror.len(), 0);
        over_limit.finish();
        assert_eq!(over_limit.effort(), None);
    }

    #[test]
    fn zstd_decompression_is_bounded_against_rle_bomb_and_exact_limit() {
        // High-ratio RFC 8878 zstd RLE bomb: 96 x 128 KiB = 12 MiB of 'A' inside reasoning.effort.
        let mut bomb = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38];
        bomb.extend_from_slice(&zstd_raw_block(
            br#"{"reasoning":{"effort":"DEBITMETRE_ZSTD_BOMB_MARKER_"#,
            false,
        ));
        for _ in 0..96 {
            bomb.extend_from_slice(&zstd_rle_block(b'A', 131_072, false));
        }
        bomb.extend_from_slice(&zstd_raw_block(br#""}}"#, true));

        let mut observer = RequestEffort::new(Some("zstd".to_string()));
        observer.observe(&bomb);
        observer.finish();
        assert_eq!(observer.effort(), None);

        // A compressed valid JSON body right at MAX_DECOMPRESSED_EFFORT_BYTES succeeds,
        // while one byte larger is dropped.
        let prefix = br#"{"reasoning":{"effort":"high"},"pad":""#;
        let suffix = br#""}"#;
        let pad_len = (MAX_DECOMPRESSED_EFFORT_BYTES as usize) - prefix.len() - suffix.len();
        let mut at_cap = Vec::with_capacity(MAX_DECOMPRESSED_EFFORT_BYTES as usize);
        at_cap.extend_from_slice(prefix);
        at_cap.resize(prefix.len() + pad_len, b'x');
        at_cap.extend_from_slice(suffix);
        assert_eq!(at_cap.len() as u64, MAX_DECOMPRESSED_EFFORT_BYTES);

        let compressed_at_cap = zstd::stream::encode_all(at_cap.as_slice(), 3).unwrap();
        assert_eq!(
            declared_effort_from(&compressed_at_cap, Some("zstd")).as_deref(),
            Some("high")
        );

        let mut over_cap = at_cap;
        over_cap.push(b' ');
        assert_eq!(over_cap.len() as u64, MAX_DECOMPRESSED_EFFORT_BYTES + 1);
        let compressed_over_cap = zstd::stream::encode_all(over_cap.as_slice(), 3).unwrap();
        assert_eq!(
            declared_effort_from(&compressed_over_cap, Some("zstd")),
            None
        );
    }

    #[test]
    fn reasoning_effort_rejects_oversized_and_control_character_values() {
        let max_valid = "a".repeat(MAX_REASONING_EFFORT_BYTES);
        let max_valid_body = format!(r#"{{"reasoning":{{"effort":"{max_valid}"}}}}"#);
        assert_eq!(
            declared_effort_from(max_valid_body.as_bytes(), None).as_deref(),
            Some(max_valid.as_str())
        );

        let too_long = "a".repeat(MAX_REASONING_EFFORT_BYTES + 1);
        let too_long_body = format!(r#"{{"reasoning":{{"effort":"{too_long}"}}}}"#);
        assert_eq!(declared_effort_from(too_long_body.as_bytes(), None), None);

        for escaped in [
            r"high\nlow",
            r"high\rlow",
            r"high\u0000low",
            r"high\u001flow",
            r"high\u007flow",
        ] {
            let body = format!(r#"{{"reasoning":{{"effort":"{escaped}"}}}}"#);
            assert_eq!(
                declared_effort_from(body.as_bytes(), None),
                None,
                "control character in {escaped} must be rejected"
            );
        }
    }
}
