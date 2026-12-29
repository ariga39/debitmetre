# debitmetre — Codex usage-metering gateway · current specification

> Status: **accepted**. This document is the only authoritative current design specification in the repository.
> In case of conflict with other documents (including [docs/research/community-codex-proxies.md](research/community-codex-proxies.md)),
> this document prevails; research documents are evidence input only, not specification.
> Basis: issue #1; the centralized rulings of the 2026-08 batch design grill (see
> [DESIGN-REVIEW.md](DESIGN-REVIEW.md)). Terminology: see [CONTEXT.md](../CONTEXT.md).

## 1. Product positioning

debitmetre is a central transparent proxy sitting between multiple Codex clients and the single OpenAI Codex upstream.
For each request it records per-model, per-machine token usage (canonical request audit), for later offline cost estimation.
The gateway MVP records token facts only; "cost" refers solely to the equivalent estimate computed later against public API prices,
not an actual bill or subscription-credit consumption.

## 2. Routing and protocol behavior

Authenticated fixed-origin provider forwarding under `/v1` (issue #29):

| Route | Method | Behavior |
|---|---|---|
| `/v1/*` | any | Auth-gated transparent forwarding to the corresponding path under `chatgpt.com/backend-api/codex`, preserving method/path/query |
| `/v1/responses` | any | Forwarded; metered as `response` |
| `/v1/responses/compact` | any | Forwarded; metered as `compaction` |
| `/healthz` | GET | Minimal health check; contract below |

The caller's original HTTP method, relative path below `/v1`, query, headers (per the policy in §2.1),
and streaming body are forwarded unchanged. The upstream scheme/host/port/base prefix are never
caller-controlled: the upstream URL is built only from the fixed compiled base plus the caller's relative
path below `/v1`, so an incoming `Host`, absolute-form target, path, or query can never redirect the
request to another origin (SSRF prevention). This covers Codex model discovery (`GET /v1/models`) and any
future `/v1` provider path without a stale local allowlist; only paths outside `/v1` are a local 404.

`/healthz` accepted contract: no authentication required; returns a minimal 200 once a valid configuration is loaded and the listener is ready.
It does not probe OpenAI, does not leak any configuration content, and does not represent runtime audit writability or any runtime health state.

- Every forwarded request requires exactly one valid `X-Meter-Key` before any upstream connection is
  attempted; a missing, duplicate, malformed, or unknown key returns a uniform local 401. Wrong methods on
  `/v1/*` are forwarded like any other method; a path outside `/v1` returns 404. Neither is ever forwarded
  to the upstream.
- The production upstream is fixed in code and cannot be changed via configuration (SSRF prevention); following upstream redirects is forbidden.
- Tests may inject a fake upstream at process/module construction time; no such option exists in production configuration.
- Both SSE streaming and non-streaming JSON responses are transparently supported. Content-Type alone is not authoritative for Responses framing: a body labeled `application/json` can still be SSE-framed (the Codex client feeds the response bytes to its own SSE parser regardless of Content-Type). The observer mirrors the forwarded bytes and, at lifecycle finalization, frames the whole mirror as SSE with the same library the pinned Codex client uses (`eventsource-stream` 0.2.3); a supported terminal `response.completed` / `response.incomplete` event wins, otherwise the complete non-streaming JSON body wins (a body that never framed as SSE).
- `/v1/responses` and `/v1/responses/compact` are metered into the canonical audit (§5). Other `/v1`
  provider paths (for example model discovery) are forwarded and lifecycle-logged via `tracing` but produce
  no canonical usage record and never invent usage.

### 2.1 Semantic transparency boundary

Transparency promise = **HTTP semantics + response body bytes and ordering unchanged**.
No promise of identical TCP/HTTP chunk boundaries, and no promise of byte-identical headers:
normal HTTP reframing is allowed; `Host`, `Content-Length`, and `Transfer-Encoding` may be rebuilt by the HTTP stack.

Request headers follow an explicit stripping policy that prioritizes compatibility:

- Stripped: hop-by-hop headers, `Host`, proxy-chain headers, `Cookie`, all `X-Meter-*`.
- Preserved and passed through: `Authorization`, `ChatGPT-Account-ID`, and unknown Codex-specific headers.
- Responses: hop-by-hop headers are stripped; everything else is passed through unchanged.
- For authenticated `GET /v1/responses` WebSocket upgrades, each leg negotiates
  HTTP/1.1 Upgrade without compression. The gateway validates the upstream 101
  before switching protocols. It forwards messages and meters each `response.create`
  in order within its optional `stream_id`. Completed and incomplete events
  carry the same usage fields as SSE. Pending turns end as client cancellations
  or upstream interruptions when the corresponding peer disconnects.
  Pending turns retain the observed model and quota evidence with `usage=null`
  and `metering_error=missing_usage`.

## 3. Authentication and machine identity

- `X-Meter-Key` is the **only** source of identity; no client-reported identity exists or is trusted
  (`X-Meter-Device`, `openai-machine-id`, and similar schemes are deprecated).
- The gateway does not validate OAuth: it does not check whether `Authorization` is present or valid;
  if present it is passed through per the forwarding rules; if absent the request still proceeds to the upstream, and 401 is decided by the upstream.
- One active key per machine; the server stores the key's SHA-256 digest → stable `machine_id` mapping.
- Rotation = replacing the digest and restarting the process; no hot reload, no dual-key overlap window, and no revoke state.
- A missing, duplicated, malformed, or unknown key always returns the same 401 with a generic body **before**
  reading the body or connecting to the upstream, without distinguishing the cause.
- The key→machine mapping lives in a startup configuration file outside the repository, readable only by the deployment user;
  loaded once at startup; an invalid configuration exits immediately (fail-closed). No DB.
- No per-key quota, rate limit, or concurrency control; public-internet volumetric DoS protection is not part of the MVP.
- Multiple machine keys carry only identity and attribution; they introduce no user, role, or tenant semantics;
  multi-user is an explicit non-goal; a future change would require redesign.

## 4. Metering and token accounting

- The request body is forwarded directly as an opaque stream: no decompression, no transformation, no caching. The sole exception is a transient mirror used to read the one declared-effort annotation below; the forwarded bytes are unchanged and streaming is not buffered.
- The caller-declared reasoning effort (Responses request field `reasoning.effort`) is recorded verbatim in the request's canonical record (issue #36). It is an annotation on the token facts only: it must not change metering, lifecycle classification, `accounting_quality`, streaming, forwarding, or any existing counter. The observer mirrors the forwarded request bytes while they stream, decodes a private copy according to the request's `Content-Encoding`, and parses it exactly once at lifecycle finalization; only the effort string is retained, never prompt, completion, or body content. Forwarding is untouched: the original bytes and the `Content-Encoding` header are passed upstream unchanged.
- Effort observation supports the encodings the supported flows actually use: none/`identity` (the documented custom-provider setup, and the real E2E) and `zstd` (which the Codex Responses client enables for its own backend). Any other or layered encoding is **unobserved** and recorded `null` rather than guessed at. A body that is genuinely not received — an early upstream failure or a cancellation that ends the lifecycle before the request body completes — is likewise unobserved and recorded `null`; the gateway never delays or prereads the forwarded stream to recover bytes it did not receive. `null` is never an invented, default-filled, or model-inferred effort.
- `model` is the valid `openai-model` response header when present (the pinned Codex client reports it as its server model); the terminal-body `model` is only the fallback. If neither is available, record null, which does not affect forwarding.
- Input tokens use a mutually exclusive accounting basis:

  ```text
  input_total = uncached + cache_read + cache_write
  ```

- `output_total` includes reasoning; reasoning is only a detail field and must not be added again.
- `total` keeps the upstream's original value and is not recomputed or overwritten by us.
- Counter fields that exist upstream are stored under the canonical fields; missing fields are null,
  and a missing value is never disguised as 0. `uncached` is derived only when all required input details
  are present and satisfy the non-negativity invariant; otherwise `uncached = null`.
- On contradictory data, keep the upstream-reported value and mark quality as `inconsistent`; never let the proxy fail.
- usage is recorded only when genuinely received; never backfilled with zeros.
- **Sole authoritative metering source**: the upstream response usage observed by the gateway is the only authoritative source for MVP metering;
  local Codex JSONL and reconciliation do not participate in MVP metering.

### 4.1 SSE terminal events

- The observer frames the response bytes with `eventsource-stream` 0.2.3 — the same mature crate used by
  the pinned Codex client — regardless of Content-Type, and selects a supported terminal event from the
  event-data JSON (`response.completed` / `response.incomplete`); `response.done` is added to compatibility
  only after a manual protocol PoC proves it actually exists.
- All unknown SSE events are forwarded unchanged and never become a terminal.
- A body that framed as SSE but ended without a supported terminal event never reached a completed
  lifecycle and is recorded `upstream_interrupted` with null usage.
- A body that never framed as SSE is read as one complete non-streaming JSON document; reaching clean EOF
  keeps the completed lifecycle even when the metering parse fails (missing/malformed usage).
- No per-event cap or oversized-event recovery is applied: the mirror is parsed at lifecycle finalization
  after the caller already received the bytes, so observation cannot delay or alter forwarding. Memory is
  not optimized before measurement.

## 5. Audit (canonical request audit)

At the end of its lifecycle, each accepted request **attempts to produce at most one** `kind=request` record.
A metered request that observes upstream weekly quota evidence also attempts at most one separate
`kind=quota` snapshot linked to that request (§5.1); it never alters the request record.
compact is an independent HTTP request and produces its own audit line (same schema,
`operation=compaction`); it is not merged into the `/responses` requests before or after it.

**No retry/request-id deduplication**: every HTTP request that actually arrives and becomes an accepted request
independently attempts to produce a request audit. Codex client retries can genuinely produce additional upstream usage;
merging by request id would undercount. `event_id` is used only for import idempotency by a future importer
and does not mean the gateway merges any requests.

Schema (canonical, allowlist-based):

| Field | Type / enum |
|---|---|
| `schema_version` | Required, fixed `1` |
| `kind` | Required, fixed `request` |
| `event_id` | Random, globally unique (for import idempotency) |
| `timestamp` | UTC RFC3339, anchored to the end of the request lifecycle (the moment outcome is determined) |
| `machine_id` | Stable identifier derived from the key mapping |
| `operation` | `response \| compaction` |
| `upstream_status` | `null \| integer` |
| `outcome` | `completed \| incomplete \| upstream_error \| transport_error \| upstream_interrupted \| client_cancelled` |
| `model` | `null \| string` |
| `accounting_quality` | `complete \| partial \| inconsistent \| unavailable` |
| `account_hash` | Lowercase hexadecimal SHA-256 of the forwarded `ChatGPT-Account-ID` header value bytes, without salt. Null unless a single nonempty value is forwarded. |
| `metering_error` | `null \| missing_usage \| malformed_usage \| event_too_large` |
| `reasoning_effort` | `null \| string` — the caller-declared `reasoning.effort` verbatim; `null` when unobserved, never invented (issue #36) |
| `usage` | `null` or object `{input_total, uncached, cache_read, cache_write, output_total, reasoning, total}`, each number may be null |

`reasoning_effort` (#36) and `account_hash` (#38) are additive fields in schema version 1. When reading an older record that omits either field, the reader treats that field as `null`.

The `metering_error=event_too_large` value is retained for reading records written before the
library-based observer (DESIGN.md §4.1) replaced the per-event-capped parser; the current observer
never produces it.

Scenario mapping:

- A successful WebSocket upgrade is audited per turn. A failed upstream handshake
  produces one request record. A rejected handshake is passed through with
  `upstream_error`. An invalid or unusable 101 produces a local 502 with
  `upstream_error` and `upstream_status=101`. No upstream response means
  `transport_error` with a null status.
- The upstream returns any ordinary HTTP response (including 4xx/5xx): pass it through unchanged and record `upstream_status` with the corresponding outcome
  (non-2xx records `upstream_error`).
- Connection/DNS/TLS and other transport failures without an HTTP response: the gateway generates a safe 502
  and records `transport_error` (`upstream_status=null` in this case).
- Stream interrupted mid-flight: record `upstream_interrupted`.
- Client cancellation: stop pumping further to the upstream and record `client_cancelled`;
  usage is included only if terminal usage was already received before cancellation, otherwise `usage=null`, no estimation.

The audit stores only the fields in the schema above and requires `schema_version`. It excludes session IDs,
OpenAI request IDs, raw `ChatGPT-Account-ID` values, OAuth tokens, meter keys, IP addresses, request and
response bodies, raw headers, raw usage JSON, and complete terminal SSE.

The gateway generates a unique `event_id` for each record. The stable `account_hash` lets readers group
requests carrying the same account ID across time and machines. A reader who knows an account ID can
compute its digest and identify matching records.

### 5.1 Quota observation record (`kind=quota`)

A metered request that observes an upstream weekly quota window also attempts to produce **at most one**
separate `kind=quota` record linked to its `kind=request` record. The quota record is a point-in-time
snapshot and is never packed into request usage, token totals, coverage, or `kind=request`.

Evidence comes only from the official Codex protocol: the default `x-codex-primary-*` /
`x-codex-secondary-*` response headers and `codex.rate_limits` SSE events. The weekly window is the one
whose `window_minutes` is approximately `10080`; a 5-hour-only window is not weekly evidence. For SSE,
only the default `codex` pool is accepted (`metered_limit_name` / `limit_name` absent or `codex`), so an
additional model-specific pool cannot overwrite the subscription weekly state. Later weekly evidence
replaces the retained weekly snapshot as a whole, including its observation time. Optional credits are
retained only when the same header snapshot or SSE event that supplies the retained weekly window also
supplies them; a credits-only observation is ignored and never attaches another event's balance. Evidence
without a weekly window does not erase an existing weekly reading; absent fields stay `null`.

| Field | Type / enum |
|---|---|
| `schema_version` | Required, fixed `1` |
| `kind` | Required, fixed `quota` |
| `event_id` | Random, globally unique observation id |
| `request_event_id` | The linked `kind=request` record's `event_id` |
| `timestamp` | UTC RFC3339 observation time: when the weekly evidence was received (response headers or the SSE event's transport chunk), not when the request lifecycle ended |
| `machine_id` | Stable identifier derived from the key mapping |
| `account_hash` | Same digest semantics as the request record; may be `null` |
| `weekly` | `null` or object `{used_percent, window_minutes, reset_at}`; `used_percent` is stored as reported and may exceed `100`, `reset_at` is upstream Unix seconds or `null` |
| `credits` | `null` or object `{has_credits, unlimited, balance}` observed together with the retained weekly window; the booleans are availability evidence, and `balance` is a bounded finite number or `null` |

The record is **snapshot-only**: it reports the state observed at `timestamp`, not a delta and not a charge.
Repeated identical snapshots may appear. `has_credits`, `unlimited`, and `balance` never imply a per-request
charge, and the gateway never infers a charge from the account balance. A missing or non-weekly window, a
non-default pool, or malformed text produces no invented value; arbitrary balance text is discarded rather
than stored. Weekly evidence from a non-2xx upstream response (for example a 429) is still recorded.

### 5.2 Summary (local audit read)

`debitmetre summary` reads the configured usage file and aggregates the recorded token facts by machine and
model, reporting the overall metering coverage of accepted request lifecycles. It also presents the same
token facts grouped by the declared `reasoning_effort`; records that declared no effort stay in an explicit
unlabelled row and are never attributed to a specific effort. It is a local offline read of
the audit: it never computes prices, equivalent cost, or daily billing reports. Totals sum only recorded
values; a counter never recorded renders as missing, never as an invented 0. Coverage is the share of
accepted request lifecycles whose record carries a non-null usage object (partial usage still counts).
Malformed complete lines and an unfinished trailing crash line are warned about and never counted.
The exact command invocation is documented in [docs/OPERATIONS.md](OPERATIONS.md).

## 6. fail-open / fail-closed

- **Startup fail-closed**: invalid configuration, or the audit file cannot be created/opened → exit immediately,
  to avoid starting when metering is known to be impossible.
- **Runtime fail-open**: transient audit write failures after a successful startup do not block the proxy.
  Acceptance invariant: compared to when auditing works normally, the upstream status, semantic headers, and
  body bytes and ordering received by the client are completely unchanged; audit records may be lost.
- Metering parse failures, malformed data, and audit failures must never change the already-received upstream
  status/header/body, and must never proactively cancel a request that could otherwise continue.
- Runtime diagnostics: emit sanitized events to stderr. Request-lifecycle diagnostics may include the
  allowlisted stable `machine_id`, request route/operation, HTTP `method`, `outcome`, and upstream
  `status`; other diagnostics (startup, configuration, shutdown) may include necessary non-secret
  operational context.
  The following are forbidden in all cases: meter keys/credentials, `Authorization`/OAuth material,
  request or response bodies, ChatGPT account or upstream request identifiers, raw headers, and client
  network metadata (`audit_write_failed` / `audit_dropped` are examples). The MVP has no metrics system,
  dashboard, or detailed labels.

## 7. Storage semantics

- JSONL append-only, best-effort: at most one attempt per accepted request; no exactly-once promise.
- A process crash may lose the last record or leave a trailing partial line; a future reader must ignore unfinished trailing lines.
- No fsync-per-record, no built-in rotation, no SQLite. In the low-traffic phase, operations observe the file directly;
  rotation will be designed separately later.
- Runtime JSONL and aggregate reports are private machine-local data by default and are never automatically published or committed;
  the repository contains only the schema, synthetic examples, and test fixtures.

## 8. Deployment boundary and resource constraints

- Form: a single Rust binary binding the configured `listen` address, writing operational logs to stderr
  (suitable for a terminal, journald, or an operator-selected supervisor). Deployment-manager and edge-proxy
  (for example nginx/systemd) configuration is outside this repository and does not enter the core proxy's
  behavior tests; the repository ships only the TOML configuration example.
- jemalloc is the default allocator for Linux release builds, with no parameters tuned.
- The following are **correctness constraints** (in-spec): SSE streaming response protocol correctness, opaque request streaming,
  observation that never delays or alters forwarding (the mirror is parsed at lifecycle finalization, after the caller
  already received the bytes), and bounded audit queues — these fulfill the promise that "parsing/audit must not drag the proxy down".
- Deferred to future work: global body budget, admission queue, per-client/global concurrency control,
  and systemd MemoryMax/stream slots tuning. Production performance optimization and limits remain
  measurement-driven and deferred until evidence justifies them; the shipped opt-in mock load smoke
  (see [docs/VERIFICATION.md](VERIFICATION.md)) is measurement tooling, not a production limit or optimization.
- Fallback to direct connection: a purely operational action (switching the Codex provider back to direct connection); automatic failover is not implemented.

## 9. MVP scope and non-goals

**Included**

1. Authenticated fixed-origin `/v1` provider forwarding (Responses/compact metered, SSE+JSON).
2. Per-machine X-Meter-Key authentication with a server-side machine_id mapping.
3. Responses/compact usage extraction with canonical best-effort JSONL audit.
4. Minimal health endpoint.
5. A TOML configuration example (synthetic values).

**Excluded (explicit non-goals)**

Price/cost calculation, daily reports, SQLite/DB, UI, local-log importer, reconciliation,
quota dashboard, automatic failover, user/tenant/quota/concurrency control, and a metrics system.
All of the above are future independent outcomes and need a new design and issue before they enter.
The separate `kind=quota` snapshot (§5.1) is an audit observation only: it does not add quota control,
a dashboard, or billing attribution, and it is never packed into a `kind=request` usage line.

## 10. TDD seams (pre-confirmed)

Behavior tests observe only the following three public seams:

1. **HTTP seam**: a Codex-like caller through the gateway to a fake upstream,
   observing auth, status, semantic headers, body bytes and ordering, cancellation, and failure paths.
2. **audit seam**: after a request completes, observe the canonical JSONL content or explicit fail-open behavior.
3. **startup seam**: given a synthetic configuration, observe startup success or fail-closed exit.

The fake upstream is a test adapter, not an additional product seam.
Real OpenAI/Codex upstreams are used only for manual protocol PoCs and do not enter normal CI;
real captures must not be committed; only minimal, de-identified, synthetic SSE/JSON fixtures constructed by hand from them.

## 11. Questions pending manual PoC ruling

The following issues do not block specification or test writing, but they do block confirmation of production usability:

- [x] Content-encoding distribution of real Codex requests. The documented custom-provider flow sends an
  identity-encoded JSON body (confirmed by the real E2E); the Codex Responses client enables `zstd` only for
  its own OpenAI backend. Both are observed by the declared-effort observer (§4); other encodings are out of
  scope and recorded unobserved.
- [ ] Whether the `openai-model` response header reliably accompanies real Codex responses (header-primary model attribution depends on it).
- [ ] Whether the `response.done` event actually exists (determines whether it is included for compatibility).
- [ ] Confirmation of the real response shape of the compact route.

## 12. Initial outcome issues (historical provenance)

> Historical provenance: this section records the outcomes that motivated the original design grill and the
> initial vertical slices. It is not the current roadmap or an acceptance contract; current behavior is
> specified in the sections above (and the shipped verification in [VERIFICATION.md](VERIFICATION.md)).

1. A Codex caller holding a valid machine key can get semantically transparent responses through the fixed Responses/compact routes,
   and unauthorized callers are rejected before touching the upstream.
2. After each accepted request completes, the operator gets one canonical JSONL request record
   with no sensitive data and explicit semantics for completed/incomplete/error/cancel.
3. When metering parsing or audit storage fails, the upstream response available to the Codex caller stays unchanged,
   and the operator gets a safe diagnostic.
4. The operator can start the gateway on a host using the TOML configuration example,
   check health, and manually switch back to direct connection.

Within each issue, work in vertical red→green slices per behavior (see [AGENTS.md](../AGENTS.md));
do not split tasks by file or layer.
