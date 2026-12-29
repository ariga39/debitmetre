use super::*;
use futures_util::SinkExt;
use hyper_util::rt::TokioIo;
use tokio_tungstenite::{
    tungstenite::{handshake::server::create_response_with_body, protocol::Role},
    WebSocketStream,
};

struct Turn {
    effort: Option<String>,
    parser: StreamUsageParser,
}

pub(super) async fn upgrade(
    mut req: Request<Body>,
    builder: reqwest::RequestBuilder,
    audit: Arc<usage::AuditWriter>,
    machine_id: String,
    account_hash: Option<String>,
) -> Response {
    let Ok(mut response) = create_response_with_body(&req, Body::empty) else {
        return bad_request();
    };
    // The two WebSocket legs exchange uncompressed messages.
    let (http, request) = builder
        .version(axum::http::Version::HTTP_11)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .build_split();
    let Ok(mut request) = request else {
        return bad_request();
    };
    request
        .headers_mut()
        .remove(header::SEC_WEBSOCKET_EXTENSIONS);
    let failed_handshake = |status: Option<StatusCode>, quota| {
        let mut record = AuditRecord::new(
            machine_id.clone(),
            Operation::Response,
            account_hash.clone(),
        );
        record.upstream_status = status.map(|s| s.as_u16());
        record.outcome = if status.is_some() {
            Outcome::UpstreamError
        } else {
            Outcome::TransportError
        };
        tracing::warn!(status = record.upstream_status, outcome = ?record.outcome, "upstream WebSocket handshake failed");
        write_audit(&audit, record, quota);
    };
    let Ok(upstream) = http.execute(request).await else {
        failed_handshake(None, QuotaObservation::default());
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let headers = upstream.headers();
    let status = upstream.status();
    let mut quota = QuotaObservation::from_headers(headers);
    let nominated = connection_nominated_headers(headers);
    let switching = status == StatusCode::SWITCHING_PROTOCOLS;
    if switching
        && (!nominated.contains(&header::UPGRADE)
            || !headers
                .get(header::UPGRADE)
                .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
            || headers.get(header::SEC_WEBSOCKET_ACCEPT)
                != response.headers().get(header::SEC_WEBSOCKET_ACCEPT)
            || headers.contains_key(header::SEC_WEBSOCKET_EXTENSIONS))
    {
        failed_handshake(Some(status), quota);
        return StatusCode::BAD_GATEWAY.into_response();
    }
    if !switching {
        response = status.into_response();
    }
    for (name, value) in headers {
        if !response_header_is_stripped(name, &nominated) && name != header::SEC_WEBSOCKET_ACCEPT {
            response.headers_mut().append(name, value.clone());
        }
    }
    if !switching {
        failed_handshake(Some(status), quota);
        *response.body_mut() = Body::from_stream(upstream.bytes_stream());
        return response;
    }
    let model = headers
        .get("openai-model")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let Ok(server) = upstream.upgrade().await else {
        failed_handshake(Some(status), quota);
        return StatusCode::BAD_GATEWAY.into_response();
    };
    tracing::info!(status = status.as_u16(), "upstream WebSocket handshake");
    let client = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        let Ok(client) = client.await else { return };
        let mut client =
            WebSocketStream::from_raw_socket(TokioIo::new(client), Role::Server, None).await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Client, None).await;
        let finish = |turn: Turn, outcome| {
            record_audit(
                &audit,
                &machine_id,
                account_hash.clone(),
                Operation::Response,
                101,
                outcome != Outcome::UpstreamError,
                outcome,
                &turn.parser,
                turn.effort,
            )
        };
        let mut pending = BTreeMap::<Option<String>, std::collections::VecDeque<Turn>>::new();
        let disconnected = loop {
            tokio::select! {
                msg = client.next() => {
                    let Some(Ok(msg)) = msg else {break Outcome::ClientCancelled};
                    if let Some(event) = event_json(&msg) {
                        if event["type"] == "response.create" {
                            pending.entry(stream_id(&event)).or_default().push_back(Turn {
                                effort: event["reasoning"]["effort"].as_str().map(str::to_owned),
                                parser: StreamUsageParser::new(model.clone(), std::mem::take(&mut quota)),
                            });
                        }
                    }
                    let close = msg.is_close();
                    if server.send(msg).await.is_err() { break Outcome::UpstreamInterrupted; }
                    if close {
                        let _ = client.flush().await;
                        break Outcome::ClientCancelled;
                    }
                }
                msg = server.next() => {
                    let Some(Ok(msg)) = msg else {break Outcome::UpstreamInterrupted};
                    if let Some(event) = event_json(&msg) {
                        let id = stream_id(&event);
                        if let Some(queue) = pending.get_mut(&id) {
                            if let Some(outcome) = queue.front_mut().and_then(|turn| turn.parser.websocket_event(&event)) {
                                finish(queue.pop_front().unwrap(),outcome);
                                if queue.is_empty() { pending.remove(&id); }
                            }
                        }
                    }
                    let close = msg.is_close();
                    if client.send(msg).await.is_err() { break Outcome::ClientCancelled; }
                    if close {
                        let _ = server.flush().await;
                        break Outcome::UpstreamInterrupted;
                    }
                }
            }
        };
        for mut turn in pending.into_values().flatten() {
            turn.parser.interrupt_websocket();
            finish(turn, disconnected);
        }
    });
    response
}

fn event_json(msg: &tokio_tungstenite::tungstenite::Message) -> Option<serde_json::Value> {
    if !msg.is_text() && !msg.is_binary() {
        return None;
    }
    serde_json::from_str(msg.to_text().ok()?).ok()
}

fn stream_id(event: &serde_json::Value) -> Option<String> {
    event["stream_id"].as_str().map(str::to_owned)
}
