use super::{FIRST, Gateway, identity_with_deadline, realtime, reject, tagged};
use crate::{
    audit::Audit,
    capabilities::{Protocol, Requirements},
    protocol::Operation,
    realtime_transport::MAX_FRAME_BYTES,
    response_context::valid_public_id,
    responses_ws_transport::{self, Scope},
    routing::RouteRequest,
};
use axum::{
    body::to_bytes,
    extract::{
        OriginalUri, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::time::{Instant, timeout, timeout_at};

pub async fn upgrade(
    State(g): State<Arc<Gateway>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let catalog = g.catalog();
    let mut audit = Audit::with_headers(&headers);
    audit.route_revision.clone_from(&catalog.revision);
    audit.catalog = Some(Arc::clone(&catalog));
    audit.protocol = Protocol::ResponsesWebSocket;
    let identity_deadline = Instant::now() + FIRST * 2;
    let Some(caller) = g.auth.identify(&headers).await else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    audit.caller = caller.to_owned();
    let issued = g.auth.issued_key_digest(&headers, None);
    {
        audit.admission.identity = match identity_with_deadline(
            identity_deadline,
            g.auth.traffic_identity(caller, issued),
        )
        .await
        {
            Ok(identity) => identity,
            Err(()) => {
                return reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "identity_unavailable",
                );
            }
        };
    }
    if uri.query().is_some() {
        return reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "invalid_responses_websocket_query",
        );
    }
    let id = audit.id.clone();
    let cancellation = g.realtime_cancel.clone();
    let token = g.realtime_tasks.token();
    let response = ws
        .max_frame_size(MAX_FRAME_BYTES)
        .max_message_size(MAX_FRAME_BYTES)
        .max_write_buffer_size(MAX_FRAME_BYTES * 2)
        .on_upgrade(move |client| async move {
            let _token = token;
            tokio::select! {
                _ = cancellation.cancelled() => {}
                _ = open(client, g, catalog, audit, issued) => {}
            }
        });
    tagged(response, &id)
}

async fn send_error(socket: &mut WebSocket, rejection: Response) {
    let status = rejection.status().as_u16();
    let request_id = rejection
        .headers()
        .get("x-request-id")
        .and_then(|id| id.to_str().ok())
        .map(str::to_owned);
    let mut body = match to_bytes(rejection.into_body(), 8192).await {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes).unwrap_or_else(|_| json!({})),
        Err(_) => json!({}),
    };
    if !body.get("error").is_some_and(Value::is_object) {
        body = json!({"error":{"message":"websocket request rejected","code":"websocket_request_rejected"}});
    }
    body["type"] = "error".into();
    body["status"] = status.into();
    if let Some(id) = request_id {
        body["request_id"] = id.into();
    }
    let _ = timeout(FIRST, socket.send(Message::Text(body.to_string().into()))).await;
}

async fn open(
    mut client: WebSocket,
    g: Arc<Gateway>,
    catalog: Arc<super::CatalogSnapshot>,
    mut audit: Audit,
    issued: Option<crate::auth::IssuedKeyDigest>,
) {
    let deadline = Instant::now() + FIRST * 2;
    let first = loop {
        match timeout_at(deadline, client.recv()).await {
            Ok(Some(Ok(Message::Text(text)))) => break serde_json::from_str::<Value>(&text).ok(),
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            Ok(Some(Ok(Message::Binary(_)))) => break None,
            _ => return,
        }
    };
    let Some(mut first) = first.filter(responses_ws_transport::valid_first) else {
        let err = reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "invalid_response_create",
        );
        send_error(&mut client, err).await;
        return;
    };
    let caller = audit.caller.clone();
    let Some(alias) = first
        .get("model")
        .and_then(Value::as_str)
        .filter(|alias| !alias.is_empty())
        .map(str::to_owned)
    else {
        let err = reject(&mut audit, StatusCode::BAD_REQUEST, "model_required");
        send_error(&mut client, err).await;
        return;
    };
    if !catalog.config.callers[&caller]
        .models
        .iter()
        .any(|allowed| allowed == &alias)
    {
        let err = reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
        send_error(&mut client, err).await;
        return;
    }
    audit.alias.clone_from(&alias);
    if Operation::Responses.external_context(&first)
        || first.get("store").is_some_and(|v| !v.is_boolean())
    {
        let err = reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "invalid_response_create",
        );
        send_error(&mut client, err).await;
        return;
    }
    if first.get("store").and_then(Value::as_bool) != Some(false) && g.response_store.is_none() {
        let err = reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "response_store_required",
        );
        send_error(&mut client, err).await;
        return;
    }
    let policy = g
        .config
        .chat_request_policy
        .get(&alias)
        .filter(|policy| policy.includes(Protocol::ResponsesWebSocket));
    if let Some(policy) = policy
        && let Err((status, reason)) =
            policy.apply_frame(Protocol::ResponsesWebSocket, &mut first, &audit)
    {
        let status = StatusCode::from_u16(status).expect("valid policy status");
        let err = reject(&mut audit, status, reason);
        send_error(&mut client, err).await;
        return;
    }
    let mut lease = None;
    let previous = match first.get("previous_response_id").filter(|id| !id.is_null()) {
        Some(value) => {
            let result = match (
                g.response_store.as_ref(),
                value.as_str().filter(|id| valid_public_id(id)),
            ) {
                (Some(store), Some(id)) => {
                    if store.is_shared() {
                        match timeout_at(
                            deadline,
                            g.response_locks
                                .acquire(&caller, id, g.distributed_traffic.as_deref()),
                        )
                        .await
                        {
                            Ok(Ok(acquired)) => lease = Some(acquired),
                            _ => {
                                let err = reject(
                                    &mut audit,
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    "resource_lease_unavailable",
                                );
                                send_error(&mut client, err).await;
                                return;
                            }
                        }
                    }
                    timeout_at(deadline, store.lookup(&caller, id)).await
                }
                _ => Ok(Ok(None)),
            };
            match result {
                Ok(Ok(Some(binding))) if binding.alias == alias => Some(binding),
                Ok(Ok(_)) => {
                    let err = reject(
                        &mut audit,
                        StatusCode::NOT_FOUND,
                        "previous_response_not_found",
                    );
                    send_error(&mut client, err).await;
                    return;
                }
                _ => {
                    let err = reject(
                        &mut audit,
                        StatusCode::SERVICE_UNAVAILABLE,
                        "response_store_unavailable",
                    );
                    send_error(&mut client, err).await;
                    return;
                }
            }
        }
        None => None,
    };
    let requirements =
        if first.get("input").is_none() && first.get("generate") == Some(&Value::Bool(false)) {
            let mut warmup = first.clone();
            warmup["input"] = json!([]);
            Requirements::responses_websocket(&warmup)
        } else {
            Requirements::responses_websocket(&first)
        };
    let route = RouteRequest {
        config: &catalog.config,
        catalog: Some(&catalog),
        alias: &alias,
        caller: &caller,
        requirements,
        converted_requirements: Default::default(),
        session: None,
        pinned: previous.as_ref(),
    };
    let result = {
        let connect =
            realtime::connect_upstream(&g, &route, audit, Operation::Responses, deadline, issued);
        tokio::pin!(connect);
        loop {
            tokio::select! {
                result = &mut connect => break result,
                incoming = client.recv() => {
                    if !matches!(incoming, Some(Ok(Message::Ping(_) | Message::Pong(_)))) {
                        return;
                    }
                }
            }
        }
    };
    let realtime::Connected {
        socket,
        audit,
        candidate,
        profile,
    } = match result {
        Ok(connection) => connection,
        Err(err) => {
            send_error(&mut client, *err).await;
            return;
        }
    };
    let scope = Scope {
        profile,
        alias,
        policy: policy.cloned(),
        base_url: catalog.config.upstreams[&candidate.upstream]
            .base_url
            .clone(),
        candidate,
        shared_resources: g.distributed_traffic.clone().filter(|_| {
            g.response_store
                .as_ref()
                .is_some_and(crate::response_store::ResponseStore::is_shared)
        }),
        store: g.response_store.clone(),
        previous,
        lease,
    };
    responses_ws_transport::relay(
        client,
        socket,
        audit,
        scope,
        first,
        &g,
        g.auth.dispatcher(issued),
    )
    .await;
}
