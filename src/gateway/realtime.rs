use super::{
    FIRST, Gateway, MAX_ATTEMPTS, identity_with_deadline, next_candidate, reject,
    reserve_caller_budget, start_attempt, tagged,
};
use crate::{
    audit::Audit,
    capabilities::{Profile, Protocol, Requirements},
    protocol::Operation,
    realtime_transport::{self, ConnectError, MAX_FRAME_BYTES},
    routing::{Candidate, RouteRequest, Scope},
};
use axum::{
    extract::{OriginalUri, State, ws::WebSocketUpgrade},
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use serde_json::Value;
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};

fn requested_alias(query: Option<&str>) -> Option<String> {
    let mut pairs = url::form_urlencoded::parse(query?.as_bytes());
    let (name, model) = pairs.next()?;
    if name != "model" || model.is_empty() || pairs.next().is_some() {
        return None;
    }
    Some(model.into_owned())
}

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
    audit.protocol = Operation::Realtime.protocol();
    let deadline = Instant::now() + FIRST * 2;
    let Some(caller) = g.auth.identify(&headers).await else {
        return reject(&mut audit, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    audit.caller = caller.to_owned();
    let issued = g.auth.issued_key_digest(&headers, None);
    {
        audit.admission.identity =
            match identity_with_deadline(deadline, g.auth.traffic_identity(caller, issued)).await {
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
    let Some(alias) = requested_alias(uri.query()) else {
        return reject(
            &mut audit,
            StatusCode::BAD_REQUEST,
            "invalid_realtime_query",
        );
    };
    if !g.caller_allows_model(&catalog, caller, &alias) {
        return reject(&mut audit, StatusCode::NOT_FOUND, "model_not_found");
    }
    audit.alias.clone_from(&alias);
    let route = RouteRequest {
        config: &catalog.config,
        catalog: Some(&catalog),
        alias: &alias,
        caller,
        requirements: Requirements::native(audit.protocol, &Value::Null, true),
        converted_requirements: Default::default(),
        session: None,
        pinned: None,
    };
    let Connected {
        socket,
        audit,
        candidate,
        profile,
    } = match connect_upstream(&g, &route, audit, Operation::Realtime, deadline, issued).await {
        Ok(connected) => connected,
        Err(response) => return *response,
    };
    let id = audit.id.clone();
    let policy = g
        .config
        .chat_request_policy
        .get(&alias)
        .filter(|policy| policy.includes(Protocol::Realtime))
        .cloned();
    let session = realtime_transport::Session {
        profile,
        alias,
        upstream_model: candidate.model.clone(),
        candidate,
        policy,
    };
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
                    _ = realtime_transport::relay(client, socket, audit, session, &g, g.auth.dispatcher(issued)) => {}
                }
            });
    tagged(response, &id)
}

pub(super) struct Connected {
    pub socket: realtime_transport::Upstream,
    pub audit: Audit,
    pub candidate: Candidate,
    pub profile: Profile,
}

pub(super) async fn connect_upstream(
    g: &Gateway,
    route: &RouteRequest<'_>,
    mut audit: Audit,
    operation: Operation,
    deadline: Instant,
    issued: Option<crate::auth::IssuedKeyDigest>,
) -> Result<Connected, Box<Response>> {
    let dispatch = g.auth.dispatcher(issued);
    if let Some(store) = &g.usage {
        match timeout_at(deadline, store.reserve()).await {
            Ok(Ok(permit)) => audit.reserve_usage(permit),
            _ => {
                return Err(Box::new(reject(
                    &mut audit,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "usage_store_unavailable",
                )));
            }
        }
    }
    let mut tried = HashSet::new();
    let mut reserved_budget = false;
    while tried.len() < MAX_ATTEMPTS && Instant::now() < deadline {
        let mut candidate = next_candidate(g, route, &tried, &mut audit, deadline).await?;
        if !reserved_budget {
            reserve_caller_budget(g, &mut audit, deadline).await?;
            reserved_budget = true;
        }
        start_attempt(&mut audit, &mut tried, &mut candidate);
        let upstream = &route.config.upstreams[&candidate.upstream];
        let Some(endpoint) = operation.path(&upstream.base_url, &candidate.model) else {
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_upstream_request",
            )));
        };
        if !g.permits_upstream(&endpoint) {
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "upstream_egress_denied",
            )));
        }
        let mut outbound = g
            .client
            .get(endpoint)
            .header("traceparent", audit.outbound_traceparent());
        if let Some(state) = &audit.trace.state {
            outbound = outbound.header("tracestate", state);
        }
        let Ok(mut request) = outbound.build() else {
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::BAD_GATEWAY,
                "invalid_upstream_request",
            )));
        };
        let first_deadline = deadline.min(Instant::now() + FIRST);
        if !dispatch.allows(route.caller).await {
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
            )));
        }
        match timeout_at(
            first_deadline,
            candidate.credential.authorize_for(&mut request, None),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(crate::credential::AuthFailure::Rejected)) => {
                g.backoff(&candidate, Scope::Account, None).await;
                audit.attempt("credential_rejected", 401, None);
                continue;
            }
            _ => {
                g.backoff(&candidate, Scope::Account, Some(Duration::from_secs(5)))
                    .await;
                audit.attempt("credential_temporarily_unavailable", 503, Some(5));
                continue;
            }
        }
        if !dispatch.allows(route.caller).await {
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
            )));
        }
        if !g.model_allowed(route.caller, route.alias) {
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::NOT_FOUND,
                "model_not_found",
            )));
        }
        if !g.routing.dispatchable(&candidate) {
            audit.attempt("account_changed_before_dispatch", 503, None);
            continue;
        }
        let authorization = request.headers().get(header::AUTHORIZATION).cloned();
        let dispatch_status = match audit
            .persist_dispatch(g.usage.as_ref(), issued, first_deadline)
            .await
        {
            Ok(true) => None,
            Ok(false) => Some((StatusCode::UNAUTHORIZED, "invalid_api_key")),
            Err(()) => Some((
                StatusCode::SERVICE_UNAVAILABLE,
                "usage_dispatch_unavailable",
            )),
        };
        if let Some((status, code)) = dispatch_status {
            return Err(Box::new(reject(&mut audit, status, code)));
        }
        if !g.model_allowed(route.caller, route.alias) {
            audit.confirm_not_dispatched();
            return Err(Box::new(reject(
                &mut audit,
                StatusCode::NOT_FOUND,
                "model_not_found",
            )));
        }
        if !g.routing.dispatchable(&candidate) {
            audit.confirm_not_dispatched();
            audit.attempt("account_changed_before_dispatch", 503, None);
            continue;
        }
        audit.dispatch_attempt();
        let connect = realtime_transport::connect(request, first_deadline, g.egress.as_ref());
        let socket = match connect.await {
            Ok(socket) => socket,
            Err(ConnectError::Status(StatusCode::UNAUTHORIZED)) => {
                if candidate
                    .credential
                    .authentication_rejected(authorization.as_ref())
                    .await
                {
                    g.backoff(&candidate, Scope::Account, None).await;
                }
                audit.attempt("realtime_upstream_unauthorized", 401, None);
                continue;
            }
            Err(ConnectError::Status(StatusCode::TOO_MANY_REQUESTS)) => {
                g.backoff(&candidate, Scope::Upstream, Some(Duration::from_secs(30)))
                    .await;
                audit.attempt("realtime_upstream_rate_limited", 429, Some(30));
                continue;
            }
            Err(ConnectError::Timeout) => {
                audit.attempt("realtime_connect_timeout", 504, None);
                return Err(Box::new(reject(
                    &mut audit,
                    StatusCode::GATEWAY_TIMEOUT,
                    "realtime_connect_timeout",
                )));
            }
            Err(ConnectError::Transport) => {
                g.backoff(&candidate, Scope::Upstream, Some(Duration::from_secs(5)))
                    .await;
                audit.attempt("realtime_connect_failed", 502, Some(5));
                continue;
            }
            Err(ConnectError::Status(status)) => {
                audit.attempt("realtime_upstream_rejected", status.as_u16(), None);
                return Err(Box::new(reject(
                    &mut audit,
                    StatusCode::BAD_GATEWAY,
                    "realtime_upstream_rejected",
                )));
            }
        };
        candidate
            .credential
            .authentication_accepted(authorization.as_ref())
            .await;
        audit.attempt("realtime_connected", 101, None);
        let profile = upstream.models[&candidate.model].clone();
        return Ok(Connected {
            socket,
            audit,
            candidate,
            profile,
        });
    }
    Err(Box::new(reject(
        &mut audit,
        StatusCode::SERVICE_UNAVAILABLE,
        "no_available_upstream",
    )))
}
