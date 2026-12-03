use crate::{
    admin_http::{error, response},
    auth::{ISSUED_KEY_PREFIX, secret_digest},
    gateway::Gateway,
    oidc_http::{MemberSession, empty, member_session, token},
    usage_store::{IdentityError, IssueKey, KeyOwner, MAX_ISSUED_KEY_DAYS},
};
use axum::{
    Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route("/v1/auth/keys", get(list).post(issue))
        .route("/v1/auth/keys/{id}/revoke", post(revoke))
}

fn owner(session: &MemberSession<'_>) -> KeyOwner {
    KeyOwner {
        team: session.login.team.clone(),
        member: session.login.member.clone(),
        session: session.digest,
        now: session.now,
    }
}

fn failure(id: &str, err: IdentityError) -> Response {
    match err {
        IdentityError::Invalid => error(id, StatusCode::BAD_REQUEST, "invalid_issued_key_request"),
        IdentityError::NotFound => error(id, StatusCode::NOT_FOUND, "issued_key_not_found"),
        IdentityError::Conflict => error(id, StatusCode::CONFLICT, "issued_key_conflict"),
        IdentityError::Unavailable => error(
            id,
            StatusCode::SERVICE_UNAVAILABLE,
            "issued_keys_unavailable",
        ),
    }
}

async fn list(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let session = match member_session(&g, &headers, &id, false).await {
        Ok(session) => session,
        Err(err) => return *err,
    };
    let owner = owner(&session);
    let queries = async {
        let callers = session.store.member_key_callers(&owner).await?;
        let keys = session.store.list_member_keys(&owner).await?;
        Ok((callers, keys))
    };
    match timeout(IO_TIMEOUT, queries).await {
        Ok(Ok((mut callers, keys))) => {
            callers.retain(|caller| g.config.callers.contains_key(caller));
            response(&id, StatusCode::OK, json!({"callers":callers,"data":keys}))
        }
        Ok(Err(err)) => failure(&id, err),
        Err(_) => failure(&id, IdentityError::Unavailable),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Issue {
    caller: String,
    label: String,
    ttl_days: Option<u64>,
}

async fn issue(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let session = match member_session(&g, req.headers(), &id, true).await {
        Ok(session) => session,
        Err(err) => return *err,
    };
    if !req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
    {
        return error(&id, StatusCode::UNSUPPORTED_MEDIA_TYPE, "expected_json");
    }
    let Ok(Ok(body)) = timeout(IO_TIMEOUT, to_bytes(req.into_body(), 4096)).await else {
        return failure(&id, IdentityError::Invalid);
    };
    let Ok(issue) = serde_json::from_slice::<Issue>(&body) else {
        return failure(&id, IdentityError::Invalid);
    };
    let days = issue.ttl_days.unwrap_or(30);
    if !(1..=MAX_ISSUED_KEY_DAYS).contains(&days) {
        return failure(&id, IdentityError::Invalid);
    }
    if !g.config.callers.contains_key(&issue.caller) {
        return failure(&id, IdentityError::NotFound);
    }
    let secret = format!("{ISSUED_KEY_PREFIX}{}", token());
    let record = IssueKey {
        owner: owner(&session),
        caller: issue.caller,
        label: issue.label,
        id: uuid::Uuid::new_v4().to_string(),
        digest: secret_digest(&secret),
        expires_at: session.now + days * 86_400,
    };
    match timeout(IO_TIMEOUT, session.store.issue_member_key(record)).await {
        Ok(Ok(record)) => {
            tracing::info!(event="identity_key_action", action="issue", team=%session.login.team,
                member=%session.login.member, key_id=%record.id, request_id=%id);
            response(
                &id,
                StatusCode::CREATED,
                json!({"key":secret,"record":record}),
            )
        }
        Ok(Err(err)) => failure(&id, err),
        Err(_) => failure(&id, IdentityError::Unavailable),
    }
}

async fn revoke(
    State(g): State<Arc<Gateway>>,
    Path(key_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let session = match member_session(&g, &headers, &id, true).await {
        Ok(session) => session,
        Err(err) => return *err,
    };
    match timeout(
        IO_TIMEOUT,
        session.store.revoke_member_key(&owner(&session), &key_id),
    )
    .await
    {
        Ok(Ok(())) => {
            tracing::info!(event="identity_key_action", action="revoke", team=%session.login.team,
                member=%session.login.member, key_id=%key_id, request_id=%id);
            empty(&id, StatusCode::NO_CONTENT)
        }
        Ok(Err(err)) => failure(&id, err),
        Err(_) => failure(&id, IdentityError::Unavailable),
    }
}
