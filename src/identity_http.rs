use crate::{
    admin_http::{audit, authenticate, error, response},
    gateway::Gateway,
    usage_store::{IdentityError, Store, valid_identity_caller, valid_identity_id},
};
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::Response,
    routing::{get, post, put},
};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

const TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route("/admin/v1/identity/teams", get(teams))
        .route(
            "/admin/v1/identity/teams/{team}",
            get(team).put(create_team),
        )
        .route("/admin/v1/identity/teams/{team}/revoke", post(revoke_team))
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}",
            put(create_member),
        )
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}/revoke",
            post(revoke_member),
        )
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}/keys/{caller}",
            put(bind_key),
        )
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}/keys/{caller}/revoke",
            post(revoke_key),
        )
        .route("/v1/identity", get(own_identity))
}

pub(crate) fn map_error(id: &str, failure: IdentityError) -> Response {
    let (status, code) = match failure {
        IdentityError::Invalid => (StatusCode::BAD_REQUEST, "invalid_identity"),
        IdentityError::NotFound => (StatusCode::NOT_FOUND, "identity_not_found"),
        IdentityError::Conflict => (StatusCode::CONFLICT, "identity_conflict"),
        IdentityError::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "identity_unavailable"),
    };
    error(id, status, code)
}

pub(crate) fn admin<'a>(
    g: &'a Gateway,
    headers: &HeaderMap,
    write: bool,
    request_id: &str,
    action: &'static str,
) -> Result<(String, &'a Store), Box<Response>> {
    let (actor, _) = authenticate(g, headers, write, request_id, action).map_err(Box::new)?;
    if !g
        .config
        .management
        .as_ref()
        .is_some_and(|config| config.identity)
    {
        audit(&actor, action, "not_found", request_id);
        return Err(Box::new(error(
            request_id,
            StatusCode::NOT_FOUND,
            "identity_not_found",
        )));
    }
    let Some(store) = g.usage.as_ref() else {
        audit(&actor, action, "unavailable", request_id);
        return Err(Box::new(error(
            request_id,
            StatusCode::SERVICE_UNAVAILABLE,
            "identity_unavailable",
        )));
    };
    Ok((actor, store))
}

fn finish(actor: &str, action: &'static str, request_id: &str, result: Response) -> Response {
    audit(
        actor,
        action,
        if result.status().is_success() {
            "success"
        } else {
            "failed"
        },
        request_id,
    );
    result
}

fn no_content(request_id: &str) -> Response {
    let mut result = Response::new(Body::empty());
    *result.status_mut() = StatusCode::NO_CONTENT;
    result
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(value) = request_id.parse() {
        result.headers_mut().insert("x-request-id", value);
    }
    result
}

async fn teams(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    const ACTION: &str = "identity_teams";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, store) = match admin(&g, &headers, false, &id, ACTION) {
        Ok(v) => v,
        Err(e) => return *e,
    };
    let result = match timeout(TIMEOUT, store.identity_teams()).await {
        Ok(Ok(rows)) => response(&id, StatusCode::OK, json!({"data":rows})),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(&id, StatusCode::SERVICE_UNAVAILABLE, "identity_unavailable"),
    };
    finish(&actor, ACTION, &id, result)
}

async fn team(
    State(g): State<Arc<Gateway>>,
    Path(team): Path<String>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "identity_team_view";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, store) = match admin(&g, &headers, false, &id, ACTION) {
        Ok(v) => v,
        Err(e) => return *e,
    };
    let result = if !valid_identity_id(&team) {
        error(&id, StatusCode::BAD_REQUEST, "invalid_identity")
    } else {
        match timeout(TIMEOUT, store.identity_team(&team)).await {
            Ok(Ok(value)) => response(&id, StatusCode::OK, json!(value)),
            Ok(Err(failure)) => map_error(&id, failure),
            Err(_) => error(&id, StatusCode::SERVICE_UNAVAILABLE, "identity_unavailable"),
        }
    };
    finish(&actor, ACTION, &id, result)
}

#[derive(Clone, Copy)]
enum Change {
    CreateTeam,
    RevokeTeam,
    CreateMember,
    RevokeMember,
    BindKey,
    RevokeKey,
}
impl Change {
    fn action(self) -> &'static str {
        match self {
            Self::CreateTeam => "identity_team_create",
            Self::RevokeTeam => "identity_team_revoke",
            Self::CreateMember => "identity_member_create",
            Self::RevokeMember => "identity_member_revoke",
            Self::BindKey => "identity_key_bind",
            Self::RevokeKey => "identity_key_revoke",
        }
    }
}

async fn change(
    g: Arc<Gateway>,
    headers: HeaderMap,
    operation: Change,
    team: String,
    member: Option<String>,
    caller: Option<String>,
) -> Response {
    let action = operation.action();
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, store) = match admin(&g, &headers, true, &id, action) {
        Ok(v) => v,
        Err(e) => return *e,
    };
    let valid = valid_identity_id(&team)
        && member.as_deref().is_none_or(valid_identity_id)
        && caller.as_deref().is_none_or(valid_identity_caller);
    if !valid {
        return finish(
            &actor,
            action,
            &id,
            error(&id, StatusCode::BAD_REQUEST, "invalid_identity"),
        );
    }
    // Relay users are managed through /admin/v1/users, which keeps the member,
    // its caller binding and the relay row together.
    if g.relay
        .as_ref()
        .is_some_and(|relay| relay.config.public_team == team)
    {
        return finish(
            &actor,
            action,
            &id,
            error(&id, StatusCode::CONFLICT, "relay_team_managed"),
        );
    }
    if matches!(operation, Change::BindKey)
        && caller
            .as_ref()
            .is_none_or(|caller| !g.config.callers.contains_key(caller))
    {
        return finish(
            &actor,
            action,
            &id,
            error(&id, StatusCode::NOT_FOUND, "caller_not_found"),
        );
    }
    let work = async {
        match operation {
            Change::CreateTeam => store.create_identity_team(&team).await,
            Change::RevokeTeam => store.revoke_identity_team(&team).await,
            Change::CreateMember => {
                store
                    .create_identity_member(&team, member.as_deref().ok_or(IdentityError::Invalid)?)
                    .await
            }
            Change::RevokeMember => {
                store
                    .revoke_identity_member(&team, member.as_deref().ok_or(IdentityError::Invalid)?)
                    .await
            }
            Change::BindKey => {
                store
                    .bind_identity_key(
                        &team,
                        member.as_deref().ok_or(IdentityError::Invalid)?,
                        caller.as_deref().ok_or(IdentityError::Invalid)?,
                    )
                    .await
            }
            Change::RevokeKey => {
                store
                    .revoke_identity_key(
                        &team,
                        member.as_deref().ok_or(IdentityError::Invalid)?,
                        caller.as_deref().ok_or(IdentityError::Invalid)?,
                    )
                    .await
            }
        }
    };
    let result = match timeout(TIMEOUT, work).await {
        Ok(Ok(())) => no_content(&id),
        Ok(Err(failure)) => map_error(&id, failure),
        Err(_) => error(&id, StatusCode::SERVICE_UNAVAILABLE, "identity_unavailable"),
    };
    finish(&actor, action, &id, result)
}

async fn create_team(
    State(g): State<Arc<Gateway>>,
    Path(team): Path<String>,
    h: HeaderMap,
) -> Response {
    change(g, h, Change::CreateTeam, team, None, None).await
}
async fn revoke_team(
    State(g): State<Arc<Gateway>>,
    Path(team): Path<String>,
    h: HeaderMap,
) -> Response {
    change(g, h, Change::RevokeTeam, team, None, None).await
}
async fn create_member(
    State(g): State<Arc<Gateway>>,
    Path((team, member)): Path<(String, String)>,
    h: HeaderMap,
) -> Response {
    change(g, h, Change::CreateMember, team, Some(member), None).await
}
async fn revoke_member(
    State(g): State<Arc<Gateway>>,
    Path((team, member)): Path<(String, String)>,
    h: HeaderMap,
) -> Response {
    change(g, h, Change::RevokeMember, team, Some(member), None).await
}
async fn bind_key(
    State(g): State<Arc<Gateway>>,
    Path((team, member, caller)): Path<(String, String, String)>,
    h: HeaderMap,
) -> Response {
    change(g, h, Change::BindKey, team, Some(member), Some(caller)).await
}
async fn revoke_key(
    State(g): State<Arc<Gateway>>,
    Path((team, member, caller)): Path<(String, String, String)>,
    h: HeaderMap,
) -> Response {
    change(g, h, Change::RevokeKey, team, Some(member), Some(caller)).await
}

async fn own_identity(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    let owner = if let Some(store) = &g.usage {
        match timeout(TIMEOUT, store.identity_owner(caller)).await {
            Ok(Ok(owner)) => owner,
            Ok(Err(failure)) => return map_error(&id, failure),
            Err(_) => return error(&id, StatusCode::SERVICE_UNAVAILABLE, "identity_unavailable"),
        }
    } else {
        None
    };
    response(
        &id,
        StatusCode::OK,
        json!({"caller":caller,"ownership":owner}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_subject_and_caller_path_segments() {
        assert!(valid_identity_id("team-1"));
        assert!(!valid_identity_id("../team"));
        assert!(!valid_identity_id(".."));
        assert!(valid_identity_caller("team-user"));
        assert!(valid_identity_caller("team/user"));
        assert!(!valid_identity_caller("team\nuser"));
    }
}
