use crate::{
    admin_http::{audit, error, response},
    auth::secret_digest,
    gateway::Gateway,
    identity_http::{admin, map_error},
    oidc_http::{INVITATION_SECONDS, MemberSession, empty, member_session, token},
    usage_store::{IdentityError, TeamRole},
};
use axum::{
    Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post, put},
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route(
            "/admin/v1/identity/teams/{team}/members/{member}/role",
            put(set_role),
        )
        .route("/v1/auth/team/members", get(list))
        .route("/v1/auth/team/members/{member}", put(create_member))
        .route("/v1/auth/team/members/{member}/revoke", post(revoke_member))
        .route(
            "/v1/auth/team/members/{member}/invitation",
            post(invite_member),
        )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleUpdate {
    role: TeamRole,
}

async fn set_role(
    State(g): State<Arc<Gateway>>,
    Path((team, member)): Path<(String, String)>,
    req: Request,
) -> Response {
    const ACTION: &str = "identity_team_role_set";
    let id = uuid::Uuid::new_v4().to_string();
    let (actor, store) = match admin(&g, req.headers(), true, &id, ACTION) {
        Ok(value) => value,
        Err(err) => return *err,
    };
    // The relay team has no managers: site roles cover its administration.
    if g.relay
        .as_ref()
        .is_some_and(|relay| relay.config.public_team == team)
    {
        audit(&actor, ACTION, "failed", &id);
        return crate::admin_http::error(&id, StatusCode::CONFLICT, "relay_team_managed");
    }
    let result = match timeout(IO_TIMEOUT, to_bytes(req.into_body(), 4096)).await {
        Ok(Ok(bytes)) => match serde_json::from_slice::<RoleUpdate>(&bytes) {
            Ok(update) => match timeout(
                IO_TIMEOUT,
                store.set_identity_member_role(&team, &member, update.role),
            )
            .await
            {
                Ok(Ok(())) => empty(&id, StatusCode::NO_CONTENT),
                Ok(Err(err)) => map_error(&id, err),
                Err(_) => map_error(&id, IdentityError::Unavailable),
            },
            Err(_) => map_error(&id, IdentityError::Invalid),
        },
        _ => map_error(&id, IdentityError::Invalid),
    };
    audit(
        &actor,
        ACTION,
        if result.status().is_success() {
            "success"
        } else {
            "failed"
        },
        &id,
    );
    result
}

async fn manager<'a>(
    g: &'a Gateway,
    headers: &HeaderMap,
    id: &str,
    write: bool,
) -> Result<MemberSession<'a>, Box<Response>> {
    let session = member_session(g, headers, id, write).await?;
    if session.login.role != TeamRole::Manager {
        return Err(Box::new(error(
            id,
            StatusCode::FORBIDDEN,
            "insufficient_team_role",
        )));
    }
    Ok(session)
}

async fn list(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let actor = match manager(&g, &headers, &id, false).await {
        Ok(actor) => actor,
        Err(err) => return *err,
    };
    match timeout(IO_TIMEOUT, actor.store.manager_members(&actor.key_owner())).await {
        Ok(Ok(members)) => response(&id, StatusCode::OK, json!({"data":members})),
        Ok(Err(err)) => map_error(&id, err),
        Err(_) => map_error(&id, IdentityError::Unavailable),
    }
}

enum Change {
    Create,
    Revoke,
    Invite,
}

async fn change(
    g: Arc<Gateway>,
    headers: HeaderMap,
    member: String,
    operation: Change,
) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let actor = match manager(&g, &headers, &id, true).await {
        Ok(actor) => actor,
        Err(err) => return *err,
    };
    let owner = actor.key_owner();
    let action = match operation {
        Change::Create => "create_member",
        Change::Revoke => "revoke_member",
        Change::Invite => "issue_invitation",
    };
    let execute = async {
        match operation {
            Change::Create => {
                actor.store.manager_create_member(&owner, &member).await?;
                Ok(empty(&id, StatusCode::NO_CONTENT))
            }
            Change::Revoke => {
                actor.store.manager_revoke_member(&owner, &member).await?;
                Ok(empty(&id, StatusCode::NO_CONTENT))
            }
            Change::Invite => {
                let invitation = token();
                let expires_at = owner.now + INVITATION_SECONDS;
                actor
                    .store
                    .manager_issue_invitation(
                        &owner,
                        &member,
                        secret_digest(&invitation),
                        expires_at,
                    )
                    .await?;
                Ok(response(
                    &id,
                    StatusCode::CREATED,
                    json!({"invitation":invitation,"expires_at":expires_at}),
                ))
            }
        }
    };
    let result = match timeout(IO_TIMEOUT, execute).await {
        Ok(Ok(out)) => out,
        Ok(Err(err)) => map_error(&id, err),
        Err(_) => map_error(&id, IdentityError::Unavailable),
    };
    tracing::info!(event="identity_team_action", team=%owner.team, actor=%owner.member,
        action, status=result.status().as_u16(), request_id=%id);
    result
}

async fn create_member(
    State(g): State<Arc<Gateway>>,
    Path(member): Path<String>,
    headers: HeaderMap,
) -> Response {
    change(g, headers, member, Change::Create).await
}
async fn revoke_member(
    State(g): State<Arc<Gateway>>,
    Path(member): Path<String>,
    headers: HeaderMap,
) -> Response {
    change(g, headers, member, Change::Revoke).await
}
async fn invite_member(
    State(g): State<Arc<Gateway>>,
    Path(member): Path<String>,
    headers: HeaderMap,
) -> Response {
    change(g, headers, member, Change::Invite).await
}
