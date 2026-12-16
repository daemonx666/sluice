//! Admin endpoints for relay groups and users.
//!
//! Every write is revisioned: updates and deletes carry the row revision the
//! editor last read and fail with 409 when someone else changed it first.
use super::directory::{
    GroupInput, SiteRole, Status, new_caller, normalize_email, normalize_username, valid_caller,
    valid_display_name, valid_group_id,
};
use crate::admin_http::{audit, authenticate, error, response};
use crate::gateway::Gateway;
use crate::usage_store::{DirectoryError, NewUser, Store, UserPatch};
use axum::{
    Router,
    body::to_bytes,
    extract::{OriginalUri, Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::json;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

const MAX_BODY: usize = 256 * 1024;
const TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_PAGE: usize = 50;

pub(crate) fn routes(router: Router<Arc<Gateway>>) -> Router<Arc<Gateway>> {
    router
        .route("/admin/v1/groups", get(list_groups).post(create_group))
        .route(
            "/admin/v1/groups/{id}",
            axum::routing::put(update_group).delete(delete_group),
        )
        .route("/admin/v1/users", get(list_users).post(create_user))
        .route(
            "/admin/v1/users/{caller}",
            get(read_user).patch(update_user),
        )
}

fn new_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

fn configured<'a>(
    g: &'a Gateway,
    actor: &str,
    action: &'static str,
    id: &str,
) -> Result<(&'a super::Relay, &'a Store), Response> {
    match (g.relay.as_deref(), g.usage.as_ref()) {
        (Some(relay), Some(store)) => Ok((relay, store)),
        _ => {
            audit(actor, action, "not_configured", id);
            Err(error(id, StatusCode::NOT_FOUND, "relay_not_configured"))
        }
    }
}

async fn body<T: DeserializeOwned>(req: Request) -> Option<T> {
    match tokio::time::timeout(TIMEOUT, to_bytes(req.into_body(), MAX_BODY)).await {
        Ok(Ok(bytes)) => serde_json::from_slice(&bytes).ok(),
        _ => None,
    }
}

fn query_pairs(uri: &axum::http::Uri) -> Vec<(String, String)> {
    uri.query()
        .map(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default()
}

fn failure(actor: &str, action: &'static str, id: &str, err: DirectoryError) -> Response {
    let (status, code, outcome) = match err {
        DirectoryError::Invalid(code) => (StatusCode::BAD_REQUEST, code, "invalid"),
        DirectoryError::NotFound => (StatusCode::NOT_FOUND, "not_found", "not_found"),
        DirectoryError::Conflict(code) => (StatusCode::CONFLICT, code, "conflict"),
        DirectoryError::Forbidden(code) => (StatusCode::FORBIDDEN, code, "forbidden"),
        DirectoryError::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "directory_unavailable",
            "unavailable",
        ),
    };
    audit(actor, action, outcome, id);
    error(id, status, code)
}

/// Granting, changing or using site roles is for roots and admin keys; a
/// console session of an `admin` manages ordinary users only.
fn non_root_session() -> bool {
    super::admin_session::current().is_some_and(|session| session.role != SiteRole::Root)
}

/// After a write, bring this node's copy up to date before answering, so the
/// next request here already sees the change.
async fn settle(relay: &super::Relay, store: &Store) {
    if let Err(error) = relay.refresh_directory(store).await {
        tracing::warn!(event = "relay_directory_refresh_failed", error = %error);
    }
}

async fn list_groups(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    const ACTION: &str = "relay_group_list";
    let id = new_id();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (_, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let read = async {
        Ok::<_, DirectoryError>((
            store.relay_groups().await?,
            store.relay_group_sizes().await?,
        ))
    };
    match tokio::time::timeout(TIMEOUT, read).await {
        Ok(Ok(((revision, groups), sizes))) => {
            audit(&actor, ACTION, "success", &id);
            let data: Vec<_> = groups
                .into_iter()
                .map(|group| {
                    let mut value = json!(group);
                    value["user_count"] = json!(sizes.get(&group.id).copied().unwrap_or(0));
                    value
                })
                .collect();
            response(
                &id,
                StatusCode::OK,
                json!({"revision": revision, "data": data}),
            )
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateGroup {
    id: String,
    name: String,
    #[serde(default = "default_multiplier")]
    price_multiplier_ppm: u64,
    models: Vec<String>,
    #[serde(default)]
    requests_per_minute: Option<NonZeroU32>,
    #[serde(default)]
    max_concurrent: Option<NonZeroU32>,
    #[serde(default)]
    daily_limit_micros: Option<u64>,
    #[serde(default)]
    is_default: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateGroup {
    expected_revision: u64,
    name: String,
    #[serde(default = "default_multiplier")]
    price_multiplier_ppm: u64,
    models: Vec<String>,
    #[serde(default)]
    requests_per_minute: Option<NonZeroU32>,
    #[serde(default)]
    max_concurrent: Option<NonZeroU32>,
    #[serde(default)]
    daily_limit_micros: Option<u64>,
    #[serde(default)]
    is_default: bool,
}

fn default_multiplier() -> u64 {
    super::directory::DEFAULT_MULTIPLIER_PPM
}

async fn create_group(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    const ACTION: &str = "relay_group_create";
    let id = new_id();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (relay, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let Some(input) = body::<CreateGroup>(req).await else {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_group_body"),
        );
    };
    let mut group = GroupInput {
        name: input.name,
        price_multiplier_ppm: input.price_multiplier_ppm,
        models: input.models,
        requests_per_minute: input.requests_per_minute,
        max_concurrent: input.max_concurrent,
        daily_limit_micros: input.daily_limit_micros,
        is_default: input.is_default,
    };
    if !valid_group_id(&input.id) {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_group_id"),
        );
    }
    if let Err(code) = group.validate() {
        return failure(&actor, ACTION, &id, DirectoryError::Invalid(code));
    }
    match tokio::time::timeout(TIMEOUT, store.create_relay_group(input.id, group)).await {
        Ok(Ok(group)) => {
            settle(relay, store).await;
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::CREATED, json!(group))
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

async fn update_group(
    State(g): State<Arc<Gateway>>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    const ACTION: &str = "relay_group_update";
    let id = new_id();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (relay, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let Some(input) = body::<UpdateGroup>(req).await else {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_group_body"),
        );
    };
    if !valid_group_id(&group_id) {
        return failure(&actor, ACTION, &id, DirectoryError::NotFound);
    }
    let mut group = GroupInput {
        name: input.name,
        price_multiplier_ppm: input.price_multiplier_ppm,
        models: input.models,
        requests_per_minute: input.requests_per_minute,
        max_concurrent: input.max_concurrent,
        daily_limit_micros: input.daily_limit_micros,
        is_default: input.is_default,
    };
    if let Err(code) = group.validate() {
        return failure(&actor, ACTION, &id, DirectoryError::Invalid(code));
    }
    match tokio::time::timeout(
        TIMEOUT,
        store.update_relay_group(group_id, input.expected_revision, group),
    )
    .await
    {
        Ok(Ok(group)) => {
            settle(relay, store).await;
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(group))
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

async fn delete_group(
    State(g): State<Arc<Gateway>>,
    Path(group_id): Path<String>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "relay_group_delete";
    let id = new_id();
    let (actor, _) = match authenticate(&g, &headers, true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (relay, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let pairs = query_pairs(&uri);
    let expected = match pairs.as_slice() {
        [(key, value)] if key == "expected_revision" => value.parse::<u64>().ok(),
        _ => None,
    };
    let Some(expected) = expected else {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_revision"),
        );
    };
    if !valid_group_id(&group_id) {
        return failure(&actor, ACTION, &id, DirectoryError::NotFound);
    }
    match tokio::time::timeout(TIMEOUT, store.delete_relay_group(group_id, expected)).await {
        Ok(Ok(())) => {
            settle(relay, store).await;
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!({"deleted": true}))
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

async fn list_users(
    State(g): State<Arc<Gateway>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "relay_user_list";
    let id = new_id();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (_, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let (mut search, mut group, mut after, mut limit) = (None, None, String::new(), DEFAULT_PAGE);
    for (key, value) in query_pairs(&uri) {
        let ok = match key.as_str() {
            "search"
                if search.is_none()
                    && !value.is_empty()
                    && value.len() <= 128
                    && !value.chars().any(char::is_control) =>
            {
                search = Some(value);
                true
            }
            "group" if group.is_none() && valid_group_id(&value) => {
                group = Some(value);
                true
            }
            "after" if after.is_empty() && valid_caller(&value) => {
                after = value;
                true
            }
            "limit" => match value.parse::<usize>() {
                Ok(n) if (1..=crate::usage_store::RELAY_PAGE).contains(&n) => {
                    limit = n;
                    true
                }
                _ => false,
            },
            _ => false,
        };
        if !ok {
            return failure(
                &actor,
                ACTION,
                &id,
                DirectoryError::Invalid("invalid_user_query"),
            );
        }
    }
    match tokio::time::timeout(
        TIMEOUT,
        store.relay_users_page(search, group, after, limit + 1),
    )
    .await
    {
        Ok(Ok(mut users)) => {
            let next = (users.len() > limit).then(|| {
                users.truncate(limit);
                users.last().map(|user| user.caller.clone())
            });
            audit(&actor, ACTION, "success", &id);
            response(
                &id,
                StatusCode::OK,
                json!({"data": users, "next_after": next.flatten()}),
            )
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

async fn read_user(
    State(g): State<Arc<Gateway>>,
    Path(caller): Path<String>,
    headers: HeaderMap,
) -> Response {
    const ACTION: &str = "relay_user_read";
    let id = new_id();
    let (actor, _) = match authenticate(&g, &headers, false, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (_, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    match tokio::time::timeout(TIMEOUT, store.relay_user(&caller)).await {
        Ok(Ok(Some(user))) => {
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(user))
        }
        Ok(Ok(None)) => failure(&actor, ACTION, &id, DirectoryError::NotFound),
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateUser {
    username: String,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    group_id: Option<String>,
    #[serde(default)]
    site_role: Option<SiteRole>,
}

async fn create_user(State(g): State<Arc<Gateway>>, req: Request) -> Response {
    const ACTION: &str = "relay_user_create";
    let id = new_id();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (relay, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let Some(input) = body::<CreateUser>(req).await else {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_user_body"),
        );
    };
    if input.site_role.is_some() && non_root_session() {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Forbidden("root_required"),
        );
    }
    let Some(username) = normalize_username(&input.username) else {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_username"),
        );
    };
    let email = match input.email.as_deref().map(normalize_email) {
        None => None,
        Some(Some(email)) => Some(email),
        Some(None) => {
            return failure(
                &actor,
                ACTION,
                &id,
                DirectoryError::Invalid("invalid_email"),
            );
        }
    };
    let display_name = input.display_name.unwrap_or_else(|| username.clone());
    if !valid_display_name(&display_name) {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_display_name"),
        );
    }
    let create = async {
        // A generated ID colliding is astronomically rare; one retry covers it.
        for _ in 0..2 {
            let caller = new_caller().ok_or(DirectoryError::Unavailable)?;
            let result = store
                .create_relay_user(NewUser {
                    team_id: relay.config.public_team.clone(),
                    caller,
                    username: username.clone(),
                    email: email.clone(),
                    email_verified: false,
                    display_name: display_name.clone(),
                    group_id: input.group_id.clone(),
                    site_role: input.site_role,
                    inviter_caller: None,
                })
                .await;
            if result != Err(DirectoryError::Conflict("caller_taken")) {
                return result;
            }
        }
        Err(DirectoryError::Unavailable)
    };
    match tokio::time::timeout(TIMEOUT, create).await {
        Ok(Ok(user)) => {
            settle(relay, store).await;
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::CREATED, json!(user))
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}

/// `"site_role": null` clears the role; an absent field leaves it alone.
fn present<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateUser {
    expected_revision: u64,
    #[serde(default)]
    status: Option<Status>,
    #[serde(default)]
    group_id: Option<String>,
    #[serde(default, deserialize_with = "present")]
    site_role: Option<Option<SiteRole>>,
    #[serde(default)]
    display_name: Option<String>,
}

async fn update_user(
    State(g): State<Arc<Gateway>>,
    Path(caller): Path<String>,
    req: Request,
) -> Response {
    const ACTION: &str = "relay_user_update";
    let id = new_id();
    let (actor, _) = match authenticate(&g, req.headers(), true, &id, ACTION) {
        Ok(actor) => actor,
        Err(error) => return error,
    };
    let (relay, store) = match configured(&g, &actor, ACTION, &id) {
        Ok(value) => value,
        Err(error) => return error,
    };
    let Some(input) = body::<UpdateUser>(req).await else {
        return failure(
            &actor,
            ACTION,
            &id,
            DirectoryError::Invalid("invalid_user_body"),
        );
    };
    if !valid_caller(&caller) {
        return failure(&actor, ACTION, &id, DirectoryError::NotFound);
    }
    let patch = UserPatch {
        status: input.status,
        group_id: input.group_id,
        site_role: input.site_role,
        display_name: input.display_name,
        without_site_roles: non_root_session(),
    };
    match tokio::time::timeout(
        TIMEOUT,
        store.update_relay_user(caller, input.expected_revision, patch),
    )
    .await
    {
        Ok(Ok(user)) => {
            settle(relay, store).await;
            audit(&actor, ACTION, "success", &id);
            response(&id, StatusCode::OK, json!(user))
        }
        Ok(Err(err)) => failure(&actor, ACTION, &id, err),
        Err(_) => failure(&actor, ACTION, &id, DirectoryError::Unavailable),
    }
}
