use axum::{
    extract::OriginalUri,
    http::StatusCode,
    response::{IntoResponse, Response},
};

pub async fn serve(OriginalUri(uri): OriginalUri) -> Response {
    let (content, kind) = match uri.path() {
        "/portal" | "/portal/" => (
            include_str!("user_portal/index.html"),
            "text/html; charset=utf-8",
        ),
        "/portal/portal.css" => (
            include_str!("user_portal/portal.css"),
            "text/css; charset=utf-8",
        ),
        "/portal/portal.js" => (
            include_str!("user_portal/portal.js"),
            "text/javascript; charset=utf-8",
        ),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    crate::admin_http::page_asset(content, kind)
}
