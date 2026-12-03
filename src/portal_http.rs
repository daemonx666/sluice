use crate::{admin_http, gateway::Gateway};
use axum::{
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Announcement {
    title: String,
    body: String,
    #[serde(default)]
    callers: BTreeSet<String>,
    starts_at: Option<u64>,
    ends_at: Option<u64>,
}

#[derive(Serialize)]
struct PublicAnnouncement<'a> {
    title: &'a str,
    body: &'a str,
}

impl Announcement {
    pub fn validate_all(
        entries: &[Self],
        caller_exists: impl Fn(&str) -> bool,
    ) -> Result<(), String> {
        if entries.len() > 10
            || entries.iter().any(|entry| {
                entry.title.trim().is_empty()
                    || entry.title.len() > 240
                    || entry.title.chars().any(char::is_control)
                    || entry.body.trim().is_empty()
                    || entry.body.len() > 2400
                    || entry.body.chars().any(|ch| ch.is_control() && ch != '\n')
                    || entry.callers.iter().any(|caller| !caller_exists(caller))
                    || entry
                        .ends_at
                        .is_some_and(|end| end <= entry.starts_at.unwrap_or(0))
            })
        {
            return Err("invalid portal announcement configuration".into());
        }
        Ok(())
    }

    fn active(&self, now: u64) -> bool {
        self.starts_at.is_none_or(|start| start <= now) && self.ends_at.is_none_or(|end| now < end)
    }
}

fn refresh_after<'a>(entries: impl Iterator<Item = &'a Announcement>, now: u64) -> Option<u64> {
    entries
        .flat_map(|entry| [entry.starts_at, entry.ends_at])
        .flatten()
        .filter(|boundary| *boundary > now)
        .min()
        .map(|boundary| (boundary - now).min(3600))
}

pub async fn announcements(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(now) = crate::auth::unix_seconds() else {
        return admin_http::error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "portal_clock_unavailable",
        );
    };
    let caller = if headers.contains_key(header::AUTHORIZATION) {
        let Some(caller) = g.auth.identify(&headers).await else {
            return admin_http::error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
        };
        Some(caller)
    } else {
        None
    };
    let visible = g.config.portal_announcements.iter().filter(|entry| {
        entry.callers.is_empty() || caller.is_some_and(|caller| entry.callers.contains(caller))
    });
    let refresh = refresh_after(visible.clone(), now);
    let data: Vec<_> = visible
        .filter(|entry| entry.active(now))
        .map(|entry| PublicAnnouncement {
            title: &entry.title,
            body: &entry.body,
        })
        .collect();
    admin_http::response(
        &id,
        StatusCode::OK,
        json!({"data":data,"refresh_after_secs":refresh}),
    )
}

pub fn validate_embed_origins(origins: &BTreeSet<String>) -> Result<(), String> {
    if origins.len() > 10
        || origins.iter().any(|origin| {
            !reqwest::Url::parse(origin).is_ok_and(|url| {
                url.scheme() == "https"
                    && url.host().is_some()
                    && url.origin().ascii_serialization() == *origin
            })
        })
    {
        return Err("invalid portal announcement embed origin".into());
    }
    Ok(())
}

fn escape_text(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub async fn embed(State(g): State<Arc<Gateway>>) -> Response {
    let origins = &g.config.portal_announcement_embed_origins;
    if origins.is_empty() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(now) = crate::auth::unix_seconds() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let mut rows = String::new();
    let public = g
        .config
        .portal_announcements
        .iter()
        .filter(|entry| entry.callers.is_empty());
    let refresh = refresh_after(public.clone(), now).map_or_else(String::new, |seconds| {
        format!(r#"<meta http-equiv="refresh" content="{seconds}">"#)
    });
    for entry in public.filter(|entry| entry.active(now)) {
        rows.push_str(&format!(
            "<li><strong>{}</strong><p>{}</p></li>",
            escape_text(&entry.title),
            escape_text(&entry.body)
        ));
    }
    if rows.is_empty() {
        rows.push_str("<li>暂无公告</li>");
    }
    let ancestors = origins
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(" ");
    let csp = format!(
        "default-src 'none'; style-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors {ancestors}"
    );
    let page = format!(
        r#"<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
        <meta name="viewport" content="width=device-width,initial-scale=1"><title>Sluice 公告</title>
        {refresh}<link rel="stylesheet" href="/portal/portal.css"></head>
        <body><main class="announcements"><h2>公告</h2><ul>{rows}</ul></main></body></html>"#
    );
    (
        [
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
            ("referrer-policy", "no-referrer"),
            ("content-security-policy", csp.as_str()),
        ],
        Html(page),
    )
        .into_response()
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn announcement_window_and_embedders_are_exact() {
        let notice: Announcement = serde_json::from_value(json!({
            "title": "Maintenance",
            "body": "Try again later.",
            "starts_at": 10,
            "ends_at": 20,
            "callers": ["a"]
        }))
        .unwrap();
        assert!(!notice.active(9));
        assert!(notice.active(10));
        assert!(notice.active(19));
        assert!(!notice.active(20));
        assert_eq!(refresh_after(std::iter::once(&notice), 9), Some(1));
        assert_eq!(refresh_after(std::iter::once(&notice), 10), Some(10));
        assert_eq!(refresh_after(std::iter::once(&notice), 20), None);
        assert!(Announcement::validate_all(&[notice], |caller| caller == "a").is_ok());
        assert!(validate_embed_origins(&BTreeSet::from(["https://news.example".into()])).is_ok());
        for bad in [
            "http://news.example",
            "https://user@news.example",
            "https://news.example/a",
        ] {
            assert!(validate_embed_origins(&BTreeSet::from([bad.into()])).is_err());
        }
    }
}
