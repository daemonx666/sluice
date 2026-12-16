use crate::gateway::Gateway;
use axum::{
    Json,
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::sync::Arc;

struct Filter {
    request_id: Option<String>,
    after: Option<u64>,
    before: Option<u64>,
    limit: usize,
}

fn filters(query: Option<&str>) -> Result<Filter, ()> {
    let mut filter = Filter {
        request_id: None,
        after: None,
        before: None,
        limit: 100,
    };
    let mut seen = std::collections::HashSet::new();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or("").as_bytes()) {
        if !seen.insert(key.to_string()) {
            return Err(());
        }
        match key.as_ref() {
            "request_id" => {
                let id = uuid::Uuid::parse_str(&value).map_err(|_| ())?;
                filter.request_id = Some(id.to_string());
            }
            "after" => {
                filter.after = Some(
                    value
                        .parse::<i64>()
                        .ok()
                        .and_then(|n| u64::try_from(n).ok())
                        .ok_or(())?,
                )
            }
            "before" => {
                filter.before = Some(
                    value
                        .parse::<i64>()
                        .ok()
                        .and_then(|n| u64::try_from(n).ok())
                        .ok_or(())?,
                )
            }
            "limit" => {
                filter.limit = value.parse().map_err(|_| ())?;
                if !(1..=1000).contains(&filter.limit) {
                    return Err(());
                }
            }
            _ => return Err(()),
        }
    }
    if matches!((filter.after, filter.before), (Some(a), Some(b)) if a >= b) {
        return Err(());
    }
    Ok(filter)
}

fn tagged(mut response: Response, request_id: &str) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
        .headers_mut()
        .insert("x-request-id", request_id.parse().expect("UUID header"));
    response
}

fn error(id: &str, status: StatusCode, code: &'static str) -> Response {
    let kind = if status.is_client_error() {
        "invalid_request_error"
    } else {
        "gateway_error"
    };
    tagged(
        (
            status,
            Json(json!({"error":{"message":code,"type":kind,"code":code,"param":null}})),
        )
            .into_response(),
        id,
    )
}

pub async fn list(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    handle(g, headers, uri.query(), false).await
}

pub async fn export(
    State(g): State<Arc<Gateway>>,
    headers: HeaderMap,
    OriginalUri(uri): OriginalUri,
) -> Response {
    handle(g, headers, uri.query(), true).await
}

async fn handle(g: Arc<Gateway>, headers: HeaderMap, query: Option<&str>, csv: bool) -> Response {
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    let Ok(filter) = filters(query) else {
        return error(&id, StatusCode::BAD_REQUEST, "invalid_usage_query");
    };
    let Some(store) = &g.usage else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "usage_unavailable");
    };
    let Ok(records) = store
        .query(
            caller,
            filter.request_id,
            filter.after,
            filter.before,
            filter.limit,
        )
        .await
    else {
        return error(&id, StatusCode::SERVICE_UNAVAILABLE, "usage_unavailable");
    };
    if csv {
        let Ok(rows) = serde_json::to_value(&records) else {
            return error(&id, StatusCode::SERVICE_UNAVAILABLE, "usage_unavailable");
        };
        let Some(rows) = rows.as_array() else {
            return error(&id, StatusCode::SERVICE_UNAVAILABLE, "usage_unavailable");
        };
        let body = csv_rows(rows);
        tagged(
            (
                [
                    (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=usage.csv",
                    ),
                ],
                body,
            )
                .into_response(),
            &id,
        )
    } else {
        tagged(
            Json(json!({"object":"list","data":records})).into_response(),
            &id,
        )
    }
}

const COLUMNS: &[&str] = &[
    "request_id",
    "caller",
    "alias",
    "protocol",
    "outcome",
    "upstream",
    "account",
    "model",
    "status",
    "started_at",
    "duration_ms",
    "first_byte_ms",
    "prompt_tokens",
    "completion_tokens",
    "total_tokens",
    "cached_input_tokens",
    "currency",
    "price_version",
    "charge_micros",
    "upstream_cost_micros",
    "cache_write_input_tokens",
    "pricing_team",
    "pricing_upstream",
];

fn csv_cell(value: &Value) -> String {
    let text = match value {
        Value::Null => String::new(),
        Value::String(value) => value.clone(),
        value => value.to_string(),
    };
    let unsafe_prefix = text
        .chars()
        .next()
        .is_some_and(|c| c == '\t' || c == '\r' || c == '\n')
        || text
            .trim_start_matches(char::is_whitespace)
            .chars()
            .next()
            .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@'));
    let safe = if unsafe_prefix {
        format!("'{text}")
    } else {
        text
    };
    format!("\"{}\"", safe.replace('"', "\"\""))
}

fn csv_rows(rows: &[Value]) -> String {
    let mut output = format!("{}\r\n", COLUMNS.join(","));
    for row in rows {
        let cells = COLUMNS
            .iter()
            .map(|key| {
                csv_cell(
                    match *key {
                        "price_version" => row.pointer("/charge/version"),
                        "charge_micros" => row.pointer("/charge/amount_micros"),
                        "pricing_team" => row.pointer("/charge/pricing_team"),
                        "pricing_upstream" => row.pointer("/charge/pricing_upstream"),
                        _ => row.get(*key),
                    }
                    .unwrap_or(&Value::Null),
                )
            })
            .collect::<Vec<_>>();
        output.push_str(&cells.join(","));
        output.push_str("\r\n");
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_filters_and_rejects_identity_overrides() {
        assert_eq!(
            filters(Some("after=1&before=3&limit=1000")).unwrap().limit,
            1000
        );
        for query in [
            "limit=0",
            "limit=1001",
            "after=3&before=3",
            "caller=other",
            "limit=1&limit=2",
            "request_id=invalid",
        ] {
            assert!(filters(Some(query)).is_err());
        }
    }
    #[test]
    fn csv_escapes_formulas_and_quotes() {
        let csv = csv_rows(&[json!({"alias":"  =SUM(1,2)","model":"a\"b","status":200})]);
        assert!(csv.contains("\"'  =SUM(1,2)\""));
        assert!(csv.contains("\"a\"\"b\""));
        assert!(csv.contains("\"200\""));
    }
}
