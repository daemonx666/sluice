use crate::gateway::Gateway;
use reqwest::{Url, header::HeaderValue};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};
use tokio::time::Instant;

const PATH: &str = "/v1/organizations/analytics/cost";
const MAX_PAGES: usize = 16;
const MAX_ROWS: usize = 16_000;
const ERROR: &str = "invalid_anthropic_cost";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    pub organization_id: String,
    pub starting_at: String,
    pub ending_at: String,
}

fn timestamp(value: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(value, &Rfc3339).ok()
}

impl Spec {
    pub(super) fn validate(&self, url: &Url) -> Result<(), String> {
        let valid_org = (1..=128).contains(&self.organization_id.len())
            && self
                .organization_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
        let official = url.scheme() == "https"
            && url.host_str() == Some("api.anthropic.com")
            && url.port_or_known_default() == Some(443);
        let loopback = url.scheme() == "http"
            && matches!(url.host(), Some(url::Host::Ipv4(ip)) if ip.is_loopback())
            || url.scheme() == "http"
                && matches!(url.host(), Some(url::Host::Ipv6(ip)) if ip.is_loopback());
        let (Some(start), Some(end)) = (timestamp(&self.starting_at), timestamp(&self.ending_at))
        else {
            return Err("invalid Anthropic cost time range".into());
        };
        if !valid_org
            || !(official || loopback)
            || url.path() != PATH
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || start.offset() != UtcOffset::UTC
            || end.offset() != UtcOffset::UTC
            || start.unix_timestamp() % 86_400 != 0
            || end.unix_timestamp() % 86_400 != 0
            || start.nanosecond() != 0
            || end.nanosecond() != 0
            || end <= start
            || (end - start).whole_seconds() > 31 * 86_400
        {
            return Err("invalid Anthropic cost configuration".into());
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
pub(super) struct CostSnapshot {
    starting_at: String,
    ending_at: String,
    data_refreshed_at: Option<String>,
    currency: &'static str,
    amount_micros: Option<i64>,
    row_count: usize,
    coverage: &'static str,
}

#[derive(Deserialize)]
struct Page {
    data: Vec<Row>,
    data_refreshed_at: Option<String>,
    has_more: bool,
    next_page: Option<String>,
}

#[derive(Deserialize)]
struct Row {
    starting_at: String,
    ending_at: String,
    group: Group,
    cost: Cost,
}

#[derive(Deserialize)]
struct Group {
    organization_id: String,
}

#[derive(Deserialize)]
struct Cost {
    amount: String,
    currency: String,
}

// Anthropic reports USD cents to six fractional decimal places. Preserve the
// full precision across rows and round once after summation.
fn fractional_cents(value: &str) -> Result<i128, &'static str> {
    if value.is_empty() || value.len() > 32 {
        return Err(ERROR);
    }
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || fraction.len() > 6
        || !fraction.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(ERROR);
    }
    let whole = whole.parse::<i128>().map_err(|_| ERROR)?;
    let fractional = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<i128>().map_err(|_| ERROR)? * 10_i128.pow((6 - fraction.len()) as u32)
    };
    whole
        .checked_mul(1_000_000)
        .and_then(|v| v.checked_add(fractional))
        .ok_or(ERROR)
}

pub(super) async fn fetch(
    spec: &Spec,
    g: &Gateway,
    base: &Url,
    key: &HeaderValue,
    deadline: Instant,
) -> Result<CostSnapshot, &'static str> {
    spec.validate(base).map_err(|_| ERROR)?;
    let start = timestamp(&spec.starting_at).ok_or(ERROR)?;
    let end = timestamp(&spec.ending_at).ok_or(ERROR)?;
    let mut next: Option<String> = None;
    let mut cursors = HashSet::new();
    let mut days = HashSet::new();
    let mut refreshed: Option<Option<String>> = None;
    let mut total = 0_i128;
    let mut rows = 0_usize;
    for _ in 0..MAX_PAGES {
        let mut url = base.clone();
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("starting_at", &spec.starting_at)
                .append_pair("ending_at", &spec.ending_at)
                .append_pair("group_by[]", "organization_id")
                .append_pair("time_bucket_width", "1d")
                .append_pair("limit", "1000");
            if let Some(page) = &next {
                query.append_pair("page", page);
            }
        }
        let request = g
            .client
            .get(url.clone())
            .header("x-api-key", key.clone())
            .header("anthropic-version", "2026-10-21")
            .header("anthropic-beta", "analytics-usage-cost-2026-08-24");
        let body = super::download(g, &url, request, deadline).await?;
        let page: Page = serde_json::from_slice(&body).map_err(|_| ERROR)?;
        if let Some(previous) = &refreshed {
            if previous != &page.data_refreshed_at {
                return Err(ERROR);
            }
        } else {
            refreshed = Some(page.data_refreshed_at.clone());
        }
        if page
            .data_refreshed_at
            .as_ref()
            .is_some_and(|v| timestamp(v).is_none())
        {
            return Err(ERROR);
        }
        rows = rows
            .checked_add(page.data.len())
            .filter(|n| *n <= MAX_ROWS)
            .ok_or(ERROR)?;
        for row in page.data {
            let begin = timestamp(&row.starting_at).ok_or(ERROR)?;
            let finish = timestamp(&row.ending_at).ok_or(ERROR)?;
            if row.group.organization_id != spec.organization_id
                || row.cost.currency != "USD"
                || begin.offset() != UtcOffset::UTC
                || finish.offset() != UtcOffset::UTC
                || begin.nanosecond() != 0
                || finish.nanosecond() != 0
                || begin.unix_timestamp() % 86_400 != 0
                || finish.unix_timestamp().checked_sub(begin.unix_timestamp()) != Some(86_400)
                || begin < start
                || finish > end
                || !days.insert(begin.unix_timestamp())
            {
                return Err(ERROR);
            }
            total = total
                .checked_add(fractional_cents(&row.cost.amount)?)
                .ok_or(ERROR)?;
        }
        match (page.has_more, page.next_page) {
            (true, Some(cursor))
                if !cursor.is_empty()
                    && cursor.len() <= 4096
                    && !cursor.chars().any(char::is_control)
                    && cursors.insert(cursor.clone()) =>
            {
                next = Some(cursor)
            }
            (false, None) => {
                let watermark = refreshed.flatten();
                let coverage = match watermark.as_deref().and_then(timestamp) {
                    None => "unavailable",
                    Some(_) if rows == 0 => "unavailable",
                    Some(t) if t < end => "watermark_before_end",
                    Some(_) => "watermark_reached",
                };
                let amount_micros = if coverage == "unavailable" {
                    None
                } else {
                    Some(
                        i64::try_from(total.checked_add(50).ok_or(ERROR)? / 100)
                            .map_err(|_| ERROR)?,
                    )
                };
                return Ok(CostSnapshot {
                    starting_at: spec.starting_at.clone(),
                    ending_at: spec.ending_at.clone(),
                    data_refreshed_at: watermark,
                    currency: "USD",
                    amount_micros,
                    row_count: rows,
                    coverage,
                });
            }
            _ => return Err(ERROR),
        }
    }
    Err("anthropic_cost_page_limit")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cents_are_exact_before_rounding() {
        assert_eq!(fractional_cents("123.78912"), Ok(123_789_120));
        assert_eq!(fractional_cents("0.000001"), Ok(1));
        for invalid in ["", "-1", "1e6", "1.0000001", ".1", "1.2.3"] {
            assert!(fractional_cents(invalid).is_err());
        }
    }
    #[test]
    fn validates_endpoint_and_daily_range() {
        let spec = Spec {
            organization_id: "org_123".into(),
            starting_at: "2026-09-01T00:00:00Z".into(),
            ending_at: "2026-09-02T00:00:00Z".into(),
        };
        assert!(
            spec.validate(
                &Url::parse("https://api.anthropic.com/v1/organizations/analytics/cost").unwrap()
            )
            .is_ok()
        );
        assert!(
            spec.validate(
                &Url::parse("http://example.com/v1/organizations/analytics/cost").unwrap()
            )
            .is_err()
        );
        assert!(
            spec.validate(
                &Url::parse("https://api.anthropic.com/v1/organizations/analytics/cost?page=x")
                    .unwrap()
            )
            .is_err()
        );
    }
}
