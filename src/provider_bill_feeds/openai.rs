use crate::gateway::Gateway;
use reqwest::{
    Url,
    header::{AUTHORIZATION, HeaderValue},
};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::collections::HashSet;
use tokio::time::Instant;

const PATH: &str = "/v1/organization/costs";
const ERROR: &str = "invalid_openai_cost";
const MAX_PAGES: usize = 16;
const DAY: i64 = 86_400;
const SCALE: i128 = 1_000_000_000_000;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    pub organization_id: String,
    pub starting_at: String,
    pub ending_at: String,
}

impl Spec {
    pub(super) fn validate(&self, url: &Url) -> Result<(), String> {
        let id = &self.organization_id;
        if !id.starts_with("org-")
            || !(5..=128).contains(&id.len())
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || !super::cost_endpoint(url, "api.openai.com", PATH)
            || super::daily_window(&self.starting_at, &self.ending_at).is_none()
        {
            return Err("invalid OpenAI cost configuration".into());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct Page {
    data: Vec<Bucket>,
    has_more: bool,
    next_page: Option<String>,
}

#[derive(Deserialize)]
struct Bucket {
    start_time: i64,
    end_time: i64,
    results: Vec<Cost>,
}

#[derive(Deserialize)]
struct Cost {
    amount: Amount,
}

#[derive(Deserialize)]
struct Amount {
    currency: String,
    value: Box<RawValue>,
}

// Parse the JSON number as a signed integer in units of 10^-18 USD.
// Trailing zeroes beyond that precision do not lose information.
fn decimal_units(raw: &str) -> Result<i128, &'static str> {
    if raw.is_empty() || raw.len() > 128 {
        return Err(ERROR);
    }
    let (negative, number) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw),
    };
    let (mantissa, exponent) = match number.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => {
            let exponent = exponent.parse::<i32>().map_err(|_| ERROR)?;
            (mantissa, exponent)
        }
        None => (number, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (mantissa.contains('.') && fraction.is_empty())
    {
        return Err(ERROR);
    }
    let mut digits = format!("{whole}{fraction}");
    let shift = 18_i64 + i64::from(exponent) - fraction.len() as i64;
    if shift < 0 {
        let remove = usize::try_from(-shift).map_err(|_| ERROR)?;
        if remove > digits.len() {
            if digits.bytes().all(|b| b == b'0') {
                return Ok(0);
            }
            return Err(ERROR);
        }
        let split = digits.len() - remove;
        if !digits[split..].bytes().all(|b| b == b'0') {
            return Err(ERROR);
        }
        digits.truncate(split);
    } else {
        let zeros = usize::try_from(shift).map_err(|_| ERROR)?;
        if digits.bytes().all(|b| b == b'0') {
            return Ok(0);
        }
        if zeros > 38 || digits.len().saturating_add(zeros) > 128 {
            return Err(ERROR);
        }
        digits.extend(std::iter::repeat_n('0', zeros));
    }
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Ok(0);
    }
    let signed = if negative {
        format!("-{digits}")
    } else {
        digits.to_owned()
    };
    signed.parse::<i128>().map_err(|_| ERROR)
}

fn rounded_micros(value: i128) -> Result<i64, &'static str> {
    let whole = value / SCALE;
    let fraction = value % SCALE;
    let rounded = if fraction >= SCALE / 2 {
        whole.checked_add(1)
    } else if fraction <= -(SCALE / 2) {
        whole.checked_sub(1)
    } else {
        Some(whole)
    };
    i64::try_from(rounded.ok_or(ERROR)?).map_err(|_| ERROR)
}

pub(super) async fn fetch(
    spec: &Spec,
    g: &Gateway,
    base: &Url,
    key: &HeaderValue,
    deadline: Instant,
) -> Result<super::CostSnapshot, &'static str> {
    spec.validate(base).map_err(|_| ERROR)?;
    let (start, end) = super::daily_window(&spec.starting_at, &spec.ending_at).ok_or(ERROR)?;
    let start = start.unix_timestamp();
    let end = end.unix_timestamp();
    let mut next: Option<String> = None;
    let mut cursors = HashSet::new();
    let mut days = HashSet::new();
    let mut total = 0_i128;
    let mut rows = 0_usize;

    for _ in 0..MAX_PAGES {
        let mut url = base.clone();
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("start_time", &start.to_string())
                .append_pair("end_time", &end.to_string())
                .append_pair("bucket_width", "1d")
                .append_pair("limit", "20");
            if let Some(cursor) = &next {
                query.append_pair("page", cursor);
            }
        }
        let request = g
            .client
            .get(url.clone())
            .header(AUTHORIZATION, key.clone())
            .header("OpenAI-Organization", &spec.organization_id);
        let body = super::download(g, &url, request, deadline).await?;
        let page: Page = serde_json::from_slice(&body).map_err(|_| ERROR)?;
        for bucket in page.data {
            if bucket.start_time < start
                || bucket.end_time > end
                || bucket.start_time % DAY != 0
                || bucket.end_time.checked_sub(bucket.start_time) != Some(DAY)
                || !days.insert(bucket.start_time)
            {
                return Err(ERROR);
            }
            for cost in bucket.results {
                if !cost.amount.currency.eq_ignore_ascii_case("usd") {
                    return Err(ERROR);
                }
                total = total
                    .checked_add(decimal_units(cost.amount.value.get())?)
                    .ok_or(ERROR)?;
                rows = rows.checked_add(1).ok_or(ERROR)?;
            }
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
                let coverage = if rows == 0 {
                    "unavailable"
                } else if i64::try_from(days.len()).map_err(|_| ERROR)? == (end - start) / DAY {
                    "reported_buckets"
                } else {
                    "buckets_missing"
                };
                return Ok(super::CostSnapshot {
                    starting_at: spec.starting_at.clone(),
                    ending_at: spec.ending_at.clone(),
                    data_refreshed_at: None,
                    currency: "USD",
                    amount_micros: if rows == 0 {
                        None
                    } else {
                        Some(rounded_micros(total)?)
                    },
                    row_count: rows,
                    coverage,
                });
            }
            _ => return Err(ERROR),
        }
    }
    Err("openai_cost_page_limit")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_decimal_conversion_and_signed_rounding() {
        assert_eq!(decimal_units("0.06"), Ok(60_000_000_000_000_000));
        assert_eq!(
            decimal_units("1.23456789012345678900"),
            Ok(1_234_567_890_123_456_789)
        );
        assert_eq!(decimal_units("12e-2"), Ok(120_000_000_000_000_000));
        assert_eq!(decimal_units("1e-19"), Err(ERROR));
        assert_eq!(decimal_units("1.0000000000000000001"), Err(ERROR));
        assert_eq!(decimal_units("1e1000"), Err(ERROR));
        assert_eq!(rounded_micros(500_000_000_000), Ok(1));
        assert_eq!(rounded_micros(-500_000_000_000), Ok(-1));
        assert_eq!(rounded_micros(-499_999_999_999), Ok(0));
    }

    #[test]
    fn rejects_untrusted_endpoints_and_ranges() {
        let spec = Spec {
            organization_id: "org-local".into(),
            starting_at: "2026-09-01T00:00:00Z".into(),
            ending_at: "2026-09-02T00:00:00Z".into(),
        };
        assert!(
            spec.validate(&Url::parse("https://api.openai.com/v1/organization/costs").unwrap())
                .is_ok()
        );
        assert!(
            spec.validate(&Url::parse("https://example.com/v1/organization/costs").unwrap())
                .is_err()
        );
    }
}
