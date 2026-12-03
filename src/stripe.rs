use crate::usage_store::{CheckoutState, CheckoutUpdate};
use reqwest::{
    Url,
    header::{CONTENT_TYPE, HeaderMap},
};
use ring::hmac;
use serde::Deserialize;
use std::{collections::BTreeSet, env};
use subtle::ConstantTimeEq;

const RESPONSE_LIMIT: usize = 128 * 1024;
const SIGNATURE_TOLERANCE: u64 = 300;
const STRIPE_VERSION: &str = "2026-11-18.endive";

fn default_api_base() -> String {
    "https://api.stripe.com/v1".into()
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StripeConfig {
    pub api_key_env: String,
    pub webhook_secret_env: String,
    pub success_url: String,
    pub cancel_url: String,
    pub topups_micros: BTreeSet<u64>,
    #[serde(default = "default_api_base")]
    pub api_base_url: String,
}

fn valid_env(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && name.trim() == name
        && !name.contains('=')
        && !name.chars().any(char::is_control)
}

fn loopback(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(host)) => host.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    }
}

fn valid_redirect(value: &str) -> bool {
    Url::parse(value).ok().is_some_and(|url| {
        url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && (url.scheme() == "https" || (url.scheme() == "http" && loopback(&url)))
    })
}

impl StripeConfig {
    pub fn validate(&self, has_secret: &impl Fn(&str) -> bool) -> Result<(), String> {
        if !valid_env(&self.api_key_env)
            || !valid_env(&self.webhook_secret_env)
            || !has_secret(&self.api_key_env)
            || !has_secret(&self.webhook_secret_env)
            || !valid_redirect(&self.success_url)
            || !valid_redirect(&self.cancel_url)
            || self.topups_micros.is_empty()
            || self.topups_micros.iter().any(|amount| {
                *amount == 0 || !amount.is_multiple_of(10_000) || *amount > i64::MAX as u64
            })
        {
            return Err("invalid Stripe configuration".into());
        }
        self.endpoint()?;
        Ok(())
    }

    pub fn endpoint(&self) -> Result<Url, String> {
        let mut url = Url::parse(&self.api_base_url)
            .map_err(|_| "invalid Stripe API base URL".to_string())?;
        let official = url.scheme() == "https"
            && url.host_str() == Some("api.stripe.com")
            && url.port_or_known_default() == Some(443);
        let local = url.scheme() == "http" && loopback(&url);
        if !(official || local)
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || !matches!(url.path(), "/v1" | "/v1/")
        {
            return Err("invalid Stripe API base URL".into());
        }
        url.path_segments_mut()
            .map_err(|_| "invalid Stripe API base URL".to_string())?
            .pop_if_empty()
            .extend(["checkout", "sessions"]);
        Ok(url)
    }
}

pub struct Stripe {
    api_key: String,
    webhook_secret: String,
    success_url: String,
    cancel_url: String,
    endpoint: Url,
    topups_micros: BTreeSet<u64>,
    live_mode: bool,
}

pub struct Checkout {
    pub session_id: String,
    pub url: String,
}

fn secret(name: &str) -> Result<String, String> {
    let value = env::var(name).map_err(|_| "missing Stripe credential".to_string())?;
    if value.is_empty() || !value.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
        return Err("invalid Stripe credential".into());
    }
    Ok(value)
}

fn stripe_id(value: &str, prefix: &str) -> bool {
    value.len() <= 255
        && value.strip_prefix(prefix).is_some_and(|s| {
            !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

fn order_id_valid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn checkout_url(value: &str) -> bool {
    Url::parse(value).ok().is_some_and(|url| {
        url.scheme() == "https"
            && url.host_str() == Some("checkout.stripe.com")
            && url.port_or_known_default() == Some(443)
            && url.username().is_empty()
            && url.password().is_none()
    })
}

fn decode_signature(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 {
        return None;
    }
    let mut bytes = [0u8; 32];
    for (i, chunk) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        fn digit(b: u8) -> Option<u8> {
            match b {
                b'0'..=b'9' => Some(b - b'0'),
                b'a'..=b'f' => Some(b - b'a' + 10),
                b'A'..=b'F' => Some(b - b'A' + 10),
                _ => None,
            }
        }
        bytes[i] = digit(chunk[0])? * 16 + digit(chunk[1])?;
    }
    Some(bytes)
}

impl Stripe {
    pub fn load(config: &StripeConfig) -> Result<Self, String> {
        config.validate(&|name| env::var(name).is_ok_and(|v| !v.is_empty()))?;
        let api_key = secret(&config.api_key_env)?;
        let webhook_secret = secret(&config.webhook_secret_env)?;
        let live_mode = if api_key.starts_with("sk_live_") || api_key.starts_with("rk_live_") {
            true
        } else if api_key.starts_with("sk_test_") || api_key.starts_with("rk_test_") {
            false
        } else {
            return Err("invalid Stripe API key".into());
        };
        if !webhook_secret.starts_with("whsec_") || webhook_secret.len() <= "whsec_".len() {
            return Err("invalid Stripe webhook secret".into());
        }
        Ok(Self {
            api_key,
            webhook_secret,
            success_url: config.success_url.clone(),
            cancel_url: config.cancel_url.clone(),
            endpoint: config.endpoint()?,
            topups_micros: config.topups_micros.clone(),
            live_mode,
        })
    }

    pub async fn create_checkout(
        &self,
        client: &reqwest::Client,
        order_id: &str,
        amount_micros: u64,
    ) -> Result<Checkout, ()> {
        if !order_id_valid(order_id)
            || !self.topups_micros.contains(&amount_micros)
            || !amount_micros.is_multiple_of(10_000)
        {
            return Err(());
        }
        let cents = (amount_micros / 10_000).to_string();
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("mode", "payment")
            .append_pair("success_url", &self.success_url)
            .append_pair("cancel_url", &self.cancel_url)
            .append_pair("client_reference_id", order_id)
            .append_pair("metadata[sluice_order]", order_id)
            .append_pair("payment_method_types[0]", "card")
            .append_pair("adaptive_pricing[enabled]", "false")
            .append_pair("allow_promotion_codes", "false")
            .append_pair("line_items[0][quantity]", "1")
            .append_pair("line_items[0][price_data][currency]", "usd")
            .append_pair("line_items[0][price_data][unit_amount]", &cents)
            .append_pair(
                "line_items[0][price_data][product_data][name]",
                "Wallet credit",
            )
            .finish();
        let mut response = client
            .post(self.endpoint.clone())
            .bearer_auth(&self.api_key)
            .header("Stripe-Version", STRIPE_VERSION)
            .header("Idempotency-Key", order_id)
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await
            .map_err(|_| ())?;
        if !response.status().is_success()
            || response.url() != &self.endpoint
            || response
                .content_length()
                .is_some_and(|n| n > RESPONSE_LIMIT as u64)
        {
            return Err(());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| ())? {
            if chunk.len() > RESPONSE_LIMIT.saturating_sub(bytes.len()) {
                return Err(());
            }
            bytes.extend_from_slice(&chunk);
        }
        let body: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| ())?;
        if body.get("object").and_then(serde_json::Value::as_str) != Some("checkout.session")
            || body.get("mode").and_then(serde_json::Value::as_str) != Some("payment")
            || body.get("currency").and_then(serde_json::Value::as_str) != Some("usd")
            || body.get("amount_total").and_then(serde_json::Value::as_u64)
                != Some(amount_micros / 10_000)
            || body.get("livemode").and_then(serde_json::Value::as_bool) != Some(self.live_mode)
        {
            return Err(());
        }
        let session = body
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| stripe_id(id, "cs_"))
            .ok_or(())?;
        let url = body
            .get("url")
            .and_then(serde_json::Value::as_str)
            .filter(|url| checkout_url(url))
            .ok_or(())?;
        Ok(Checkout {
            session_id: session.to_owned(),
            url: url.to_owned(),
        })
    }

    pub fn checkout_event(
        &self,
        headers: &HeaderMap,
        body: &[u8],
        now: u64,
    ) -> Result<Option<CheckoutUpdate>, ()> {
        let mut headers = headers.get_all("stripe-signature").iter();
        let header = headers.next().ok_or(())?.to_str().map_err(|_| ())?;
        if headers.next().is_some() || header.len() > 8192 {
            return Err(());
        }
        let mut timestamp = None;
        let mut signatures = Vec::new();
        for part in header.split(',') {
            let (key, value) = part.trim().split_once('=').ok_or(())?;
            match key {
                "t" => {
                    if timestamp.is_some()
                        || value.is_empty()
                        || !value.bytes().all(|b| b.is_ascii_digit())
                    {
                        return Err(());
                    }
                    let parsed = value.parse::<u64>().map_err(|_| ())?;
                    timestamp = Some((value, parsed));
                }
                "v1" => {
                    if signatures.len() >= 64 {
                        return Err(());
                    }
                    if let Some(signature) = decode_signature(value) {
                        signatures.push(signature);
                    }
                }
                _ => {}
            }
        }
        let (timestamp_text, timestamp) = timestamp.ok_or(())?;
        if timestamp.abs_diff(now) > SIGNATURE_TOLERANCE || signatures.is_empty() {
            return Err(());
        }
        let mut signed = Vec::with_capacity(
            timestamp_text
                .len()
                .saturating_add(1)
                .saturating_add(body.len()),
        );
        signed.extend_from_slice(timestamp_text.as_bytes());
        signed.push(b'.');
        signed.extend_from_slice(body);
        let key = hmac::Key::new(hmac::HMAC_SHA256, self.webhook_secret.as_bytes());
        let digest = hmac::sign(&key, &signed);
        if !signatures
            .iter()
            .any(|signature| bool::from(digest.as_ref().ct_eq(signature)))
        {
            return Err(());
        }
        let event: serde_json::Value = serde_json::from_slice(body).map_err(|_| ())?;
        let kind = event
            .get("type")
            .and_then(serde_json::Value::as_str)
            .ok_or(())?;
        let state = match kind {
            "checkout.session.completed" | "checkout.session.async_payment_succeeded" => {
                CheckoutState::Paid
            }
            "checkout.session.expired" => CheckoutState::Expired,
            _ => return Ok(None),
        };
        let session = event
            .pointer("/data/object")
            .and_then(serde_json::Value::as_object)
            .ok_or(())?;
        let Some(metadata) = session
            .get("metadata")
            .and_then(serde_json::Value::as_object)
        else {
            return Ok(None);
        };
        let Some(raw_order) = metadata.get("sluice_order") else {
            return Ok(None);
        };
        let order = raw_order.as_str().filter(|v| order_id_valid(v)).ok_or(())?;
        if session
            .get("client_reference_id")
            .filter(|value| !value.is_null())
            .is_some_and(|reference| reference.as_str() != Some(order))
        {
            return Err(());
        }
        if event.get("livemode").and_then(serde_json::Value::as_bool) != Some(self.live_mode)
            || session.get("object").and_then(serde_json::Value::as_str) != Some("checkout.session")
            || session.get("mode").and_then(serde_json::Value::as_str) != Some("payment")
        {
            return Err(());
        }
        if matches!(state, CheckoutState::Paid) {
            let status = session
                .get("payment_status")
                .and_then(serde_json::Value::as_str)
                .ok_or(())?;
            if status != "paid" {
                return Ok(None);
            }
        }
        if session.get("currency").and_then(serde_json::Value::as_str) != Some("usd") {
            return Err(());
        }
        let amount = session
            .get("amount_total")
            .and_then(serde_json::Value::as_u64)
            .and_then(|n| n.checked_mul(10_000))
            .filter(|n| *n > 0 && *n <= i64::MAX as u64)
            .ok_or(())?;
        let session_id = session
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|v| stripe_id(v, "cs_"))
            .ok_or(())?;
        let intent = match session.get("payment_intent") {
            None | Some(serde_json::Value::Null) => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|v| stripe_id(v, "pi_"))
                    .ok_or(())?
                    .to_owned(),
            ),
        };
        if matches!(state, CheckoutState::Paid) && intent.is_none() {
            return Err(());
        }
        let event_id = event
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|v| stripe_id(v, "evt_"))
            .ok_or(())?;
        Ok(Some(CheckoutUpdate {
            event_id: event_id.to_owned(),
            order_id: order.to_owned(),
            session_id: session_id.to_owned(),
            payment_intent: intent,
            amount_micros: amount,
            state,
            now,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn fixture() -> Stripe {
        Stripe {
            api_key: "test".into(),
            webhook_secret: "secret".into(),
            success_url: "https://example.test/success".into(),
            cancel_url: "https://example.test/cancel".into(),
            endpoint: Url::parse("https://api.stripe.com/v1/checkout/sessions").unwrap(),
            topups_micros: [1_000_000].into_iter().collect(),
            live_mode: false,
        }
    }

    #[test]
    fn verifies_raw_body_timestamp_and_multiple_signatures() {
        let stripe = fixture();
        let body = br#"{"id":"evt_1","type":"checkout.session.completed","livemode":false,"data":{"object":{"object":"checkout.session","mode":"payment","id":"cs_test_1","metadata":{"sluice_order":"4e36eec1-51da-4161-ac98-f99b6a267925"},"payment_status":"paid","payment_intent":"pi_1","currency":"usd","amount_total":100}}}"#;
        let signed = [b"1000.".as_slice(), body].concat();
        let digest = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, b"secret"), &signed);
        let signature = digest
            .as_ref()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        let mut headers = HeaderMap::new();
        headers.insert(
            "stripe-signature",
            HeaderValue::from_str(&format!("t=1000,v1={},v1={signature}", "00".repeat(32)))
                .unwrap(),
        );
        let event = stripe
            .checkout_event(&headers, body, 1000)
            .unwrap()
            .unwrap();
        assert_eq!(event.amount_micros, 1_000_000);
        assert!(stripe.checkout_event(&headers, body, 1301).is_err());
        assert!(stripe.checkout_event(&headers, b"{}", 1000).is_err());
        headers.insert(
            "stripe-signature",
            HeaderValue::from_str(&format!("t=1000,t=1000,v1={signature}")).unwrap(),
        );
        assert!(stripe.checkout_event(&headers, body, 1000).is_err());
    }

    #[test]
    fn endpoints_reject_untrusted_destinations() {
        let config = StripeConfig {
            api_key_env: "KEY".into(),
            webhook_secret_env: "WEBHOOK".into(),
            success_url: "https://example.test/ok".into(),
            cancel_url: "https://example.test/cancel".into(),
            topups_micros: [1_000_000].into_iter().collect(),
            api_base_url: "https://api.stripe.com/v1".into(),
        };
        assert_eq!(
            config.endpoint().unwrap().as_str(),
            "https://api.stripe.com/v1/checkout/sessions"
        );
        assert!(checkout_url(
            "https://checkout.stripe.com/c/pay/cs_test_123#secret"
        ));
        assert!(!checkout_url("https://checkout.stripe.com.evil.test/path"));
        let mut invalid = config.clone();
        invalid.api_base_url = "https://evil.test/v1".into();
        assert!(invalid.endpoint().is_err());
    }
}
