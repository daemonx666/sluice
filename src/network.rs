//! Client network policy and trusted proxy address resolution.
use axum::{
    extract::{ConnectInfo, Request, State},
    http::StatusCode,
    middleware::Next,
    response::Response,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    net::{IpAddr, SocketAddr},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

#[derive(Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct NetworkConfig {
    pub trusted_proxies: Vec<String>,
    pub policies: Vec<Policy>,
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub caller: Option<String>,
    pub key: Option<String>,
    #[serde(default)]
    pub allow: Vec<String>,
    #[serde(default)]
    pub deny: Vec<String>,
}

fn normalize(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v) => v.to_ipv4_mapped().map_or(IpAddr::V6(v), IpAddr::V4),
        v => v,
    }
}

fn network(s: &str) -> Option<(IpAddr, u8)> {
    let (addr, prefix) = s.split_once('/').map_or((s, None), |(a, p)| (a, Some(p)));
    let original = IpAddr::from_str(addr).ok()?;
    let bits = match original {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    };
    let mut prefix = prefix.map_or(Some(bits), |p| p.parse::<u8>().ok())?;
    if prefix > bits {
        return None;
    }
    if let IpAddr::V6(v) = original
        && v.to_ipv4_mapped().is_some()
    {
        if prefix < 96 {
            return None;
        }
        prefix -= 96;
    }
    Some((normalize(original), prefix))
}

fn contains(net: &str, ip: IpAddr) -> bool {
    let Some((addr, bits)) = network(net) else {
        return false;
    };
    match (addr, normalize(ip)) {
        (IpAddr::V4(a), IpAddr::V4(b)) => {
            let mask = if bits == 0 {
                0
            } else {
                u32::MAX << (32 - bits)
            };
            u32::from(a) & mask == u32::from(b) & mask
        }
        (IpAddr::V6(a), IpAddr::V6(b)) => {
            let mask = if bits == 0 {
                0
            } else {
                u128::MAX << (128 - bits)
            };
            u128::from(a) & mask == u128::from(b) & mask
        }
        _ => false,
    }
}

impl NetworkConfig {
    pub fn validate(&self, cfg: &crate::config::Config) -> Result<(), String> {
        if self.trusted_proxies.iter().any(|n| network(n).is_none()) {
            return Err("invalid trusted proxy network".into());
        }
        for p in &self.policies {
            if p.caller.is_none() && p.key.is_none()
                || p.allow.is_empty() && p.deny.is_empty()
                || p.caller
                    .as_ref()
                    .is_some_and(|c| !cfg.callers.contains_key(c))
                || p.key
                    .as_ref()
                    .is_some_and(|k| match k.strip_prefix("caller:") {
                        Some(c) => !cfg.callers.contains_key(c),
                        None => {
                            k.len() != 64
                                || !k
                                    .bytes()
                                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                        }
                    })
                || p.allow.iter().chain(&p.deny).any(|n| network(n).is_none())
            {
                return Err("invalid network policy".into());
            }
        }
        Ok(())
    }

    fn client(&self, req: &Request) -> Option<IpAddr> {
        let peer = normalize(req.extensions().get::<ConnectInfo<SocketAddr>>()?.0.ip());
        if !self.trusted_proxies.iter().any(|n| contains(n, peer)) {
            return Some(peer);
        }
        let mut headers = req.headers().get_all("x-forwarded-for").iter();
        let Some(value) = headers.next() else {
            return Some(peer);
        };
        if headers.next().is_some() {
            return None;
        }
        let value = value.to_str().ok()?;
        if value.len() > 4096 {
            return None;
        }
        let ips: Vec<IpAddr> = value
            .split(',')
            .map(|part| part.trim().parse::<IpAddr>().map(normalize))
            .collect::<Result<_, _>>()
            .ok()?;
        if ips.is_empty() || ips.len() > 32 {
            return None;
        }
        let mut current = peer;
        for ip in ips.into_iter().rev() {
            if !self.trusted_proxies.iter().any(|n| contains(n, current)) {
                break;
            }
            current = ip;
        }
        Some(current)
    }
}

tokio::task_local! { static CLIENT_IP: Option<IpAddr>; }
pub fn client_ip() -> Option<IpAddr> {
    CLIENT_IP.try_with(|ip| *ip).ok().flatten()
}

async fn authenticate(
    auth: &crate::auth::Auth,
    headers: &axum::http::HeaderMap,
    native: Option<&'static str>,
) -> Result<Option<String>, StatusCode> {
    checked_identity(
        auth.recognizable_caller_key(headers, native),
        auth.identify_with_header(headers, native),
        Duration::from_secs(2),
    )
    .await
}

async fn checked_identity(
    recognized: bool,
    lookup: impl std::future::Future<Output = Option<String>>,
    deadline: Duration,
) -> Result<Option<String>, StatusCode> {
    if !recognized {
        return Ok(None);
    }
    match tokio::time::timeout(deadline, lookup).await {
        Ok(Some(caller)) => Ok(Some(caller)),
        Ok(None) => Err(StatusCode::UNAUTHORIZED),
        Err(_) => Err(StatusCode::SERVICE_UNAVAILABLE),
    }
}

fn denied(
    req: &Request,
    caller: &str,
    client: Option<IpAddr>,
    policy: Option<usize>,
    reason: &'static str,
    status: StatusCode,
) -> Response {
    let mut audit = crate::audit::Audit::with_headers(req.headers());
    audit.caller = caller.to_owned();
    audit.protocol = if req.uri().path().starts_with("/v1beta/") {
        crate::capabilities::Protocol::Gemini
    } else if req.uri().path().starts_with("/v1/messages") {
        crate::capabilities::Protocol::Messages
    } else {
        crate::capabilities::Protocol::ChatCompletions
    };
    let ip_hash = client.map(|ip| {
        Sha256::digest(ip.to_string().as_bytes())
            .iter()
            .take(8)
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    });
    tracing::info!(event = "network_access_denied", request_id = %audit.id, trace_id = %audit.trace.id, caller = %caller, policy_index = ?policy, ip_hash = ?ip_hash, scope = "ip", reason);
    crate::metrics::traffic_hit(
        "ip",
        if status == StatusCode::FORBIDDEN {
            "access"
        } else {
            "authentication"
        },
        false,
    );
    let code = if status == StatusCode::FORBIDDEN {
        "network_access_denied"
    } else if status == StatusCode::UNAUTHORIZED {
        "invalid_api_key"
    } else {
        "identity_unavailable"
    };
    crate::gateway::reject(&mut audit, status, code)
}

pub async fn middleware(
    State(g): State<Arc<crate::gateway::Gateway>>,
    req: Request,
    next: Next,
) -> Response {
    let path = req.uri().path();
    let client = g.config.network.client(&req);
    if !path.starts_with("/admin")
        && !matches!(path, "/healthz" | "/readyz")
        && (!g.config.network.policies.is_empty() || g.config.traffic.ip.is_some())
    {
        let native = if path.starts_with("/v1beta/") {
            Some("x-goog-api-key")
        } else if path.starts_with("/v1/messages") {
            Some("x-api-key")
        } else {
            None
        };
        let caller = match authenticate(&g.auth, req.headers(), native).await {
            Ok(caller) => caller,
            Err(status) => {
                return denied(
                    &req,
                    "",
                    client,
                    None,
                    if status == StatusCode::UNAUTHORIZED {
                        "authentication_failed"
                    } else {
                        "authentication_timeout"
                    },
                    status,
                );
            }
        };
        if let Some(caller) = caller.as_deref() {
            if g.config.traffic.ip.is_some() && client.is_none() {
                return denied(
                    &req,
                    caller,
                    client,
                    None,
                    "address_unavailable",
                    StatusCode::FORBIDDEN,
                );
            }
            let key = g
                .auth
                .issued_key_digest(req.headers(), native)
                .map(|d| d.iter().map(|b| format!("{b:02x}")).collect::<String>())
                .unwrap_or_else(|| format!("caller:{caller}"));
            for (index, p) in g.config.network.policies.iter().enumerate() {
                if p.caller.as_deref().is_some_and(|v| v != caller)
                    || p.key.as_deref().is_some_and(|v| v != key)
                {
                    continue;
                }
                let Some(ip) = client else {
                    return denied(
                        &req,
                        caller,
                        None,
                        Some(index),
                        "address_unavailable",
                        StatusCode::FORBIDDEN,
                    );
                };
                if p.deny.iter().any(|n| contains(n, ip))
                    || !p.allow.is_empty() && !p.allow.iter().any(|n| contains(n, ip))
                {
                    return denied(
                        &req,
                        caller,
                        Some(ip),
                        Some(index),
                        "policy",
                        StatusCode::FORBIDDEN,
                    );
                }
            }
        }
    }
    CLIENT_IP.scope(client, next.run(req)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{HeaderValue, Request},
    };

    fn request(peer: &str, forwarded: &[&str]) -> Request<Body> {
        let mut req = Request::new(Body::empty());
        req.extensions_mut()
            .insert(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
        for value in forwarded {
            req.headers_mut()
                .append("x-forwarded-for", HeaderValue::from_str(value).unwrap());
        }
        req
    }

    #[test]
    fn networks_cover_boundaries_and_mapped_addresses() {
        assert!(contains("192.0.2.0/24", "192.0.2.255".parse().unwrap()));
        assert!(!contains("192.0.2.0/24", "192.0.3.0".parse().unwrap()));
        assert!(contains(
            "2001:db8::/32",
            "2001:db8:ffff::1".parse().unwrap()
        ));
        assert!(!contains("2001:db8::/32", "2001:db9::1".parse().unwrap()));
        assert!(contains(
            "192.0.2.0/24",
            "::ffff:192.0.2.1".parse().unwrap()
        ));
        assert!(contains(
            "::ffff:192.0.2.0/120",
            "192.0.2.1".parse().unwrap()
        ));
        assert!(network("::ffff:192.0.2.1/95").is_none());
    }

    #[test]
    fn only_trusted_proxy_can_supply_a_valid_chain() {
        let cfg = NetworkConfig {
            trusted_proxies: vec!["127.0.0.0/8".into(), "10.0.0.0/8".into()],
            policies: vec![],
        };
        assert_eq!(
            cfg.client(&request("127.0.0.1:1", &["203.0.113.5, 10.1.2.3"])),
            Some("203.0.113.5".parse().unwrap())
        );
        assert_eq!(
            cfg.client(&request("192.0.2.9:1", &["203.0.113.5"])),
            Some("192.0.2.9".parse().unwrap())
        );
        assert_eq!(
            cfg.client(&request("127.0.0.1:1", &["203.0.113.5", "10.1.2.3"])),
            None
        );
        assert_eq!(
            cfg.client(&request("127.0.0.1:1", &["203.0.113.5, bad"])),
            None
        );
        assert_eq!(cfg.client(&Request::new(Body::empty())), None);
    }

    #[tokio::test]
    async fn recognizable_key_fails_closed_on_first_lookup_and_timeout() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = AtomicUsize::new(0);
        let lookup = async {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                None
            } else {
                Some("caller".to_owned())
            }
        };
        assert_eq!(
            checked_identity(true, lookup, Duration::from_secs(1)).await,
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            checked_identity(true, std::future::pending(), Duration::from_millis(1)).await,
            Err(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(
            checked_identity(false, std::future::pending(), Duration::from_millis(1)).await,
            Ok(None)
        );
    }
}
