use reqwest::{
    Url,
    dns::{Addrs, Name, Resolve, Resolving},
};
use serde::Deserialize;
use std::{
    collections::HashSet,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, lookup_host},
    time::timeout,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_PROXY_HEADERS: usize = 8192;

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Config {
    pub allowed_hosts: Vec<String>,
    pub allow_private: bool,
    pub allow_http: bool,
    pub proxy_env: Option<String>,
}
fn normalize_host(host: &str) -> Result<String, String> {
    if host.is_empty()
        || host.len() > 253
        || host.trim() != host
        || host.chars().any(char::is_control)
    {
        return Err("invalid egress host".into());
    }
    if host.starts_with('[') {
        if !host.ends_with(']') || host[1..host.len() - 1].parse::<Ipv6Addr>().is_err() {
            return Err("invalid egress host".into());
        }
    } else if !host
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    {
        return Err("invalid egress host".into());
    }
    let parsed = Url::parse(&format!("https://{host}/")).map_err(|_| "invalid egress host")?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.port().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err("invalid egress host".into());
    }
    let normalized = match parsed.host().ok_or("invalid egress host")? {
        url::Host::Domain(domain) => domain.trim_end_matches('.').to_ascii_lowercase(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => format!("[{ip}]"),
    };
    if normalized.is_empty() {
        return Err("invalid egress host".into());
    }
    Ok(normalized)
}

fn has_userinfo(url: &Url) -> bool {
    url.as_str()
        .split_once("://")
        .and_then(|(_, rest)| rest.split('/').next())
        .is_some_and(|authority| authority.contains('@'))
}

fn host_of(url: &Url) -> Result<String, String> {
    Ok(match url.host().ok_or("missing egress host")? {
        url::Host::Domain(domain) => domain.trim_end_matches('.').to_ascii_lowercase(),
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => format!("[{ip}]"),
    })
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0
        || a == 10
        || a == 127
        || a >= 224
        || (a == 100 && (64..=127).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113))
}
fn public_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return public_v4(v4);
    }
    let s = ip.segments();
    // Limit to ordinary global unicast and exclude transition/documentation prefixes.
    (s[0] & 0xe000) == 0x2000
        && s[0] != 0x2002
        && !(s[0] == 0x2001 && (s[1] <= 0x01ff || s[1] == 0x0db8))
        && !(s[0] == 0x3fff && (s[1] & 0xf000) == 0)
}
fn allowed_ip(ip: IpAddr, allow_private: bool) -> bool {
    if allow_private {
        return true;
    }
    match ip {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => public_v6(v6),
    }
}

impl Config {
    fn validated_hosts(&self) -> Result<HashSet<String>, String> {
        if self.allowed_hosts.is_empty() || self.allowed_hosts.len() > 1024 {
            return Err("egress allowed_hosts must contain between 1 and 1024 hosts".into());
        }
        let mut seen = HashSet::new();
        for host in &self.allowed_hosts {
            if !seen.insert(normalize_host(host)?) {
                return Err("duplicate egress host".into());
            }
        }
        if self.proxy_env.as_ref().is_some_and(|name| {
            name.is_empty()
                || name.len() > 256
                || name.contains('=')
                || name.chars().any(char::is_control)
        }) {
            return Err("invalid egress proxy environment variable".into());
        }
        Ok(seen)
    }
    pub fn validate(&self) -> Result<(), String> {
        self.validated_hosts().map(|_| ())
    }
    pub fn check_url(&self, url: &Url) -> Result<(), String> {
        let allowed = self.validated_hosts()?;
        check_url(url, &allowed, self.allow_http, self.allow_private)
    }
}

fn check_url(
    url: &Url,
    allowed: &HashSet<String>,
    allow_http: bool,
    allow_private: bool,
) -> Result<(), String> {
    match url.scheme() {
        "https" => {}
        "http" if allow_http => {}
        _ => return Err("egress scheme not allowed".into()),
    }
    if has_userinfo(url)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("invalid egress URL".into());
    }
    if !allowed.contains(&host_of(url)?) {
        return Err("egress host not allowed".into());
    }
    match url.host() {
        Some(url::Host::Ipv4(ip)) if !allowed_ip(IpAddr::V4(ip), allow_private) => {
            return Err("egress address not allowed".into());
        }
        Some(url::Host::Ipv6(ip)) if !allowed_ip(IpAddr::V6(ip), allow_private) => {
            return Err("egress address not allowed".into());
        }
        _ => {}
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct Policy {
    config: Config,
    allowed_hosts: Arc<HashSet<String>>,
    proxy: Option<Url>,
}
impl Policy {
    pub fn load(config: &Config) -> Result<Self, String> {
        let allowed_hosts = config.validated_hosts()?;
        let proxy = if let Some(key) = &config.proxy_env {
            let value = std::env::var(key).map_err(|_| "missing egress proxy".to_string())?;
            let proxy = Url::parse(&value).map_err(|_| "invalid egress proxy")?;
            if proxy.scheme() != "http"
                || proxy.host().is_none()
                || has_userinfo(&proxy)
                || !proxy.username().is_empty()
                || proxy.password().is_some()
                || proxy.query().is_some()
                || proxy.fragment().is_some()
                || proxy.path() != "/"
                || proxy.port_or_known_default().is_none()
            {
                return Err("invalid egress proxy".into());
            }
            Some(proxy)
        } else {
            None
        };
        Ok(Self {
            config: config.clone(),
            allowed_hosts: Arc::new(allowed_hosts),
            proxy,
        })
    }
    pub fn check_url(&self, url: &Url) -> Result<(), String> {
        check_url(
            url,
            &self.allowed_hosts,
            self.config.allow_http,
            self.config.allow_private,
        )
    }
    pub fn http(&self, builder: reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder, String> {
        let proxy_host = self.proxy.as_ref().map(host_of).transpose()?;
        let resolver = Resolver {
            allowed_hosts: Arc::clone(&self.allowed_hosts),
            allow_private: self.config.allow_private,
            proxy_host,
        };
        let mut builder = builder
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(resolver));
        if let Some(proxy) = &self.proxy {
            builder = builder.proxy(
                reqwest::Proxy::all(proxy.as_str())
                    .map_err(|_| "invalid egress proxy")?
                    .no_proxy(None),
            );
        }
        Ok(builder)
    }
    pub async fn connect(&self, url: &Url) -> io::Result<TcpStream> {
        self.check_url(url).map_err(|_| denied())?;
        timeout(CONNECT_TIMEOUT, self.connect_inner(url))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "egress connection timed out"))?
    }
    async fn connect_inner(&self, url: &Url) -> io::Result<TcpStream> {
        let target_host = url.host_str().ok_or_else(denied)?;
        let target_port = url.port_or_known_default().ok_or_else(denied)?;
        if let Some(proxy) = &self.proxy {
            let proxy_host = proxy.host_str().ok_or_else(denied)?;
            let proxy_port = proxy.port_or_known_default().ok_or_else(denied)?;
            let mut stream = connect_addrs(proxy_host, proxy_port, true).await?;
            let authority = match url.host().ok_or_else(denied)? {
                url::Host::Ipv6(ip) => format!("[{ip}]:{target_port}"),
                url::Host::Ipv4(ip) => format!("{ip}:{target_port}"),
                url::Host::Domain(host) => format!("{host}:{target_port}"),
            };
            let request = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n");
            stream.write_all(request.as_bytes()).await?;
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                if headers.len() >= MAX_PROXY_HEADERS {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "proxy response too large",
                    ));
                }
                let byte = stream.read_u8().await?;
                headers.push(byte);
            }
            let response = std::str::from_utf8(&headers).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid proxy response")
            })?;
            let mut lines = response.split("\r\n");
            let status = lines.next().ok_or_else(denied)?;
            let mut pieces = status.split_whitespace();
            if !matches!(pieces.next(), Some("HTTP/1.0" | "HTTP/1.1"))
                || pieces.next() != Some("200")
                || lines.any(|line| {
                    !line.is_empty()
                        && (!line.contains(':') || line.bytes().any(|b| b < 0x20 && b != b'\t'))
                })
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "proxy CONNECT rejected",
                ));
            }
            Ok(stream)
        } else {
            connect_addrs(target_host, target_port, self.config.allow_private).await
        }
    }
}

fn denied() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "egress denied")
}
async fn connect_addrs(host: &str, port: u16, allow_private: bool) -> io::Result<TcpStream> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let mut last = None;
    for address in lookup_host((host, port)).await? {
        if !allowed_ip(address.ip(), allow_private) {
            continue;
        }
        match TcpStream::connect(address).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(denied))
}

struct Resolver {
    allowed_hosts: Arc<HashSet<String>>,
    allow_private: bool,
    proxy_host: Option<String>,
}
impl Resolve for Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let allowed_hosts = Arc::clone(&self.allowed_hosts);
        let allow_private = self.allow_private;
        let proxy_host = self.proxy_host.clone();
        Box::pin(async move {
            let normalized = normalize_host(&host).map_err(|_| denied())?;
            let is_proxy = proxy_host.as_deref() == Some(normalized.as_str());
            if !is_proxy && !allowed_hosts.contains(&normalized) {
                return Err(Box::new(denied()) as Box<dyn std::error::Error + Send + Sync>);
            }
            let addresses: Vec<SocketAddr> = lookup_host((host.as_str(), 0))
                .await?
                .filter(|address| is_proxy || allowed_ip(address.ip(), allow_private))
                .collect();
            if addresses.is_empty() {
                return Err(Box::new(denied()) as Box<dyn std::error::Error + Send + Sync>);
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_hosts_and_private_ranges() {
        let cfg = Config {
            allowed_hosts: vec!["example.com".into(), "127.0.0.1".into(), "[::1]".into()],
            ..Config::default()
        };
        assert!(
            cfg.check_url(&Url::parse("https://example.com/v1").unwrap())
                .is_ok()
        );
        assert!(
            cfg.check_url(&Url::parse("https://127.0.0.1/").unwrap())
                .is_err()
        );
        assert!(
            cfg.check_url(&Url::parse("https://[::1]/").unwrap())
                .is_err()
        );
        assert!(
            cfg.check_url(&Url::parse("https://example.com.evil/").unwrap())
                .is_err()
        );
        assert!(!allowed_ip("::ffff:10.0.0.1".parse().unwrap(), false));
        assert!(!allowed_ip("100.64.0.1".parse().unwrap(), false));
        assert!(allowed_ip("8.8.8.8".parse().unwrap(), false));
        assert!(!allowed_ip("2001:100::1".parse().unwrap(), false));
        assert!(!allowed_ip("3fff::1".parse().unwrap(), false));
        assert!(normalize_host("example.com:443").is_err());
        assert!(normalize_host("*.example.com").is_err());
        assert!(normalize_host("example.com/path").is_err());
    }
}
