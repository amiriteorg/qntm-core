//! Tor-aware HTTP fetcher seam for the Undernet crawler.
//!
//! `Fetcher` is pluggable so tests never touch the network. `HttpFetcher` uses reqwest with
//! rustls, bounded timeouts/body size, optional SOCKS5h Tor routing, `.onion` enforcement and a
//! best-effort private-address guard for clearnet URLs.

use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::time::Duration;

use reqwest::Client;
use url::{Host, Url};

pub const DEFAULT_USER_AGENT: &str = "QuantumUndernet/0.1 (+https://qntm.sh; polite focused crawler)";
pub const DEFAULT_MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    pub final_url: String,
    pub status: u16,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
}

impl Fetched {
    pub fn text_lossy(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    pub fn is_html(&self) -> bool {
        self.content_type.as_deref().is_some_and(|value| {
            let value = value.to_ascii_lowercase();
            value.contains("text/html") || value.contains("application/xhtml+xml")
        })
    }

    pub fn is_feed(&self) -> bool {
        self.content_type.as_deref().is_some_and(|value| {
            let value = value.to_ascii_lowercase();
            value.contains("rss")
                || value.contains("atom")
                || value.contains("application/xml")
                || value.contains("text/xml")
        })
    }

    pub fn is_plain_text(&self) -> bool {
        self.content_type.as_deref().is_some_and(|value| value.to_ascii_lowercase().starts_with("text/plain"))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    #[error("invalid URL: {0}")]
    InvalidUrl(String),
    #[error("target refused by policy: {0}")]
    Blocked(String),
    #[error("Tor proxy required: {0}")]
    TorRequired(String),
    #[error("HTTP client error: {0}")]
    Client(String),
    #[error("network error: {0}")]
    Network(String),
    #[error("request timed out")]
    Timeout,
    #[error("response exceeds {limit} bytes")]
    TooLarge { limit: usize },
}

pub trait Fetcher: Send + Sync {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
        via_tor: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Fetched, FetchError>> + Send + 'a>>;
}

#[derive(Debug, Clone)]
pub struct HttpFetcherConfig {
    pub timeout: Duration,
    pub max_bytes: usize,
    pub user_agent: String,
    /// SOCKS5h URL, e.g. `socks5h://127.0.0.1:9050`. Required for `.onion` and `tor: true` sources.
    pub tor_proxy: Option<String>,
    /// Allow loopback/private/link-local clearnet targets (local development only).
    pub allow_private: bool,
}

impl Default for HttpFetcherConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(15),
            max_bytes: DEFAULT_MAX_BYTES,
            user_agent: DEFAULT_USER_AGENT.to_string(),
            tor_proxy: None,
            allow_private: false,
        }
    }
}

pub struct HttpFetcher {
    direct: Client,
    tor: Option<Client>,
    timeout: Duration,
    max_bytes: usize,
    tor_proxy: Option<String>,
    allow_private: bool,
}

fn is_private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
                || v4.is_multicast()
                || v4.is_documentation()
                || octets[0] == 0
                || (octets[0] == 100 && (64..=127).contains(&octets[1]))
                || (octets[0] == 198 && (octets[1] == 18 || octets[1] == 19))
                || octets[0] >= 240
                || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0)
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_private_ip(IpAddr::V4(v4));
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
                || v6.is_multicast()
                || (v6.segments()[0] == 0x2001 && v6.segments()[1] == 0x0db8)
        }
    }
}

fn build_client(config: &HttpFetcherConfig, proxy: Option<&str>) -> Result<Client, FetchError> {
    let allow_private = config.allow_private;
    let via_tor = proxy.is_some();
    let redirect = reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() > 5 {
            return attempt.error("too many redirects");
        }
        if !allow_private {
            let next = attempt.url();
            let host = next.host();
            let onion =
                host.as_ref().map(|host| host.to_string().to_ascii_lowercase().ends_with(".onion")).unwrap_or(false);
            if onion && !via_tor {
                return attempt.error("redirect to .onion requires Tor");
            }
            if host.as_ref().is_some_and(HttpFetcher::is_private_host) {
                return attempt.error("redirect to a private host is blocked");
            }
        }
        attempt.follow()
    });
    let mut builder = Client::builder()
        .timeout(config.timeout)
        .user_agent(&config.user_agent)
        .connect_timeout(config.timeout.min(Duration::from_secs(8)))
        .redirect(redirect);
    if let Some(proxy_url) = proxy {
        let scheme = proxy_url.split(':').next().unwrap_or_default().to_ascii_lowercase();
        if scheme != "socks5" && scheme != "socks5h" {
            return Err(FetchError::Client("Tor proxy must be a socks5:// or socks5h:// URL".into()));
        }
        let proxy = reqwest::Proxy::all(proxy_url).map_err(|error| FetchError::Client(error.to_string()))?;
        builder = builder.proxy(proxy);
    }
    builder.build().map_err(|error| FetchError::Client(error.to_string()))
}

impl HttpFetcher {
    pub fn new(config: HttpFetcherConfig) -> Result<Self, FetchError> {
        if config.max_bytes == 0 {
            return Err(FetchError::Client("max_bytes must be > 0".into()));
        }
        if config.timeout.is_zero() {
            return Err(FetchError::Client("timeout must be > 0".into()));
        }
        let direct = build_client(&config, None)?;
        let tor = match config.tor_proxy.as_deref() {
            Some(proxy) => Some(build_client(&config, Some(proxy))?),
            None => None,
        };
        Ok(Self {
            direct,
            tor,
            timeout: config.timeout,
            max_bytes: config.max_bytes,
            tor_proxy: config.tor_proxy,
            allow_private: config.allow_private,
        })
    }

    pub fn tor_available(&self) -> bool {
        self.tor.is_some()
    }

    pub fn tor_proxy(&self) -> Option<&str> {
        self.tor_proxy.as_deref()
    }

    fn is_private_host(host: &Host<&str>) -> bool {
        match host {
            Host::Ipv4(ip) => is_private_ip(IpAddr::V4(*ip)),
            Host::Ipv6(ip) => is_private_ip(IpAddr::V6(*ip)),
            Host::Domain(domain) => {
                let domain = domain.to_ascii_lowercase();
                domain == "localhost" || domain.ends_with(".localhost") || domain.ends_with(".local")
            }
        }
    }

    async fn guard_target(&self, url: &Url, use_tor: bool) -> Result<(), FetchError> {
        if url.scheme() != "http" && url.scheme() != "https" {
            return Err(FetchError::InvalidUrl(format!("unsupported scheme: {}", url.scheme())));
        }
        let Some(host) = url.host() else { return Err(FetchError::InvalidUrl("URL has no host".into())) };
        let onion = host.to_string().to_ascii_lowercase().ends_with(".onion");
        if (onion || use_tor) && self.tor.is_none() {
            return Err(FetchError::TorRequired(format!("{url} needs a SOCKS5h Tor proxy")));
        }
        if use_tor || onion || self.allow_private {
            return Ok(());
        }
        if Self::is_private_host(&host) {
            return Err(FetchError::Blocked(format!("private/loopback host is not crawlable: {host}")));
        }
        // Resolve clearnet hosts and refuse private answers as a best-effort SSRF guard.
        let port = url.port_or_known_default().unwrap_or(443);
        if let Ok(addrs) = tokio::net::lookup_host((url.host_str().unwrap_or_default(), port)).await {
            for addr in addrs {
                if is_private_ip(addr.ip()) {
                    return Err(FetchError::Blocked(format!("{host} resolves to a private address")));
                }
            }
        }
        Ok(())
    }
}

impl Fetcher for HttpFetcher {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
        via_tor: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Fetched, FetchError>> + Send + 'a>> {
        Box::pin(async move {
            let parsed = Url::parse(url).map_err(|error| FetchError::InvalidUrl(error.to_string()))?;
            let onion = parsed.host_str().is_some_and(|host| host.to_ascii_lowercase().ends_with(".onion"));
            let use_tor = via_tor || onion;
            self.guard_target(&parsed, use_tor).await?;
            let client = if use_tor { self.tor.as_ref() } else { Some(&self.direct) }
                .ok_or_else(|| FetchError::TorRequired(format!("{url} needs a Tor proxy")))?;
            let mut response = client.get(parsed).send().await.map_err(|error| {
                if error.is_timeout() { FetchError::Timeout } else { FetchError::Network(error.to_string()) }
            })?;
            let status = response.status().as_u16();
            let final_url = response.url().to_string();
            let content_type = response
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .map(|value| value.to_string());
            if let Some(length) = response.content_length()
                && length > self.max_bytes as u64
            {
                return Err(FetchError::TooLarge { limit: self.max_bytes });
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(|error| {
                if error.is_timeout() { FetchError::Timeout } else { FetchError::Network(error.to_string()) }
            })? {
                if body.len() + chunk.len() > self.max_bytes {
                    return Err(FetchError::TooLarge { limit: self.max_bytes });
                }
                body.extend_from_slice(&chunk);
            }
            let _ = self.timeout;
            Ok(Fetched { final_url, status, content_type, body })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn blocks_private_clearnet_targets_and_requires_tor_for_onion() {
        let fetcher = HttpFetcher::new(HttpFetcherConfig::default()).unwrap();
        let error = fetcher.fetch("http://127.0.0.1:8080/", false).await.unwrap_err();
        assert!(matches!(error, FetchError::Blocked(_)));
        let error = fetcher.fetch("http://localhost/", false).await.unwrap_err();
        assert!(matches!(error, FetchError::Blocked(_)));
        let error = fetcher.fetch("http://exampleorg.onion/wiki", false).await.unwrap_err();
        assert!(matches!(error, FetchError::TorRequired(_)));
        let error = fetcher.fetch("https://example.org/", true).await.unwrap_err();
        assert!(matches!(error, FetchError::TorRequired(_)));
    }

    #[tokio::test]
    async fn fetches_local_html_when_private_allowed_and_enforces_size_cap() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for body in [b"<html><body><p>Hello Undernet</p></body></html>".as_slice(), b"0123456789".as_slice()] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 2048];
                let _ = socket.read(&mut request).await.unwrap();
                let header = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(body).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        let config = HttpFetcherConfig { allow_private: true, timeout: Duration::from_secs(5), ..Default::default() };
        let fetcher = HttpFetcher::new(config).unwrap();
        let fetched = fetcher.fetch(&format!("http://{addr}/"), false).await.unwrap();
        assert_eq!(fetched.status, 200);
        assert!(fetched.is_html());
        assert!(fetched.text_lossy().contains("Hello Undernet"));

        let small = HttpFetcher::new(HttpFetcherConfig {
            allow_private: true,
            max_bytes: 4,
            timeout: Duration::from_secs(5),
            ..Default::default()
        })
        .unwrap();
        let error = small.fetch(&format!("http://{addr}/large"), false).await.unwrap_err();
        assert!(matches!(error, FetchError::TooLarge { limit: 4 }));
        server.await.unwrap();
    }

    #[test]
    fn classifies_private_and_mapped_addresses() {
        for addr in [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.1.1",
            "100.64.0.1",
            "198.18.0.1",
            "0.0.0.1",
            "224.0.0.1",
            "::1",
            "fc00::1",
            "fe80::1",
            "::ffff:127.0.0.1",
            "2001:db8::1",
        ] {
            assert!(is_private_ip(addr.parse().unwrap()), "{addr} must be blocked");
        }
        for addr in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(!is_private_ip(addr.parse().unwrap()), "{addr} must be allowed");
        }
    }

    #[test]
    fn validates_tor_proxy_scheme() {
        let config = HttpFetcherConfig { tor_proxy: Some("http://proxy:8080".into()), ..Default::default() };
        assert!(HttpFetcher::new(config).is_err());
        let config = HttpFetcherConfig { tor_proxy: Some("socks5h://127.0.0.1:9050".into()), ..Default::default() };
        assert!(HttpFetcher::new(config).is_ok());
    }
}
