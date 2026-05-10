//! Upstream peer pool. Static, round-robin selection over a route's
//! configured upstream URLs. Phase 2 keeps this trivially simple — no
//! health checks, no weights, no DNS resolution. Hostname is resolved by
//! the data plane (Pingora) at connect time.

use std::sync::atomic::{AtomicUsize, Ordering};

use url::Url;

use crate::error::ConfigError;

/// A single upstream peer parsed from a config URL string.
#[derive(Debug, Clone)]
pub struct UpstreamPeer {
    pub raw_url: String,
    pub host: String,
    pub port: u16,
    pub tls: bool,
    /// Default SNI: hostname from the URL. The data plane may override.
    pub sni: String,
}

impl UpstreamPeer {
    pub fn parse(url_str: &str, field: &str) -> Result<Self, ConfigError> {
        let url = Url::parse(url_str).map_err(|source| ConfigError::InvalidUrl {
            field: field.into(),
            value: url_str.into(),
            source,
        })?;
        let scheme = url.scheme();
        let tls = match scheme {
            "http" => false,
            "https" => true,
            other => {
                return Err(ConfigError::InvalidValue {
                    field: field.into(),
                    value: url_str.into(),
                    reason: format!("scheme must be http or https, got {other:?}"),
                });
            }
        };
        let host = url
            .host_str()
            .ok_or_else(|| ConfigError::InvalidValue {
                field: field.into(),
                value: url_str.into(),
                reason: "missing host".into(),
            })?
            .to_string();
        let port = url
            .port_or_known_default()
            .ok_or_else(|| ConfigError::InvalidValue {
                field: field.into(),
                value: url_str.into(),
                reason: "missing port".into(),
            })?;
        Ok(Self {
            raw_url: url_str.into(),
            sni: host.clone(),
            host,
            port,
            tls,
        })
    }

    /// `host:port` form for log fields and Pingora peer construction.
    pub fn host_port(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Round-robin pool of peers. Phase 2 only: no health check.
#[derive(Debug)]
pub struct UpstreamPool {
    peers: Vec<UpstreamPeer>,
    cursor: AtomicUsize,
}

impl UpstreamPool {
    pub fn from_urls(urls: &[String], field_prefix: &str) -> Result<Self, ConfigError> {
        let peers = urls
            .iter()
            .enumerate()
            .map(|(i, u)| UpstreamPeer::parse(u, &format!("{field_prefix}[{i}]")))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            peers,
            cursor: AtomicUsize::new(0),
        })
    }

    pub fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    pub fn len(&self) -> usize {
        self.peers.len()
    }

    pub fn select(&self) -> Option<&UpstreamPeer> {
        if self.peers.is_empty() {
            return None;
        }
        let i = self.cursor.fetch_add(1, Ordering::Relaxed) % self.peers.len();
        Some(&self.peers[i])
    }

    /// Round-robin select while skipping any peer for which
    /// `is_blocked` returns `true`. Used by the data plane to step
    /// over peers whose circuit breaker is open. Advances the cursor
    /// at most once for each peer scanned, mirroring `select`'s
    /// behavior so non-blocked peers still rotate fairly across
    /// concurrent callers. Returns `None` if every peer is blocked.
    pub fn select_avoiding<F>(&self, mut is_blocked: F) -> Option<&UpstreamPeer>
    where
        F: FnMut(&UpstreamPeer) -> bool,
    {
        if self.peers.is_empty() {
            return None;
        }
        let n = self.peers.len();
        for _ in 0..n {
            let i = self.cursor.fetch_add(1, Ordering::Relaxed) % n;
            let p = &self.peers[i];
            if !is_blocked(p) {
                return Some(p);
            }
        }
        None
    }

    /// All peers in declaration order. Phase 5 readers use this when
    /// they need a stable view independent of the round-robin cursor.
    pub fn peers(&self) -> &[UpstreamPeer] {
        &self.peers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_http_url() {
        let p = UpstreamPeer::parse("http://127.0.0.1:9101", "x").unwrap();
        assert_eq!(p.host, "127.0.0.1");
        assert_eq!(p.port, 9101);
        assert!(!p.tls);
    }

    #[test]
    fn parse_https_default_port() {
        let p = UpstreamPeer::parse("https://api.example.com", "x").unwrap();
        assert_eq!(p.port, 443);
        assert!(p.tls);
        assert_eq!(p.sni, "api.example.com");
    }

    #[test]
    fn reject_unsupported_scheme() {
        let err = UpstreamPeer::parse("ftp://example.com", "x").unwrap_err();
        assert!(matches!(err, ConfigError::InvalidValue { .. }));
    }

    #[test]
    fn round_robin_cycles() {
        let urls = vec![
            "http://127.0.0.1:9001".to_string(),
            "http://127.0.0.1:9002".to_string(),
            "http://127.0.0.1:9003".to_string(),
        ];
        let pool = UpstreamPool::from_urls(&urls, "x").unwrap();
        let a = pool.select().unwrap().port;
        let b = pool.select().unwrap().port;
        let c = pool.select().unwrap().port;
        let d = pool.select().unwrap().port;
        assert_eq!((a, b, c, d), (9001, 9002, 9003, 9001));
    }

    #[test]
    fn empty_pool_returns_none() {
        let pool = UpstreamPool::from_urls(&[], "x").unwrap();
        assert!(pool.select().is_none());
    }

    #[test]
    fn select_avoiding_skips_blocked_peers() {
        let urls = vec![
            "http://127.0.0.1:9001".to_string(),
            "http://127.0.0.1:9002".to_string(),
            "http://127.0.0.1:9003".to_string(),
        ];
        let pool = UpstreamPool::from_urls(&urls, "x").unwrap();
        // Block 9001 and 9003 → only 9002 ever returned.
        for _ in 0..3 {
            let p = pool
                .select_avoiding(|peer| peer.port == 9001 || peer.port == 9003)
                .unwrap();
            assert_eq!(p.port, 9002);
        }
    }

    #[test]
    fn select_avoiding_returns_none_when_all_blocked() {
        let urls = vec![
            "http://127.0.0.1:9001".to_string(),
            "http://127.0.0.1:9002".to_string(),
        ];
        let pool = UpstreamPool::from_urls(&urls, "x").unwrap();
        assert!(pool.select_avoiding(|_| true).is_none());
    }
}
