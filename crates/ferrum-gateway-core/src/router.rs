//! Generic-core router. First-match-wins prefix/method routing over the
//! validated [`crate::config::RouteConfig`] list.
//!
//! Phase 2 only matched `RouteKind::Http` routes. Phase 6 admits
//! `RouteKind::Llm` so the LLM module can dispatch on a matched route.
//! Phase 8 admits `RouteKind::Mcp` for tool-call governance via the
//! optional `ferrum-gateway-mcp` crate.

use std::collections::HashMap;

use crate::config::{RouteConfig, RouteKind};

/// A precompiled, match-ready view of a configured route.
#[derive(Debug, Clone)]
pub struct CompiledRoute {
    pub id: String,
    pub kind: RouteKind,
    pub host: Option<String>,
    pub path_prefix: Option<String>,
    pub methods_upper: Vec<String>,
    pub headers: HashMap<String, String>,
    pub upstreams: Vec<String>,
    pub strip_prefix: Option<String>,
    /// When true, the route opts in to incremental upstream→downstream
    /// streaming. The data plane must avoid any body buffering hook on
    /// this route and must not retry the request once a peer is chosen.
    pub streaming: bool,
}

impl CompiledRoute {
    fn from_config(r: &RouteConfig) -> Self {
        Self {
            id: r.id.clone(),
            kind: r.kind.clone(),
            host: r.match_.host.as_ref().map(|h| h.to_ascii_lowercase()),
            path_prefix: r.match_.path_prefix.clone(),
            methods_upper: r
                .match_
                .methods
                .iter()
                .map(|m| m.to_ascii_uppercase())
                .collect(),
            headers: r
                .match_
                .headers
                .iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), v.clone()))
                .collect(),
            upstreams: r.upstreams.clone(),
            strip_prefix: r.strip_prefix.clone(),
            streaming: r.streaming,
        }
    }

    fn matches(
        &self,
        method_upper: &str,
        path: &str,
        host: Option<&str>,
        get_header: &impl Fn(&str) -> Option<String>,
    ) -> bool {
        if let Some(want_host) = &self.host {
            match host {
                Some(h) if h.to_ascii_lowercase() == *want_host => {}
                _ => return false,
            }
        }
        if let Some(prefix) = &self.path_prefix {
            if !path.starts_with(prefix.as_str()) {
                return false;
            }
        }
        if !self.methods_upper.is_empty() && !self.methods_upper.iter().any(|m| m == method_upper) {
            return false;
        }
        for (k, v) in &self.headers {
            match get_header(k) {
                Some(actual) if actual == *v => {}
                _ => return false,
            }
        }
        true
    }
}

/// Generic-core router built from a validated [`crate::Config`] route list.
#[derive(Debug, Clone, Default)]
pub struct Router {
    routes: Vec<CompiledRoute>,
}

impl Router {
    pub fn from_config(routes: &[RouteConfig]) -> Self {
        Self {
            routes: routes.iter().map(CompiledRoute::from_config).collect(),
        }
    }

    pub fn routes(&self) -> &[CompiledRoute] {
        &self.routes
    }

    /// First-match-wins. Phase 2 admits `Http`; Phase 6 also admits
    /// `Llm`; Phase 8 also admits `Mcp`.
    pub fn match_request<F>(
        &self,
        method: &str,
        path: &str,
        host: Option<&str>,
        get_header: F,
    ) -> Option<&CompiledRoute>
    where
        F: Fn(&str) -> Option<String>,
    {
        let method_upper = method.to_ascii_uppercase();
        self.routes.iter().find(|r| {
            matches!(r.kind, RouteKind::Http | RouteKind::Llm | RouteKind::Mcp)
                && r.matches(&method_upper, path, host, &get_header)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{RouteConfig, RouteKind, RouteMatch};

    fn http_route(id: &str, prefix: &str, methods: &[&str], upstream: &str) -> RouteConfig {
        RouteConfig {
            id: id.into(),
            match_: RouteMatch {
                host: None,
                path_prefix: Some(prefix.into()),
                methods: methods.iter().map(|s| s.to_string()).collect(),
                headers: Default::default(),
            },
            upstreams: vec![upstream.into()],
            strip_prefix: None,
            timeout_ms: None,
            body_limit_bytes: None,
            auth: None,
            rate_limit: None,
            retries: Default::default(),
            kind: RouteKind::Http,
            llm_policy: None,
            mcp_policy: None,
            streaming: false,
            circuit_breaker: None,
        }
    }

    fn http_route_streaming(
        id: &str,
        prefix: &str,
        methods: &[&str],
        upstream: &str,
    ) -> RouteConfig {
        let mut r = http_route(id, prefix, methods, upstream);
        r.streaming = true;
        r
    }

    fn no_header(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn match_path_prefix_only() {
        let r = http_route("a", "/api/users", &[], "http://127.0.0.1:9001");
        let router = Router::from_config(&[r]);
        let m = router
            .match_request("GET", "/api/users/42", None, no_header)
            .unwrap();
        assert_eq!(m.id, "a");
    }

    #[test]
    fn no_match_returns_none() {
        let r = http_route("a", "/api/users", &[], "http://127.0.0.1:9001");
        let router = Router::from_config(&[r]);
        assert!(router
            .match_request("GET", "/other", None, no_header)
            .is_none());
    }

    #[test]
    fn method_filter_is_case_insensitive() {
        let r = http_route("a", "/x", &["GET"], "http://127.0.0.1:9001");
        let router = Router::from_config(&[r]);
        assert!(router
            .match_request("get", "/x/y", None, no_header)
            .is_some());
        assert!(router
            .match_request("POST", "/x/y", None, no_header)
            .is_none());
    }

    #[test]
    fn first_match_wins() {
        let a = http_route("a", "/api", &[], "http://127.0.0.1:9001");
        let b = http_route("b", "/api/users", &[], "http://127.0.0.1:9002");
        let router = Router::from_config(&[a, b]);
        let m = router
            .match_request("GET", "/api/users/1", None, no_header)
            .unwrap();
        assert_eq!(m.id, "a", "first matching route wins");
    }

    #[test]
    fn host_filter_matches_case_insensitively() {
        let mut r = http_route("a", "/x", &[], "http://127.0.0.1:9001");
        r.match_.host = Some("API.Example.com".into());
        let router = Router::from_config(&[r]);
        assert!(router
            .match_request("GET", "/x", Some("api.example.com"), no_header)
            .is_some());
        assert!(router
            .match_request("GET", "/x", Some("other.invalid"), no_header)
            .is_none());
    }

    #[test]
    fn header_filter_requires_exact_value() {
        let mut r = http_route("a", "/x", &[], "http://127.0.0.1:9001");
        r.match_.headers.insert("x-tenant".into(), "acme".into());
        let router = Router::from_config(&[r]);
        let with = |k: &str| -> Option<String> {
            if k == "x-tenant" {
                Some("acme".into())
            } else {
                None
            }
        };
        let without = |_: &str| -> Option<String> { None };
        assert!(router.match_request("GET", "/x", None, with).is_some());
        assert!(router.match_request("GET", "/x", None, without).is_none());
    }

    #[test]
    fn streaming_flag_is_compiled() {
        let r = http_route_streaming("sse", "/sse", &[], "http://127.0.0.1:9001");
        let router = Router::from_config(&[r]);
        let m = router
            .match_request("GET", "/sse", None, no_header)
            .unwrap();
        assert!(m.streaming);
    }

    #[test]
    fn llm_kind_matches() {
        let mut r = http_route(
            "openai-chat",
            "/v1/chat/completions",
            &["POST"],
            "http://127.0.0.1:9001",
        );
        r.kind = RouteKind::Llm;
        r.upstreams.clear(); // LLM routes don't carry generic upstreams
        let router = Router::from_config(&[r]);
        let m = router
            .match_request("POST", "/v1/chat/completions", None, no_header)
            .expect("LLM route should match");
        assert_eq!(m.id, "openai-chat");
        assert_eq!(m.kind, RouteKind::Llm);
    }

    #[test]
    fn mcp_kind_matches() {
        let mut r = http_route("mcp", "/mcp", &["POST"], "http://127.0.0.1:9400");
        r.kind = RouteKind::Mcp;
        let router = Router::from_config(&[r]);
        let m = router
            .match_request("POST", "/mcp", None, no_header)
            .expect("MCP route should match");
        assert_eq!(m.id, "mcp");
        assert_eq!(m.kind, RouteKind::Mcp);
    }
}
