
use std::{
    borrow::Cow,
    collections::BTreeMap,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    Json,
    body::{Body, Bytes, HttpBody as _},
    extract::State,
    http::{Extensions, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode, Uri, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use futures::StreamExt as _;
use serde::Deserialize;
use tracing::{debug, warn};
use url::Url;

use crate::{
    SharedConfig,
    config::{EdgeConfig, EdgeHostPolicy},
    inference::{body_limit, zdr::ZDR_MARKER_HEADER},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeForceZdr;

pub fn is_force_zdr(extensions: &Extensions) -> bool {
    extensions.get::<EdgeForceZdr>().is_some()
}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgeRoutingTaints {
    pub required_taints: Vec<String>,
    pub preferred_taints: BTreeMap<String, f32>,
}

impl EdgeRoutingTaints {
    pub fn is_empty(&self) -> bool {
        self.required_taints.is_empty() && self.preferred_taints.is_empty()
    }
}

pub fn routing_taints(extensions: &Extensions) -> Option<&EdgeRoutingTaints> {
    extensions.get::<EdgeRoutingTaints>()
}

const PROXY_HOP_HEADER: &str = "x-dwctl-edge-proxy-hop";

const STRIPPED_INBOUND_PREFIXES: &[&str] = &["x-doubleword-", "x-fusillade-", "x-onwards-", "x-dynamo-", "x-auth-request-"];

fn strip_internal_inbound_headers(headers: &mut HeaderMap) {
    let to_remove: Vec<HeaderName> = headers
        .keys()
        .filter(|name| {
            let lower = name.as_str();
            STRIPPED_INBOUND_PREFIXES.iter().any(|prefix| lower.starts_with(prefix))
        })
        .cloned()
        .collect();
    for name in to_remove {
        headers.remove(name);
    }
}

const HOP_BY_HOP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
];

#[derive(Clone)]
pub struct EdgeMiddlewareState {
    config: SharedConfig,
    max_body_size: usize,
    http_client: Arc<OnceLock<reqwest::Client>>,
}

impl EdgeMiddlewareState {
    pub fn new(config: SharedConfig, max_body_size: usize) -> Self {
        Self {
            config,
            max_body_size,
            http_client: Arc::new(OnceLock::new()),
        }
    }

    fn client(&self, edge: &EdgeConfig) -> Result<&reqwest::Client, reqwest::Error> {
        if let Some(client) = self.http_client.get() {
            return Ok(client);
        }
        let built = reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(edge.proxy_connect_timeout_secs))
            .read_timeout(Duration::from_secs(edge.proxy_read_timeout_secs))
            .timeout(Duration::from_secs(edge.proxy_timeout_secs))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()?;
        Ok(self.http_client.get_or_init(|| built))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EdgeRouteKind {
    Infrastructure,
    LocalCorsPreflight,
    ModelDiscovery,
    RealtimeInference { is_responses: bool },
    NonPop,
}

fn classify_route(method: &Method, path: &str) -> EdgeRouteKind {
    if (method == Method::GET || method == Method::HEAD) && path == "/healthz" {
        return EdgeRouteKind::Infrastructure;
    }
    if method == Method::GET && path == "/internal/metrics" {
        return EdgeRouteKind::Infrastructure;
    }

    let is_models_path = path == "/ai/v1/models" || path.starts_with("/ai/v1/models/");
    let is_inference_path = matches!(
        path,
        "/ai/v1/chat/completions" | "/ai/v1/completions" | "/ai/v1/responses" | "/ai/v1/messages" | "/ai/v1/embeddings"
    );

    if method == Method::OPTIONS && (is_models_path || is_inference_path) {
        return EdgeRouteKind::LocalCorsPreflight;
    }
    if method == Method::GET && is_models_path {
        return EdgeRouteKind::ModelDiscovery;
    }
    if method == Method::POST && is_inference_path {
        return EdgeRouteKind::RealtimeInference {
            is_responses: path == "/ai/v1/responses",
        };
    }

    EdgeRouteKind::NonPop
}

fn extract_request_host<'a>(headers: &'a HeaderMap, uri: &'a Uri) -> Option<&'a str> {
    headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .or_else(|| uri.authority().map(|a| a.as_str()))
}

fn has_api_key_header(headers: &HeaderMap) -> bool {
    headers.contains_key(header::AUTHORIZATION) || headers.contains_key("x-api-key")
}

fn is_cookie_authed_ai_request(headers: &HeaderMap) -> bool {
    !has_api_key_header(headers) && headers.contains_key(header::COOKIE)
}

#[derive(Debug, Default, Deserialize)]
struct EdgeInferenceProbe<'a> {
    #[serde(default, borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    service_tier: Option<Cow<'a, str>>,
    #[serde(default)]
    background: Option<bool>,
    #[serde(default)]
    previous_response_id: Option<serde_json::Value>,
}

pub async fn edge_middleware(State(state): State<EdgeMiddlewareState>, mut request: Request<Body>, next: Next) -> Response {
    let config = state.config.snapshot();
    let edge = &config.edge;
    if !edge.enabled {
        return next.run(request).await;
    }

    let path = request.uri().path().to_owned();
    let route_kind = classify_route(request.method(), &path);
    match route_kind {
        EdgeRouteKind::Infrastructure | EdgeRouteKind::LocalCorsPreflight => {
            return next.run(request).await;
        }
        _ => {}
    }

    strip_internal_inbound_headers(request.headers_mut());

    let incoming_host = extract_request_host(request.headers(), request.uri()).map(str::to_owned);
    let policy = edge.resolve_host_policy(incoming_host.as_deref()).clone();

    match route_kind {
        EdgeRouteKind::NonPop => {
            if policy.proxy_to_primary {
                return proxy_streaming_request(&state, edge, request).await;
            }
            regional_error(
                StatusCode::NOT_IMPLEMENTED,
                &path,
                "unsupported_regional_endpoint",
                None,
                "This endpoint is not supported on this regional endpoint.",
            )
        }
        EdgeRouteKind::ModelDiscovery => {
            if is_cookie_authed_ai_request(request.headers()) {
                if policy.proxy_to_primary {
                    return proxy_streaming_request(&state, edge, request).await;
                }
                return regional_error(
                    StatusCode::NOT_IMPLEMENTED,
                    &path,
                    "unsupported_regional_endpoint",
                    None,
                    "Cookie authentication is not supported on this regional endpoint; supply an API key.",
                );
            }
            apply_local_host_policy(&mut request, &policy);
            next.run(request).await
        }
        EdgeRouteKind::RealtimeInference { is_responses } => {
            if is_cookie_authed_ai_request(request.headers()) {
                if policy.proxy_to_primary {
                    return proxy_streaming_request(&state, edge, request).await;
                }
                return regional_error(
                    StatusCode::NOT_IMPLEMENTED,
                    &path,
                    "unsupported_regional_endpoint",
                    None,
                    "Cookie authentication is not supported on this regional endpoint; supply an API key.",
                );
            }

            let (mut parts, body) = request.into_parts();
            let body_bytes = match body_limit::read_inference_body(&parts.headers, body, state.max_body_size).await {
                Ok(bytes) => bytes,
                Err(crate::errors::Error::PayloadTooLarge { message }) => {
                    return body_limit::oversized_body(message, &path);
                }
                Err(_) => {
                    return regional_error(
                        StatusCode::BAD_REQUEST,
                        &path,
                        "body_read_failed",
                        None,
                        "Failed to read request body.",
                    );
                }
            };

            let decoded = body_limit::decode_for_inspection(&parts.headers, &body_bytes, state.max_body_size).await;
            let inspect_slice = decoded.as_deref().unwrap_or(&body_bytes);

            let probe = match serde_json::from_slice::<EdgeInferenceProbe<'_>>(inspect_slice) {
                Ok(probe) => probe,
                Err(_) => {
                    return regional_error(StatusCode::BAD_REQUEST, &path, "invalid_json", None, "Invalid JSON request body.");
                }
            };

            let is_non_realtime_tier = matches!(probe.service_tier.as_deref(), Some("flex" | "background"));
            let is_background = is_responses && probe.background == Some(true);
            let has_previous_response_id = is_responses && probe.previous_response_id.as_ref().is_some_and(|v| !v.is_null());

            if has_previous_response_id && !policy.force_zdr {
                if policy.proxy_to_primary {
                    return proxy_buffered_request(&state, edge, parts, body_bytes).await;
                }
                return regional_error(
                    StatusCode::NOT_IMPLEMENTED,
                    &path,
                    "unsupported_regional_feature",
                    Some("previous_response_id"),
                    "previous_response_id is not supported on this regional endpoint.",
                );
            }

            if is_non_realtime_tier {
                if policy.proxy_to_primary {
                    return proxy_buffered_request(&state, edge, parts, body_bytes).await;
                }
                return regional_error(
                    StatusCode::NOT_IMPLEMENTED,
                    &path,
                    "unsupported_regional_service_tier",
                    Some("service_tier"),
                    "Asynchronous service tiers are not supported on this regional endpoint.",
                );
            }

            if is_background {
                if policy.proxy_to_primary {
                    return proxy_buffered_request(&state, edge, parts, body_bytes).await;
                }
                return regional_error(
                    StatusCode::NOT_IMPLEMENTED,
                    &path,
                    "unsupported_regional_feature",
                    Some("background"),
                    "Background responses are not supported on this regional endpoint.",
                );
            }

            if policy.proxy_to_primary
                && !edge.local_models.is_empty()
                && let Some(model) = probe.model.as_deref()
                && !edge.is_local_model(model)
            {
                debug!(
                    host = incoming_host.as_deref().unwrap_or(""),
                    model = %model,
                    path = %path,
                    "Proxying non-local model request to primary"
                );
                return proxy_buffered_request(&state, edge, parts, body_bytes).await;
            }

            apply_local_host_policy_parts(&mut parts, &policy);
            let local_req = Request::from_parts(parts, Body::from(body_bytes));
            next.run(local_req).await
        }
        EdgeRouteKind::Infrastructure | EdgeRouteKind::LocalCorsPreflight => unreachable!(),
    }
}

fn apply_local_host_policy_extensions(extensions: &mut Extensions, policy: &EdgeHostPolicy) {
    if policy.force_zdr {
        extensions.insert(EdgeForceZdr);
    }
    if policy.self_hosted_only {
        extensions.insert(onwards::ForceSelfHostedOnly);
    }
    if !policy.required_taints.is_empty() || !policy.preferred_taints.is_empty() {
        extensions.insert(EdgeRoutingTaints {
            required_taints: policy.required_taints.clone(),
            preferred_taints: policy.preferred_taints.clone(),
        });
    }
}

fn apply_local_host_policy(request: &mut Request<Body>, policy: &EdgeHostPolicy) {
    apply_local_host_policy_extensions(request.extensions_mut(), policy);
    if policy.force_zdr {
        request
            .headers_mut()
            .insert(HeaderName::from_static(ZDR_MARKER_HEADER), HeaderValue::from_static("1"));
    }
}

fn apply_local_host_policy_parts(parts: &mut axum::http::request::Parts, policy: &EdgeHostPolicy) {
    apply_local_host_policy_extensions(&mut parts.extensions, policy);
    if policy.force_zdr {
        parts
            .headers
            .insert(HeaderName::from_static(ZDR_MARKER_HEADER), HeaderValue::from_static("1"));
    }
}

fn regional_error(status: StatusCode, path: &str, code: &str, param: Option<&str>, message: &str) -> Response {
    let json = if path.ends_with("/messages") {
        serde_json::json!({
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": message,
            }
        })
    } else {
        serde_json::json!({
            "error": {
                "message": message,
                "type": "invalid_request_error",
                "param": param,
                "code": code,
            }
        })
    };
    (status, Json(json)).into_response()
}

pub(crate) fn build_upstream_url(primary_url: &Url, uri: &Uri) -> Result<Url, url::ParseError> {
    let base = primary_url.as_str().trim_end_matches('/');
    let path_and_query = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
    let joined = if path_and_query.starts_with('/') {
        format!("{base}{path_and_query}")
    } else {
        format!("{base}/{path_and_query}")
    };
    Url::parse(&joined)
}

fn connection_header_tokens(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|t| t.trim().to_ascii_lowercase())
        .filter(|t| !t.is_empty())
        .collect()
}

fn is_hop_by_hop(name: &str, connection_tokens: &[String]) -> bool {
    HOP_BY_HOP_HEADERS.contains(&name) || connection_tokens.iter().any(|t| t == name)
}

fn build_upstream_headers(incoming: &HeaderMap, primary_host: Option<&str>, strip_content_length: bool) -> HeaderMap {
    let connection_tokens = connection_header_tokens(incoming);
    let mut out = HeaderMap::with_capacity(incoming.len() + 2);

    for (name, value) in incoming {
        let lower = name.as_str();
        if is_hop_by_hop(lower, &connection_tokens) {
            continue;
        }
        if lower == "host" {
            continue;
        }
        if strip_content_length && lower == "content-length" {
            continue;
        }
        if STRIPPED_INBOUND_PREFIXES.iter().any(|prefix| lower.starts_with(prefix)) {
            continue;
        }
        out.append(name.clone(), value.clone());
    }

    if let Some(host) = primary_host
        && let Ok(val) = HeaderValue::from_str(host)
    {
        out.insert(header::HOST, val);
    }

    out.insert(HeaderName::from_static(PROXY_HOP_HEADER), HeaderValue::from_static("1"));
    out
}

fn copy_upstream_response_headers(src: &reqwest::header::HeaderMap, dst: &mut HeaderMap) {
    let connection_tokens = connection_header_tokens(src);
    for (name, value) in src {
        if is_hop_by_hop(name.as_str(), &connection_tokens) {
            continue;
        }
        dst.append(name.clone(), value.clone());
    }
}

fn declared_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn proxy_body_too_large(path: &str, max_bytes: u64) -> Response {
    body_limit::oversized_body(format!("Request body exceeds the maximum proxied size of {max_bytes} bytes"), path)
}

async fn proxy_streaming_request(state: &EdgeMiddlewareState, edge: &EdgeConfig, request: Request<Body>) -> Response {
    let (parts, body) = request.into_parts();
    let max_bytes = edge.proxy_max_body_bytes;
    if declared_content_length(&parts.headers).is_some_and(|len| len > max_bytes) {
        return proxy_body_too_large(parts.uri.path(), max_bytes);
    }

    if body.size_hint().exact() == Some(0) {
        return proxy_to_primary(state, edge, parts, None, true, None).await;
    }

    let limit_exceeded = Arc::new(AtomicBool::new(false));
    let exceeded_flag = Arc::clone(&limit_exceeded);
    let mut seen: u64 = 0;
    let bounded_stream = body.into_data_stream().map(move |chunk| match chunk {
        Ok(bytes) => {
            seen = seen.saturating_add(bytes.len() as u64);
            if seen > max_bytes {
                exceeded_flag.store(true, Ordering::SeqCst);
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "request body exceeds edge proxy limit",
                ))
            } else {
                Ok(bytes)
            }
        }
        Err(err) => Err(std::io::Error::other(err)),
    });

    let stream_body = reqwest::Body::wrap_stream(bounded_stream);
    proxy_to_primary(state, edge, parts, Some(stream_body), true, Some(limit_exceeded)).await
}

async fn proxy_buffered_request(
    state: &EdgeMiddlewareState,
    edge: &EdgeConfig,
    parts: axum::http::request::Parts,
    body_bytes: Bytes,
) -> Response {
    if (body_bytes.len() as u64) > edge.proxy_max_body_bytes {
        return proxy_body_too_large(parts.uri.path(), edge.proxy_max_body_bytes);
    }
    let req_body = reqwest::Body::from(body_bytes);
    proxy_to_primary(state, edge, parts, Some(req_body), true, None).await
}

async fn proxy_to_primary(
    state: &EdgeMiddlewareState,
    edge: &EdgeConfig,
    parts: axum::http::request::Parts,
    upstream_body: Option<reqwest::Body>,
    strip_content_length: bool,
    limit_exceeded: Option<Arc<AtomicBool>>,
) -> Response {
    let path = parts.uri.path().to_owned();

    if parts.headers.contains_key(PROXY_HOP_HEADER) {
        warn!(path = %path, "Detected edge reverse-proxy loop; refusing request");
        return (
            StatusCode::LOOP_DETECTED,
            Json(serde_json::json!({
                "error": {
                    "message": "Proxy loop detected while forwarding to upstream control plane.",
                    "type": "server_error",
                    "code": "proxy_loop_detected",
                }
            })),
        )
            .into_response();
    }

    let Some(primary_url) = edge.primary_url.as_ref() else {
        warn!(path = %path, "proxy_to_primary requested but edge.primary_url is unset");
        return (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({
                "error": {
                    "message": "Upstream control plane URL is not configured.",
                    "type": "server_error",
                    "code": "upstream_unconfigured",
                }
            })),
        )
            .into_response();
    };

    let target_url = match build_upstream_url(primary_url, &parts.uri) {
        Ok(url) => url,
        Err(error) => {
            warn!(path = %path, error = %error, "Failed to construct upstream primary URL");
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({
                    "error": {
                        "message": "Failed to construct upstream request URL.",
                        "type": "server_error",
                        "code": "upstream_url_invalid",
                    }
                })),
            )
                .into_response();
        }
    };

    let client = match state.client(edge) {
        Ok(c) => c,
        Err(error) => {
            warn!(path = %path, error = %error, "Failed to initialize edge reverse-proxy HTTP client");
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({
                    "error": {
                        "message": "Upstream control plane client unavailable.",
                        "type": "server_error",
                        "code": "upstream_unavailable",
                    }
                })),
            )
                .into_response();
        }
    };

    let headers = build_upstream_headers(&parts.headers, edge.primary_host.as_deref(), strip_content_length);

    let mut req_builder = client.request(parts.method.clone(), target_url).headers(headers);
    if let Some(body) = upstream_body {
        req_builder = req_builder.body(body);
    }
    let upstream_result = req_builder.send().await;

    if limit_exceeded.as_ref().is_some_and(|flag| flag.load(Ordering::SeqCst)) {
        return proxy_body_too_large(&path, edge.proxy_max_body_bytes);
    }

    let upstream_resp = match upstream_result {
        Ok(resp) => resp,
        Err(error) => {
            let status = if error.is_timeout() {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                StatusCode::BAD_GATEWAY
            };
            warn!(
                method = %parts.method,
                path = %path,
                error = %error,
                "Edge reverse-proxy request to primary failed"
            );
            return (
                status,
                Json(serde_json::json!({
                    "error": {
                        "message": "Upstream control plane unavailable.",
                        "type": "server_error",
                        "code": "upstream_unavailable",
                    }
                })),
            )
                .into_response();
        }
    };

    let status = upstream_resp.status();
    let mut builder = Response::builder().status(status);
    if let Some(dst_headers) = builder.headers_mut() {
        copy_upstream_response_headers(upstream_resp.headers(), dst_headers);
    }

    let body_stream = Body::from_stream(upstream_resp.bytes_stream());
    builder.body(body_stream).unwrap_or_else(|_| {
        (
            StatusCode::BAD_GATEWAY,
            Json(serde_json::json!({
                "error": {
                    "message": "Failed to stream upstream response.",
                    "type": "server_error",
                    "code": "upstream_stream_error",
                }
            })),
        )
            .into_response()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_classification_matches_pop_contract() {
        assert_eq!(classify_route(&Method::GET, "/healthz"), EdgeRouteKind::Infrastructure);
        assert_eq!(classify_route(&Method::HEAD, "/healthz"), EdgeRouteKind::Infrastructure);
        assert_eq!(classify_route(&Method::GET, "/internal/metrics"), EdgeRouteKind::Infrastructure);

        assert_eq!(classify_route(&Method::GET, "/ai/v1/models"), EdgeRouteKind::ModelDiscovery);
        assert_eq!(
            classify_route(&Method::GET, "/ai/v1/models/org%2Fmodel"),
            EdgeRouteKind::ModelDiscovery
        );
        assert_eq!(
            classify_route(&Method::OPTIONS, "/ai/v1/chat/completions"),
            EdgeRouteKind::LocalCorsPreflight
        );

        assert_eq!(
            classify_route(&Method::POST, "/ai/v1/chat/completions"),
            EdgeRouteKind::RealtimeInference { is_responses: false }
        );
        assert_eq!(
            classify_route(&Method::POST, "/ai/v1/completions"),
            EdgeRouteKind::RealtimeInference { is_responses: false }
        );
        assert_eq!(
            classify_route(&Method::POST, "/ai/v1/responses"),
            EdgeRouteKind::RealtimeInference { is_responses: true }
        );
        assert_eq!(
            classify_route(&Method::POST, "/ai/v1/messages"),
            EdgeRouteKind::RealtimeInference { is_responses: false }
        );
        assert_eq!(
            classify_route(&Method::POST, "/ai/v1/embeddings"),
            EdgeRouteKind::RealtimeInference { is_responses: false }
        );

        for (method, path) in [
            (Method::GET, "/admin/api/v1/users"),
            (Method::POST, "/admin/api/v1/ai/v1/chat/completions"),
            (Method::POST, "/webhooks/payments"),
            (Method::POST, "/authentication/login"),
            (Method::POST, "/ai/v1/files"),
            (Method::GET, "/ai/v1/files/file-123"),
            (Method::POST, "/ai/v1/batches"),
            (Method::GET, "/ai/v1/batches/batch-123"),
            (Method::GET, "/ai/v1/responses/resp_123"),
            (Method::DELETE, "/ai/v1/responses/resp_123"),
            (Method::GET, "/ai/v1/daemons"),
            (Method::GET, "/ai/openapi.json"),
            (Method::GET, "/"),
        ] {
            assert_eq!(classify_route(&method, path), EdgeRouteKind::NonPop, "{method} {path}");
        }
    }

    #[test]
    fn build_upstream_url_preserves_path_and_query() {
        let primary = Url::parse("https://primary.internal:8443/").unwrap();
        let uri: Uri = "/ai/v1/files?purpose=batch&limit=20".parse().unwrap();
        assert_eq!(
            build_upstream_url(&primary, &uri).unwrap().as_str(),
            "https://primary.internal:8443/ai/v1/files?purpose=batch&limit=20"
        );

        let primary_with_prefix = Url::parse("https://primary.internal/control").unwrap();
        let uri: Uri = "/admin/api/v1/users".parse().unwrap();
        assert_eq!(
            build_upstream_url(&primary_with_prefix, &uri).unwrap().as_str(),
            "https://primary.internal/control/admin/api/v1/users"
        );
    }

    #[test]
    fn build_upstream_headers_uses_configured_primary_host_and_strips_internal_and_hop_headers() {
        let mut incoming = HeaderMap::new();
        incoming.insert(header::HOST, HeaderValue::from_static("evil.example.com"));
        incoming.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer sk-secret"));
        incoming.insert(header::COOKIE, HeaderValue::from_static("dwctl_session=abc"));
        incoming.insert("x-api-key", HeaderValue::from_static("sk-anthropic"));
        incoming.insert(header::CONNECTION, HeaderValue::from_static("keep-alive, x-custom-hop"));
        incoming.insert("keep-alive", HeaderValue::from_static("timeout=5"));
        incoming.insert("x-custom-hop", HeaderValue::from_static("drop-me"));
        incoming.insert(header::TRANSFER_ENCODING, HeaderValue::from_static("chunked"));
        incoming.insert("x-client-header", HeaderValue::from_static("keep-me"));
        incoming.insert("x-doubleword-user", HeaderValue::from_static("spoofed-admin"));
        incoming.insert("x-fusillade-request-id", HeaderValue::from_static("spoofed-id"));
        incoming.insert("x-onwards-response-id", HeaderValue::from_static("spoofed-resp"));
        incoming.insert("x-dynamo-compute-pool", HeaderValue::from_static("spoofed-pool"));
        incoming.insert("x-auth-request-user", HeaderValue::from_static("spoofed-sso"));

        let out_no_host = build_upstream_headers(&incoming, None, true);
        assert!(out_no_host.get(header::HOST).is_none());
        assert_eq!(out_no_host.get(header::AUTHORIZATION).unwrap(), "Bearer sk-secret");
        assert_eq!(out_no_host.get(header::COOKIE).unwrap(), "dwctl_session=abc");
        assert_eq!(out_no_host.get("x-api-key").unwrap(), "sk-anthropic");
        assert_eq!(out_no_host.get("x-client-header").unwrap(), "keep-me");
        assert_eq!(out_no_host.get(PROXY_HOP_HEADER).unwrap(), "1");
        for stripped in [
            "connection",
            "keep-alive",
            "x-custom-hop",
            "transfer-encoding",
            "x-doubleword-user",
            "x-fusillade-request-id",
            "x-onwards-response-id",
            "x-dynamo-compute-pool",
            "x-auth-request-user",
        ] {
            assert!(out_no_host.get(stripped).is_none(), "expected {stripped} to be stripped");
        }

        let out_with_host = build_upstream_headers(&incoming, Some("primary-gateway.example.com"), true);
        assert_eq!(out_with_host.get(header::HOST).unwrap(), "primary-gateway.example.com");
    }

    async fn start_mock_primary() -> (Url, Arc<std::sync::atomic::AtomicUsize>, tokio::task::JoinHandle<()>) {
        use axum::{Router, routing::any};
        use std::sync::atomic::AtomicUsize;
        use tokio::net::TcpListener;

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_for_stream = Arc::clone(&hits);
        let hits_for_fallback = Arc::clone(&hits);

        let app = Router::new()
            .route(
                "/ai/v1/stream-test",
                any(move |req: Request<Body>| {
                    let hits = Arc::clone(&hits_for_stream);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        let host = req
                            .headers()
                            .get(header::HOST)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let stream = futures::stream::iter(vec![
                            Ok::<Bytes, std::io::Error>(Bytes::from(format!("data: {{\"host\":\"{host}\",\"chunk\":1}}\n\n"))),
                            Ok(Bytes::from("data: {\"chunk\":2}\n\n")),
                            Ok(Bytes::from("data: [DONE]\n\n")),
                        ]);
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .body(Body::from_stream(stream))
                            .unwrap()
                    }
                }),
            )
            .fallback(move |req: Request<Body>| {
                let hits = Arc::clone(&hits_for_fallback);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    let method = req.method().to_string();
                    let uri = req.uri().to_string();
                    let host = req
                        .headers()
                        .get(header::HOST)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let auth = req
                        .headers()
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    let cookie = req.headers().get(header::COOKIE).and_then(|v| v.to_str().ok()).map(str::to_string);
                    let headers_map: serde_json::Map<String, serde_json::Value> = req
                        .headers()
                        .iter()
                        .filter_map(|(k, v)| Some((k.as_str().to_string(), serde_json::Value::String(v.to_str().ok()?.to_string()))))
                        .collect();
                    let body_bytes = axum::body::to_bytes(req.into_body(), usize::MAX).await.unwrap();
                    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap_or(serde_json::Value::Null);
                    (
                        StatusCode::OK,
                        Json(serde_json::json!({
                            "origin": "primary",
                            "method": method,
                            "uri": uri,
                            "host": host,
                            "authorization": auth,
                            "cookie": cookie,
                            "headers": headers_map,
                            "body": body_json,
                            "body_len": body_bytes.len(),
                        })),
                    )
                }
            });

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (Url::parse(&format!("http://{addr}")).unwrap(), hits, handle)
    }

    fn build_edge_test_router(edge: EdgeConfig) -> axum::Router {
        use axum::{Router, middleware, routing::any};
        let config = crate::Config {
            edge,
            ..crate::Config::default()
        };
        let state = EdgeMiddlewareState::new(SharedConfig::new(config), 10 * 1024 * 1024);

        let local_handler = any(|req: Request<Body>| async move {
            let path = req.uri().path().to_string();
            let force_zdr = is_force_zdr(req.extensions());
            let zdr_marker = req
                .headers()
                .get(ZDR_MARKER_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let headers_map: serde_json::Map<String, serde_json::Value> = req
                .headers()
                .iter()
                .filter_map(|(k, v)| Some((k.as_str().to_string(), serde_json::Value::String(v.to_str().ok()?.to_string()))))
                .collect();
            let self_hosted_only = req.extensions().get::<onwards::ForceSelfHostedOnly>().is_some();
            let routing_taints = routing_taints(req.extensions()).map(|t| {
                serde_json::json!({
                    "required_taints": t.required_taints,
                    "preferred_taints": t.preferred_taints,
                })
            });
            let body_bytes = axum::body::to_bytes(req.into_body(), usize::MAX).await.unwrap();
            let body_json: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap_or(serde_json::Value::Null);
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "origin": "local",
                    "path": path,
                    "force_zdr": force_zdr,
                    "zdr_marker": zdr_marker,
                    "self_hosted_only": self_hosted_only,
                    "routing_taints": routing_taints,
                    "headers": headers_map,
                    "body": body_json,
                })),
            )
        });

        Router::new()
            .route("/healthz", axum::routing::get(|| async { "OK" }))
            .route("/internal/metrics", axum::routing::get(|| async { "metrics_ok" }))
            .fallback(local_handler)
            .layer(middleware::from_fn_with_state(state, edge_middleware))
    }

    #[tokio::test]
    async fn edge_middleware_proxies_and_enforces_per_host_policy() {
        use axum_test::TestServer;
        use std::collections::HashMap;

        let (primary_url, _hits, primary_handle) = start_mock_primary().await;

        let mut hosts = HashMap::new();
        hosts.insert(
            "api.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: true,
                force_zdr: false,
                self_hosted_only: false,
                ..EdgeHostPolicy::default()
            },
        );
        hosts.insert(
            "api.regional.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: false,
                force_zdr: true,
                self_hosted_only: true,
                ..EdgeHostPolicy::default()
            },
        );
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            primary_host: Some("primary-gateway.example.com".to_string()),
            local_models: vec!["local-model".to_string()],
            hosts,
            ..EdgeConfig::default()
        };

        let server = TestServer::new(build_edge_test_router(edge)).unwrap();

        let resp = server.get("/healthz").add_header("host", "api.example.com").await;
        resp.assert_status_ok();
        assert_eq!(resp.text(), "OK");
        let resp = server.get("/internal/metrics").add_header("host", "api.regional.example.com").await;
        resp.assert_status_ok();
        assert_eq!(resp.text(), "metrics_ok");


        let resp = server
            .get("/ai/v1/files?purpose=batch")
            .add_header("host", "API.EXAMPLE.COM:443")
            .add_header("authorization", "Bearer sk-user")
            .add_header("cookie", "dwctl_session=xyz")
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["origin"], "primary");
        assert_eq!(body["uri"], "/ai/v1/files?purpose=batch");
        assert_eq!(body["host"], "primary-gateway.example.com");
        assert_eq!(body["authorization"], "Bearer sk-user");
        assert_eq!(body["cookie"], "dwctl_session=xyz");

        let resp = server.get("/ai/v1/stream-test").add_header("host", "api.example.com").await;
        resp.assert_status_ok();
        assert!(resp.text().contains("\"host\":\"primary-gateway.example.com\""));
        assert!(resp.text().contains("[DONE]"));

        let resp = server
            .get("/ai/v1/models")
            .add_header("host", "api.example.com")
            .add_header("cookie", "dwctl_session=abc")
            .await;
        resp.assert_status_ok();
        assert_eq!(resp.json::<serde_json::Value>()["origin"], "primary");

        let resp = server
            .get("/ai/v1/models")
            .add_header("host", "api.example.com")
            .add_header("authorization", "Bearer sk-user")
            .await;
        resp.assert_status_ok();
        assert_eq!(resp.json::<serde_json::Value>()["origin"], "local");

        for (path, payload) in [
            (
                "/ai/v1/chat/completions",
                serde_json::json!({"model": "local-model", "service_tier": "flex", "messages": []}),
            ),
            (
                "/ai/v1/responses",
                serde_json::json!({"model": "local-model", "background": true, "input": "hi"}),
            ),
            (
                "/ai/v1/responses",
                serde_json::json!({"model": "local-model", "previous_response_id": "resp_1", "input": "hi"}),
            ),
        ] {
            let resp = server
                .post(path)
                .add_header("host", "api.example.com")
                .add_header("authorization", "Bearer sk-user")
                .json(&payload)
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "primary", "{path} {payload}");
            assert_eq!(v["host"], "primary-gateway.example.com");
        }

        let resp = server
            .post("/ai/v1/chat/completions")
            .add_header("host", "api.example.com")
            .add_header("authorization", "Bearer sk-user")
            .json(&serde_json::json!({"model": "remote-model", "messages": []}))
            .await;
        resp.assert_status_ok();
        assert_eq!(resp.json::<serde_json::Value>()["origin"], "primary");

        let resp = server
            .post("/ai/v1/chat/completions")
            .add_header("host", "api.example.com")
            .add_header("authorization", "Bearer sk-user")
            .json(&serde_json::json!({"model": "local-model", "messages": []}))
            .await;
        resp.assert_status_ok();
        let v: serde_json::Value = resp.json();
        assert_eq!(v["origin"], "local");
        assert_eq!(v["force_zdr"], false);
        assert_eq!(v["self_hosted_only"], false);
        assert!(v["zdr_marker"].is_null());

        let resp = server
            .get("/ai/v1/files")
            .add_header("host", "api.example.com")
            .add_header(PROXY_HOP_HEADER, "1")
            .await;
        resp.assert_status(StatusCode::LOOP_DETECTED);


        for host_hdr in ["api.regional.example.com", "api.regional.example.com."] {
            let resp = server
                .post("/ai/v1/chat/completions")
                .add_header("host", host_hdr)
                .add_header("authorization", "Bearer sk-user")
                .json(&serde_json::json!({"model": "unlisted-model", "messages": []}))
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "local", "host={host_hdr}");
            assert_eq!(v["force_zdr"], true, "host={host_hdr}");
            assert_eq!(v["zdr_marker"], "1", "host={host_hdr}");
            assert_eq!(v["self_hosted_only"], true, "host={host_hdr}");
        }

        for (method, path) in [
            ("GET", "/ai/v1/files"),
            ("POST", "/ai/v1/batches"),
            ("GET", "/ai/v1/responses/resp_1"),
            ("DELETE", "/ai/v1/responses/resp_1"),
            ("GET", "/admin/api/v1/users"),
        ] {
            let req = match method {
                "POST" => server.post(path),
                "DELETE" => server.delete(path),
                _ => server.get(path),
            };
            let resp = req.add_header("host", "api.regional.example.com").await;
            resp.assert_status(StatusCode::NOT_IMPLEMENTED);
            assert_eq!(resp.json::<serde_json::Value>()["error"]["code"], "unsupported_regional_endpoint");
        }

        let resp = server
            .post("/ai/v1/chat/completions")
            .add_header("host", "api.regional.example.com")
            .add_header("authorization", "Bearer sk-user")
            .json(&serde_json::json!({"model": "local-model", "service_tier": "flex", "messages": []}))
            .await;
        resp.assert_status(StatusCode::NOT_IMPLEMENTED);
        assert_eq!(
            resp.json::<serde_json::Value>()["error"]["code"],
            "unsupported_regional_service_tier"
        );

        let resp = server
            .post("/ai/v1/responses")
            .add_header("host", "api.regional.example.com")
            .add_header("authorization", "Bearer sk-user")
            .json(&serde_json::json!({"model": "local-model", "background": true, "input": "hi"}))
            .await;
        resp.assert_status(StatusCode::NOT_IMPLEMENTED);
        assert_eq!(resp.json::<serde_json::Value>()["error"]["code"], "unsupported_regional_feature");

        let resp = server
            .post("/ai/v1/responses")
            .add_header("host", "api.regional.example.com")
            .add_header("authorization", "Bearer sk-user")
            .json(&serde_json::json!({"model": "local-model", "previous_response_id": "resp_1", "input": "hi"}))
            .await;
        resp.assert_status_ok();
        let v: serde_json::Value = resp.json();
        assert_eq!(v["origin"], "local");
        assert_eq!(v["force_zdr"], true);

        primary_handle.abort();
    }

    #[tokio::test]
    async fn edge_middleware_strips_spoofed_internal_headers_on_proxied_and_local_requests() {
        use axum_test::TestServer;
        use std::collections::HashMap;

        let (primary_url, _hits, primary_handle) = start_mock_primary().await;
        let mut hosts = HashMap::new();
        hosts.insert(
            "api.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: true,
                force_zdr: false,
                self_hosted_only: false,
                ..EdgeHostPolicy::default()
            },
        );
        hosts.insert(
            "api.regional.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: false,
                force_zdr: true,
                self_hosted_only: true,
                ..EdgeHostPolicy::default()
            },
        );
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            local_models: vec!["local-model".to_string()],
            hosts,
            ..EdgeConfig::default()
        };
        let server = TestServer::new(build_edge_test_router(edge)).unwrap();

        let spoofed = [
            ("x-doubleword-user", "admin"),
            ("x-doubleword-email", "admin@example.com"),
            ("x-fusillade-request-id", "00000000-0000-0000-0000-000000000001"),
            ("x-fusillade-batch-zdr", "1"),
            ("x-onwards-response-id", "resp_spoofed"),
            ("x-dynamo-compute-pool", "spoofed-pool"),
            ("x-auth-request-user", "spoofed-sso"),
        ];

        let mut req = server.get("/admin/api/v1/users").add_header("host", "api.example.com");
        for (k, v) in spoofed {
            req = req.add_header(k, v);
        }
        let resp = req.await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["origin"], "primary");
        let headers = body["headers"].as_object().unwrap();
        for (k, _) in spoofed {
            assert!(!headers.contains_key(k), "proxied request must strip {k}");
        }

        let mut req = server
            .post("/ai/v1/chat/completions")
            .add_header("host", "api.example.com")
            .add_header("authorization", "Bearer sk-user");
        for (k, v) in spoofed {
            req = req.add_header(k, v);
        }
        let resp = req.json(&serde_json::json!({"model": "local-model", "messages": []})).await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["origin"], "local");
        let headers = body["headers"].as_object().unwrap();
        for (k, _) in spoofed {
            assert!(!headers.contains_key(k), "local non-ZDR request must strip {k}");
        }

        let mut req = server
            .post("/ai/v1/chat/completions")
            .add_header("host", "api.regional.example.com")
            .add_header("authorization", "Bearer sk-user");
        for (k, v) in spoofed {
            req = req.add_header(k, v);
        }
        let resp = req.json(&serde_json::json!({"model": "local-model", "messages": []})).await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["origin"], "local");
        assert_eq!(body["force_zdr"], true);
        assert_eq!(body["zdr_marker"], "1");
        let headers = body["headers"].as_object().unwrap();
        for (k, _) in spoofed {
            if k == ZDR_MARKER_HEADER {
                assert_eq!(headers.get(k).and_then(|v| v.as_str()), Some("1"));
            } else {
                assert!(!headers.contains_key(k), "local ZDR request must strip {k}");
            }
        }

        primary_handle.abort();
    }

    #[tokio::test]
    async fn edge_middleware_never_forwards_untrusted_client_host_when_primary_host_unset() {
        use axum_test::TestServer;

        let (primary_url, _hits, primary_handle) = start_mock_primary().await;
        let expected_authority = format!("{}:{}", primary_url.host_str().unwrap(), primary_url.port().unwrap());
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            primary_host: None,
            default_host_policy: EdgeHostPolicy {
                proxy_to_primary: true,
                force_zdr: false,
                self_hosted_only: false,
                ..EdgeHostPolicy::default()
            },
            ..EdgeConfig::default()
        };
        let server = TestServer::new(build_edge_test_router(edge)).unwrap();

        let resp = server.get("/ai/v1/files").add_header("host", "evil.example.com").await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(body["origin"], "primary");
        assert_eq!(
            body["host"], expected_authority,
            "when primary_host is unset, Host must be derived from primary_url, never client Host"
        );

        primary_handle.abort();
    }

    #[tokio::test]
    async fn edge_middleware_fails_closed_with_400_on_unparseable_or_duplicate_key_bodies() {
        use axum_test::TestServer;
        use std::collections::HashMap;

        let (primary_url, hits, primary_handle) = start_mock_primary().await;
        let mut hosts = HashMap::new();
        hosts.insert(
            "api.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: true,
                force_zdr: false,
                self_hosted_only: false,
                ..EdgeHostPolicy::default()
            },
        );
        hosts.insert(
            "api.regional.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: false,
                force_zdr: true,
                self_hosted_only: true,
                ..EdgeHostPolicy::default()
            },
        );
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            local_models: vec!["local-model".to_string()],
            hosts,
            ..EdgeConfig::default()
        };
        let server = TestServer::new(build_edge_test_router(edge)).unwrap();

        let bad_bodies: &[(&str, &[u8])] = &[
            ("malformed_json", b"{not json"),
            ("invalid_utf8", &[0xff, 0xfe, 0xfd]),
            (
                "duplicate_service_tier",
                br#"{"model":"local-model","service_tier":"auto","service_tier":"flex","messages":[]}"#,
            ),
            (
                "duplicate_model",
                br#"{"model":"local-model","model":"remote-model","messages":[]}"#,
            ),
            ("json_array", br#"[1, 2, 3]"#),
        ];

        for host in ["api.example.com", "api.regional.example.com"] {
            for (label, raw) in bad_bodies {
                let resp = server
                    .post("/ai/v1/chat/completions")
                    .add_header("host", host)
                    .add_header("authorization", "Bearer sk-user")
                    .add_header("content-type", "application/json")
                    .bytes(Bytes::copy_from_slice(raw))
                    .await;
                resp.assert_status(StatusCode::BAD_REQUEST);
                let body: serde_json::Value = resp.json();
                assert_eq!(body["error"]["code"], "invalid_json", "host={host} case={label}");
            }
        }
        assert_eq!(hits.load(Ordering::SeqCst), 0, "unparseable bodies must never be proxied");

        primary_handle.abort();
    }

    #[tokio::test]
    async fn edge_middleware_enforces_proxy_max_body_bytes_on_content_length_and_stream() {
        use std::collections::HashMap;
        use tower::ServiceExt as _;

        let (primary_url, hits, primary_handle) = start_mock_primary().await;
        let mut hosts = HashMap::new();
        hosts.insert(
            "api.example.com".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: true,
                force_zdr: false,
                self_hosted_only: false,
                ..EdgeHostPolicy::default()
            },
        );
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            proxy_max_body_bytes: 64,
            hosts,
            ..EdgeConfig::default()
        };
        let router = build_edge_test_router(edge);

        let req = Request::builder()
            .method(Method::POST)
            .uri("/ai/v1/files")
            .header(header::HOST, "api.example.com")
            .header(header::CONTENT_LENGTH, "100")
            .body(Body::from(vec![b'a'; 100]))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(hits.load(Ordering::SeqCst), 0, "declared oversized body must not dial primary");

        let chunks = futures::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from(vec![b'x'; 40])),
            Ok(Bytes::from(vec![b'y'; 40])),
        ]);
        let req = Request::builder()
            .method(Method::POST)
            .uri("/ai/v1/files")
            .header(header::HOST, "api.example.com")
            .body(Body::from_stream(chunks))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

        let req = Request::builder()
            .method(Method::POST)
            .uri("/ai/v1/files")
            .header(header::HOST, "api.example.com")
            .body(Body::from(vec![b'z'; 32]))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["origin"], "primary");
        assert_eq!(body["body_len"], 32);

        primary_handle.abort();
    }

    #[tokio::test]
    async fn edge_middleware_propagates_host_routing_taints_across_all_inference_endpoints() {
        use axum_test::TestServer;
        use std::collections::HashMap;

        let (primary_url, _hits, primary_handle) = start_mock_primary().await;
        let mut hosts = HashMap::new();
        hosts.insert(
            "api.doubleword.ai".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: true,
                preferred_taints: BTreeMap::from([("region=us".to_string(), 0.5)]),
                ..EdgeHostPolicy::default()
            },
        );
        hosts.insert(
            "api.us.doubleword.ai".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: false,
                force_zdr: true,
                self_hosted_only: true,
                required_taints: vec!["region=us".to_string(), "plane=us".to_string()],
                ..EdgeHostPolicy::default()
            },
        );
        hosts.insert(
            "api.plain.doubleword.ai".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: false,
                ..EdgeHostPolicy::default()
            },
        );
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            local_models: vec![],
            hosts,
            ..EdgeConfig::default()
        };
        let server = TestServer::new(build_edge_test_router(edge)).unwrap();

        let inference_requests = [
            (
                "/ai/v1/chat/completions",
                serde_json::json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]}),
            ),
            ("/ai/v1/completions", serde_json::json!({"model": "m", "prompt": "hi"})),
            ("/ai/v1/responses", serde_json::json!({"model": "m", "input": "hi"})),
            (
                "/ai/v1/messages",
                serde_json::json!({"model": "m", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]}),
            ),
            ("/ai/v1/embeddings", serde_json::json!({"model": "m", "input": "hi"})),
        ];

        for (path, payload) in &inference_requests {
            let resp = server
                .post(path)
                .add_header("host", "api.doubleword.ai")
                .add_header("authorization", "Bearer sk-user")
                .json(payload)
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "local", "path={path}");
            assert_eq!(
                v["routing_taints"],
                serde_json::json!({"required_taints": [], "preferred_taints": {"region=us": 0.5}}),
                "path={path}"
            );

            let resp = server
                .post(path)
                .add_header("host", "api.us.doubleword.ai")
                .add_header("x-api-key", "sk-user")
                .json(payload)
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "local", "path={path}");
            assert_eq!(
                v["routing_taints"],
                serde_json::json!({"required_taints": ["region=us", "plane=us"], "preferred_taints": {}}),
                "path={path}"
            );

            let resp = server
                .post(path)
                .add_header("host", "api.plain.doubleword.ai")
                .add_header("authorization", "Bearer sk-user")
                .json(payload)
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "local", "path={path}");
            assert!(v["routing_taints"].is_null(), "path={path}");
        }

        let resp = server
            .get("/ai/v1/models")
            .add_header("host", "api.us.doubleword.ai")
            .add_header("authorization", "Bearer sk-user")
            .await;
        resp.assert_status_ok();
        let v: serde_json::Value = resp.json();
        assert_eq!(v["origin"], "local");
        assert_eq!(
            v["routing_taints"],
            serde_json::json!({"required_taints": ["region=us", "plane=us"], "preferred_taints": {}})
        );

        primary_handle.abort();
    }

    #[tokio::test]
    async fn edge_middleware_empty_local_models_serves_all_realtime_locally_while_proxying_non_pop_and_async() {
        use axum_test::TestServer;
        use std::collections::HashMap;

        let (primary_url, _hits, primary_handle) = start_mock_primary().await;
        let mut hosts = HashMap::new();
        hosts.insert(
            "api.doubleword.ai".to_string(),
            EdgeHostPolicy {
                proxy_to_primary: true,
                preferred_taints: BTreeMap::from([("region=us".to_string(), 0.5)]),
                ..EdgeHostPolicy::default()
            },
        );
        let edge = EdgeConfig {
            enabled: true,
            primary_url: Some(primary_url),
            primary_host: Some("primary.doubleword.internal".to_string()),
            local_models: vec![],
            hosts,
            ..EdgeConfig::default()
        };
        let server = TestServer::new(build_edge_test_router(edge)).unwrap();

        for model in ["qwen-3-30b", "deepseek-v3", "arbitrary/unlisted-model"] {
            let resp = server
                .post("/ai/v1/chat/completions")
                .add_header("host", "api.doubleword.ai")
                .add_header("authorization", "Bearer sk-user")
                .json(&serde_json::json!({"model": model, "messages": [{"role": "user", "content": "hi"}]}))
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "local", "model={model}");
            assert_eq!(
                v["routing_taints"],
                serde_json::json!({"required_taints": [], "preferred_taints": {"region=us": 0.5}}),
                "model={model}"
            );
        }

        for (method, path) in [
            ("POST", "/ai/v1/batches"),
            ("GET", "/ai/v1/batches/batch_123"),
            ("POST", "/ai/v1/files"),
            ("GET", "/ai/v1/files/file_123"),
            ("GET", "/ai/v1/responses/resp_123"),
            ("GET", "/admin/api/v1/users"),
        ] {
            let req = if method == "POST" { server.post(path) } else { server.get(path) };
            let resp = req
                .add_header("host", "api.doubleword.ai")
                .add_header("authorization", "Bearer sk-user")
                .await;
            resp.assert_status_ok();
            let v: serde_json::Value = resp.json();
            assert_eq!(v["origin"], "primary", "{method} {path}");
            assert_eq!(v["host"], "primary.doubleword.internal");
        }

        let resp = server
            .post("/ai/v1/chat/completions")
            .add_header("host", "api.doubleword.ai")
            .add_header("cookie", "dwctl_session=abc")
            .json(&serde_json::json!({"model": "any-model", "messages": []}))
            .await;
        resp.assert_status_ok();
        assert_eq!(resp.json::<serde_json::Value>()["origin"], "primary");

        for (path, payload) in [
            (
                "/ai/v1/chat/completions",
                serde_json::json!({"model": "any-model", "service_tier": "flex", "messages": []}),
            ),
            (
                "/ai/v1/responses",
                serde_json::json!({"model": "any-model", "service_tier": "background", "background": true, "input": "hi"}),
            ),
            (
                "/ai/v1/responses",
                serde_json::json!({"model": "any-model", "background": true, "input": "hi"}),
            ),
            (
                "/ai/v1/responses",
                serde_json::json!({"model": "any-model", "previous_response_id": "resp_1", "input": "hi"}),
            ),
        ] {
            let resp = server
                .post(path)
                .add_header("host", "api.doubleword.ai")
                .add_header("authorization", "Bearer sk-user")
                .json(&payload)
                .await;
            resp.assert_status_ok();
            assert_eq!(resp.json::<serde_json::Value>()["origin"], "primary", "{path} {payload}");
        }

        primary_handle.abort();
    }
}
