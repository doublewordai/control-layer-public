
use std::{
    borrow::Cow,
    fmt,
    io::{self, Read as _},
    time::Duration,
};

use axum::{
    body::{Body, Bytes, to_bytes},
    extract::State,
    http::{
        HeaderMap, Method, Request, StatusCode,
        header::{CACHE_CONTROL, CONTENT_ENCODING, CONTENT_TYPE},
    },
    middleware::Next,
    response::Response,
};
use futures::StreamExt as _;
use serde::{Deserialize, Deserializer, de};
use tracing::Instrument as _;

use super::{latency::PreOnwardsTiming, rejections};
use crate::{config::OnwardsConfig, telemetry};

pub(crate) const KEEPALIVE_ENGAGED_TOTAL: &str = "dwctl_non_streaming_keepalive_engaged_total";

pub(crate) const KEEPALIVE_LATE_ERROR_TOTAL: &str = "dwctl_non_streaming_keepalive_late_error_total";

const KEEPALIVE_BYTE: &[u8] = b" ";

const MAX_LATE_NON_JSON_ERROR_BYTES: usize = 64 * 1024;

pub(crate) fn describe_keepalive_metrics() {
    metrics::describe_counter!(
        KEEPALIVE_ENGAGED_TOTAL,
        "Non-streaming inference requests where leading-whitespace keep-alive engaged"
    );
    metrics::describe_counter!(
        KEEPALIVE_LATE_ERROR_TOTAL,
        "Non-streaming keep-alive requests that received a non-2xx inner response after committing HTTP 200"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NonStreamingKeepaliveConfig {
    pub after: Duration,
    pub interval: Duration,
}

impl NonStreamingKeepaliveConfig {
    pub fn from_onwards_config(cfg: &OnwardsConfig) -> Option<Self> {
        let after_secs = cfg.non_streaming_keepalive_after_secs.filter(|&secs| secs > 0)?;
        let interval_secs = cfg.non_streaming_keepalive_interval_secs.max(1);
        Some(Self {
            after: Duration::from_secs(after_secs),
            interval: Duration::from_secs(interval_secs),
        })
    }
}

fn eligible_endpoint(path: &str) -> Option<&'static str> {
    if path.ends_with("/chat/completions") {
        Some("/chat/completions")
    } else if path.ends_with("/completions") {
        Some("/completions")
    } else if path.ends_with("/responses") {
        Some("/responses")
    } else if path.ends_with("/messages") {
        Some("/messages")
    } else {
        None
    }
}

#[derive(Deserialize)]
struct KeepaliveProbe<'a> {
    #[serde(default, deserialize_with = "deserialize_optional_bool")]
    stream: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_bool")]
    background: Option<bool>,
    #[serde(default, borrow, deserialize_with = "deserialize_optional_str")]
    service_tier: Option<Cow<'a, str>>,
}

fn deserialize_optional_bool<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalBoolVisitor;

    impl<'de> de::Visitor<'de> for OptionalBoolVisitor {
        type Value = Option<bool>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("any JSON value")
        }

        fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            while map.next_entry::<de::IgnoredAny, de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(OptionalBoolVisitor)
}

fn deserialize_optional_str<'de, D>(deserializer: D) -> Result<Option<Cow<'de, str>>, D::Error>
where
    D: Deserializer<'de>,
{
    struct OptionalStrVisitor;

    impl<'de> de::Visitor<'de> for OptionalStrVisitor {
        type Value = Option<Cow<'de, str>>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("any JSON value")
        }

        fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
            Ok(Some(Cow::Borrowed(v)))
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(Cow::Owned(v.to_owned())))
        }

        fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(Cow::Owned(v)))
        }

        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            while map.next_entry::<de::IgnoredAny, de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(OptionalStrVisitor)
}

fn is_eligible_body(body: &[u8]) -> bool {
    let Ok(probe) = serde_json::from_slice::<KeepaliveProbe<'_>>(body) else {
        return false;
    };
    if probe.stream == Some(true) {
        return false;
    }
    if probe.background == Some(true) {
        return false;
    }
    if probe.service_tier.as_deref() == Some("background") {
        return false;
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResponseEncoding {
    Gzip,
    Brotli,
    Zstd,
}

impl ResponseEncoding {
    fn as_str(self) -> &'static str {
        match self {
            Self::Gzip => "gzip",
            Self::Brotli => "br",
            Self::Zstd => "zstd",
        }
    }
}

fn response_content_encoding(headers: &HeaderMap) -> Option<ResponseEncoding> {
    let value = headers.get(CONTENT_ENCODING)?.to_str().ok()?.trim();
    if value.eq_ignore_ascii_case("gzip") {
        Some(ResponseEncoding::Gzip)
    } else if value.eq_ignore_ascii_case("br") || value.eq_ignore_ascii_case("brotli") {
        Some(ResponseEncoding::Brotli)
    } else if value.eq_ignore_ascii_case("zstd") {
        Some(ResponseEncoding::Zstd)
    } else {
        None
    }
}

fn decompress_response_body(encoding: ResponseEncoding, bytes: &[u8]) -> io::Result<Bytes> {
    let mut out = Vec::new();
    match encoding {
        ResponseEncoding::Gzip => {
            flate2::read::GzDecoder::new(bytes).read_to_end(&mut out)?;
        }
        ResponseEncoding::Brotli => {
            brotli::Decompressor::new(bytes, 4096).read_to_end(&mut out)?;
        }
        ResponseEncoding::Zstd => {
            zstd::stream::read::Decoder::new(bytes)?.read_to_end(&mut out)?;
        }
    }
    Ok(Bytes::from(out))
}

fn content_type_is_json(headers: &HeaderMap) -> bool {
    headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(|ct| {
        let mime = ct.split(';').next().unwrap_or("").trim();
        mime.eq_ignore_ascii_case("application/json") || mime.to_ascii_lowercase().ends_with("+json")
    })
}

fn content_type_is_sse(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.split(';').next().unwrap_or("").trim().eq_ignore_ascii_case("text/event-stream"))
}

fn fallback_error_json(endpoint: &str, status: StatusCode) -> Vec<u8> {
    let code = status.as_u16();
    let message = format!("Upstream request failed with HTTP {code}");
    let body = if endpoint == "/messages" {
        serde_json::json!({
            "type": "error",
            "error": {
                "type": "api_error",
                "message": message,
            }
        })
    } else {
        serde_json::json!({
            "error": {
                "message": message,
                "type": "server_error",
                "code": code,
            }
        })
    };
    serde_json::to_vec(&body).expect("static JSON error serialization cannot fail")
}

pub async fn non_streaming_keepalive_middleware(
    State(config): State<NonStreamingKeepaliveConfig>,
    req: Request<Body>,
    next: Next,
) -> Response {
    if req.method() != Method::POST {
        return next.run(req).await;
    }
    let Some(endpoint) = eligible_endpoint(req.uri().path()) else {
        return next.run(req).await;
    };

    if req.headers().contains_key("x-fusillade-request-id") || req.headers().contains_key(rejections::DISPATCHED_HEADER) {
        return next.run(req).await;
    }

    let (mut parts, body) = req.into_parts();
    let entered_at = PreOnwardsTiming::enter(&mut parts.extensions);
    let read_start = tokio::time::Instant::now();
    let body_bytes = match to_bytes(body, usize::MAX).await {
        Ok(bytes) => bytes,
        Err(e) => {
            tracing::error!(error = %e, "Failed to read request body in non-streaming keep-alive middleware");
            let response = Response::builder().status(StatusCode::BAD_REQUEST).body(Body::empty()).unwrap();
            return rejections::refuse(&parts, response, "body_read_failed", None, None);
        }
    };
    PreOnwardsTiming::record_body_read_if_unset(&mut parts.extensions, entered_at, read_start.elapsed());

    let eligible = is_eligible_body(&body_bytes);
    let root_span = telemetry::RequestSpan::of(Some(&parts.extensions));
    let req = Request::from_parts(parts, Body::from(body_bytes));

    if !eligible {
        return next.run(req).await;
    }

    let interval_dur = if config.interval.is_zero() {
        Duration::from_secs(1)
    } else {
        config.interval
    };

    let mut inner_fut = Box::pin(next.run(req).instrument(tracing::Span::current()));
    let sleep = tokio::time::sleep(config.after);
    tokio::pin!(sleep);

    let fast_response = tokio::select! {
        biased;
        response = &mut inner_fut => Some(response),
        _ = &mut sleep => None,
    };

    if let Some(response) = fast_response {
        return response;
    }

    metrics::counter!(KEEPALIVE_ENGAGED_TOTAL, "endpoint" => endpoint).increment(1);
    tracing::debug!(
        parent: &root_span,
        endpoint,
        after_ms = config.after.as_millis() as u64,
        interval_ms = interval_dur.as_millis() as u64,
        "Engaging leading-whitespace keep-alive on slow non-streaming inference response"
    );

    let stream = async_stream::stream! {
        yield Ok::<Bytes, axum::Error>(Bytes::from_static(KEEPALIVE_BYTE));

        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval_dur, interval_dur);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let inner_response = loop {
            tokio::select! {
                biased;
                response = &mut inner_fut => break response,
                _ = tick.tick() => {
                    yield Ok::<Bytes, axum::Error>(Bytes::from_static(KEEPALIVE_BYTE));
                }
            }
        };

        let inner_status = inner_response.status();
        if !inner_status.is_success() {
            metrics::counter!(
                KEEPALIVE_LATE_ERROR_TOTAL,
                "endpoint" => endpoint,
                "status" => inner_status.as_str().to_string(),
            )
            .increment(1);
            tracing::warn!(
                parent: &root_span,
                endpoint,
                inner_status = inner_status.as_u16(),
                "Non-streaming keep-alive received late non-2xx inner response after committing HTTP 200"
            );
        }

        if content_type_is_sse(inner_response.headers()) {
            tracing::warn!(
                parent: &root_span,
                endpoint,
                "Non-streaming keep-alive unexpectedly received text/event-stream inner response"
            );
        }

        telemetry::record_ai_response_attributes(&inner_response, &root_span, inner_status.as_u16());

        let (inner_parts, inner_body) = inner_response.into_parts();

        if let Some(encoding) = response_content_encoding(&inner_parts.headers) {
            match to_bytes(inner_body, usize::MAX).await {
                Ok(compressed) => match decompress_response_body(encoding, &compressed) {
                    Ok(plain) => {
                        if !plain.is_empty() {
                            yield Ok(plain);
                        } else if !inner_status.is_success() {
                            yield Ok(Bytes::from(fallback_error_json(endpoint, inner_status)));
                        }
                    }
                    Err(e) => {
                        tracing::error!(
                            parent: &root_span,
                            error = %e,
                            encoding = encoding.as_str(),
                            "Failed to decompress inner response body during non-streaming keep-alive"
                        );
                        yield Err(axum::Error::new(e));
                    }
                },
                Err(e) => {
                    yield Err(e);
                }
            }
            return;
        }

        if !inner_status.is_success() && !content_type_is_json(&inner_parts.headers) {
            match to_bytes(inner_body, MAX_LATE_NON_JSON_ERROR_BYTES).await {
                Ok(bytes) if !bytes.is_empty() && serde_json::from_slice::<de::IgnoredAny>(&bytes).is_ok() => {
                    yield Ok(bytes);
                }
                Ok(_) | Err(_) => {
                    yield Ok(Bytes::from(fallback_error_json(endpoint, inner_status)));
                }
            }
            return;
        }

        let mut data_stream = inner_body.into_data_stream();
        let mut emitted_any = false;
        while let Some(chunk) = data_stream.next().await {
            match chunk {
                Ok(bytes) => {
                    if !bytes.is_empty() {
                        emitted_any = true;
                        yield Ok(bytes);
                    }
                }
                Err(e) => {
                    yield Err(e);
                    return;
                }
            }
        }

        if !emitted_any && !inner_status.is_success() {
            yield Ok(Bytes::from(fallback_error_json(endpoint, inner_status)));
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "application/json")
        .header(CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(stream))
        .expect("keep-alive response headers are valid")
}

#[cfg(test)]
mod tests {
    use std::{
        io::Write as _,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use axum::{
        Router,
        body::{Body, Bytes},
        http::{
            HeaderValue, Method, Request, StatusCode,
            header::{CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE},
        },
        middleware,
        response::Response,
        routing::{get, post},
    };
    use flate2::{Compression, write::GzEncoder};
    use http_body_util::BodyExt as _;
    use metrics_exporter_prometheus::PrometheusBuilder;
    use serde_json::{Value, json};
    use tokio::sync::Notify;
    use tower::ServiceExt as _;

    use super::*;
    use crate::inference::body_limit::limit_inference_body;

    fn paused_metered<F: std::future::Future<Output = ()>>(test: F) -> String {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            describe_keepalive_metrics();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(test);
        });
        handle.render()
    }

    fn metric_value(rendered: &str, name: &str, labels: &[(&str, &str)]) -> Option<u64> {
        for line in rendered.lines() {
            if line.starts_with('#') || !line.starts_with(name) {
                continue;
            }
            let all_match = labels.iter().all(|(k, v)| line.contains(&format!(r#"{k}="{v}""#)));
            if all_match {
                return line.split_whitespace().last()?.parse::<u64>().ok();
            }
        }
        None
    }

    fn json_post(path: &str, body: Value) -> Request<Body> {
        let bytes = serde_json::to_vec(&body).unwrap();
        Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(CONTENT_TYPE, "application/json")
            .header(CONTENT_LENGTH, bytes.len())
            .body(Body::from(bytes))
            .unwrap()
    }

    #[test]
    fn fast_non_streaming_request_passes_through_untouched() {
        let rendered = paused_metered(async {
            let payload = br#"{"id":"chatcmpl-fast","choices":[{"message":{"content":"hi"}}]}"#;
            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(move || async move {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .header(CONTENT_LENGTH, payload.len())
                            .header("x-custom-header", "preserved")
                            .body(Body::from(&payload[..]))
                            .unwrap()
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let response = app
                .oneshot(json_post("/chat/completions", json!({"model": "m", "messages": []})))
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().get("x-custom-header").and_then(|v| v.to_str().ok()),
                Some("preserved")
            );
            assert_eq!(
                response.headers().get(CONTENT_LENGTH).and_then(|v| v.to_str().ok()),
                Some(payload.len().to_string()).as_deref()
            );
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&body[..], payload, "fast response must have zero leading keepalive bytes");
        });

        assert_eq!(metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[]), None);
        assert_eq!(metric_value(&rendered, KEEPALIVE_LATE_ERROR_TOTAL, &[]), None);
    }

    #[test]
    fn slow_non_streaming_request_emits_keepalive_bytes_then_valid_json() {
        let rendered = paused_metered(async {
            let expected = json!({"id": "chatcmpl-slow", "choices": [{"message": {"content": "done"}}]});
            let expected_bytes = serde_json::to_vec(&expected).unwrap();

            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(move || {
                        let expected_bytes = expected_bytes.clone();
                        async move {
                            tokio::time::sleep(Duration::from_secs(135)).await;
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .header(CONTENT_LENGTH, expected_bytes.len())
                                .body(Body::from(expected_bytes))
                                .unwrap()
                        }
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let start = tokio::time::Instant::now();
            let response = app
                .oneshot(json_post("/chat/completions", json!({"model": "m", "messages": []})))
                .await
                .unwrap();

            assert_eq!(start.elapsed(), Duration::from_secs(60));
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            assert!(
                response.headers().get(CONTENT_LENGTH).is_none(),
                "keepalive stream must omit Content-Length for chunked delivery"
            );

            let mut stream = response.into_body().into_data_stream();
            let mut chunks: Vec<(Duration, Bytes)> = Vec::new();
            while let Some(chunk) = stream.next().await {
                chunks.push((start.elapsed(), chunk.unwrap()));
            }

            assert_eq!(chunks.len(), 4, "chunks: {chunks:?}");
            assert_eq!(chunks[0], (Duration::from_secs(60), Bytes::from_static(b" ")));
            assert_eq!(chunks[1], (Duration::from_secs(90), Bytes::from_static(b" ")));
            assert_eq!(chunks[2], (Duration::from_secs(120), Bytes::from_static(b" ")));
            assert_eq!(chunks[3].0, Duration::from_secs(135));

            let mut full = Vec::new();
            for (_, chunk) in &chunks {
                full.extend_from_slice(chunk);
            }
            assert!(full.starts_with(b"   {"));
            let parsed: Value = serde_json::from_slice(&full).expect("leading spaces + JSON must parse cleanly");
            assert_eq!(parsed, expected);
        });

        assert_eq!(
            metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[("endpoint", "/chat/completions")]),
            Some(1)
        );
        assert_eq!(metric_value(&rendered, KEEPALIVE_LATE_ERROR_TOTAL, &[]), None);
    }

    #[test]
    fn slow_non_streaming_works_across_all_eligible_endpoints() {
        let rendered = paused_metered(async {
            for path in ["/chat/completions", "/completions", "/responses", "/messages"] {
                let app = Router::new()
                    .route(
                        path,
                        post(|| async {
                            tokio::time::sleep(Duration::from_secs(70)).await;
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Body::from(r#"{"ok":true}"#))
                                .unwrap()
                        }),
                    )
                    .layer(middleware::from_fn_with_state(
                        NonStreamingKeepaliveConfig {
                            after: Duration::from_secs(60),
                            interval: Duration::from_secs(30),
                        },
                        non_streaming_keepalive_middleware,
                    ));

                let response = app.oneshot(json_post(path, json!({"model": "m", "stream": false}))).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK, "path {path}");
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                assert!(bytes.starts_with(b" {"), "expected keepalive space on {path}, got {bytes:?}");
                let parsed: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(parsed, json!({"ok": true}));
            }
        });

        for endpoint in ["/chat/completions", "/completions", "/responses", "/messages"] {
            assert_eq!(
                metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[("endpoint", endpoint)]),
                Some(1),
                "missing engaged metric for {endpoint}"
            );
        }
    }

    #[test]
    fn slow_non_streaming_late_5xx_json_error_delivers_valid_json_and_increments_metric() {
        let rendered = paused_metered(async {
            let err_payload = json!({
                "error": {
                    "message": "Upstream timed out",
                    "type": "server_error",
                    "code": 503
                }
            });
            let err_bytes = serde_json::to_vec(&err_payload).unwrap();

            let app = Router::new()
                .route(
                    "/responses",
                    post(move || {
                        let err_bytes = err_bytes.clone();
                        async move {
                            tokio::time::sleep(Duration::from_secs(95)).await;
                            Response::builder()
                                .status(StatusCode::SERVICE_UNAVAILABLE)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Body::from(err_bytes))
                                .unwrap()
                        }
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let response = app
                .oneshot(json_post("/responses", json!({"model": "m", "input": "hi"})))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert!(bytes.starts_with(b"  {"), "expected 2 leading spaces (60s, 90s), got {bytes:?}");
            let parsed: Value = serde_json::from_slice(&bytes).expect("late 5xx JSON error must parse cleanly");
            assert_eq!(parsed, err_payload);
        });

        assert_eq!(
            metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[("endpoint", "/responses")]),
            Some(1)
        );
        assert_eq!(
            metric_value(
                &rendered,
                KEEPALIVE_LATE_ERROR_TOTAL,
                &[("endpoint", "/responses"), ("status", "503")]
            ),
            Some(1)
        );
    }

    #[test]
    fn slow_non_streaming_late_5xx_empty_or_plaintext_body_synthesizes_valid_json() {
        let rendered = paused_metered(async {
            for (path, body, ct) in [
                ("/chat/completions", "", "application/json"),
                ("/messages", "504 Gateway Timeout", "text/plain"),
            ] {
                let app = Router::new()
                    .route(
                        path,
                        post(move || async move {
                            tokio::time::sleep(Duration::from_secs(65)).await;
                            Response::builder()
                                .status(StatusCode::GATEWAY_TIMEOUT)
                                .header(CONTENT_TYPE, ct)
                                .body(Body::from(body))
                                .unwrap()
                        }),
                    )
                    .layer(middleware::from_fn_with_state(
                        NonStreamingKeepaliveConfig {
                            after: Duration::from_secs(60),
                            interval: Duration::from_secs(30),
                        },
                        non_streaming_keepalive_middleware,
                    ));

                let response = app.oneshot(json_post(path, json!({"model": "m"}))).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                let parsed: Value = serde_json::from_slice(&bytes).expect("fallback error must be valid JSON");
                if path == "/messages" {
                    assert_eq!(parsed["type"], "error");
                    assert_eq!(parsed["error"]["type"], "api_error");
                } else {
                    assert_eq!(parsed["error"]["code"], 504);
                }
            }
        });

        assert_eq!(
            metric_value(
                &rendered,
                KEEPALIVE_LATE_ERROR_TOTAL,
                &[("endpoint", "/chat/completions"), ("status", "504")]
            ),
            Some(1)
        );
        assert_eq!(
            metric_value(
                &rendered,
                KEEPALIVE_LATE_ERROR_TOTAL,
                &[("endpoint", "/messages"), ("status", "504")]
            ),
            Some(1)
        );
    }

    #[test]
    fn fast_4xx_and_5xx_errors_preserve_exact_status_and_body() {
        let rendered = paused_metered(async {
            for status in [StatusCode::BAD_REQUEST, StatusCode::TOO_MANY_REQUESTS, StatusCode::BAD_GATEWAY] {
                let body_str = format!(r#"{{"error":{{"code":{}}}}}"#, status.as_u16());
                let body_for_handler = body_str.clone();
                let app = Router::new()
                    .route(
                        "/chat/completions",
                        post(move || {
                            let body_for_handler = body_for_handler.clone();
                            async move {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                Response::builder()
                                    .status(status)
                                    .header(CONTENT_TYPE, "application/json")
                                    .header("retry-after", "10")
                                    .body(Body::from(body_for_handler))
                                    .unwrap()
                            }
                        }),
                    )
                    .layer(middleware::from_fn_with_state(
                        NonStreamingKeepaliveConfig {
                            after: Duration::from_secs(60),
                            interval: Duration::from_secs(30),
                        },
                        non_streaming_keepalive_middleware,
                    ));

                let response = app
                    .oneshot(json_post("/chat/completions", json!({"model": "m", "messages": []})))
                    .await
                    .unwrap();
                assert_eq!(response.status(), status);
                assert_eq!(response.headers().get("retry-after").and_then(|v| v.to_str().ok()), Some("10"));
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                assert_eq!(&bytes[..], body_str.as_bytes());
            }
        });

        assert_eq!(metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[]), None);
        assert_eq!(metric_value(&rendered, KEEPALIVE_LATE_ERROR_TOTAL, &[]), None);
    }

    #[test]
    fn streaming_and_non_eligible_requests_are_bypassed_completely() {
        let rendered = paused_metered(async {
            let sse_body = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n";

            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(move || async move {
                        tokio::time::sleep(Duration::from_secs(120)).await;
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "text/event-stream")
                            .body(Body::from(sse_body))
                            .unwrap()
                    }),
                )
                .route(
                    "/responses",
                    post(|| async {
                        tokio::time::sleep(Duration::from_secs(120)).await;
                        Response::builder()
                            .status(StatusCode::ACCEPTED)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(r#"{"status":"queued"}"#))
                            .unwrap()
                    }),
                )
                .route(
                    "/embeddings",
                    post(|| async {
                        tokio::time::sleep(Duration::from_secs(120)).await;
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(r#"{"data":[]}"#))
                            .unwrap()
                    }),
                )
                .route(
                    "/models",
                    get(|| async {
                        tokio::time::sleep(Duration::from_secs(120)).await;
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(r#"{"data":[]}"#))
                            .unwrap()
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let resp = app
                .clone()
                .oneshot(json_post("/chat/completions", json!({"model": "m", "stream": true})))
                .await
                .unwrap();
            assert_eq!(
                resp.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                Some("text/event-stream")
            );
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&bytes[..], sse_body.as_bytes());

            let resp = app
                .clone()
                .oneshot(json_post(
                    "/chat/completions",
                    json!({"model": "m", "service_tier": "flex", "stream": true}),
                ))
                .await
                .unwrap();
            assert_eq!(
                resp.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                Some("text/event-stream")
            );

            let resp = app
                .clone()
                .oneshot(json_post("/responses", json!({"model": "m", "background": true})))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::ACCEPTED);
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&bytes[..], br#"{"status":"queued"}"#);

            let resp = app
                .clone()
                .oneshot(json_post("/responses", json!({"model": "m", "service_tier": "background"})))
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::ACCEPTED);

            let mut daemon_req = json_post("/responses", json!({"model": "m"}));
            daemon_req.headers_mut().insert(
                "x-fusillade-request-id",
                HeaderValue::from_static("00000000-0000-0000-0000-000000000001"),
            );
            let resp = app.clone().oneshot(daemon_req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::ACCEPTED);

            let resp = app
                .clone()
                .oneshot(json_post("/embeddings", json!({"model": "m", "input": "hi"})))
                .await
                .unwrap();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&bytes[..], br#"{"data":[]}"#);

            let resp = app
                .oneshot(Request::builder().method(Method::GET).uri("/models").body(Body::empty()).unwrap())
                .await
                .unwrap();
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&bytes[..], br#"{"data":[]}"#);
        });

        assert_eq!(metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[]), None);
    }

    #[test]
    fn nested_stream_true_inside_messages_does_not_bypass_keepalive() {
        let rendered = paused_metered(async {
            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(|| async {
                        tokio::time::sleep(Duration::from_secs(70)).await;
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(r#"{"ok":true}"#))
                            .unwrap()
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let body = json!({
                "model": "m",
                "messages": [{"role": "user", "content": r#"{"stream": true}"#}]
            });
            let response = app.oneshot(json_post("/chat/completions", body)).await.unwrap();
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert!(bytes.starts_with(b" {"));
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), json!({"ok": true}));
        });

        assert_eq!(
            metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[("endpoint", "/chat/completions")]),
            Some(1)
        );
    }

    #[test]
    fn blocking_non_streaming_flex_is_protected_and_malformed_json_is_bypassed() {
        let rendered = paused_metered(async {
            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(|body: Bytes| async move {
                        tokio::time::sleep(Duration::from_secs(70)).await;
                        if serde_json::from_slice::<Value>(&body).is_err() {
                            return Response::builder()
                                .status(StatusCode::BAD_REQUEST)
                                .header(CONTENT_TYPE, "application/json")
                                .body(Body::from(r#"{"error":{"message":"invalid json"}}"#))
                                .unwrap();
                        }
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(r#"{"ok":true}"#))
                            .unwrap()
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let flex_resp = app
                .clone()
                .oneshot(json_post(
                    "/chat/completions",
                    json!({"model": "m", "service_tier": "flex", "messages": []}),
                ))
                .await
                .unwrap();
            assert_eq!(flex_resp.status(), StatusCode::OK);
            let bytes = flex_resp.into_body().collect().await.unwrap().to_bytes();
            assert!(bytes.starts_with(b" {"));
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), json!({"ok": true}));

            let bad_req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from("{not-valid-json"))
                .unwrap();
            let bad_resp = app.oneshot(bad_req).await.unwrap();
            assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
            let bytes = bad_resp.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&bytes[..], br#"{"error":{"message":"invalid json"}}"#);
        });

        assert_eq!(
            metric_value(&rendered, KEEPALIVE_ENGAGED_TOTAL, &[("endpoint", "/chat/completions")]),
            Some(1)
        );
    }

    #[test]
    fn client_disconnect_during_keepalive_cancels_inner_future() {
        paused_metered(async {
            struct DropFlag(Arc<AtomicBool>);
            impl Drop for DropFlag {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::Release);
                }
            }

            let cancelled = Arc::new(AtomicBool::new(false));
            let entered = Arc::new(Notify::new());
            let cancelled_handler = cancelled.clone();
            let entered_handler = entered.clone();

            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(move || {
                        let cancelled = cancelled_handler.clone();
                        let entered = entered_handler.clone();
                        async move {
                            let _guard = DropFlag(cancelled);
                            entered.notify_one();
                            std::future::pending::<()>().await;
                            StatusCode::OK
                        }
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let response = app
                .oneshot(json_post("/chat/completions", json!({"model": "m", "messages": []})))
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::OK);
            let mut stream = response.into_body().into_data_stream();

            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from_static(b" "));
            assert_eq!(stream.next().await.unwrap().unwrap(), Bytes::from_static(b" "));
            assert!(!cancelled.load(Ordering::Acquire), "inner future must still be running");

            drop(stream);

            assert!(
                cancelled.load(Ordering::Acquire),
                "dropping the keepalive response stream must cancel the inner future synchronously"
            );
        });
    }

    #[test]
    fn disabled_config_returns_none() {
        let default_cfg = OnwardsConfig::default();
        assert_eq!(NonStreamingKeepaliveConfig::from_onwards_config(&default_cfg), None);

        let zero_cfg = OnwardsConfig {
            non_streaming_keepalive_after_secs: Some(0),
            ..OnwardsConfig::default()
        };
        assert_eq!(NonStreamingKeepaliveConfig::from_onwards_config(&zero_cfg), None);

        let enabled_cfg = OnwardsConfig {
            non_streaming_keepalive_after_secs: Some(60),
            non_streaming_keepalive_interval_secs: 30,
            ..OnwardsConfig::default()
        };
        assert_eq!(
            NonStreamingKeepaliveConfig::from_onwards_config(&enabled_cfg),
            Some(NonStreamingKeepaliveConfig {
                after: Duration::from_secs(60),
                interval: Duration::from_secs(30),
            })
        );

        let clamped_cfg = OnwardsConfig {
            non_streaming_keepalive_after_secs: Some(60),
            non_streaming_keepalive_interval_secs: 0,
            ..OnwardsConfig::default()
        };
        assert_eq!(
            NonStreamingKeepaliveConfig::from_onwards_config(&clamped_cfg),
            Some(NonStreamingKeepaliveConfig {
                after: Duration::from_secs(60),
                interval: Duration::from_secs(1),
            })
        );
    }

    #[test]
    fn outlet_inner_to_keepalive_captures_clean_upstream_body_and_status() {
        paused_metered(async {
            struct OutletRecorder(tokio::sync::mpsc::UnboundedSender<(u16, Bytes)>);

            impl outlet::RequestHandler for OutletRecorder {
                async fn handle_request(&self, _: outlet::RequestData) {}

                async fn handle_response(&self, _: outlet::RequestData, response: outlet::ResponseData) {
                    let _ = self.0.send((response.status.as_u16(), response.body.unwrap_or_default()));
                }
            }

            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let outlet_cfg = outlet::RequestLoggerConfig {
                capture_request_body: true,
                capture_response_body: true,
                ..Default::default()
            };
            let upstream_json = br#"{"error":{"message":"overloaded","type":"server_error"}}"#;

            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(move || async move {
                        tokio::time::sleep(Duration::from_secs(95)).await;
                        Response::builder()
                            .status(StatusCode::SERVICE_UNAVAILABLE)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Body::from(&upstream_json[..]))
                            .unwrap()
                    }),
                )
                .layer(outlet::RequestLoggerLayer::new(outlet_cfg, OutletRecorder(tx)))
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ));

            let response = app
                .oneshot(json_post("/chat/completions", json!({"model": "m", "messages": []})))
                .await
                .unwrap();

            assert_eq!(response.status(), StatusCode::OK);
            let client_bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert!(client_bytes.starts_with(b"  {"));
            assert_eq!(
                serde_json::from_slice::<Value>(&client_bytes).unwrap(),
                serde_json::from_slice::<Value>(upstream_json).unwrap()
            );

            let (logged_status, logged_body) = rx.recv().await.unwrap();
            assert_eq!(logged_status, 503);
            assert_eq!(&logged_body[..], upstream_json);
        });
    }

    #[test]
    fn gzip_compressed_request_and_response_work_with_keepalive() {
        paused_metered(async {
            let expected = json!({"id": "chatcmpl-gz", "choices": []});
            let expected_bytes = serde_json::to_vec(&expected).unwrap();

            let mut resp_encoder = GzEncoder::new(Vec::new(), Compression::default());
            resp_encoder.write_all(&expected_bytes).unwrap();
            let gzipped_response = resp_encoder.finish().unwrap();

            let app = Router::new()
                .route(
                    "/chat/completions",
                    post(move || {
                        let gzipped_response = gzipped_response.clone();
                        async move {
                            tokio::time::sleep(Duration::from_secs(70)).await;
                            Response::builder()
                                .status(StatusCode::OK)
                                .header(CONTENT_TYPE, "application/json")
                                .header(CONTENT_ENCODING, "gzip")
                                .body(Body::from(gzipped_response))
                                .unwrap()
                        }
                    }),
                )
                .layer(middleware::from_fn_with_state(
                    NonStreamingKeepaliveConfig {
                        after: Duration::from_secs(60),
                        interval: Duration::from_secs(30),
                    },
                    non_streaming_keepalive_middleware,
                ))
                .layer(middleware::from_fn_with_state(1024 * 1024usize, limit_inference_body));

            let req_plain = serde_json::to_vec(&json!({"model": "m", "messages": []})).unwrap();
            let mut req_encoder = GzEncoder::new(Vec::new(), Compression::default());
            req_encoder.write_all(&req_plain).unwrap();
            let gzipped_request = req_encoder.finish().unwrap();

            let req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(CONTENT_TYPE, "application/json")
                .header(CONTENT_ENCODING, "gzip")
                .body(Body::from(gzipped_request))
                .unwrap();

            let response = app.oneshot(req).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert!(response.headers().get(CONTENT_ENCODING).is_none());
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert!(bytes.starts_with(b" {"));
            let parsed: Value = serde_json::from_slice(&bytes).expect("decompressed response + leading spaces must be valid JSON");
            assert_eq!(parsed, expected);
        });
    }
}
