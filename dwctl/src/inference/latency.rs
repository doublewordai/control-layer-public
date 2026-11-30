
use std::time::Duration;

use axum::http::Extensions;
use tokio::time::Instant;

pub(crate) const PRE_ONWARDS_SECONDS: &str = "dwctl_pre_onwards_seconds";

pub(crate) const REQUEST_BODY_READ_SECONDS: &str = "dwctl_request_body_read_seconds";

pub(crate) const PRE_ONWARDS_LATENCY_BUCKETS: &[f64] =
    &[0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.04, 0.08, 0.15, 0.3, 0.6, 1.0, 2.0, 5.0];

pub(crate) fn describe_pre_onwards_metrics() {
    metrics::describe_histogram!(
        PRE_ONWARDS_SECONDS,
        metrics::Unit::Seconds,
        "Elapsed time from inference request entry into dwctl until handoff to onwards"
    );
    metrics::describe_histogram!(
        REQUEST_BODY_READ_SECONDS,
        metrics::Unit::Seconds,
        "Elapsed time spent reading the HTTP inference request body in dwctl"
    );
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PreOnwardsTiming {
    pub(crate) entered_at: Instant,
    pub(crate) body_read: Option<Duration>,
}

impl PreOnwardsTiming {
    pub(crate) fn enter(extensions: &mut Extensions) -> Instant {
        let now = Instant::now();
        if extensions.get::<Self>().is_none() {
            extensions.insert(Self {
                entered_at: now,
                body_read: None,
            });
        }
        now
    }

    pub(crate) fn record_body_read_if_unset(extensions: &mut Extensions, entered_at: Instant, duration: Duration) {
        match extensions.get_mut::<Self>() {
            Some(timing) => {
                if timing.body_read.is_none() {
                    timing.body_read = Some(duration);
                }
            }
            None => {
                extensions.insert(Self {
                    entered_at,
                    body_read: Some(duration),
                });
            }
        }
    }

    pub(crate) fn take_from(extensions: &mut Extensions) -> Option<Self> {
        extensions.remove::<Self>()
    }
}

pub(crate) fn record_pre_onwards(model: &str, elapsed: Duration) {
    metrics::histogram!(PRE_ONWARDS_SECONDS, "model" => model.to_owned()).record(elapsed.as_secs_f64());
}

pub(crate) fn record_request_body_read(model: &str, elapsed: Duration) {
    metrics::histogram!(REQUEST_BODY_READ_SECONDS, "model" => model.to_owned()).record(elapsed.as_secs_f64());
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::time::Duration;

    use axum::{
        Extension, Router,
        body::{Body, Bytes},
        http::{Method, Request, StatusCode, header},
        middleware::{self, Next},
        routing::{get, post},
    };
    use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
    use onwards::target::Targets;
    use tower::ServiceExt;

    use super::*;
    use crate::inference::{
        body_limit::limit_inference_body,
        outbound_request::{OutboundConfig, StreamTimeouts, outbound_request_middleware},
        rejections::Recorder,
    };
    use crate::sync::key_policy::KeyPolicyCache;

    fn test_recorder() -> Recorder {
        let targets = Targets::from_config(
            serde_json::from_value(serde_json::json!({
                "targets": {
                    "moonshotai/Kimi-K3.1-Pro": {
                        "providers": [{"url": "https://upstream.example.com/v1/"}]
                    },
                    "zai-org/GLM-5.3": {
                        "providers": [{"url": "https://upstream.example.com/v1/"}]
                    },
                    "zai-org/GLM-5.3:fast": {
                        "providers": [{"url": "https://upstream.example.com/v1/"}],
                        "class_route_of": "zai-org/GLM-5.3"
                    }
                },
                "auth": {"global_keys": [], "key_definitions": {}}
            }))
            .unwrap(),
        )
        .unwrap();
        Recorder::new(targets)
    }

    fn outbound_config() -> OutboundConfig {
        OutboundConfig {
            timeouts: StreamTimeouts {
                first_chunk: Duration::from_secs(30),
                chunk: Duration::from_secs(30),
                body: Duration::from_secs(60),
            },
            key_policy: KeyPolicyCache::empty(),
        }
    }

    fn delayed_body(payload: Vec<u8>, delay: Duration) -> Body {
        let split = payload.len() / 2;
        let first = Bytes::from(payload[..split].to_vec());
        let second = Bytes::from(payload[split..].to_vec());
        let stream = async_stream::stream! {
            yield Ok::<Bytes, Infallible>(first);
            tokio::time::sleep(delay).await;
            yield Ok::<Bytes, Infallible>(second);
        };
        Body::from_stream(stream)
    }

    fn metered<F: std::future::Future<Output = ()>>(test: F) -> String {
        let recorder = PrometheusBuilder::new()
            .set_buckets_for_metric(Matcher::Full(PRE_ONWARDS_SECONDS.to_string()), PRE_ONWARDS_LATENCY_BUCKETS)
            .unwrap()
            .set_buckets_for_metric(Matcher::Full(REQUEST_BODY_READ_SECONDS.to_string()), PRE_ONWARDS_LATENCY_BUCKETS)
            .unwrap()
            .build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            describe_pre_onwards_metrics();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .unwrap()
                .block_on(test)
        });
        handle.render()
    }

    fn has_line(rendered: &str, line: &str) -> bool {
        rendered.lines().any(|l| l == line)
    }

    fn build_stack(max_body_bytes: usize, middle_delay: Duration, upstream_delay: Duration) -> Router {
        let fake_onwards = post(move |req: Request<Body>| async move {
            assert!(
                req.extensions().get::<PreOnwardsTiming>().is_none(),
                "PreOnwardsTiming should be stripped before onwards"
            );
            tokio::time::sleep(upstream_delay).await;
            StatusCode::OK
        });

        let middle_layer = middleware::from_fn(move |req: Request<Body>, next: Next| async move {
            tokio::time::sleep(middle_delay).await;
            next.run(req).await
        });

        Router::new()
            .route("/models", get(|| async { StatusCode::OK }))
            .route("/chat/completions", fake_onwards)
            .layer(middleware::from_fn_with_state(outbound_config(), outbound_request_middleware))
            .layer(middle_layer)
            .layer(middleware::from_fn_with_state(max_body_bytes, limit_inference_body))
            .layer(Extension(test_recorder()))
    }

    #[test]
    fn records_body_read_and_pre_onwards_with_bounded_body_limit() {
        let rendered = metered(async {
            let app = build_stack(1024 * 1024, Duration::from_millis(25), Duration::from_millis(200));
            let payload = serde_json::to_vec(&serde_json::json!({
                "model": "moonshotai/Kimi-K3.1-Pro",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": true
            }))
            .unwrap();
            let req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(delayed_body(payload, Duration::from_millis(12)))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        });

        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.01"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.02"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_count{model="moonshotai/Kimi-K3.1-Pro"} 1"#
            ),
            "{rendered}"
        );

        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.02"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.04"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(&rendered, r#"dwctl_pre_onwards_seconds_count{model="moonshotai/Kimi-K3.1-Pro"} 1"#),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.0005"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="5"} 1"#
            ),
            "{rendered}"
        );
    }

    #[test]
    fn records_body_read_when_limit_inference_body_is_unlimited() {
        let rendered = metered(async {
            let app = build_stack(0, Duration::from_millis(15), Duration::from_millis(100));
            let payload = serde_json::to_vec(&serde_json::json!({
                "model": "zai-org/GLM-5.3",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .unwrap();
            let req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(delayed_body(payload, Duration::from_millis(8)))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        });

        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="zai-org/GLM-5.3",le="0.005"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="zai-org/GLM-5.3",le="0.01"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="zai-org/GLM-5.3",le="0.02"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="zai-org/GLM-5.3",le="0.04"} 1"#
            ),
            "{rendered}"
        );
    }

    #[test]
    fn class_route_resolves_to_base_model_label_matching_onwards() {
        let rendered = metered(async {
            let app = build_stack(1024 * 1024, Duration::from_millis(3), Duration::from_millis(50));
            let payload = serde_json::to_vec(&serde_json::json!({
                "model": "zai-org/GLM-5.3:fast",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .unwrap();
            let req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload))
                .unwrap();
            let resp = app.oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        });

        assert!(
            has_line(&rendered, r#"dwctl_pre_onwards_seconds_count{model="zai-org/GLM-5.3"} 1"#),
            "{rendered}"
        );
        assert!(
            has_line(&rendered, r#"dwctl_request_body_read_seconds_count{model="zai-org/GLM-5.3"} 1"#),
            "{rendered}"
        );
        assert!(
            !rendered.contains("zai-org/GLM-5.3:fast"),
            "class suffix must be stripped to match onwards_first_token_seconds: {rendered}"
        );
    }

    #[test]
    fn skips_unconfigured_models_non_post_and_pre_onwards_rejections() {
        let rendered = metered(async {
            let app = build_stack(64, Duration::from_millis(1), Duration::from_millis(1));

            let unknown_req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"model":"unconfigured-model"}"#))
                .unwrap();
            assert_eq!(app.clone().oneshot(unknown_req).await.unwrap().status(), StatusCode::OK);

            let get_req = Request::builder().method(Method::GET).uri("/models").body(Body::empty()).unwrap();
            assert_eq!(app.clone().oneshot(get_req).await.unwrap().status(), StatusCode::OK);

            let oversized_body = format!(r#"{{"model":"zai-org/GLM-5.3","pad":"{}"}}"#, "x".repeat(128));
            let oversized_req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(oversized_body))
                .unwrap();
            assert_eq!(app.oneshot(oversized_req).await.unwrap().status(), StatusCode::PAYLOAD_TOO_LARGE);
        });

        assert!(
            !rendered.contains("dwctl_pre_onwards_seconds_count"),
            "no series should be emitted for unknown models, GETs, or rejections: {rendered}"
        );
        assert!(
            !rendered.contains("dwctl_request_body_read_seconds_count"),
            "no series should be emitted for unknown models, GETs, or rejections: {rendered}"
        );
    }

    #[test]
    fn inference_middleware_stack_preserves_body_read_and_measures_pre_onwards() {
        let rendered = metered(async {
            let lazy_pool = sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://127.0.0.1:1/unused")
                .unwrap();
            let pools = sqlx_pool_router::DbPools::new(lazy_pool.clone());
            let request_manager = std::sync::Arc::new(fusillade_arsenal::PostgresRequestManager::new(pools.clone(), Default::default()));
            let response_store = std::sync::Arc::new(crate::inference::store::FusilladeResponseStore::new(request_manager.clone()));
            let store = std::sync::Arc::new(crate::image_normalizer::MemoryStore::new().with_base_url("http://test.local/img"));
            let normalizer = std::sync::Arc::new(crate::image_normalizer::DefaultImageNormalizer::new(
                crate::image_normalizer::config::FetcherConfig::default(),
                store,
            ));
            let inference_state = crate::inference::middleware::InferenceMiddlewareState {
                request_manager,
                daemon_id: crate::inference::store::OnwardsDaemonId(uuid::Uuid::nil()),
                loopback_base_url: "http://127.0.0.1:1/ai".to_string(),
                dwctl_pool: sqlx_pool_router::DynPools::new(lazy_pool.clone()),
                response_store,
                image_normalizer: normalizer,
                image_normalizer_enabled: false,
                unverified_requests_per_completion_hour: 0,
                flex_completion_window: "1h".to_string(),
                keystore: None,
                key_policy_cache: KeyPolicyCache::empty(),
                sse_buffer_limit: onwards::sse::DEFAULT_SSE_BUFFER_LIMIT,
                api_key_usage: crate::api_key_usage::ApiKeyUsage::default(),
            };

            let build = |max_body_bytes: usize| {
                let fake_onwards = post(|req: Request<Body>| async move {
                    assert!(req.extensions().get::<PreOnwardsTiming>().is_none());
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    StatusCode::OK
                });
                let inner_delay = middleware::from_fn(|req: Request<Body>, next: Next| async move {
                    tokio::time::sleep(Duration::from_millis(18)).await;
                    next.run(req).await
                });
                Router::new()
                    .route("/chat/completions", fake_onwards)
                    .layer(middleware::from_fn_with_state(outbound_config(), outbound_request_middleware))
                    .layer(middleware::from_fn_with_state(
                        sqlx_pool_router::DynPools::new(lazy_pool.clone()),
                        crate::error_enrichment::error_enrichment_middleware,
                    ))
                    .layer(inner_delay)
                    .layer(middleware::from_fn_with_state(
                        inference_state.clone(),
                        crate::inference::middleware::inference_middleware,
                    ))
                    .layer(middleware::from_fn_with_state(max_body_bytes, limit_inference_body))
                    .layer(Extension(test_recorder()))
            };

            let payload_kimi = serde_json::to_vec(&serde_json::json!({
                "model": "moonshotai/Kimi-K3.1-Pro",
                "messages": [{"role": "user", "content": "hello"}],
                "stream": true
            }))
            .unwrap();
            let req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(delayed_body(payload_kimi, Duration::from_millis(11)))
                .unwrap();
            assert_eq!(build(0).oneshot(req).await.unwrap().status(), StatusCode::OK);

            let payload_glm = serde_json::to_vec(&serde_json::json!({
                "model": "zai-org/GLM-5.3",
                "messages": [{"role": "user", "content": "hello"}],
                "stream": true
            }))
            .unwrap();
            let req = Request::builder()
                .method(Method::POST)
                .uri("/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(delayed_body(payload_glm, Duration::from_millis(14)))
                .unwrap();
            assert_eq!(build(1024 * 1024).oneshot(req).await.unwrap().status(), StatusCode::OK);
        });

        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.01"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.02"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.02"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="moonshotai/Kimi-K3.1-Pro",le="0.04"} 1"#
            ),
            "{rendered}"
        );

        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="zai-org/GLM-5.3",le="0.01"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_request_body_read_seconds_bucket{model="zai-org/GLM-5.3",le="0.02"} 1"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="zai-org/GLM-5.3",le="0.02"} 0"#
            ),
            "{rendered}"
        );
        assert!(
            has_line(
                &rendered,
                r#"dwctl_pre_onwards_seconds_bucket{model="zai-org/GLM-5.3",le="0.04"} 1"#
            ),
            "{rendered}"
        );
    }

    #[test]
    fn global_prometheus_recorder_registers_explicit_buckets() {
        let handle = crate::get_or_install_prometheus_handle();
        let test_model = "__test_pre_onwards_bucket_registration__";
        record_pre_onwards(test_model, Duration::from_millis(7));
        record_request_body_read(test_model, Duration::from_millis(3));
        let rendered = handle.render();

        for metric in [PRE_ONWARDS_SECONDS, REQUEST_BODY_READ_SECONDS] {
            for edge in PRE_ONWARDS_LATENCY_BUCKETS {
                let prefix = format!(r#"{metric}_bucket{{model="{test_model}",le="{edge}"}}"#);
                assert!(
                    rendered.lines().any(|line| line.starts_with(&prefix)),
                    "missing bucket edge {edge} for {metric} in rendered metrics"
                );
            }
        }
    }
}
