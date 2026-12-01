
pub mod body_limit;
pub mod capacity_refusal;
pub mod handler;
pub mod image_normalizer_middleware;
pub mod keepalive;
pub mod latency;
pub mod middleware;
pub mod outbound_request;
pub mod rejections;
pub mod response_store;
pub mod serving_name;
pub mod store;
pub mod stream_usage;
pub mod streaming;

pub mod engine;
pub mod translation;
pub mod zdr;

use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
pub struct ParsedJsonBody(Arc<Mutex<Option<serde_json::Value>>>);

impl ParsedJsonBody {
    pub fn new(value: serde_json::Value) -> Self {
        Self(Arc::new(Mutex::new(Some(value))))
    }

    pub fn take(&self) -> Option<serde_json::Value> {
        self.0.lock().ok().and_then(|mut guard| guard.take())
    }

    pub fn take_from(extensions: &mut axum::http::Extensions) -> Option<serde_json::Value> {
        extensions.remove::<Self>().and_then(|parsed| parsed.take())
    }

    pub fn insert_into(extensions: &mut axum::http::Extensions, value: serde_json::Value) {
        extensions.insert(Self::new(value));
    }
}

#[cfg(test)]
mod body_bench_tests {
    use super::{
        ParsedJsonBody,
        image_normalizer_middleware::{ImageNormalizerMiddlewareState, image_normalizer_middleware},
        outbound_request::{OutboundConfig, StreamTimeouts, outbound_request_middleware},
        serving_name::ServingName,
    };
    use crate::image_normalizer::{DefaultImageNormalizer, MemoryStore, config::FetcherConfig};
    use crate::sync::key_policy::KeyPolicyCache;
    use axum::{
        Router,
        body::{Body, Bytes},
        http::{Method, Request, StatusCode, header},
        middleware,
        routing::post,
    };
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tower::ServiceExt;

    fn synthetic_large_body() -> Bytes {
        let chunk = "The quick brown fox jumps over the lazy dog. ".repeat(220);
        let messages: Vec<Value> = (0..96)
            .map(|i| {
                json!({
                    "role": if i % 2 == 0 { "user" } else { "assistant" },
                    "content": format!("Turn {i}: {chunk}"),
                })
            })
            .collect();
        let payload = json!({
            "model": "benchmark-model",
            "stream": true,
            "stream_options": { "include_usage": true },
            "max_tokens": 128,
            "messages": messages,
        });
        Bytes::from(serde_json::to_vec(&payload).unwrap())
    }

    fn build_middleware_stack() -> Router {
        let store = Arc::new(MemoryStore::new().with_base_url("http://bench.local/img"));
        let normalizer = Arc::new(DefaultImageNormalizer::new(FetcherConfig::default(), store));
        let img_state = ImageNormalizerMiddlewareState {
            enabled: true,
            normalizer,
            realtime_ttl: Duration::from_secs(900),
            token_ttl: Duration::from_secs(1800),
            pool: None,
            keystore: None,
            key_policy_cache: KeyPolicyCache::empty(),
        };
        let outbound_cfg = OutboundConfig {
            timeouts: StreamTimeouts {
                first_chunk: Duration::from_secs(30),
                chunk: Duration::from_secs(30),
                body: Duration::from_secs(60),
            },
            key_policy: KeyPolicyCache::empty(),
        };

        let sink = post(|_req: Request<Body>| async { StatusCode::OK });
        Router::new()
            .route("/ai/v1/chat/completions", sink)
            .layer(middleware::from_fn_with_state(outbound_cfg, outbound_request_middleware))
            .layer(middleware::from_fn_with_state(img_state, image_normalizer_middleware))
    }

    #[allow(clippy::print_stdout)]
    fn summarize(label: &str, mut samples: Vec<Duration>) {
        samples.sort();
        let p50 = samples[samples.len() / 2];
        let p90 = samples[(samples.len() * 9) / 10];
        let mean = samples.iter().sum::<Duration>() / (samples.len() as u32);
        println!(
            "{label}: mean={:.2}ms p50={:.2}ms p90={:.2}ms",
            mean.as_secs_f64() * 1000.0,
            p50.as_secs_f64() * 1000.0,
            p90.as_secs_f64() * 1000.0,
        );
    }

    #[tokio::test]
    #[ignore = "manual release microbenchmark"]
    #[allow(clippy::print_stdout)]
    async fn bench_large_body_middleware_parsing() {
        let body = synthetic_large_body();
        let app = build_middleware_stack();
        let iters = 30usize;
        println!("payload size: {:.1} KiB, iters={iters}", body.len() as f64 / 1024.0);

        let mut baseline_samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let start = Instant::now();
            let v1: Value = serde_json::from_slice(&body).unwrap();
            let _dead_string = v1.to_string();
            drop(v1);
            let _v2: Value = serde_json::from_slice(&body).unwrap();
            let _v3: Value = serde_json::from_slice(&body).unwrap();
            let _v4: Value = serde_json::from_slice(&body).unwrap();
            let _v5: Value = serde_json::from_slice(&body).unwrap();
            baseline_samples.push(start.elapsed());
        }
        summarize("baseline_5x_parse_plus_to_string", baseline_samples);

        let mut shared_samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let start = Instant::now();
            let parsed: Value = serde_json::from_slice(&body).unwrap();
            let mut req = Request::builder()
                .method(Method::POST)
                .uri("/ai/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, body.len())
                .body(Body::from(body.clone()))
                .unwrap();
            req.extensions_mut().insert(ServingName {
                requested: "benchmark-model".to_string(),
                model: "benchmark-model".to_string(),
                class: None,
            });
            ParsedJsonBody::insert_into(req.extensions_mut(), parsed);
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            shared_samples.push(start.elapsed());
        }
        summarize("single_parse_shared_middleware_stack", shared_samples);
    }
}
