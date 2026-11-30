
#![allow(clippy::print_stdout)]

use std::time::Instant;

use async_trait::async_trait;
use axum::{
    body::{Body, Bytes},
    extract::Request,
    http::StatusCode,
    response::Response,
};
use onwards::{
    AppState, build_router, client::HttpClient, serving::BillingPrices,
    strict::build_strict_router, target::Targets,
};
use serde_json::json;
use tower::ServiceExt;

#[derive(Clone, Debug)]
struct InstantMockClient;

#[async_trait]
impl HttpClient for InstantMockClient {
    async fn request(
        &self,
        _req: Request,
    ) -> Result<Response, Box<dyn std::error::Error + Send + Sync>> {
        let resp = json!({
            "id": "chatcmpl-bench",
            "object": "chat.completion",
            "created": 1700000000,
            "model": "acme/example-model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "ok"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 150000, "completion_tokens": 1, "total_tokens": 150001}
        });
        Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&resp).unwrap()))
            .unwrap())
    }
}

fn large_chat_body(target_bytes: usize) -> Bytes {
    let chunk = "The quick brown fox jumps over the lazy dog in a multi-turn coding conversation with tool outputs and source files. ";
    let mut messages = Vec::new();
    let mut size = 0usize;
    let mut turn = 0usize;
    while size < target_bytes {
        let role = if turn % 2 == 0 { "user" } else { "assistant" };
        let content = chunk.repeat(40);
        size += content.len() + 40;
        messages.push(json!({ "role": role, "content": content }));
        turn += 1;
    }
    let body = json!({
        "model": "acme/example-model",
        "messages": messages,
        "stream": false,
        "max_tokens": 16
    });
    Bytes::from(serde_json::to_vec(&body).unwrap())
}

#[tokio::test]
#[ignore = "manual latency microbenchmark"]
async fn bench_large_prompt_forwarding() {
    let body = large_chat_body(1_000_000);
    let body_kb = body.len() as f64 / 1024.0;
    let iters = 30usize;

    let passthrough_targets = Targets::from_config(
        serde_json::from_value(json!({
            "targets": {
                "acme/example-model": {
                    "url": "http://upstream.invalid/v1",
                    "onwards_model": "acme/example-model"
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let passthrough_router = build_router(AppState::with_client(
        passthrough_targets,
        InstantMockClient,
    ));

    for _ in 0..3 {
        let req = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .body(Body::from(body.clone()))
            .unwrap();
        let resp = passthrough_router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    let mut samples_pt = Vec::with_capacity(iters);
    for _ in 0..iters {
        let req = Request::builder()
            .method("POST")
            .uri("/v1/chat/completions")
            .header("content-type", "application/json")
            .body(Body::from(body.clone()))
            .unwrap();
        let t0 = Instant::now();
        let resp = passthrough_router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        samples_pt.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    samples_pt.sort_by(|a, b| a.total_cmp(b));
    let pt_p50 = samples_pt[iters / 2];
    let pt_mean = samples_pt.iter().sum::<f64>() / iters as f64;

    let strict_targets = Targets::from_config(
        serde_json::from_value(json!({
            "strict_mode": true,
            "targets": {
                "acme/example-model": {
                    "url": "http://upstream.invalid/v1",
                    "onwards_model": "acme/example-model",
                    "kind": "dynamo",
                    "trusted": true
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let strict_router =
        build_strict_router(AppState::with_client(strict_targets, InstantMockClient));

    for _ in 0..3 {
        let mut req = Request::builder()
            .method("POST")
            .uri("/chat/completions")
            .header("content-type", "application/json")
            .body(Body::from(body.clone()))
            .unwrap();
        req.extensions_mut().insert(BillingPrices {
            prompt: 1.0,
            cached: 0.25,
            output: 3.0,
        });
        let resp = strict_router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    let mut samples_strict = Vec::with_capacity(iters);
    for _ in 0..iters {
        let mut req = Request::builder()
            .method("POST")
            .uri("/chat/completions")
            .header("content-type", "application/json")
            .body(Body::from(body.clone()))
            .unwrap();
        req.extensions_mut().insert(BillingPrices {
            prompt: 1.0,
            cached: 0.25,
            output: 3.0,
        });
        let t0 = Instant::now();
        let resp = strict_router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        samples_strict.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    samples_strict.sort_by(|a, b| a.total_cmp(b));
    let st_p50 = samples_strict[iters / 2];
    let st_mean = samples_strict.iter().sum::<f64>() / iters as f64;

    println!(
        "onwards bench ({body_kb:.1} KiB, {iters} iters): passthrough p50={pt_p50:.2}ms mean={pt_mean:.2}ms | strict+dynamo p50={st_p50:.2}ms mean={st_mean:.2}ms"
    );
}
