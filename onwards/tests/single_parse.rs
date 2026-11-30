
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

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
use serde_json::{Value, json};
use tower::ServiceExt;

#[derive(Clone, Debug, Default)]
struct CaptureClient {
    bodies: Arc<std::sync::Mutex<Vec<Bytes>>>,
    fail_first_with: Option<StatusCode>,
    calls: Arc<AtomicUsize>,
}

impl CaptureClient {
    fn captured(&self) -> Vec<Bytes> {
        self.bodies.lock().unwrap().clone()
    }
}

#[async_trait]
impl HttpClient for CaptureClient {
    async fn request(
        &self,
        req: Request,
    ) -> Result<Response, Box<dyn std::error::Error + Send + Sync>> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        let bytes = axum::body::to_bytes(req.into_body(), usize::MAX)
            .await
            .unwrap();
        self.bodies.lock().unwrap().push(bytes);

        if idx == 0
            && let Some(status) = self.fail_first_with
        {
            return Ok(Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(Body::from(r#"{"error":{"message":"overloaded"}}"#))
                .unwrap());
        }

        let resp = json!({
            "id": "chatcmpl-test",
            "object": "chat.completion",
            "created": 1700000000,
            "model": "acme/example-model",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "ok"},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6}
        });
        Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&resp).unwrap()))
            .unwrap())
    }
}

#[tokio::test]
async fn noop_onwards_model_rewrite_forwards_original_bytes_verbatim() {
    let client = CaptureClient::default();
    let targets = Targets::from_config(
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
    let router = build_router(AppState::with_client(targets, client.clone()));

    let raw = Bytes::from_static(
        b"{  \"model\" : \"acme/example-model\",  \"messages\" : [ { \"role\" : \"user\", \"content\" : \"hi\" } ]  }",
    );
    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(raw.clone()))
        .unwrap();

    let resp = router.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sent = client.captured();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0], raw);
}

#[tokio::test]
async fn different_onwards_model_still_rewrites_body() {
    let client = CaptureClient::default();
    let targets = Targets::from_config(
        serde_json::from_value(json!({
            "targets": {
                "acme/alias": {
                    "url": "http://upstream.invalid/v1",
                    "onwards_model": "acme/upstream-name"
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let router = build_router(AppState::with_client(targets, client.clone()));

    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(
            r#"{"model":"acme/alias","messages":[{"role":"user","content":"hi"}]}"#,
        ))
        .unwrap();

    let resp = router.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sent: Value = serde_json::from_slice(&client.captured()[0]).unwrap();
    assert_eq!(sent["model"], "acme/upstream-name");
}

#[tokio::test]
async fn onwards_model_still_rejects_body_missing_model_field() {
    let client = CaptureClient::default();
    let targets = Targets::from_config(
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
    let router = build_router(AppState::with_client(targets, client.clone()));

    let req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .header("model-override", "acme/example-model")
        .body(Body::from(
            r#"{"messages":[{"role":"user","content":"hi"}]}"#,
        ))
        .unwrap();

    let resp = router.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(client.captured().is_empty());
}

#[tokio::test]
async fn strict_dynamo_request_stamps_hints_and_billing_once() {
    let client = CaptureClient::default();
    let targets = Targets::from_config(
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
    let router = build_strict_router(AppState::with_client(targets, client.clone()));

    let body_val = json!({
        "model": "acme/example-model",
        "messages": [{"role": "user", "content": "hello"}],
        "stream": false
    });

    let mut req = Request::builder()
        .method("POST")
        .uri("/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body_val).unwrap()))
        .unwrap();
    req.extensions_mut().insert(BillingPrices {
        prompt: 0.5,
        cached: 0.1,
        output: 2.0,
    });

    let resp = router.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let sent: Value = serde_json::from_slice(&client.captured()[0]).unwrap();
    assert_eq!(sent["model"], "acme/example-model");
    assert_eq!(sent["nvext"]["agent_hints"]["priority"], 0);
    assert_eq!(sent["nvext"]["billing"]["prompt"], 0.5);
}

#[tokio::test]
async fn fallback_attempt_does_not_leak_first_attempt_mutations() {
    let client = CaptureClient {
        bodies: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_first_with: Some(StatusCode::SERVICE_UNAVAILABLE),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let targets = Targets::from_config(
        serde_json::from_value(json!({
            "targets": {
                "acme/example-model": {
                    "strategy": "priority",
                    "fallback": {
                        "enabled": true,
                        "on_status": [503],
                        "max_attempts": 2
                    },
                    "providers": [
                        {
                            "url": "http://primary.invalid/v1",
                            "onwards_model": "acme/primary-model",
                            "kind": "dynamo",
                            "trusted": true
                        },
                        {
                            "url": "http://secondary.invalid/v1",
                            "onwards_model": "acme/secondary-model",
                            "kind": "external"
                        }
                    ]
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let router = build_router(AppState::with_client(targets, client.clone()));

    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(
            r#"{"model":"acme/example-model","messages":[{"role":"user","content":"hi"}]}"#,
        ))
        .unwrap();
    req.extensions_mut().insert(BillingPrices {
        prompt: 1.0,
        cached: 0.25,
        output: 3.0,
    });

    let resp = router.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sent = client.captured();
    assert_eq!(sent.len(), 2);

    let first: Value = serde_json::from_slice(&sent[0]).unwrap();
    assert_eq!(first["model"], "acme/primary-model");
    assert_eq!(first["nvext"]["agent_hints"]["priority"], 0);
    assert_eq!(first["nvext"]["billing"]["prompt"], 1.0);

    let second: Value = serde_json::from_slice(&sent[1]).unwrap();
    assert_eq!(second["model"], "acme/secondary-model");
    assert!(second.get("nvext").is_none());
}
