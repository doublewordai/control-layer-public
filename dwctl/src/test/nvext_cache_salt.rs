
use axum::http::StatusCode;
use axum_test::TestServer;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

use crate::api::models::users::Role;
use crate::inference::outbound_request::compute_cache_salt;
use crate::test::utils::{add_auth_headers, create_test_admin_user, create_test_config, create_test_org, create_test_user_with_roles};
use crate::{Application, BackgroundServices};

struct Fixture {
    server: TestServer,
    dynamo: MockServer,
    external: MockServer,
    _services: BackgroundServices,
    account_a: Uuid,
    key_a: String,
    batch_key_a: String,
    account_b: Uuid,
    key_b: String,
    org_id: Uuid,
    org_key_1: String,
    org_key_2: String,
}

async fn mock_upstream() -> MockServer {
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(|request: &Request| {
            let body: Value = request.body_json().unwrap();
            let path = request.url.path();
            if path.ends_with("/embeddings") {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "object": "list",
                    "data": [{"object": "embedding", "embedding": [0.1, 0.2], "index": 0}],
                    "model": body["model"],
                    "usage": {"prompt_tokens": 2, "total_tokens": 2}
                }));
            }
            if path.ends_with("/completions") && !path.ends_with("/chat/completions") {
                return ResponseTemplate::new(200).set_body_json(json!({
                    "id": "cmpl-test",
                    "object": "text_completion",
                    "created": 1,
                    "model": body["model"],
                    "choices": [{"index": 0, "text": "OK", "finish_reason": "stop", "logprobs": null}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
                }));
            }
            ResponseTemplate::new(200).set_body_json(json!({
                "id": "chatcmpl-test",
                "created": 1,
                "model": body["model"],
                "object": "chat.completion",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "OK"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}
            }))
        })
        .mount(&upstream)
        .await;
    upstream
}

async fn insert_api_key(pool: &PgPool, owner: Uuid, creator: Uuid, purpose: &str) -> String {
    let key = format!("sk-{}", Uuid::new_v4());
    sqlx::query(
        "INSERT INTO api_keys (name,secret_hash,secret_prefix,user_id,created_by,purpose) VALUES ($4,sha256(convert_to($1, 'UTF8')),left($1, 8),$2,$3,$4)",
    )
    .bind(&key)
    .bind(owner)
    .bind(creator)
    .bind(purpose)
    .execute(pool)
    .await
    .unwrap();
    key
}

impl Fixture {
    async fn new(pool: &PgPool, cache_salt_models: Vec<String>) -> Self {
        let dynamo = mock_upstream().await;
        let external = mock_upstream().await;
        let mut config = create_test_config();
        config.onwards.strict_mode = true;
        config.onwards.cache_salt_models = cache_salt_models;
        config.background_services.onwards_sync.enabled = true;
        let app = Application::new_with_pool(config, Some(pool.clone()), None).await.unwrap();
        let (server, services) = app.into_test_server();

        let user_a = create_test_user_with_roles(pool, vec![Role::StandardUser, Role::BatchAPIUser]).await;
        let user_b = create_test_user_with_roles(pool, vec![Role::StandardUser, Role::BatchAPIUser]).await;
        let org = create_test_org(pool, user_a.id).await;
        let admin = create_test_admin_user(pool, Role::PlatformManager).await;
        let headers = add_auth_headers(&admin);
        for account in [user_a.id, user_b.id, org.id] {
            server
                .post("/admin/api/v1/transactions")
                .add_header(&headers[0].0, &headers[0].1)
                .add_header(&headers[1].0, &headers[1].1)
                .json(&json!({"user_id": account, "transaction_type": "admin_grant", "amount": 100, "source_id": Uuid::new_v4()}))
                .await
                .assert_status(StatusCode::CREATED);
        }

        let key_a = insert_api_key(pool, user_a.id, user_a.id, "realtime").await;
        let batch_key_a = insert_api_key(pool, user_a.id, user_a.id, "batch").await;
        let key_b = insert_api_key(pool, user_b.id, user_b.id, "realtime").await;
        let org_key_1 = insert_api_key(pool, org.id, user_a.id, "realtime").await;
        let org_key_2 = insert_api_key(pool, org.id, user_b.id, "realtime").await;

        for (kind, upstream, model_name, alias, model_type) in [
            ("dynamo", &dynamo, "on-dynamo", "on-dynamo", "CHAT"),
            ("dynamo", &dynamo, "on-dynamo", "custom-on-dynamo", "CHAT"),
            ("dynamo", &dynamo, "on-dynamo-sglang", "on-dynamo-sglang", "CHAT"),
            ("dynamo", &dynamo, "on-dynamo-embed", "on-dynamo-embed", "EMBEDDINGS"),
            ("external", &external, "on-external", "on-external", "CHAT"),
        ] {
            let endpoint: Uuid =
                sqlx::query_scalar("INSERT INTO inference_endpoints (name,url,created_by,kind) VALUES ($1,$2,$3,$4) RETURNING id")
                    .bind(alias)
                    .bind(upstream.uri())
                    .bind(user_a.id)
                    .bind(kind)
                    .fetch_one(pool)
                    .await
                    .unwrap();
            let model: Uuid = sqlx::query_scalar(
                "INSERT INTO deployed_models (model_name,alias,hosted_on,created_by,type) VALUES ($1,$2,$3,$4,$5) RETURNING id",
            )
            .bind(model_name)
            .bind(alias)
            .bind(endpoint)
            .bind(user_a.id)
            .bind(model_type)
            .fetch_one(pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO deployment_groups (deployment_id,group_id,granted_by) VALUES ($1,'00000000-0000-0000-0000-000000000000',$2)",
            )
            .bind(model)
            .bind(user_a.id)
            .execute(pool)
            .await
            .unwrap();
        }

        services.sync_onwards_config(pool).await.unwrap();
        services.sync_key_policy(pool).await.unwrap();

        Self {
            server,
            dynamo,
            external,
            _services: services,
            account_a: user_a.id,
            key_a,
            batch_key_a,
            account_b: user_b.id,
            key_b,
            org_id: org.id,
            org_key_1,
            org_key_2,
        }
    }

    async fn post_json(&self, upstream: &MockServer, path: &str, key: &str, extra_headers: &[(&str, &str)], body: Value) -> Request {
        let mut req = self
            .server
            .post(path)
            .add_header("Authorization", format!("Bearer {key}"))
            .json(&body);
        for (name, value) in extra_headers {
            req = req.add_header(*name, *value);
        }
        req.await.assert_status_ok();
        upstream.received_requests().await.unwrap().pop().unwrap()
    }

    async fn chat_salt(&self, key: &str, extra: Value) -> String {
        let mut body = json!({
            "model": "on-dynamo",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 16,
        });
        if let Some(obj) = extra.as_object() {
            for (k, v) in obj {
                body[k] = v.clone();
            }
        }
        let req = self.post_json(&self.dynamo, "/ai/v1/chat/completions", key, &[], body).await;
        let forwarded: Value = req.body_json().unwrap();
        assert!(forwarded.get("cache_salt").is_none(), "top-level cache_salt must never leak");
        forwarded["nvext"]["cache_salt"]
            .as_str()
            .expect("dynamo request must carry string nvext.cache_salt")
            .to_string()
    }
}

#[dwctl_test_macros::test]
async fn inbound_x_tenant_id_and_top_level_cache_salt_are_stripped_across_all_endpoints(pool: PgPool) {
    let f = Fixture::new(&pool, vec!["on-dynamo".to_string()]).await;

    let cases = [
        (
            "/ai/v1/chat/completions",
            json!({"model": "on-dynamo", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 16, "cache_salt": "spoof"}),
        ),
        (
            "/ai/v1/completions",
            json!({"model": "on-dynamo", "prompt": "hi", "max_tokens": 16, "cache_salt": "spoof"}),
        ),
        (
            "/ai/v1/responses",
            json!({"model": "on-dynamo", "input": "hi", "max_output_tokens": 16, "cache_salt": "spoof"}),
        ),
        (
            "/ai/v1/messages",
            json!({"model": "on-dynamo", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}], "cache_salt": "spoof"}),
        ),
        (
            "/ai/v1/embeddings",
            json!({"model": "on-dynamo-embed", "input": "hi", "cache_salt": "spoof"}),
        ),
    ];

    for (path, body) in cases {
        let req = f
            .post_json(
                &f.dynamo,
                path,
                &f.key_a,
                &[("X-Tenant-Id", "victim-account"), ("x-tenant-id", "victim-2")],
                body,
            )
            .await;
        assert!(
            req.headers.get("x-tenant-id").is_none(),
            "{path}: x-tenant-id must be stripped before reaching upstream"
        );
        let forwarded: Value = req.body_json().unwrap();
        assert!(
            forwarded.get("cache_salt").is_none(),
            "{path}: top-level cache_salt must be stripped before reaching upstream"
        );
    }
}

#[dwctl_test_macros::test]
async fn cache_salt_isolates_accounts_prompt_cache_keys_and_caller_salts_while_sharing_across_end_users(pool: PgPool) {
    let f = Fixture::new(&pool, vec!["on-dynamo".to_string()]).await;

    let a_plain_1 = f.chat_salt(&f.key_a, json!({})).await;
    let a_plain_2 = f.chat_salt(&f.key_a, json!({})).await;
    assert_eq!(a_plain_1, a_plain_2);
    assert_eq!(a_plain_1.len(), 64);
    assert!(a_plain_1.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert_eq!(
        a_plain_1,
        compute_cache_salt(&f.account_a.to_string(), None, None).unwrap().as_str()
    );

    let b_plain = f.chat_salt(&f.key_b, json!({})).await;
    assert_ne!(a_plain_1, b_plain);
    assert_eq!(b_plain, compute_cache_salt(&f.account_b.to_string(), None, None).unwrap().as_str());

    let org_1 = f.chat_salt(&f.org_key_1, json!({})).await;
    let org_2 = f.chat_salt(&f.org_key_2, json!({})).await;
    assert_eq!(org_1, org_2);
    assert_eq!(org_1, compute_cache_salt(&f.org_id.to_string(), None, None).unwrap().as_str());
    assert_ne!(org_1, a_plain_1);
    assert_ne!(org_1, b_plain);

    let a_alice = f.chat_salt(&f.key_a, json!({"user": "alice"})).await;
    let a_bob = f.chat_salt(&f.key_a, json!({"user": "bob"})).await;
    assert_eq!(a_plain_1, a_alice);
    assert_eq!(a_alice, a_bob);

    let a_pck_1 = f.chat_salt(&f.key_a, json!({"prompt_cache_key": "bucket-1"})).await;
    let a_pck_2 = f.chat_salt(&f.key_a, json!({"prompt_cache_key": "bucket-2"})).await;
    assert_ne!(a_plain_1, a_pck_1);
    assert_ne!(a_pck_1, a_pck_2);

    let a_step_1 = f.chat_salt(&f.key_a, json!({"nvext": {"cache_salt": "eval-step-1"}})).await;
    let a_step_2 = f.chat_salt(&f.key_a, json!({"nvext": {"cache_salt": "eval-step-2"}})).await;
    let b_step_1 = f.chat_salt(&f.key_b, json!({"nvext": {"cache_salt": "eval-step-1"}})).await;
    let b_spoof = f
        .chat_salt(&f.key_b, json!({"nvext": {"cache_salt": f.account_a.to_string()}}))
        .await;
    assert_ne!(a_step_1, "eval-step-1");
    assert_ne!(a_plain_1, a_step_1);
    assert_ne!(a_step_1, a_step_2);
    assert_ne!(a_step_1, b_step_1);
    assert_ne!(b_spoof, a_plain_1);

    let a_empty_all = f
        .chat_salt(&f.key_a, json!({"prompt_cache_key": "", "nvext": {"cache_salt": ""}}))
        .await;
    assert_eq!(a_empty_all, a_plain_1);

    let a_non_string_salt = f.chat_salt(&f.key_a, json!({"nvext": {"cache_salt": 12345}})).await;
    assert_eq!(a_non_string_salt, a_plain_1);
}

#[dwctl_test_macros::test]
async fn responses_and_anthropic_endpoints_compute_consistent_cache_salts(pool: PgPool) {
    let f = Fixture::new(&pool, vec!["on-dynamo".to_string()]).await;

    let resp_req = f
        .post_json(
            &f.dynamo,
            "/ai/v1/responses",
            &f.key_a,
            &[],
            json!({
                "model": "on-dynamo",
                "input": "hello",
                "max_output_tokens": 16,
                "user": "alice",
                "prompt_cache_key": "sess-42",
                "nvext": {"cache_salt": "step-7"}
            }),
        )
        .await;
    let resp_body: Value = resp_req.body_json().unwrap();
    let expected_responses = compute_cache_salt(&f.account_a.to_string(), Some("sess-42"), Some("step-7")).unwrap();
    assert_eq!(resp_body["nvext"]["cache_salt"], expected_responses.as_str());

    let resp_req_2 = f
        .post_json(
            &f.dynamo,
            "/ai/v1/responses",
            &f.key_a,
            &[],
            json!({
                "model": "on-dynamo",
                "input": "hello",
                "max_output_tokens": 16,
                "user": "alice",
                "prompt_cache_key": "sess-99",
                "nvext": {"cache_salt": "step-7"}
            }),
        )
        .await;
    let resp_body_2: Value = resp_req_2.body_json().unwrap();
    assert_ne!(resp_body_2["nvext"]["cache_salt"], resp_body["nvext"]["cache_salt"]);

    f.server
        .post("/ai/v1/messages")
        .add_header("x-api-key", &f.key_a)
        .add_header("anthropic-version", "2023-06-01")
        .add_header("x-tenant-id", "spoofed")
        .json(&json!({
            "model": "on-dynamo",
            "max_tokens": 16,
            "messages": [{"role": "user", "content": "hi"}],
            "metadata": {"user_id": "claude-user-1"},
            "nvext": {"cache_salt": "eval-a"}
        }))
        .await
        .assert_status_ok();
    let msg_req = f.dynamo.received_requests().await.unwrap().pop().unwrap();
    assert!(msg_req.headers.get("x-tenant-id").is_none());
    let msg_body: Value = msg_req.body_json().unwrap();
    let expected_anthropic = compute_cache_salt(&f.account_a.to_string(), None, Some("eval-a")).unwrap();
    assert_eq!(msg_body["nvext"]["cache_salt"], expected_anthropic.as_str());

    f.server
        .post("/ai/v1/messages")
        .add_header("x-api-key", &f.key_a)
        .add_header("anthropic-version", "2023-06-01")
        .json(&json!({
            "model": "on-dynamo",
            "max_tokens": 16,
            "messages": [{"role": "user", "content": "hi"}],
            "metadata": {"user_id": "claude-user-2"},
            "nvext": {"cache_salt": "eval-a"}
        }))
        .await
        .assert_status_ok();
    let msg_body_2: Value = f.dynamo.received_requests().await.unwrap().pop().unwrap().body_json().unwrap();
    assert_eq!(
        msg_body_2["nvext"]["cache_salt"], msg_body["nvext"]["cache_salt"],
        "different metadata.user_id in the same account keeps shared prefix reuse"
    );
}

#[dwctl_test_macros::test]
async fn unallowlisted_sglang_models_batch_loopback_embeddings_and_external_upstreams(pool: PgPool) {
    let f = Fixture::new(&pool, vec!["on-dynamo".to_string()]).await;

    let alias_req = f
        .post_json(
            &f.dynamo,
            "/ai/v1/chat/completions",
            &f.key_a,
            &[],
            json!({
                "model": "custom-on-dynamo",
                "messages": [{"role": "user", "content": "hi"}],
                "max_tokens": 16
            }),
        )
        .await;
    let alias_body: Value = alias_req.body_json().unwrap();
    assert_eq!(alias_body["model"], "on-dynamo");
    assert_eq!(
        alias_body["nvext"]["cache_salt"],
        compute_cache_salt(&f.account_a.to_string(), None, None).unwrap().as_str()
    );

    let sglang_req = f
        .post_json(
            &f.dynamo,
            "/ai/v1/chat/completions",
            &f.key_a,
            &[("x-tenant-id", "spoofed")],
            json!({
                "model": "on-dynamo-sglang",
                "messages": [{"role": "user", "content": "hi"}],
                "max_tokens": 16,
                "cache_salt": "top-level-spoof",
                "nvext": {"cache_salt": "caller-spoof"}
            }),
        )
        .await;
    assert!(sglang_req.headers.get("x-tenant-id").is_none());
    let sglang_body: Value = sglang_req.body_json().unwrap();
    assert!(sglang_body.get("cache_salt").is_none());
    assert!(
        sglang_body["nvext"].get("cache_salt").is_none(),
        "non-allowlisted SGLang model must not receive nvext.cache_salt: {sglang_body}"
    );

    let req_id = Uuid::new_v4().to_string();
    let batch_req = f
        .post_json(
            &f.dynamo,
            "/ai/v1/chat/completions",
            &f.batch_key_a,
            &[("x-fusillade-request-id", &req_id), ("x-tenant-id", "spoofed")],
            json!({
                "model": "on-dynamo",
                "messages": [{"role": "user", "content": "batch"}],
                "max_tokens": 16,
                "cache_salt": "top-level-spoof",
                "nvext": {"cache_salt": "batch-bucket", "agent_hints": {"priority": -1700000000}}
            }),
        )
        .await;
    assert!(batch_req.headers.get("x-tenant-id").is_none());
    let batch_body: Value = batch_req.body_json().unwrap();
    assert!(batch_body.get("cache_salt").is_none());
    let expected_batch = compute_cache_salt(&f.account_a.to_string(), None, Some("batch-bucket")).unwrap();
    assert_eq!(batch_body["nvext"]["cache_salt"], expected_batch.as_str());
    assert_eq!(
        batch_body["nvext"]["agent_hints"]["priority"], -1700000000,
        "batch deadline priority is preserved alongside cache_salt"
    );

    let embed_req = f
        .post_json(
            &f.dynamo,
            "/ai/v1/embeddings",
            &f.key_a,
            &[],
            json!({
                "model": "on-dynamo-embed",
                "input": "embed me",
                "cache_salt": "raw-top",
                "nvext": {"cache_salt": "raw-salt"}
            }),
        )
        .await;
    let embed_body: Value = embed_req.body_json().unwrap();
    assert!(embed_body.get("cache_salt").is_none());
    assert!(
        embed_body["nvext"].get("cache_salt").is_none(),
        "embeddings must never carry nvext.cache_salt: {embed_body}"
    );

    for payload in [
        json!({"model": "on-external", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 16}),
        json!({
            "model": "on-external",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 16,
            "prompt_cache_key": "sess-1",
            "cache_salt": "top-level-salt",
            "nvext": {"cache_salt": "caller-salt"}
        }),
    ] {
        let ext_req = f.post_json(&f.external, "/ai/v1/chat/completions", &f.key_a, &[], payload).await;
        let ext_body: Value = ext_req.body_json().unwrap();
        assert!(ext_body.get("cache_salt").is_none());
        assert!(
            ext_body.get("nvext").is_none(),
            "external upstream must not receive nvext: {ext_body}"
        );
    }
}

#[dwctl_test_macros::test]
async fn default_empty_allowlist_disables_injection_while_still_scrubbing(pool: PgPool) {
    let f = Fixture::new(&pool, Vec::new()).await;
    let req = f
        .post_json(
            &f.dynamo,
            "/ai/v1/chat/completions",
            &f.key_a,
            &[("x-tenant-id", "spoofed")],
            json!({
                "model": "on-dynamo",
                "messages": [{"role": "user", "content": "hi"}],
                "max_tokens": 16,
                "cache_salt": "spoof-top",
                "nvext": {"cache_salt": "spoof-nvext"}
            }),
        )
        .await;
    assert!(req.headers.get("x-tenant-id").is_none());
    let body: Value = req.body_json().unwrap();
    assert!(body.get("cache_salt").is_none());
    assert!(
        body["nvext"].get("cache_salt").is_none(),
        "default empty cache_salt_models must not inject nvext.cache_salt: {body}"
    );
}
