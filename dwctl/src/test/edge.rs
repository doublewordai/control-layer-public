
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use serde_json::json;
use sqlx::PgPool;
use url::Url;
use uuid::Uuid;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::{
    api::models::users::Role,
    config::{DaemonEnabled, EdgeConfig, EdgeHostPolicy, MigrationsMode},
    db::{
        handlers::{Deployments, Groups, InferenceEndpoints, Repository},
        models::{
            deployments::{DEFAULT_COMPONENT_POOL, DeploymentComponentCreateDBRequest, DeploymentCreateDBRequest, LoadBalancingStrategy},
            inference_endpoints::{EndpointKind, InferenceEndpointCreateDBRequest},
        },
    },
    test::utils::{create_test_admin_user, create_test_api_key_for_user, create_test_config, create_test_user},
};

const EVERYONE_GROUP_ID: Uuid = Uuid::nil();

fn chat_completion_response(model: &str, reply: &str) -> serde_json::Value {
    json!({
        "id": format!("chatcmpl-{}", Uuid::new_v4().simple()),
        "object": "chat.completion",
        "created": 1700000000,
        "model": model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": reply },
            "finish_reason": "stop"
        }],
        "usage": {
            "prompt_tokens": 11,
            "completion_tokens": 7,
            "total_tokens": 18
        }
    })
}

async fn poll_until<F, Fut>(timeout: Duration, mut cond: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    cond().await
}

#[dwctl_test_macros::test]
#[test_log::test]
async fn test_edge_mode_skips_leader_notification_poller_and_underway_pool(pool: PgPool) {
    let mut config = create_test_config();
    config.background_services.leader_election.enabled = false;
    config.background_services.probe_scheduler.enabled = true;
    config.background_services.batch_daemon.enabled = DaemonEnabled::Always;
    config.background_services.onwards_sync.enabled = true;
    config.background_services.key_policy_sync.enabled = true;
    config.background_services.usage_refresh.enabled = true;
    config.background_services.batch_sla_metrics.enabled = true;
    config.background_services.task_retention.enabled = true;
    config.background_services.prompt_cache_retention.enabled = true;
    config.enable_metrics = true;
    config.enable_analytics = true;
    config.migrations.mode = MigrationsMode::Check;
    config.edge = EdgeConfig {
        enabled: true,
        ..EdgeConfig::default()
    };
    config.validate().expect("edge test config must pass validation");

    let app = crate::Application::new_with_pool(config, Some(pool), None)
        .await
        .expect("Edge application should start cleanly");
    let (server, bg) = app.into_test_server();

    assert!(!bg.is_leader(), "edge pod must never run as leader");
    assert!(!bg.has_task_runner(), "edge pod must skip TaskRunner and underway_pool");

    let tasks = bg.spawned_task_names();
    for forbidden in [
        "leader-election",
        "probe-scheduler",
        "fusillade-daemon",
        "leader-fusillade-daemon",
        "batch-completion",
        "usage-refresh",
        "batch-sla-metrics",
        "task-retention",
        "prompt-cache-retention",
        "reference-cache-sweep",
        "pending-secrets-reconcile",
        "service-accounts-reconcile",
        "create-batch-worker",
        "cascade-batch-state-worker",
        "purge-user-data-worker",
        "analytics-batcher",
        "onwards-daemon-heartbeat",
        "openrouter-listing-refresh",
    ] {
        assert!(
            !tasks.contains(&forbidden),
            "edge mode must not spawn {forbidden}; spawned tasks: {tasks:?}"
        );
    }

    for required in [
        "onwards-config-sync",
        "key-policy-sync",
        "api-key-usage",
        "responses-writer",
        "pool-metrics-sampler",
    ] {
        assert!(
            tasks.contains(&required),
            "edge mode must keep {required} running; spawned tasks: {tasks:?}"
        );
    }

    server.get("/healthz").await.assert_status_ok();
    bg.shutdown().await;
}

#[dwctl_test_macros::test]
#[test_log::test]
async fn test_edge_mode_per_host_routing_zdr_and_self_hosted_only(pool: PgPool) {
    let primary_mock = MockServer::start().await;
    let local_dynamo_mock = MockServer::start().await;
    let failing_dynamo_mock = MockServer::start().await;
    let external_partner_mock = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/ai/v1/chat/completions"))
        .and(header("host", "api.example.com"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-handled-by", "primary")
                .set_body_json(chat_completion_response("remote-model", "from-primary")),
        )
        .mount(&primary_mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/ai/v1/responses"))
        .and(header("host", "api.example.com"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-handled-by", "primary")
                .set_body_json(json!({"id": "resp_primary", "object": "response", "status": "completed"})),
        )
        .mount(&primary_mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/ai/v1/files"))
        .and(header("host", "api.example.com"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-handled-by", "primary")
                .set_body_json(json!({"object": "list", "data": []})),
        )
        .mount(&primary_mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/admin/api/v1/users"))
        .and(header("host", "api.example.com"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-handled-by", "primary")
                .set_body_json(json!({"users": []})),
        )
        .mount(&primary_mock)
        .await;

    Mock::given(method("GET"))
        .and(path("/ai/v1/models"))
        .and(header("host", "api.example.com"))
        .and(header("cookie", "dwctl_session=browser-cookie"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-handled-by", "primary")
                .set_body_json(json!({"object": "list", "data": [{"id": "from-primary-cookie"}]})),
        )
        .mount(&primary_mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(chat_completion_response("local-model", "from-local-dynamo")))
        .mount(&local_dynamo_mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({"error": "dynamo overloaded"})))
        .mount(&failing_dynamo_mock)
        .await;

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(chat_completion_response("external-model", "from-external-partner")))
        .mount(&external_partner_mock)
        .await;

    let admin = create_test_admin_user(&pool, Role::PlatformManager).await;
    let user = create_test_user(&pool, Role::StandardUser).await;
    let api_key = create_test_api_key_for_user(&pool, user.id).await.secret;

    let mut conn = pool.acquire().await.unwrap();
    let mut endpoints_repo = InferenceEndpoints::new(&mut conn);
    let local_ep = endpoints_repo
        .create(&InferenceEndpointCreateDBRequest {
            name: "local-dynamo".to_string(),
            description: None,
            url: local_dynamo_mock.uri().parse().unwrap(),
            api_key: None,
            model_filter: None,
            auth_header_name: None,
            auth_header_prefix: None,
            reasoning_translation: None,
            accepts_scheduling_priority: false,
            created_by: admin.id,
            kind: EndpointKind::Dynamo,
        })
        .await
        .unwrap();
    let failing_ep = endpoints_repo
        .create(&InferenceEndpointCreateDBRequest {
            name: "failing-dynamo".to_string(),
            description: None,
            url: failing_dynamo_mock.uri().parse().unwrap(),
            api_key: None,
            model_filter: None,
            auth_header_name: None,
            auth_header_prefix: None,
            reasoning_translation: None,
            accepts_scheduling_priority: false,
            created_by: admin.id,
            kind: EndpointKind::Dynamo,
        })
        .await
        .unwrap();
    let external_ep = endpoints_repo
        .create(&InferenceEndpointCreateDBRequest {
            name: "external-partner".to_string(),
            description: None,
            url: external_partner_mock.uri().parse().unwrap(),
            api_key: None,
            model_filter: None,
            auth_header_name: None,
            auth_header_prefix: None,
            reasoning_translation: None,
            accepts_scheduling_priority: false,
            created_by: admin.id,
            kind: EndpointKind::External,
        })
        .await
        .unwrap();

    let mut deployments_repo = Deployments::new(&mut conn);
    let local_model = deployments_repo
        .create(
            &DeploymentCreateDBRequest::builder()
                .created_by(admin.id)
                .model_name("local-model".to_string())
                .alias("local-model".to_string())
                .hosted_on(local_ep.id)
                .build(),
        )
        .await
        .unwrap();
    let unlisted_local_model = deployments_repo
        .create(
            &DeploymentCreateDBRequest::builder()
                .created_by(admin.id)
                .model_name("unlisted-local-model".to_string())
                .alias("unlisted-local-model".to_string())
                .hosted_on(local_ep.id)
                .build(),
        )
        .await
        .unwrap();
    let failing_component = deployments_repo
        .create(
            &DeploymentCreateDBRequest::builder()
                .created_by(admin.id)
                .model_name("failing-comp".to_string())
                .alias("failing-comp".to_string())
                .hosted_on(failing_ep.id)
                .build(),
        )
        .await
        .unwrap();
    let external_model = deployments_repo
        .create(
            &DeploymentCreateDBRequest::builder()
                .created_by(admin.id)
                .model_name("external-only-model".to_string())
                .alias("external-only-model".to_string())
                .hosted_on(external_ep.id)
                .build(),
        )
        .await
        .unwrap();
    let fallback_composite = deployments_repo
        .create(
            &DeploymentCreateDBRequest::builder()
                .created_by(admin.id)
                .model_name("fallback-model".to_string())
                .alias("fallback-model".to_string())
                .is_composite(true)
                .lb_strategy(LoadBalancingStrategy::Priority)
                .fallback_enabled(true)
                .fallback_on_status(vec![500])
                .build(),
        )
        .await
        .unwrap();
    deployments_repo
        .add_component(&DeploymentComponentCreateDBRequest {
            composite_model_id: fallback_composite.id,
            deployed_model_id: failing_component.id,
            weight: 100,
            enabled: true,
            sort_order: 1,
            pool: DEFAULT_COMPONENT_POOL.to_string(),
        })
        .await
        .unwrap();
    deployments_repo
        .add_component(&DeploymentComponentCreateDBRequest {
            composite_model_id: fallback_composite.id,
            deployed_model_id: external_model.id,
            weight: 100,
            enabled: true,
            sort_order: 2,
            pool: DEFAULT_COMPONENT_POOL.to_string(),
        })
        .await
        .unwrap();

    let mut groups_repo = Groups::new(&mut conn);
    for dep_id in [local_model.id, unlisted_local_model.id, external_model.id, fallback_composite.id] {
        groups_repo
            .add_deployment_to_group(dep_id, EVERYONE_GROUP_ID, admin.id)
            .await
            .unwrap();
    }
    drop(conn);

    let mut hosts = HashMap::new();
    hosts.insert(
        "api.example.com".to_string(),
        EdgeHostPolicy {
            proxy_to_primary: true,
            force_zdr: false,
            self_hosted_only: false,
            preferred_taints: BTreeMap::from([("region=us".to_string(), 0.5)]),
            ..EdgeHostPolicy::default()
        },
    );
    hosts.insert(
        "api.regional.example.com".to_string(),
        EdgeHostPolicy {
            proxy_to_primary: false,
            force_zdr: true,
            self_hosted_only: true,
            required_taints: vec!["region=us".to_string(), "plane=us".to_string()],
            ..EdgeHostPolicy::default()
        },
    );

    let mut config = create_test_config();
    config.background_services.onwards_sync.enabled = true;
    config.background_services.task_workers.response_writer_batch_size = 1;
    config.enable_request_logging = true;
    config.enable_analytics = true;
    config.onwards.strict_mode = false;
    config.migrations.mode = MigrationsMode::Check;
    config.edge = EdgeConfig {
        enabled: true,
        primary_url: Some(Url::parse(&primary_mock.uri()).unwrap()),
        primary_host: Some("api.example.com".to_string()),
        local_models: vec!["local-model".to_string()],
        run_analytics_projector: false,
        default_host_policy: EdgeHostPolicy::default(),
        hosts,
        ..EdgeConfig::default()
    };
    config.validate().expect("edge test config must pass validation");

    let app = crate::Application::new_with_pool(config, Some(pool.clone()), None)
        .await
        .expect("Edge application should start");
    let (server, bg) = app.into_test_server();
    bg.sync_onwards_config(&pool).await.unwrap();


    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "remote-model",
            "messages": [{"role": "user", "content": "route to primary"}]
        }))
        .await;
    resp.assert_status_ok();
    assert_eq!(resp.header("x-handled-by"), "primary");
    assert_eq!(resp.json::<serde_json::Value>()["choices"][0]["message"]["content"], "from-primary");

    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "local-model",
            "service_tier": "flex",
            "messages": [{"role": "user", "content": "flex"}]
        }))
        .await;
    resp.assert_status_ok();
    assert_eq!(resp.header("x-handled-by"), "primary");

    let resp = server
        .post("/ai/v1/responses")
        .add_header("host", "api.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "local-model",
            "background": true,
            "input": "bg"
        }))
        .await;
    resp.assert_status_ok();
    assert_eq!(resp.header("x-handled-by"), "primary");

    let resp = server
        .get("/ai/v1/files")
        .add_header("host", "api.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .await;
    resp.assert_status_ok();
    assert_eq!(resp.header("x-handled-by"), "primary");

    let resp = server.get("/admin/api/v1/users").add_header("host", "api.example.com").await;
    resp.assert_status_ok();
    assert_eq!(resp.header("x-handled-by"), "primary");

    let resp = server
        .get("/ai/v1/models")
        .add_header("host", "api.example.com")
        .add_header("cookie", "dwctl_session=browser-cookie")
        .await;
    resp.assert_status_ok();
    assert_eq!(resp.header("x-handled-by"), "primary");

    let resp = server
        .get("/ai/v1/models")
        .add_header("host", "api.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .await;
    resp.assert_status_ok();
    let models_json: serde_json::Value = resp.json();
    assert!(
        models_json["data"].as_array().unwrap().iter().any(|m| m["id"] == "local-model"),
        "local /ai/v1/models must list local-model: {models_json}"
    );

    let outbox_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM analytics_outbox WHERE payload->>'uri' NOT LIKE '%/models'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(outbox_before, 0, "proxied requests must not create local analytics/billing rows");

    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "local-model",
            "messages": [{"role": "user", "content": "hello local"}],
            "nvext": {
                "routing_constraints": {
                    "required_taints": ["evil"],
                    "preferred_taints": {"evil": 99.0}
                }
            }
        }))
        .await;
    resp.assert_status_ok();
    assert_eq!(
        resp.json::<serde_json::Value>()["choices"][0]["message"]["content"],
        "from-local-dynamo"
    );
    {
        let dynamo_reqs = local_dynamo_mock.received_requests().await.unwrap();
        assert_eq!(dynamo_reqs.len(), 1);
        let upstream_body: serde_json::Value = serde_json::from_slice(&dynamo_reqs[0].body).unwrap();
        assert_eq!(
            upstream_body["nvext"]["routing_constraints"],
            json!({"preferred_taints": {"region=us": 0.5}}),
            "api.example.com must scrub client taints and stamp only host preferred_taints"
        );
    }

    assert!(
        poll_until(Duration::from_secs(10), || async {
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM analytics_outbox WHERE payload->>'uri' NOT LIKE '%/models'")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            count == 1
        })
        .await,
        "local request on edge pod must write durable outbox row for billing"
    );


    for (m, p) in [("GET", "/ai/v1/files"), ("POST", "/ai/v1/batches"), ("GET", "/admin/api/v1/users")] {
        let req = if m == "POST" { server.post(p) } else { server.get(p) };
        let resp = req
            .add_header("host", "api.regional.example.com")
            .add_header("authorization", format!("Bearer {api_key}"))
            .await;
        resp.assert_status(StatusCode::NOT_IMPLEMENTED);
        assert_eq!(resp.json::<serde_json::Value>()["error"]["code"], "unsupported_regional_endpoint");
    }

    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.regional.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "local-model",
            "service_tier": "flex",
            "messages": [{"role": "user", "content": "flex"}]
        }))
        .await;
    resp.assert_status(StatusCode::NOT_IMPLEMENTED);

    let resp = server
        .post("/ai/v1/responses")
        .add_header("host", "api.regional.example.com.")
        .add_header("authorization", format!("Bearer {api_key}"))
        .add_header("x-fusillade-request-id", Uuid::new_v4().to_string())
        .add_header("x-doubleword-user", "spoofed@example.com")
        .json(&json!({
            "model": "local-model",
            "input": "continue",
            "previous_response_id": format!("resp_{}", Uuid::new_v4())
        }))
        .await;
    resp.assert_status(StatusCode::BAD_REQUEST);
    let err: serde_json::Value = resp.json();
    assert_eq!(err["error"]["code"], "zdr_state_not_supported");
    assert_eq!(err["error"]["param"], "previous_response_id");

    let secret_prompt = "STRICT_ZDR_SECRET_PROMPT_MARKER";
    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.regional.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "unlisted-local-model",
            "messages": [{"role": "user", "content": secret_prompt}],
            "nvext": {
                "routing_constraints": {
                    "required_taints": ["region=eu"],
                    "preferred_taints": {"region=eu": 10.0}
                }
            }
        }))
        .await;
    resp.assert_status_ok();
    assert_eq!(
        resp.json::<serde_json::Value>()["choices"][0]["message"]["content"],
        "from-local-dynamo"
    );

    let resp = server
        .post("/ai/v1/responses")
        .add_header("host", "api.regional.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "local-model",
            "input": "hello responses",
            "nvext": {"routing_constraints": {"required_taints": ["evil"]}}
        }))
        .await;
    resp.assert_status_ok();

    let resp = server
        .post("/ai/v1/messages")
        .add_header("host", "api.regional.example.com")
        .add_header("x-api-key", &api_key)
        .add_header("anthropic-version", "2023-06-01")
        .json(&json!({
            "model": "local-model",
            "max_tokens": 32,
            "messages": [{"role": "user", "content": "hello anthropic"}],
            "nvext": {"routing_constraints": {"required_taints": ["evil"]}}
        }))
        .await;
    resp.assert_status_ok();

    {
        let dynamo_reqs = local_dynamo_mock.received_requests().await.unwrap();
        assert_eq!(dynamo_reqs.len(), 4, "expected 1 global + 3 regional Dynamo requests");
        for (idx, req) in dynamo_reqs.iter().skip(1).enumerate() {
            let upstream_body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(
                upstream_body["nvext"]["routing_constraints"],
                json!({"required_taints": ["region=us", "plane=us"]}),
                "regional request #{idx} must carry ONLY host required_taints through to Dynamo"
            );
        }
    }

    assert!(
        poll_until(Duration::from_secs(10), || async {
            let outbox_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM analytics_outbox")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            let fusillade_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM fusillade.requests")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            let outlet_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outlet.http_responses")
                .fetch_one(&pool)
                .await
                .unwrap_or(0);
            outbox_count >= 2 && fusillade_count >= 2 && outlet_count >= 2
        })
        .await,
        "ZDR request must still publish analytics_outbox billing row and complete outlet/fusillade flush"
    );

    let non_zdr_outlet_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outlet.http_requests WHERE body::text LIKE '%hello local%'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(non_zdr_outlet_rows, 1, "non-ZDR host must still persist request bodies in outlet");

    let outlet_req_leaks: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM outlet.http_requests WHERE body::text LIKE '%STRICT_ZDR_SECRET_PROMPT_MARKER%'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        outlet_req_leaks, 0,
        "force_zdr host must never persist request bodies in outlet.http_requests"
    );

    let outlet_null_resp_bodies: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM outlet.http_responses WHERE body IS NULL")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        outlet_null_resp_bodies >= 1,
        "force_zdr host must blank response body in outlet.http_responses"
    );

    let fusillade_req_leaks: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM fusillade.request_templates WHERE body LIKE '%STRICT_ZDR_SECRET_PROMPT_MARKER%'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        fusillade_req_leaks, 0,
        "force_zdr host must never persist request bodies in fusillade.request_templates"
    );

    let zdr_fusillade_resp_body: Option<String> = sqlx::query_scalar(
        "SELECT r.response_body FROM fusillade.requests r \
         JOIN fusillade.request_templates rt ON rt.id = r.template_id \
         WHERE rt.model = 'unlisted-local-model' LIMIT 1",
    )
    .fetch_optional(&pool)
    .await
    .unwrap()
    .flatten();
    assert!(
        zdr_fusillade_resp_body.as_deref().unwrap_or("").is_empty(),
        "force_zdr host must blank fusillade response_body, got: {zdr_fusillade_resp_body:?}"
    );

    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.regional.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "external-only-model",
            "messages": [{"role": "user", "content": "should not leave region"}]
        }))
        .await;
    resp.assert_status(StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp.json::<serde_json::Value>()["error"]["code"], "no_eligible_provider");

    let resp = server
        .post("/ai/v1/chat/completions")
        .add_header("host", "api.regional.example.com")
        .add_header("authorization", format!("Bearer {api_key}"))
        .json(&json!({
            "model": "fallback-model",
            "messages": [{"role": "user", "content": "do not fail over to external"}]
        }))
        .await;
    assert!(resp.status_code().is_server_error());
    assert!(
        external_partner_mock.received_requests().await.unwrap().is_empty(),
        "self_hosted_only host must never contact ProviderKind::External targets"
    );
    assert!(
        !failing_dynamo_mock.received_requests().await.unwrap().is_empty(),
        "self_hosted_only host should still attempt self-hosted Dynamo member"
    );

    bg.shutdown().await;
}
