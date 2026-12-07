
use axum::http::StatusCode;
use chrono::{Duration, Utc};
use serde_json::{Value, json};
use sqlx::PgPool;
use utoipa::OpenApi;
use uuid::Uuid;
use wiremock::matchers::{body_string_contains, header, method, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

use crate::{
    api::models::{
        supplier::{SupplierMeResponse, SupplierOrganizationResponse, SupplierOverviewResponse},
        users::{Role, UserResponse},
    },
    clickhouse::SupplierClickhouseConfig,
    openapi::AdminApiDoc,
    test::utils::{
        add_auth_headers, add_org_member, create_test_admin_user, create_test_app, create_test_app_with_config, create_test_config,
        create_test_org, create_test_user,
    },
};

fn add_headers(req: axum_test::TestRequest, headers: &[(String, String)], active_org: Option<Uuid>) -> axum_test::TestRequest {
    let mut req = req
        .add_header(headers[0].0.as_str(), headers[0].1.as_str())
        .add_header(headers[1].0.as_str(), headers[1].1.as_str());
    if let Some(org_id) = active_org {
        req = req.add_header("x-organization-id", org_id.to_string());
    }
    req
}

fn mock_supplier_clickhouse(server: &MockServer) -> SupplierClickhouseConfig {
    SupplierClickhouseConfig {
        endpoint_url: server.uri(),
        database: "clay".to_string(),
        user: "dwctl_supplier".to_string(),
        password: "test-reader-password".to_string(),
        timeout_secs: 10,
    }
}

#[dwctl_test_macros::test]
async fn admin_crud_and_unique_constraints(pool: PgPool) {
    let (server, _bg) = create_test_app(pool.clone(), false).await;
    let admin = create_test_admin_user(&pool, Role::PlatformManager).await;
    let standard = create_test_user(&pool, Role::StandardUser).await;
    let org_a = create_test_org(&pool, standard.id).await;
    let org_b = create_test_org(&pool, standard.id).await;

    let admin_headers = add_auth_headers(&admin);
    let user_headers = add_auth_headers(&standard);

    add_headers(server.get("/admin/api/v1/admin/supplier-organizations"), &user_headers, None)
        .await
        .assert_status_forbidden();
    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &user_headers, None)
        .json(&json!({
            "organization_id": org_a.id,
            "supplier_name": "acmecompute",
            "show_revenue": false
        }))
        .await
        .assert_status_forbidden();
    add_headers(
        server.patch(&format!("/admin/api/v1/admin/supplier-organizations/{}", org_a.id)),
        &user_headers,
        None,
    )
    .json(&json!({ "show_revenue": true }))
    .await
    .assert_status_forbidden();
    add_headers(
        server.delete(&format!("/admin/api/v1/admin/supplier-organizations/{}", org_a.id)),
        &user_headers,
        None,
    )
    .await
    .assert_status_forbidden();

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": standard.id,
            "supplier_name": "individualsupplier",
            "show_revenue": false
        }))
        .await
        .assert_status(StatusCode::BAD_REQUEST);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": Uuid::new_v4(),
            "supplier_name": "missingorg",
            "show_revenue": false
        }))
        .await
        .assert_status(StatusCode::NOT_FOUND);

    let too_long_name = "a".repeat(21);
    for invalid_name in [
        "",
        "   ",
        "AcmeCompute",
        "acme-compute",
        "acme_compute",
        "acme compute",
        too_long_name.as_str(),
    ] {
        add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
            .json(&json!({
                "organization_id": org_a.id,
                "supplier_name": invalid_name,
                "show_revenue": false
            }))
            .await
            .assert_status(StatusCode::BAD_REQUEST);
    }

    let create_resp = add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": org_a.id,
            "supplier_name": "acmecompute",
            "show_revenue": false
        }))
        .await;
    create_resp.assert_status(StatusCode::CREATED);
    let created: SupplierOrganizationResponse = create_resp.json();
    assert_eq!(created.organization_id, org_a.id);
    assert_eq!(created.supplier_name, "acmecompute");
    assert!(!created.show_revenue);
    assert_eq!(created.organization_name.as_deref(), Some("Test Organization"));

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": org_a.id,
            "supplier_name": "acmecompute2",
            "show_revenue": false
        }))
        .await
        .assert_status(StatusCode::CONFLICT);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": org_b.id,
            "supplier_name": "acmecompute",
            "show_revenue": true
        }))
        .await
        .assert_status(StatusCode::CONFLICT);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": org_b.id,
            "supplier_name": "betacloud",
            "show_revenue": true
        }))
        .await
        .assert_status(StatusCode::CREATED);

    let list_resp = add_headers(server.get("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None).await;
    list_resp.assert_status_ok();
    let list: Vec<SupplierOrganizationResponse> = list_resp.json();
    assert_eq!(list.len(), 2);

    for invalid_name in ["AcmeRenamed", "acme-renamed", "", too_long_name.as_str()] {
        add_headers(
            server.patch(&format!("/admin/api/v1/admin/supplier-organizations/{}", org_a.id)),
            &admin_headers,
            None,
        )
        .json(&json!({ "supplier_name": invalid_name }))
        .await
        .assert_status(StatusCode::BAD_REQUEST);
    }

    add_headers(
        server.patch(&format!("/admin/api/v1/admin/supplier-organizations/{}", org_a.id)),
        &admin_headers,
        None,
    )
    .json(&json!({ "supplier_name": "betacloud" }))
    .await
    .assert_status(StatusCode::CONFLICT);

    let patch_resp = add_headers(
        server.patch(&format!("/admin/api/v1/admin/supplier-organizations/{}", org_a.id)),
        &admin_headers,
        None,
    )
    .json(&json!({
        "supplier_name": "acmerenamed",
        "show_revenue": true
    }))
    .await;
    patch_resp.assert_status_ok();
    let updated: SupplierOrganizationResponse = patch_resp.json();
    assert_eq!(updated.supplier_name, "acmerenamed");
    assert!(updated.show_revenue);

    let missing_id = Uuid::new_v4();
    add_headers(
        server.patch(&format!("/admin/api/v1/admin/supplier-organizations/{missing_id}")),
        &admin_headers,
        None,
    )
    .json(&json!({ "show_revenue": false }))
    .await
    .assert_status(StatusCode::NOT_FOUND);
    add_headers(
        server.delete(&format!("/admin/api/v1/admin/supplier-organizations/{missing_id}")),
        &admin_headers,
        None,
    )
    .await
    .assert_status(StatusCode::NOT_FOUND);

    add_headers(
        server.delete(&format!("/admin/api/v1/admin/supplier-organizations/{}", org_a.id)),
        &admin_headers,
        None,
    )
    .await
    .assert_status(StatusCode::NO_CONTENT);

    let list_after: Vec<SupplierOrganizationResponse> =
        add_headers(server.get("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
            .await
            .json();
    assert_eq!(list_after.len(), 1);
    assert_eq!(list_after[0].organization_id, org_b.id);
}

#[dwctl_test_macros::test]
async fn users_current_and_supplier_me_and_unconfigured_clickhouse(pool: PgPool) {
    let (server, _bg) = create_test_app(pool.clone(), false).await;
    let admin = create_test_admin_user(&pool, Role::PlatformManager).await;
    let member = create_test_user(&pool, Role::StandardUser).await;
    let outsider = create_test_user(&pool, Role::StandardUser).await;
    let regular_org = create_test_org(&pool, member.id).await;
    let supplier_org = create_test_org(&pool, member.id).await;

    let admin_headers = add_auth_headers(&admin);
    let member_headers = add_auth_headers(&member);
    let outsider_headers = add_auth_headers(&outsider);

    let before: UserResponse = add_headers(server.get("/admin/api/v1/users/current"), &member_headers, None)
        .await
        .json();
    assert!(!before.has_partner_access);
    assert!(!before.has_supplier_staff_access);
    assert!(before.supplier_organization_ids.is_empty());

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": supplier_org.id,
            "supplier_name": "acmecompute",
            "show_revenue": true
        }))
        .await
        .assert_status(StatusCode::CREATED);

    let after: UserResponse = add_headers(server.get("/admin/api/v1/users/current"), &member_headers, None)
        .await
        .json();
    assert!(after.has_partner_access);
    assert!(!after.has_supplier_staff_access);
    assert_eq!(after.supplier_organization_ids, vec![supplier_org.id]);

    add_headers(server.get("/admin/api/v1/supplier/me"), &member_headers, None)
        .await
        .assert_status_forbidden();
    add_headers(server.get("/admin/api/v1/supplier/overview"), &member_headers, None)
        .await
        .assert_status_forbidden();

    let me_via_query_resp = add_headers(
        server.get(&format!("/admin/api/v1/supplier/me?organization_id={}", supplier_org.id)),
        &member_headers,
        None,
    )
    .await;
    me_via_query_resp.assert_status_ok();
    let me_via_query: SupplierMeResponse = me_via_query_resp.json();
    assert_eq!(me_via_query.organization_id, supplier_org.id);
    assert_eq!(me_via_query.organization_name, "Test Organization");
    assert!(me_via_query.show_revenue);
    assert!(!me_via_query.is_staff_view);

    add_headers(
        server.get(&format!("/admin/api/v1/supplier/me?organization_id={}", regular_org.id)),
        &member_headers,
        None,
    )
    .await
    .assert_status_forbidden();
    add_headers(
        server.get(&format!("/admin/api/v1/supplier/me?organization_id={}", supplier_org.id)),
        &outsider_headers,
        None,
    )
    .await
    .assert_status_forbidden();

    add_headers(server.get("/admin/api/v1/supplier/me"), &member_headers, Some(regular_org.id))
        .await
        .assert_status_forbidden();
    add_headers(server.get("/admin/api/v1/supplier/overview"), &member_headers, Some(regular_org.id))
        .await
        .assert_status_forbidden();

    add_headers(server.get("/admin/api/v1/supplier/me"), &outsider_headers, Some(supplier_org.id))
        .await
        .assert_status_forbidden();

    let me_resp = add_headers(server.get("/admin/api/v1/supplier/me"), &member_headers, Some(supplier_org.id)).await;
    me_resp.assert_status_ok();
    let me: SupplierMeResponse = me_resp.json();
    assert_eq!(me.organization_id, supplier_org.id);
    assert_eq!(me.organization_name, "Test Organization");
    assert!(me.show_revenue);
    assert!(!me.is_staff_view);

    add_headers(
        server.get("/admin/api/v1/supplier/overview?range=invalid"),
        &member_headers,
        Some(supplier_org.id),
    )
    .await
    .assert_status(StatusCode::BAD_REQUEST);

    add_headers(
        server.get("/admin/api/v1/supplier/overview?range=24h"),
        &member_headers,
        Some(supplier_org.id),
    )
    .await
    .assert_status(StatusCode::SERVICE_UNAVAILABLE);
}

#[dwctl_test_macros::test]
async fn overview_enforces_tenant_isolation_stale_heartbeats_and_revenue_gating(pool: PgPool) {
    let ch_mock = MockServer::start().await;
    let mut config = create_test_config();
    config.supplier_clickhouse = Some(mock_supplier_clickhouse(&ch_mock));

    let (server, _bg) = create_test_app_with_config(pool.clone(), config, false).await;
    let admin = create_test_admin_user(&pool, Role::PlatformManager).await;
    let user_a = create_test_user(&pool, Role::StandardUser).await;
    let user_b = create_test_user(&pool, Role::StandardUser).await;
    let org_a = create_test_org(&pool, user_a.id).await;
    let org_b = create_test_org(&pool, user_b.id).await;

    let admin_headers = add_auth_headers(&admin);
    let user_a_headers = add_auth_headers(&user_a);
    let user_b_headers = add_auth_headers(&user_b);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": org_a.id,
            "supplier_name": "acmecompute",
            "show_revenue": false
        }))
        .await
        .assert_status(StatusCode::CREATED);
    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": org_b.id,
            "supplier_name": "betacloud",
            "show_revenue": true
        }))
        .await
        .assert_status(StatusCode::CREATED);

    let now = Utc::now();
    let fresh_ts = (now - Duration::seconds(20)).format("%Y-%m-%d %H:%M:%S.000").to_string();
    let stale_ts = (now - Duration::seconds(180)).format("%Y-%m-%d %H:%M:%S.000").to_string();
    let bucket_ts = (now - Duration::hours(2)).format("%Y-%m-%d %H:00:00").to_string();
    let outage_bucket_ts = (now - Duration::hours(4)).format("%Y-%m-%d %H:00:00").to_string();

    Mock::given(method("POST"))
        .and(header("x-clickhouse-user", "dwctl_supplier"))
        .and(header("x-clickhouse-key", "test-reader-password"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "acmecompute"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("INTERVAL 30 DAY"))
        .and(body_string_contains("groupUniqArrayIf"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"site\":\"us-east-1\",\"external_id\":\"cluster-alpha\",\"platform\":\"kubernetes\",\"status\":\"connected\",\"gpu_types\":[\"H100\"],\"last_seen_at\":\"{fresh_ts}\"}}\n\
             {{\"site\":\"eu-west-2\",\"external_id\":\"\",\"platform\":\"kubernetes\",\"status\":\"connected\",\"gpu_types\":[\"H100\"],\"last_seen_at\":\"{stale_ts}\"}}\n\
             {{\"site\":\"ap-northeast-1\",\"external_id\":\"\",\"platform\":\"kubernetes\",\"status\":\"disconnected\",\"gpu_types\":[\"H100\"],\"last_seen_at\":\"{fresh_ts}\"}}\n"
        )))
        .expect(1)
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "acmecompute"))
        .and(query_param("param_site", "all"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("site_avg_offered_gpus"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"offered_gpus\":16.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "acmecompute"))
        .and(query_param("param_site", "all"))
        .and(body_string_contains("supplier_gpu_accruals_current"))
        .and(body_string_contains("sum(gpu_seconds)"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"gpu_seconds\":14400.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("param_supplier", "acmecompute"))
        .and(body_string_contains("supplier_pool_revenue_hourly"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ch_mock)
        .await;

    let resp_a = add_headers(
        server.get("/admin/api/v1/supplier/overview?range=24h&supplier=betacloud&supplier_name=betacloud"),
        &user_a_headers,
        Some(org_a.id),
    )
    .await;
    resp_a.assert_status_ok();
    let body_a: Value = resp_a.json();
    let parsed_a: SupplierOverviewResponse = serde_json::from_value(body_a.clone()).unwrap();

    assert!(!parsed_a.show_revenue);
    assert_eq!(parsed_a.range, "24h");
    assert_eq!(parsed_a.site, "all");
    assert_eq!(parsed_a.sites_connected, 1);
    assert_eq!(parsed_a.sites_disconnected, 1);
    assert_eq!(parsed_a.sites_unknown, 1);
    assert_eq!(parsed_a.sites_total, 3);
    assert_eq!(parsed_a.disconnected_sites.len(), 1);
    assert_eq!(parsed_a.disconnected_sites[0].site, "ap-northeast-1");
    assert_eq!(parsed_a.disconnected_sites[0].display_label, "ap-northeast-1");
    assert_eq!(parsed_a.sites.iter().find(|s| s.site == "eu-west-2").unwrap().status, "unknown");
    assert_eq!(parsed_a.kpis.gpu_hours_used, 4.0);
    assert_eq!(parsed_a.kpis.revenue_usd, None);
    assert_eq!(parsed_a.kpis.revenue_per_gpu_hr_usd, None);
    assert!(body_a["kpis"]["revenue_usd"].is_null());
    assert!(body_a["kpis"]["revenue_per_gpu_hr_usd"].is_null());
    assert_eq!(parsed_a.timeseries.len(), 24);
    assert!(parsed_a.timeseries.last().unwrap().is_partial);
    assert!(parsed_a.timeseries[..23].iter().all(|p| !p.is_partial));
    assert!(
        parsed_a
            .timeseries
            .iter()
            .all(|p| p.revenue_usd.is_none() && p.revenue_per_gpu_hr_usd.is_none())
    );

    add_headers(
        server.get("/admin/api/v1/supplier/overview?range=24h"),
        &user_a_headers,
        Some(org_b.id),
    )
    .await
    .assert_status_forbidden();

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("INTERVAL 30 DAY"))
        .and(body_string_contains("groupUniqArrayIf"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"site\":\"us-west-1\",\"external_id\":\"cluster-beta\",\"platform\":\"kubernetes\",\"status\":\"connected\",\"gpu_types\":[\"B200\"],\"last_seen_at\":\"{fresh_ts}\"}}\n"
        )))
        .expect(1)
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(query_param("param_site", "us-west-1"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("site_avg_offered_gpus"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"offered_gpus\":8.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(query_param("param_site", "us-west-1"))
        .and(body_string_contains("supplier_gpu_accruals_current"))
        .and(body_string_contains("sum(gpu_seconds)"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"gpu_seconds\":28800.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(query_param("param_site", "us-west-1"))
        .and(body_string_contains("supplier_pool_revenue_hourly"))
        .and(body_string_contains("pr.compute_pool IN ("))
        .and(body_string_contains("SELECT DISTINCT pool"))
        .and(body_string_contains(
            "startsWith(pr.compute_pool, concat({supplier:String}, '-', {site:String}, '-'))",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"bucket\":\"{outage_bucket_ts}\",\"revenue_usd\":50.0}}\n\
             {{\"bucket\":\"{bucket_ts}\",\"revenue_usd\":200.0}}\n"
        )))
        .expect(1)
        .mount(&ch_mock)
        .await;

    let resp_b = add_headers(
        server.get("/admin/api/v1/supplier/overview?range=24h&site=us-west-1"),
        &user_b_headers,
        Some(org_b.id),
    )
    .await;
    resp_b.assert_status_ok();
    let body_b: Value = resp_b.json();
    let parsed_b: SupplierOverviewResponse = serde_json::from_value(body_b.clone()).unwrap();

    assert!(parsed_b.show_revenue);
    assert_eq!(parsed_b.site, "us-west-1");
    assert_eq!(parsed_b.kpis.gpu_hours_used, 8.0);
    assert_eq!(parsed_b.kpis.revenue_usd, Some(250.0));
    assert_eq!(parsed_b.kpis.revenue_per_gpu_hr_usd, Some(31.25));

    let active_points: Vec<_> = parsed_b.timeseries.iter().filter(|p| p.gpu_hours_used > 0.0).collect();
    assert_eq!(active_points.len(), 1);
    assert_eq!(active_points[0].used_gpus, 8.0);
    assert_eq!(active_points[0].offered_gpus, 8.0);
    assert_eq!(active_points[0].revenue_usd, Some(200.0));
    assert_eq!(active_points[0].revenue_per_gpu_hr_usd, Some(25.0));

    let outage_points: Vec<_> = body_b["timeseries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["gpu_hours_used"].as_f64() == Some(0.0) && p["revenue_usd"].as_f64() == Some(50.0))
        .collect();
    assert_eq!(outage_points.len(), 1);
    assert!(outage_points[0]["revenue_per_gpu_hr_usd"].is_null());

    let zero_points: Vec<_> = body_b["timeseries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|p| p["gpu_hours_used"].as_f64() == Some(0.0) && p["revenue_usd"].as_f64() == Some(0.0))
        .collect();
    assert_eq!(zero_points.len(), 22);
    for point in zero_points {
        assert_eq!(point["revenue_usd"].as_f64(), Some(0.0));
        assert!(point["revenue_per_gpu_hr_usd"].is_null(), "expected null, got {point}");
    }
}

#[dwctl_test_macros::test]
async fn overview_supports_7d_30d_and_custom_ranges_and_deduplicates_multi_nodeclaim_revenue(pool: PgPool) {
    let ch_mock = MockServer::start().await;
    let mut config = create_test_config();
    config.supplier_clickhouse = Some(mock_supplier_clickhouse(&ch_mock));

    let (server, _bg) = create_test_app_with_config(pool.clone(), config, false).await;
    let admin = create_test_admin_user(&pool, Role::PlatformManager).await;
    let member = create_test_user(&pool, Role::StandardUser).await;
    let supplier_org = create_test_org(&pool, member.id).await;

    let admin_headers = add_auth_headers(&admin);
    let member_headers = add_auth_headers(&member);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": supplier_org.id,
            "supplier_name": "gammainfra",
            "show_revenue": true
        }))
        .await
        .assert_status(StatusCode::CREATED);

    let now = Utc::now();
    let fresh_ts = (now - Duration::seconds(10)).format("%Y-%m-%d %H:%M:%S.000").to_string();

    let bucket_ts = "2026-11-26 00:00:00";

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "gammainfra"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("INTERVAL 30 DAY"))
        .and(body_string_contains("groupUniqArrayIf"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"site\":\"us-east-1\",\"external_id\":\"cluster-gamma\",\"platform\":\"kubernetes\",\"status\":\"connected\",\"gpu_types\":[\"H100\",\"B200\"],\"last_seen_at\":\"{fresh_ts}\"}}\n"
        )))
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "gammainfra"))
        .and(query_param("param_bucket_secs", "21600"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("site_avg_offered_gpus"))
        .and(body_string_contains("GROUP BY bucket, site, timestamp"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"offered_gpus\":16.0}}\n")))
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "gammainfra"))
        .and(query_param("param_bucket_secs", "21600"))
        .and(body_string_contains("supplier_gpu_accruals_current"))
        .and(body_string_contains("sum(gpu_seconds)"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"gpu_seconds\":43200.0}}\n")))
        .mount(&ch_mock)
        .await;

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "gammainfra"))
        .and(query_param("param_bucket_secs", "21600"))
        .and(body_string_contains("supplier_pool_revenue_hourly"))
        .and(body_string_contains("pr.compute_pool IN ("))
        .and(body_string_contains("SELECT DISTINCT pool"))
        .and(body_string_contains("startsWith(pr.compute_pool, concat({supplier:String}, '-'))"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"revenue_usd\":240.0}}\n")))
        .mount(&ch_mock)
        .await;

    let resp = add_headers(
        server.get("/admin/api/v1/supplier/overview?range=custom&start_date=2026-11-25&end_date=2026-12-01"),
        &member_headers,
        Some(supplier_org.id),
    )
    .await;
    resp.assert_status_ok();
    let parsed: SupplierOverviewResponse = resp.json();
    assert_eq!(parsed.range, "custom");
    assert_eq!(parsed.period_label, "Nov 25 – Dec 1, 2026");
    assert_eq!(parsed.timeseries.len(), 28);
    assert!(parsed.timeseries.iter().all(|p| !p.is_partial));
    assert_eq!(parsed.kpis.gpu_hours_used, 12.0);
    assert_eq!(parsed.kpis.revenue_usd, Some(240.0));
    assert_eq!(parsed.kpis.revenue_per_gpu_hr_usd, Some(20.0));

    let active = parsed
        .timeseries
        .iter()
        .find(|p| p.gpu_hours_used > 0.0)
        .expect("active 6h bucket present");
    assert_eq!(active.gpu_hours_used, 12.0);
    assert_eq!(active.used_gpus, 2.0);
    assert_eq!(active.offered_gpus, 16.0);
    assert_eq!(active.revenue_usd, Some(240.0));
    assert_eq!(active.revenue_per_gpu_hr_usd, Some(20.0));

    let received = ch_mock.received_requests().await.expect("wiremock recorded requests");
    assert_eq!(received.len(), 4);
    for req in &received {
        assert!(
            req.url.query().unwrap_or_default().contains("max_execution_time=10"),
            "missing max_execution_time query param: {}",
            req.url
        );
        let sql = std::str::from_utf8(&req.body).expect("utf-8 SQL body");
        assert!(!sql.contains("http_analytics"), "must not touch http_analytics: {sql}");
        assert!(!sql.contains("clay.users"), "must not touch clay.users: {sql}");
    }
}

#[dwctl_test_macros::test]
async fn invite_email_routes_to_partner_portal_url_only_for_supplier_orgs(pool: PgPool) {
    let email_dir = tempfile::tempdir().expect("create temp email dir");
    let mut config = create_test_config();
    config.dashboard_url = "https://app.example.com".to_string();
    config.partner_portal_url = Some("https://partners.example.com/".to_string());
    config.email.transport = crate::config::EmailTransportConfig::File {
        path: email_dir.path().to_string_lossy().to_string(),
    };

    let (server, _bg) = create_test_app_with_config(pool.clone(), config, false).await;
    let admin = create_test_admin_user(&pool, Role::PlatformManager).await;
    let owner = create_test_user(&pool, Role::StandardUser).await;
    let supplier_org = create_test_org(&pool, owner.id).await;
    let normal_org = create_test_org(&pool, owner.id).await;

    let admin_headers = add_auth_headers(&admin);
    let owner_headers = add_auth_headers(&owner);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &admin_headers, None)
        .json(&json!({
            "organization_id": supplier_org.id,
            "supplier_name": "acmecompute",
            "show_revenue": false
        }))
        .await
        .assert_status(StatusCode::CREATED);

    let read_emails = || -> Vec<String> {
        let mut entries: Vec<_> = std::fs::read_dir(email_dir.path()).unwrap().filter_map(|e| e.ok()).collect();
        entries.sort_by_key(|e| e.metadata().and_then(|m| m.modified()).ok());
        entries.into_iter().map(|e| std::fs::read_to_string(e.path()).unwrap()).collect()
    };

    let supplier_invite_resp = add_headers(
        server.post(&format!("/admin/api/v1/organizations/{}/invites", supplier_org.id)),
        &owner_headers,
        None,
    )
    .json(&json!({
        "email": "partner-member@example.com",
        "role": "member"
    }))
    .await;
    supplier_invite_resp.assert_status(StatusCode::CREATED);
    let invite_id: Uuid = supplier_invite_resp.json::<Value>()["id"].as_str().unwrap().parse().unwrap();

    let emails_after_supplier = read_emails();
    assert_eq!(emails_after_supplier.len(), 1);
    assert!(
        emails_after_supplier[0].contains("https://partners.example.com/org-invite?token="),
        "supplier org invite should use partner_portal_url: {}",
        emails_after_supplier[0]
    );
    assert!(!emails_after_supplier[0].contains("https://app.example.com/org-invite"));

    add_headers(
        server.post(&format!(
            "/admin/api/v1/organizations/{}/invites/{}/resend",
            supplier_org.id, invite_id
        )),
        &owner_headers,
        None,
    )
    .await
    .assert_status(StatusCode::NO_CONTENT);

    let emails_after_resend = read_emails();
    assert_eq!(emails_after_resend.len(), 2);
    assert!(
        emails_after_resend[1].contains("https://partners.example.com/org-invite?token="),
        "resent supplier org invite should use partner_portal_url: {}",
        emails_after_resend[1]
    );

    add_headers(
        server.post(&format!("/admin/api/v1/organizations/{}/invites", normal_org.id)),
        &owner_headers,
        None,
    )
    .json(&json!({
        "email": "regular-member@example.com",
        "role": "member"
    }))
    .await
    .assert_status(StatusCode::CREATED);

    let emails_after_normal = read_emails();
    assert_eq!(emails_after_normal.len(), 3);
    assert!(
        emails_after_normal[2].contains("https://app.example.com/org-invite?token="),
        "normal org invite should use dashboard_url: {}",
        emails_after_normal[2]
    );
    assert!(!emails_after_normal[2].contains("https://partners.example.com/org-invite"));

    let second_member = create_test_user(&pool, Role::StandardUser).await;
    add_org_member(&pool, supplier_org.id, second_member.id, "member").await;
    let second_headers = add_auth_headers(&second_member);
    let current: UserResponse = add_headers(server.get("/admin/api/v1/users/current"), &second_headers, None)
        .await
        .json();
    assert!(current.has_partner_access);
    assert!(!current.has_supplier_staff_access);
    assert_eq!(current.supplier_organization_ids, vec![supplier_org.id]);
}

#[dwctl_test_macros::test]
async fn platform_manager_staff_view_and_non_manager_override_rejection(pool: PgPool) {
    let ch_mock = MockServer::start().await;
    let mut config = create_test_config();
    config.supplier_clickhouse = Some(mock_supplier_clickhouse(&ch_mock));

    let (server, _bg) = create_test_app_with_config(pool.clone(), config, false).await;
    let platform_manager = create_test_user(&pool, Role::PlatformManager).await;
    let sso_admin = create_test_admin_user(&pool, Role::StandardUser).await;
    let user_a = create_test_user(&pool, Role::StandardUser).await;
    let user_b = create_test_user(&pool, Role::StandardUser).await;
    let org_a = create_test_org(&pool, user_a.id).await;
    let org_b = create_test_org(&pool, user_b.id).await;
    let unmapped_org = create_test_org(&pool, user_a.id).await;

    sqlx::query("UPDATE users SET display_name = 'Alpha Compute' WHERE id = $1")
        .bind(org_a.id)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET display_name = 'Beta Cloud' WHERE id = $1")
        .bind(org_b.id)
        .execute(&pool)
        .await
        .unwrap();

    let pm_headers = add_auth_headers(&platform_manager);
    let sso_admin_headers = add_auth_headers(&sso_admin);
    let user_a_headers = add_auth_headers(&user_a);

    for staff_headers in [&pm_headers, &sso_admin_headers] {
        let staff_current: UserResponse = add_headers(server.get("/admin/api/v1/users/current"), staff_headers, None)
            .await
            .json();
        assert!(staff_current.has_partner_access);
        assert!(staff_current.has_supplier_staff_access);
        assert!(staff_current.supplier_organization_ids.is_empty());
    }

    let user_a_before: UserResponse = add_headers(server.get("/admin/api/v1/users/current"), &user_a_headers, None)
        .await
        .json();
    assert!(!user_a_before.has_partner_access);
    assert!(!user_a_before.has_supplier_staff_access);

    add_headers(server.get("/admin/api/v1/supplier/me"), &pm_headers, None)
        .await
        .assert_status(StatusCode::NOT_FOUND);
    add_headers(server.get("/admin/api/v1/supplier/overview?range=24h"), &pm_headers, None)
        .await
        .assert_status(StatusCode::NOT_FOUND);

    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &pm_headers, None)
        .json(&json!({
            "organization_id": org_a.id,
            "supplier_name": "alphacompute",
            "show_revenue": false
        }))
        .await
        .assert_status(StatusCode::CREATED);
    add_headers(server.post("/admin/api/v1/admin/supplier-organizations"), &pm_headers, None)
        .json(&json!({
            "organization_id": org_b.id,
            "supplier_name": "betacloud",
            "show_revenue": true
        }))
        .await
        .assert_status(StatusCode::CREATED);

    let user_a_after: UserResponse = add_headers(server.get("/admin/api/v1/users/current"), &user_a_headers, None)
        .await
        .json();
    assert!(user_a_after.has_partner_access);
    assert!(!user_a_after.has_supplier_staff_access);
    assert_eq!(user_a_after.supplier_organization_ids, vec![org_a.id]);

    let member_me_resp = add_headers(
        server.get(&format!("/admin/api/v1/supplier/me?organization_id={}", org_a.id)),
        &user_a_headers,
        None,
    )
    .await;
    member_me_resp.assert_status_ok();
    let member_me: SupplierMeResponse = member_me_resp.json();
    assert_eq!(member_me.organization_id, org_a.id);
    assert_eq!(member_me.organization_name, "Alpha Compute");
    assert!(!member_me.show_revenue);
    assert!(!member_me.is_staff_view);

    for target_org in [org_b.id, unmapped_org.id, Uuid::new_v4()] {
        for active_org in [None, Some(org_a.id)] {
            add_headers(
                server.get(&format!("/admin/api/v1/supplier/me?organization_id={target_org}")),
                &user_a_headers,
                active_org,
            )
            .await
            .assert_status_forbidden();
            add_headers(
                server.get(&format!("/admin/api/v1/supplier/overview?range=24h&organization_id={target_org}")),
                &user_a_headers,
                active_org,
            )
            .await
            .assert_status_forbidden();
        }
    }

    let staff_default_resp = add_headers(server.get("/admin/api/v1/supplier/me"), &pm_headers, None).await;
    staff_default_resp.assert_status_ok();
    let staff_default: SupplierMeResponse = staff_default_resp.json();
    assert_eq!(staff_default.organization_id, org_a.id);
    assert_eq!(staff_default.organization_name, "Alpha Compute");
    assert!(!staff_default.show_revenue);
    assert!(staff_default.is_staff_view);

    for staff_headers in [&pm_headers, &sso_admin_headers] {
        let staff_org_b_resp = add_headers(
            server.get(&format!("/admin/api/v1/supplier/me?organization_id={}", org_b.id)),
            staff_headers,
            None,
        )
        .await;
        staff_org_b_resp.assert_status_ok();
        let staff_org_b: SupplierMeResponse = staff_org_b_resp.json();
        assert_eq!(staff_org_b.organization_id, org_b.id);
        assert_eq!(staff_org_b.organization_name, "Beta Cloud");
        assert!(staff_org_b.show_revenue);
        assert!(staff_org_b.is_staff_view);
    }

    for missing in [unmapped_org.id, Uuid::new_v4()] {
        add_headers(
            server.get(&format!("/admin/api/v1/supplier/me?organization_id={missing}")),
            &pm_headers,
            None,
        )
        .await
        .assert_status(StatusCode::NOT_FOUND);
        add_headers(
            server.get(&format!("/admin/api/v1/supplier/overview?range=24h&organization_id={missing}")),
            &pm_headers,
            None,
        )
        .await
        .assert_status(StatusCode::NOT_FOUND);
    }

    let now = Utc::now();
    let fresh_ts = (now - Duration::seconds(15)).format("%Y-%m-%d %H:%M:%S.000").to_string();
    let bucket_ts = (now - Duration::hours(2)).format("%Y-%m-%d %H:00:00").to_string();

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("groupUniqArrayIf"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"site\":\"us-west-1\",\"external_id\":\"cluster-beta\",\"platform\":\"kubernetes\",\"status\":\"connected\",\"gpu_types\":[\"B200\"],\"last_seen_at\":\"{fresh_ts}\"}}\n"
        )))
        .expect(1)
        .mount(&ch_mock)
        .await;
    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("site_avg_offered_gpus"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"offered_gpus\":8.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;
    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(body_string_contains("supplier_gpu_accruals_current"))
        .and(body_string_contains("sum(gpu_seconds)"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"gpu_seconds\":14400.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;
    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "betacloud"))
        .and(body_string_contains("supplier_pool_revenue_hourly"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"revenue_usd\":120.0}}\n")))
        .expect(1)
        .mount(&ch_mock)
        .await;

    let overview_b_resp = add_headers(
        server.get(&format!("/admin/api/v1/supplier/overview?range=24h&organization_id={}", org_b.id)),
        &pm_headers,
        None,
    )
    .await;
    overview_b_resp.assert_status_ok();
    let overview_b: SupplierOverviewResponse = overview_b_resp.json();
    assert_eq!(overview_b.organization_name, "Beta Cloud");
    assert!(overview_b.show_revenue);
    assert_eq!(overview_b.kpis.gpu_hours_used, 4.0);
    assert_eq!(overview_b.kpis.revenue_usd, Some(120.0));
    assert_eq!(overview_b.kpis.revenue_per_gpu_hr_usd, Some(30.0));

    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "alphacompute"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("groupUniqArrayIf"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!(
            "{{\"site\":\"us-east-1\",\"external_id\":\"cluster-alpha\",\"platform\":\"kubernetes\",\"status\":\"connected\",\"gpu_types\":[\"H100\"],\"last_seen_at\":\"{fresh_ts}\"}}\n"
        )))
        .expect(2)
        .mount(&ch_mock)
        .await;
    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "alphacompute"))
        .and(body_string_contains("supplier_site_status_current"))
        .and(body_string_contains("site_avg_offered_gpus"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"offered_gpus\":16.0}}\n")))
        .expect(2)
        .mount(&ch_mock)
        .await;
    Mock::given(method("POST"))
        .and(query_param("max_execution_time", "10"))
        .and(query_param("param_supplier", "alphacompute"))
        .and(body_string_contains("supplier_gpu_accruals_current"))
        .and(body_string_contains("sum(gpu_seconds)"))
        .respond_with(ResponseTemplate::new(200).set_body_string(format!("{{\"bucket\":\"{bucket_ts}\",\"gpu_seconds\":7200.0}}\n")))
        .expect(2)
        .mount(&ch_mock)
        .await;
    Mock::given(method("POST"))
        .and(query_param("param_supplier", "alphacompute"))
        .and(body_string_contains("supplier_pool_revenue_hourly"))
        .respond_with(ResponseTemplate::new(500))
        .expect(0)
        .mount(&ch_mock)
        .await;

    for caller_headers in [&pm_headers, &user_a_headers] {
        let overview_a_resp = add_headers(
            server.get(&format!("/admin/api/v1/supplier/overview?range=24h&organization_id={}", org_a.id)),
            caller_headers,
            None,
        )
        .await;
        overview_a_resp.assert_status_ok();
        let overview_a: SupplierOverviewResponse = overview_a_resp.json();
        assert_eq!(overview_a.organization_name, "Alpha Compute");
        assert!(!overview_a.show_revenue);
        assert_eq!(overview_a.kpis.gpu_hours_used, 2.0);
        assert_eq!(overview_a.kpis.revenue_usd, None);
        assert_eq!(overview_a.kpis.revenue_per_gpu_hr_usd, None);
    }

    add_org_member(&pool, org_a.id, platform_manager.id, "member").await;
    let member_admin_me: SupplierMeResponse = add_headers(
        server.get(&format!("/admin/api/v1/supplier/me?organization_id={}", org_a.id)),
        &pm_headers,
        None,
    )
    .await
    .json();
    assert!(!member_admin_me.is_staff_view);
}

#[test]
fn openapi_publishes_supplier_endpoints_and_schemas() {
    let spec = serde_json::to_value(AdminApiDoc::openapi()).expect("admin spec serializes");
    let paths = spec["paths"].as_object().expect("paths object");
    for expected_path in [
        "/admin/supplier-organizations",
        "/admin/supplier-organizations/{organization_id}",
        "/supplier/me",
        "/supplier/overview",
    ] {
        assert!(paths.contains_key(expected_path), "missing OpenAPI path {expected_path}");
    }

    let schemas = spec["components"]["schemas"].as_object().expect("schemas object");
    for expected_schema in [
        "SupplierOrganizationResponse",
        "CreateSupplierOrganizationRequest",
        "UpdateSupplierOrganizationRequest",
        "SupplierMeQuery",
        "SupplierMeResponse",
        "SupplierOverviewResponse",
        "SupplierOverviewKpis",
        "SupplierSiteSummary",
        "SupplierDisconnectedSite",
        "SupplierTimeseriesPoint",
    ] {
        assert!(schemas.contains_key(expected_schema), "missing OpenAPI schema {expected_schema}");
    }

    let user_props = schemas["UserResponse"]["properties"].as_object().expect("UserResponse properties");
    assert!(user_props.contains_key("has_partner_access"));
    assert!(user_props.contains_key("has_supplier_staff_access"));
    assert!(user_props.contains_key("supplier_organization_ids"));
}
