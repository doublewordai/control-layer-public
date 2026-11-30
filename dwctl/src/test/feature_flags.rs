
use axum::http::StatusCode;
use axum_test::TestServer;
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use crate::{
    api::models::users::{Role, UserResponse},
    openapi::AdminApiDoc,
    test::utils::{add_auth_headers, create_test_admin_user, create_test_app, create_test_user},
};
use utoipa::OpenApi;

const FLAG: &str = "EXAMPLE_DASHBOARD_NOTICE";
const UNDECLARED_FLAG: &str = "NOT_A_DECLARED_FLAG";

struct Fixture {
    server: TestServer,
    _services: crate::BackgroundServices,
    pool: PgPool,
    admin: UserResponse,
    account: UserResponse,
    other: UserResponse,
}

impl Fixture {
    async fn new(pool: &PgPool) -> Self {
        let (server, services) = create_test_app(pool.clone(), false).await;
        let admin = create_test_admin_user(pool, Role::PlatformManager).await;
        let account = create_test_user(pool, Role::StandardUser).await;
        let other = create_test_user(pool, Role::StandardUser).await;
        Self {
            server,
            _services: services,
            pool: pool.clone(),
            admin,
            account,
            other,
        }
    }

    fn auth(&self, caller: &UserResponse) -> Vec<(String, String)> {
        add_auth_headers(caller)
    }

    async fn list(&self, caller: &UserResponse) -> axum_test::TestResponse {
        let headers = self.auth(caller);
        self.server
            .get("/admin/api/v1/feature-flags")
            .add_header(headers[0].0.as_str(), headers[0].1.as_str())
            .add_header(headers[1].0.as_str(), headers[1].1.as_str())
            .await
    }

    async fn get_flags(&self, caller: &UserResponse, target: &str) -> axum_test::TestResponse {
        let headers = self.auth(caller);
        self.server
            .get(&format!("/admin/api/v1/users/{target}/flags"))
            .add_header(headers[0].0.as_str(), headers[0].1.as_str())
            .add_header(headers[1].0.as_str(), headers[1].1.as_str())
            .await
    }

    async fn put_global(&self, caller: &UserResponse, flag: &str, body: Value) -> axum_test::TestResponse {
        let headers = self.auth(caller);
        self.server
            .put(&format!("/admin/api/v1/feature-flags/{flag}"))
            .add_header(headers[0].0.as_str(), headers[0].1.as_str())
            .add_header(headers[1].0.as_str(), headers[1].1.as_str())
            .json(&body)
            .await
    }

    async fn put_account(&self, caller: &UserResponse, target: &str, flag: &str, body: Value) -> axum_test::TestResponse {
        let headers = self.auth(caller);
        self.server
            .put(&format!("/admin/api/v1/users/{target}/flags/{flag}"))
            .add_header(headers[0].0.as_str(), headers[0].1.as_str())
            .add_header(headers[1].0.as_str(), headers[1].1.as_str())
            .json(&body)
            .await
    }

    async fn effective(&self, caller: &UserResponse, target: &str) -> Value {
        let response = self.get_flags(caller, target).await;
        response.assert_status_ok();
        let body: Value = response.json();
        body["flags"]
            .as_array()
            .unwrap()
            .iter()
            .find(|flag| flag["name"] == FLAG)
            .cloned()
            .expect("the seeded flag is listed")
    }

    async fn audit_rows(&self) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM feature_flag_changes WHERE flag_name = $1")
            .bind(FLAG)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }
}

#[dwctl_test_macros::test]
async fn global_flag_applies_without_a_row_and_an_account_override_wins(pool: PgPool) {
    let f = Fixture::new(&pool).await;
    let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
    listener.listen("auth_config_changed").await.unwrap();

    let list: Value = f.list(&f.admin).await.json();
    list.as_array()
        .unwrap()
        .iter()
        .find(|flag| flag["name"] == FLAG)
        .expect("seeded flag is listed");
    assert_eq!(
        list.as_array().unwrap().iter().find(|flag| flag["name"] == FLAG).unwrap()["description"],
        "Example flag: shows a notice on the dashboard. No product behaviour."
    );

    let before = f.effective(&f.account, "current").await;
    assert_eq!(before["enabled"], false);
    assert_eq!(before["source"], "global");
    assert_eq!(before["account_override"], Value::Null);

    let put = f
        .put_global(
            &f.admin,
            FLAG,
            json!({"enabled": true, "description": "global test rollout", "reason": "rollout"}),
        )
        .await;
    put.assert_status_ok();
    let first: Value = put.json();
    assert_eq!(first["account_id"], Value::Null);
    assert_eq!(first["old_enabled"], false);
    assert_eq!(first["new_enabled"], true);
    assert_eq!(first["effective_enabled"], true);
    assert_eq!(first["reason"], "rollout");
    assert_eq!(first["changed_by"], f.admin.id.to_string());
    let notification = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        notification.payload().starts_with("feature_flags:"),
        "global changes notify the gateway cache: {}",
        notification.payload()
    );

    let after = f.effective(&f.account, "current").await;
    assert_eq!(after["enabled"], true);
    assert_eq!(after["source"], "global");
    assert_eq!(after["enabled_globally"], true);
    assert_eq!(after["description"], "global test rollout");

    f.put_account(
        &f.admin,
        &f.account.id.to_string(),
        FLAG,
        json!({"enabled": false, "reason": "contract exception"}),
    )
    .await
    .assert_status_ok();
    let overridden = f.effective(&f.account, "current").await;
    assert_eq!(overridden["enabled"], false);
    assert_eq!(overridden["source"], "account");
    assert_eq!(overridden["enabled_globally"], true);
    assert_eq!(overridden["account_override"], false);

    f.put_global(&f.admin, FLAG, json!({"enabled": false, "reason": "rollback"}))
        .await
        .assert_status_ok();
    assert_eq!(f.effective(&f.account, "current").await["enabled"], false);
    f.put_account(
        &f.admin,
        &f.account.id.to_string(),
        FLAG,
        json!({"enabled": true, "reason": "contract exception"}),
    )
    .await
    .assert_status_ok();
    let granted = f.effective(&f.account, "current").await;
    assert_eq!(granted["enabled"], true);
    assert_eq!(granted["source"], "account");
    assert_eq!(granted["enabled_globally"], false);

    f.put_account(
        &f.admin,
        &f.account.id.to_string(),
        FLAG,
        json!({"enabled": null, "reason": "exception ended"}),
    )
    .await
    .assert_status_ok();
    let cleared = f.effective(&f.account, "current").await;
    assert_eq!(cleared["enabled"], false);
    assert_eq!(cleared["source"], "global");
    assert_eq!(cleared["account_override"], Value::Null);

    assert_eq!(f.audit_rows().await, 5, "one row per accepted write");
    let last: (String, String, Option<bool>, Option<bool>, String, Uuid) = sqlx::query_as(
        "SELECT action, scope, old_enabled, new_enabled, reason, changed_by
         FROM feature_flag_changes WHERE flag_name = $1 ORDER BY changed_at DESC, id DESC LIMIT 1",
    )
    .bind(FLAG)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        last,
        (
            "clear".to_string(),
            "account".to_string(),
            Some(true),
            None,
            "exception ended".to_string(),
            f.admin.id
        )
    );
    let actor_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM feature_flag_changes WHERE flag_name = $1 AND changed_by = $2")
        .bind(FLAG)
        .bind(f.admin.id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(actor_rows, 5);
}

#[dwctl_test_macros::test]
async fn a_standard_user_can_read_own_effective_flags_but_cannot_change_flags(pool: PgPool) {
    let f = Fixture::new(&pool).await;

    f.put_global(&f.account, FLAG, json!({"enabled": true, "reason": "escalation"}))
        .await
        .assert_status(StatusCode::FORBIDDEN);
    f.put_account(
        &f.account,
        &f.other.id.to_string(),
        FLAG,
        json!({"enabled": true, "reason": "escalation"}),
    )
    .await
    .assert_status(StatusCode::FORBIDDEN);
    f.get_flags(&f.account, &f.other.id.to_string())
        .await
        .assert_status(StatusCode::FORBIDDEN);
    f.get_flags(&f.account, &Uuid::new_v4().to_string())
        .await
        .assert_status(StatusCode::FORBIDDEN);
    f.list(&f.account).await.assert_status(StatusCode::FORBIDDEN);

    let own = f.get_flags(&f.account, "current").await;
    own.assert_status_ok();
    assert_eq!(f.audit_rows().await, 0, "refused writes do not write audit rows");

    f.get_flags(&f.admin, &f.other.id.to_string()).await.assert_status_ok();
    f.get_flags(&f.admin, &Uuid::new_v4().to_string())
        .await
        .assert_status(StatusCode::NOT_FOUND);
}

#[dwctl_test_macros::test]
async fn unknown_flags_are_rejected_without_writing(pool: PgPool) {
    let f = Fixture::new(&pool).await;

    f.put_global(
        &f.admin,
        UNDECLARED_FLAG,
        json!({"enabled": true, "description": "created by the route", "reason": "escalation"}),
    )
    .await
    .assert_status(StatusCode::NOT_FOUND);
    f.put_account(
        &f.admin,
        &f.account.id.to_string(),
        UNDECLARED_FLAG,
        json!({"enabled": true, "reason": "escalation"}),
    )
    .await
    .assert_status(StatusCode::NOT_FOUND);

    let global_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM feature_flags WHERE name = $1")
        .bind(UNDECLARED_FLAG)
        .fetch_one(&pool)
        .await
        .unwrap();
    let account_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM user_feature_flags WHERE feature_flag = $1")
        .bind(UNDECLARED_FLAG)
        .fetch_one(&pool)
        .await
        .unwrap();
    let audit_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM feature_flag_changes WHERE flag_name = $1")
        .bind(UNDECLARED_FLAG)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(global_rows, 0, "the route does not create a global definition");
    assert_eq!(account_rows, 0, "the route does not write an account override");
    assert_eq!(audit_rows, 0, "a refused write does not write an audit row");
}

#[dwctl_test_macros::test]
async fn blank_reasons_are_rejected(pool: PgPool) {
    let f = Fixture::new(&pool).await;

    f.put_global(&f.admin, FLAG, json!({"enabled": true, "reason": "   "}))
        .await
        .assert_status(StatusCode::BAD_REQUEST);
    f.put_account(&f.admin, &f.account.id.to_string(), FLAG, json!({"enabled": true, "reason": "   "}))
        .await
        .assert_status(StatusCode::BAD_REQUEST);

    assert_eq!(f.audit_rows().await, 0);
    let after = f.effective(&f.account, "current").await;
    assert_eq!(after["enabled"], false);
    assert_eq!(after["source"], "global");
}

#[test]
fn openapi_publishes_the_feature_flag_endpoints_and_schemas() {
    let spec = AdminApiDoc::openapi();
    let paths = spec.paths.paths;
    for path in [
        "/feature-flags",
        "/feature-flags/{flag}",
        "/users/{user_id}/flags",
        "/users/{user_id}/flags/{flag}",
    ] {
        assert!(paths.contains_key(path), "missing path {path}");
    }
    let schemas = spec.components.expect("spec has components").schemas;
    for schema in [
        "GlobalFeatureFlagResponse",
        "SetGlobalFeatureFlagRequest",
        "SetAccountFeatureFlagRequest",
        "EffectiveFeatureFlagResponse",
        "EffectiveFeatureFlagsResponse",
        "FeatureFlagChangeResponse",
    ] {
        assert!(schemas.contains_key(schema), "missing schema {schema}");
    }
}
