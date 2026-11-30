
use axum::{
    Json,
    extract::{Path, State},
};
use chrono::Utc;
use sqlx::{PgConnection, Row};
use sqlx_pool_router::PoolProvider;
use uuid::Uuid;

use crate::{
    AppState,
    api::models::{
        feature_flags::{
            EffectiveFeatureFlagResponse, EffectiveFeatureFlagSource, EffectiveFeatureFlagsResponse, FeatureFlagChangeResponse,
            GlobalFeatureFlagResponse, SetAccountFeatureFlagRequest, SetGlobalFeatureFlagRequest,
        },
        users::CurrentUser,
    },
    auth::permissions::{RequiresPermission, operation, resource},
    db::handlers::feature_flags::{ChangeRecord, EffectiveFlag, EffectiveFlagSource, FeatureFlags, GlobalFlag},
    errors::{Error, Result},
    types::{Operation, Permission, Resource, UserId, UserIdOrCurrent},
};

#[utoipa::path(
    get,
    path = "/feature-flags",
    tag = "feature-flags",
    summary = "List feature flags",
    description = "Every flag's global default and description.",
    responses(
        (status = 200, body = [GlobalFeatureFlagResponse]),
        (status = 403, description = "Requires platform management access"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn list_feature_flags<P: PoolProvider>(
    State(state): State<AppState<P>>,
    _user: RequiresPermission<resource::FeatureFlags, operation::ReadAll>,
) -> Result<Json<Vec<GlobalFeatureFlagResponse>>> {
    let mut conn = state.db.write().acquire().await.map_err(|e| Error::Database(e.into()))?;
    let flags = FeatureFlags::new(&mut conn).list_global().await?;
    Ok(Json(flags.into_iter().map(global_response).collect()))
}

#[utoipa::path(
    put,
    path = "/feature-flags/{flag}",
    tag = "feature-flags",
    summary = "Set a feature flag's global default",
    description = "Turns an existing flag on or off for every account that has no explicit override. Flags are \
                   created in a migration; an unknown name is not created.",
    params(
        ("flag" = String, Path, description = "Flag name, e.g. EXAMPLE_DASHBOARD_NOTICE"),
    ),
    request_body = SetGlobalFeatureFlagRequest,
    responses(
        (status = 200, body = FeatureFlagChangeResponse),
        (status = 400, description = "Invalid flag name or empty reason"),
        (status = 403, description = "Requires platform management access"),
        (status = 404, description = "Flag not found"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn set_global_feature_flag<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Path(flag): Path<String>,
    user: RequiresPermission<resource::FeatureFlags, operation::UpdateAll>,
    Json(request): Json<SetGlobalFeatureFlagRequest>,
) -> Result<Json<FeatureFlagChangeResponse>> {
    let flag = checked_flag_name(&flag)?.to_string();
    let reason = checked_reason(&request.reason)?.to_string();
    let description = request.description.as_deref();

    let mut tx = state.db.write().begin().await.map_err(db_error)?;
    let mut flags = FeatureFlags::new(&mut tx);
    let old = flags.get_global(&flag).await?.ok_or_else(|| flag_not_found(&flag))?;
    let old_enabled = Some(old.enabled_globally);
    let current = flags
        .update_global(&flag, request.enabled, description)
        .await?
        .ok_or_else(|| flag_not_found(&flag))?;

    let changed_at = Utc::now();
    let response = FeatureFlagChangeResponse {
        change_id: Uuid::new_v4(),
        flag: current.name.clone(),
        account_id: None,
        old_enabled,
        new_enabled: Some(current.enabled_globally),
        enabled_globally: current.enabled_globally,
        effective_enabled: current.enabled_globally,
        reason: reason.clone(),
        changed_by: user.current_user.id,
        changed_at,
    };
    flags
        .record_change(&ChangeRecord {
            id: response.change_id,
            action: "set",
            flag_name: &flag,
            account_id: None,
            old_enabled,
            new_enabled: Some(current.enabled_globally),
            reason: &reason,
            changed_by: user.current_user.id,
            changed_at,
        })
        .await?;
    tx.commit().await.map_err(db_error)?;

    tracing::info!(
        flag = %flag, enabled = current.enabled_globally, reason, changed_by = %user.current_user.id,
        "global feature flag set through the admin API"
    );
    Ok(Json(response))
}

#[utoipa::path(
    get,
    path = "/users/{user_id}/flags",
    tag = "feature-flags",
    summary = "Get an account's effective feature flags",
    description = "Every flag that exists globally or on the account, with the value to act on and where it came \
                   from. Use `current` for the signed-in account; another account requires platform management access.",
    params(
        ("user_id" = String, Path, description = "Account id (UUID) or 'current'"),
    ),
    responses(
        (status = 200, body = EffectiveFeatureFlagsResponse),
        (status = 403, description = "Another account requires platform management access"),
        (status = 404, description = "Account not found"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn get_user_feature_flags<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Path(target): Path<UserIdOrCurrent>,
    current_user: CurrentUser,
) -> Result<Json<EffectiveFeatureFlagsResponse>> {
    let account_id = target_account_id(&target, &current_user);
    if account_id != current_user.id && !crate::auth::permissions::has_permission(&current_user, Resource::FeatureFlags, Operation::ReadAll)
    {
        return Err(Error::InsufficientPermissions {
            required: Permission::Allow(Resource::FeatureFlags, Operation::ReadAll),
            action: Operation::ReadAll,
            resource: format!("feature flags for account {account_id}"),
        });
    }
    let mut conn = state.db.write().acquire().await.map_err(|e| Error::Database(e.into()))?;
    lookup_account(&mut conn, account_id).await?;
    let flags = FeatureFlags::new(&mut conn).effective_for_account(account_id).await?;
    Ok(Json(EffectiveFeatureFlagsResponse {
        account_id,
        flags: flags.into_iter().map(effective_response).collect(),
    }))
}

#[utoipa::path(
    put,
    path = "/users/{user_id}/flags/{flag}",
    tag = "feature-flags",
    summary = "Set or clear an account's feature flag override",
    description = "`enabled: true` grants the flag, `enabled: false` revokes it even when it is on globally, and \
                   `enabled: null` (or omitted) clears the override so the global default applies again. The flag \
                   must already exist.",
    params(
        ("user_id" = String, Path, description = "Account id (UUID) or 'current'"),
        ("flag" = String, Path, description = "Flag name, e.g. EXAMPLE_DASHBOARD_NOTICE"),
    ),
    request_body = SetAccountFeatureFlagRequest,
    responses(
        (status = 200, body = FeatureFlagChangeResponse),
        (status = 400, description = "Invalid flag name or empty reason"),
        (status = 403, description = "Requires platform management access"),
        (status = 404, description = "Flag or account not found"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn set_account_feature_flag<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Path((target, flag)): Path<(UserIdOrCurrent, String)>,
    user: RequiresPermission<resource::FeatureFlags, operation::UpdateAll>,
    Json(request): Json<SetAccountFeatureFlagRequest>,
) -> Result<Json<FeatureFlagChangeResponse>> {
    let flag = checked_flag_name(&flag)?.to_string();
    let reason = checked_reason(&request.reason)?.to_string();
    let account_id = target_account_id(&target, &user.current_user);

    let mut tx = state.db.write().begin().await.map_err(db_error)?;
    lookup_account(&mut tx, account_id).await?;
    let mut flags = FeatureFlags::new(&mut tx);
    let global = flags.get_global(&flag).await?.ok_or_else(|| flag_not_found(&flag))?;
    let old_enabled = flags.account_override(account_id, &flag).await?;
    let new_enabled = request.enabled;
    match new_enabled {
        Some(enabled) => flags.set_account_override(account_id, &flag, enabled).await?,
        None => {
            flags.clear_account_override(account_id, &flag).await?;
        }
    }
    let enabled_globally = global.enabled_globally;
    let effective_enabled = new_enabled.unwrap_or(enabled_globally);

    let changed_at = Utc::now();
    let response = FeatureFlagChangeResponse {
        change_id: Uuid::new_v4(),
        flag: flag.clone(),
        account_id: Some(account_id),
        old_enabled,
        new_enabled,
        enabled_globally,
        effective_enabled,
        reason: reason.clone(),
        changed_by: user.current_user.id,
        changed_at,
    };
    flags
        .record_change(&ChangeRecord {
            id: response.change_id,
            action: if new_enabled.is_some() { "set" } else { "clear" },
            flag_name: &flag,
            account_id: Some(account_id),
            old_enabled,
            new_enabled,
            reason: &reason,
            changed_by: user.current_user.id,
            changed_at,
        })
        .await?;
    tx.commit().await.map_err(db_error)?;

    tracing::info!(
        flag = %flag, account = %account_id, ?old_enabled, ?new_enabled, effective = effective_enabled,
        reason, changed_by = %user.current_user.id,
        "account feature flag set through the admin API"
    );
    Ok(Json(response))
}

fn target_account_id(target: &UserIdOrCurrent, current_user: &CurrentUser) -> UserId {
    match target {
        UserIdOrCurrent::Current(_) => current_user.id,
        UserIdOrCurrent::Id(id) => *id,
    }
}

async fn lookup_account(conn: &mut PgConnection, account_id: UserId) -> Result<String> {
    let row = sqlx::query("SELECT username FROM users WHERE id = $1 AND is_deleted = FALSE")
        .bind(account_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_error)?
        .ok_or_else(|| Error::NotFound {
            resource: "Account".to_string(),
            id: account_id.to_string(),
        })?;
    Ok(row.get("username"))
}

fn flag_not_found(flag: &str) -> Error {
    Error::NotFound {
        resource: "Feature flag".to_string(),
        id: flag.to_string(),
    }
}

fn global_response(flag: GlobalFlag) -> GlobalFeatureFlagResponse {
    GlobalFeatureFlagResponse {
        name: flag.name,
        enabled_globally: flag.enabled_globally,
        description: flag.description,
        created_at: flag.created_at,
        updated_at: flag.updated_at,
    }
}

fn effective_response(flag: EffectiveFlag) -> EffectiveFeatureFlagResponse {
    EffectiveFeatureFlagResponse {
        name: flag.name,
        enabled: flag.enabled,
        source: match flag.source {
            EffectiveFlagSource::Account => EffectiveFeatureFlagSource::Account,
            EffectiveFlagSource::Global => EffectiveFeatureFlagSource::Global,
        },
        enabled_globally: flag.enabled_globally,
        account_override: flag.account_override,
        description: flag.description,
    }
}

fn checked_flag_name(name: &str) -> Result<&str> {
    let name = name.trim();
    let mut chars = name.chars();
    let valid =
        chars.next().is_some_and(|c| c.is_ascii_uppercase()) && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    if !valid {
        return Err(bad_request(
            "flag names must start with an uppercase letter and use only A-Z, 0-9 and _",
        ));
    }
    Ok(name)
}

fn checked_reason(reason: &str) -> Result<&str> {
    let reason = reason.trim();
    if reason.is_empty() {
        return Err(bad_request("reason cannot be empty"));
    }
    Ok(reason)
}

fn bad_request(message: impl Into<String>) -> Error {
    Error::BadRequest { message: message.into() }
}

fn db_error(error: sqlx::Error) -> Error {
    Error::Database(error.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flag_names_are_database_names() {
        assert_eq!(checked_flag_name("EXAMPLE_DASHBOARD_NOTICE").unwrap(), "EXAMPLE_DASHBOARD_NOTICE");
        assert_eq!(checked_flag_name(" FUTURE_2 ").unwrap(), "FUTURE_2");
        for name in ["", "lower", "1START", "WITH-DASH", "WITH SPACE"] {
            assert!(checked_flag_name(name).is_err(), "{name}");
        }
    }

    #[test]
    fn reasons_are_not_blank() {
        assert_eq!(checked_reason(" why ").unwrap(), "why");
        assert!(checked_reason(" \t ").is_err());
    }
}
