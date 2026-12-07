
use std::collections::HashMap;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::Deserialize;
use sqlx::Row;
use sqlx_pool_router::PoolProvider;

use crate::{
    AppState,
    api::models::{
        supplier::{
            CreateSupplierOrganizationRequest, SupplierDisconnectedSite, SupplierMeQuery, SupplierMeResponse, SupplierOrganizationResponse,
            SupplierOverviewKpis, SupplierOverviewQuery, SupplierOverviewResponse, SupplierSiteSummary, SupplierTimeseriesPoint,
            UpdateSupplierOrganizationRequest,
        },
        users::CurrentUser,
    },
    auth::permissions::{RequiresPermission, can_read_all_resources, operation, resource},
    clickhouse::{
        ClickHouseError, ClickHouseReader,
        reader::{deserialize_ch_datetime, format_ch_datetime64_utc},
    },
    db::{handlers::SupplierOrganizations, models::supplier_organizations::SupplierOrganizationDBResponse},
    errors::{Error, Result},
    types::{Operation, Permission, Resource, UserId},
};

const STALE_HEARTBEAT_SECS: i64 = 90;
const MAX_CUSTOM_WINDOW_DAYS: i64 = 90;
const BUCKET_1H_SECS: i64 = 3_600;
const BUCKET_6H_SECS: i64 = 21_600;
const BUCKET_1D_SECS: i64 = 86_400;


#[utoipa::path(
    get,
    path = "/admin/supplier-organizations",
    tag = "supplier",
    summary = "List supplier organizations",
    description = "List all organization-to-supplier mappings (PlatformManager only).",
    responses(
        (status = 200, description = "List of supplier organization mappings", body = [SupplierOrganizationResponse]),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - requires PlatformManager access"),
        (status = 500, description = "Internal server error"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn list_supplier_organizations<P: PoolProvider>(
    State(state): State<AppState<P>>,
    _actor: RequiresPermission<resource::SupplierOrganizations, operation::ReadAll>,
) -> Result<Json<Vec<SupplierOrganizationResponse>>> {
    let mut conn = state.db.write().acquire().await.map_err(|e| Error::Database(e.into()))?;
    let rows = SupplierOrganizations::new(&mut conn).list().await?;
    Ok(Json(rows.into_iter().map(SupplierOrganizationResponse::from).collect()))
}

#[utoipa::path(
    post,
    path = "/admin/supplier-organizations",
    tag = "supplier",
    summary = "Create supplier organization mapping",
    description = "Map an organization to a unique telemetry supplier identifier (PlatformManager only).",
    request_body = CreateSupplierOrganizationRequest,
    responses(
        (status = 201, description = "Supplier organization mapping created", body = SupplierOrganizationResponse),
        (status = 400, description = "Invalid supplier name or target account is not an organization"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - requires PlatformManager access"),
        (status = 404, description = "Organization not found"),
        (status = 409, description = "Organization or supplier_name is already mapped"),
        (status = 500, description = "Internal server error"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn create_supplier_organization<P: PoolProvider>(
    State(state): State<AppState<P>>,
    _actor: RequiresPermission<resource::SupplierOrganizations, operation::CreateAll>,
    Json(request): Json<CreateSupplierOrganizationRequest>,
) -> Result<(StatusCode, Json<SupplierOrganizationResponse>)> {
    let supplier_name = validate_supplier_name(&request.supplier_name)?;

    let mut tx = state.db.write().begin().await.map_err(|e| Error::Database(e.into()))?;

    let target = sqlx::query("SELECT user_type FROM users WHERE id = $1 AND is_deleted = false")
        .bind(request.organization_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| Error::Database(e.into()))?;

    match target {
        None => {
            return Err(Error::NotFound {
                resource: "Organization".to_string(),
                id: request.organization_id.to_string(),
            });
        }
        Some(row) => {
            let user_type: String = row.get("user_type");
            if user_type != "organization" {
                return Err(Error::BadRequest {
                    message: format!("Account {} is not an organization", request.organization_id),
                });
            }
        }
    }

    let created = SupplierOrganizations::new(&mut tx)
        .create(request.organization_id, supplier_name, request.show_revenue)
        .await?;

    tx.commit().await.map_err(|e| Error::Database(e.into()))?;

    Ok((StatusCode::CREATED, Json(SupplierOrganizationResponse::from(created))))
}

#[utoipa::path(
    patch,
    path = "/admin/supplier-organizations/{organization_id}",
    tag = "supplier",
    summary = "Update supplier organization mapping",
    description = "Update supplier_name and/or show_revenue for an existing supplier organization mapping (PlatformManager only).",
    params(
        ("organization_id" = String, Path, description = "Organization ID (UUID)"),
    ),
    request_body = UpdateSupplierOrganizationRequest,
    responses(
        (status = 200, description = "Supplier organization mapping updated", body = SupplierOrganizationResponse),
        (status = 400, description = "Invalid supplier name"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - requires PlatformManager access"),
        (status = 404, description = "Supplier organization mapping not found"),
        (status = 409, description = "Duplicate supplier_name"),
        (status = 500, description = "Internal server error"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn update_supplier_organization<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Path(organization_id): Path<UserId>,
    _actor: RequiresPermission<resource::SupplierOrganizations, operation::UpdateAll>,
    Json(request): Json<UpdateSupplierOrganizationRequest>,
) -> Result<Json<SupplierOrganizationResponse>> {
    let supplier_name = request.supplier_name.as_deref().map(validate_supplier_name).transpose()?;

    let mut tx = state.db.write().begin().await.map_err(|e| Error::Database(e.into()))?;
    let updated = SupplierOrganizations::new(&mut tx)
        .update(organization_id, supplier_name, request.show_revenue)
        .await?
        .ok_or_else(|| Error::NotFound {
            resource: "Supplier organization".to_string(),
            id: organization_id.to_string(),
        })?;
    tx.commit().await.map_err(|e| Error::Database(e.into()))?;

    Ok(Json(SupplierOrganizationResponse::from(updated)))
}

#[utoipa::path(
    delete,
    path = "/admin/supplier-organizations/{organization_id}",
    tag = "supplier",
    summary = "Delete supplier organization mapping",
    description = "Remove an organization's supplier mapping (PlatformManager only).",
    params(
        ("organization_id" = String, Path, description = "Organization ID (UUID)"),
    ),
    responses(
        (status = 204, description = "Supplier organization mapping deleted"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - requires PlatformManager access"),
        (status = 404, description = "Supplier organization mapping not found"),
        (status = 500, description = "Internal server error"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn delete_supplier_organization<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Path(organization_id): Path<UserId>,
    _actor: RequiresPermission<resource::SupplierOrganizations, operation::DeleteAll>,
) -> Result<StatusCode> {
    let mut tx = state.db.write().begin().await.map_err(|e| Error::Database(e.into()))?;
    let deleted = SupplierOrganizations::new(&mut tx).delete(organization_id).await?;
    if !deleted {
        return Err(Error::NotFound {
            resource: "Supplier organization".to_string(),
            id: organization_id.to_string(),
        });
    }
    tx.commit().await.map_err(|e| Error::Database(e.into()))?;

    Ok(StatusCode::NO_CONTENT)
}

fn validate_supplier_name(raw: &str) -> Result<&str> {
    if raw.is_empty() || raw.len() > 20 || !raw.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()) {
        return Err(Error::BadRequest {
            message: "supplier_name must be 1 to 20 lowercase ASCII alphanumeric characters (^[a-z0-9]{1,20}$)".to_string(),
        });
    }
    Ok(raw)
}


async fn resolve_supplier_org<P: PoolProvider>(
    state: &AppState<P>,
    current_user: &CurrentUser,
    requested_org_id: Option<UserId>,
) -> Result<(SupplierOrganizationDBResponse, bool)> {
    let has_staff_access = can_read_all_resources(current_user, Resource::SupplierOrganizations);

    let mut conn = state.db.write().acquire().await.map_err(|e| Error::Database(e.into()))?;
    let mut repo = SupplierOrganizations::new(&mut conn);

    if let Some(org_id) = requested_org_id {
        if let Some(row) = repo.get_active_for_member(org_id, current_user.id).await? {
            return Ok((row, false));
        }
        if has_staff_access {
            let row = repo.get_by_organization_id(org_id).await?.ok_or_else(|| Error::NotFound {
                resource: "Supplier organization".to_string(),
                id: org_id.to_string(),
            })?;
            return Ok((row, true));
        }
        return Err(supplier_forbidden());
    }

    if let Some(active_org_id) = current_user.active_organization
        && current_user.organizations.iter().any(|o| o.id == active_org_id)
        && let Some(row) = repo.get_active_for_member(active_org_id, current_user.id).await?
    {
        return Ok((row, false));
    }

    if has_staff_access {
        let row = repo.get_first_active().await?.ok_or_else(|| Error::NotFound {
            resource: "Supplier organization".to_string(),
            id: "No supplier organizations are configured".to_string(),
        })?;
        return Ok((row, true));
    }

    Err(supplier_forbidden())
}

fn supplier_forbidden() -> Error {
    Error::InsufficientPermissions {
        required: Permission::Allow(Resource::Organizations, Operation::ReadOwn),
        action: Operation::ReadOwn,
        resource: "supplier portal".to_string(),
    }
}

#[utoipa::path(
    get,
    path = "/supplier/me",
    tag = "supplier",
    summary = "Get active supplier organization",
    description = "Returns the resolved supplier organization and whether revenue metrics are enabled. Active members of a supplier organization may pass `organization_id` directly (independent of their active org cookie); PlatformManagers and SSO admins may pass any supplier `organization_id` (or omit it to default to the first configured supplier organization) for read-only staff view.",
    params(SupplierMeQuery),
    responses(
        (status = 200, description = "Active supplier organization metadata", body = SupplierMeResponse),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - caller is not an active member of the requested/active supplier organization and lacks staff access"),
        (status = 404, description = "Supplier organization not found or none configured"),
        (status = 500, description = "Internal server error"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn get_supplier_me<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Query(query): Query<SupplierMeQuery>,
    current_user: CurrentUser,
) -> Result<Json<SupplierMeResponse>> {
    let (supplier_org, is_staff_view) = resolve_supplier_org(&state, &current_user, query.organization_id).await?;

    Ok(Json(SupplierMeResponse {
        organization_id: supplier_org.organization_id,
        organization_name: supplier_org.organization_name.unwrap_or_default(),
        show_revenue: supplier_org.show_revenue,
        is_staff_view,
    }))
}

#[utoipa::path(
    get,
    path = "/supplier/overview",
    tag = "supplier",
    summary = "Get supplier portal overview",
    description = "Returns site status summary, GPU hours used, optional revenue KPIs (gated by show_revenue), and bucketed timeseries for the resolved supplier organization. Active members may pass `organization_id` directly; PlatformManagers and SSO admins may pass any supplier `organization_id` for read-only staff inspection.",
    params(SupplierOverviewQuery),
    responses(
        (status = 200, description = "Supplier overview telemetry", body = SupplierOverviewResponse),
        (status = 400, description = "Invalid query parameters"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden - caller is not an active member of the requested/active supplier organization and lacks staff access"),
        (status = 404, description = "Supplier organization not found or none configured"),
        (status = 503, description = "Supplier analytics warehouse is unavailable or unconfigured"),
    ),
    security(("BearerAuth" = []), ("CookieAuth" = []), ("X-Doubleword-User" = []))
)]
#[tracing::instrument(skip_all)]
pub async fn get_supplier_overview<P: PoolProvider>(
    State(state): State<AppState<P>>,
    Query(query): Query<SupplierOverviewQuery>,
    current_user: CurrentUser,
) -> Result<Json<SupplierOverviewResponse>> {
    let (supplier_org, _is_staff_view) = resolve_supplier_org(&state, &current_user, query.organization_id).await?;

    let now = Utc::now();
    let window = resolve_time_window(&query, now)?;
    let site_filter = query
        .site
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("all")
        .to_string();

    let reader = state.supplier_clickhouse.as_ref().ok_or_else(|| Error::ServiceUnavailable {
        message: "Supplier analytics warehouse is not configured".to_string(),
    })?;

    let (site_rows, offered_rows, accrual_rows, revenue_rows) = if supplier_org.show_revenue {
        let (s, o, a, r) = tokio::try_join!(
            query_site_status(reader, &supplier_org.supplier_name),
            query_offered_gpus(reader, &supplier_org.supplier_name, &site_filter, &window),
            query_gpu_accruals(reader, &supplier_org.supplier_name, &site_filter, &window),
            query_pool_revenue(reader, &supplier_org.supplier_name, &site_filter, &window),
        )
        .map_err(map_clickhouse_error)?;
        (s, o, a, Some(r))
    } else {
        let (s, o, a) = tokio::try_join!(
            query_site_status(reader, &supplier_org.supplier_name),
            query_offered_gpus(reader, &supplier_org.supplier_name, &site_filter, &window),
            query_gpu_accruals(reader, &supplier_org.supplier_name, &site_filter, &window),
        )
        .map_err(map_clickhouse_error)?;
        (s, o, a, None)
    };

    let response = build_overview_response(
        supplier_org.organization_name.unwrap_or_default(),
        supplier_org.show_revenue,
        &site_filter,
        &window,
        now,
        site_rows,
        offered_rows,
        accrual_rows,
        revenue_rows,
    );

    Ok(Json(response))
}

fn map_clickhouse_error(err: ClickHouseError) -> Error {
    tracing::error!(error = %err, "Supplier ClickHouse query failed");
    Error::ServiceUnavailable {
        message: "Supplier analytics warehouse query failed".to_string(),
    }
}


#[derive(Debug, Clone, PartialEq, Eq)]
struct TimeWindow {
    range_name: String,
    period_label: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    bucket_secs: i64,
}

fn floor_to_bucket(dt: DateTime<Utc>, bucket_secs: i64) -> DateTime<Utc> {
    let floored = dt.timestamp().div_euclid(bucket_secs) * bucket_secs;
    DateTime::from_timestamp(floored, 0).expect("valid UTC timestamp")
}

enum ParsedBoundary {
    Timestamp(DateTime<Utc>),
    DateOnly(NaiveDate),
}

fn parse_date_or_timestamp(raw: &str, field: &str) -> Result<ParsedBoundary> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(ParsedBoundary::Timestamp(dt.with_timezone(&Utc)));
    }
    if let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        return Ok(ParsedBoundary::DateOnly(date));
    }
    Err(Error::BadRequest {
        message: format!("Invalid {field} {raw:?}: expected RFC3339 timestamp or YYYY-MM-DD date"),
    })
}

fn resolve_time_window(query: &SupplierOverviewQuery, now: DateTime<Utc>) -> Result<TimeWindow> {
    let range_raw = query
        .range
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("7d")
        .to_ascii_lowercase();

    match range_raw.as_str() {
        "24h" => {
            let bucket_secs = BUCKET_1H_SECS;
            let end = floor_to_bucket(now, bucket_secs) + Duration::seconds(bucket_secs);
            let start = end - Duration::hours(24);
            Ok(TimeWindow {
                range_name: "24h".to_string(),
                period_label: "Last 24 hours".to_string(),
                start,
                end,
                bucket_secs,
            })
        }
        "7d" => {
            let bucket_secs = BUCKET_6H_SECS;
            let end = floor_to_bucket(now, bucket_secs) + Duration::seconds(bucket_secs);
            let start = end - Duration::days(7);
            Ok(TimeWindow {
                range_name: "7d".to_string(),
                period_label: "Last 7 days".to_string(),
                start,
                end,
                bucket_secs,
            })
        }
        "30d" => {
            let bucket_secs = BUCKET_1D_SECS;
            let end = floor_to_bucket(now, bucket_secs) + Duration::seconds(bucket_secs);
            let start = end - Duration::days(30);
            Ok(TimeWindow {
                range_name: "30d".to_string(),
                period_label: "Last 30 days".to_string(),
                start,
                end,
                bucket_secs,
            })
        }
        "custom" => {
            let start_str = query
                .start_date
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::BadRequest {
                    message: "start_date is required when range=custom".to_string(),
                })?;
            let end_str = query
                .end_date
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::BadRequest {
                    message: "end_date is required when range=custom".to_string(),
                })?;

            let start_parsed = parse_date_or_timestamp(start_str, "start_date")?;
            let end_parsed = parse_date_or_timestamp(end_str, "end_date")?;

            let (start, display_start) = match start_parsed {
                ParsedBoundary::Timestamp(dt) => (dt, dt.date_naive()),
                ParsedBoundary::DateOnly(d) => (d.and_hms_opt(0, 0, 0).expect("midnight is valid").and_utc(), d),
            };
            let (end, display_end) = match end_parsed {
                ParsedBoundary::Timestamp(dt) => (dt, dt.date_naive()),
                ParsedBoundary::DateOnly(d) => {
                    let next_day = d.succ_opt().ok_or_else(|| Error::BadRequest {
                        message: "end_date is out of range".to_string(),
                    })?;
                    (next_day.and_hms_opt(0, 0, 0).expect("midnight is valid").and_utc(), d)
                }
            };

            if start >= end {
                return Err(Error::BadRequest {
                    message: "start_date must be before end_date".to_string(),
                });
            }

            let span = end - start;
            if span > Duration::days(MAX_CUSTOM_WINDOW_DAYS) {
                return Err(Error::BadRequest {
                    message: format!("Custom range cannot exceed {MAX_CUSTOM_WINDOW_DAYS} days"),
                });
            }

            let bucket_secs = if span <= Duration::hours(48) {
                BUCKET_1H_SECS
            } else if span <= Duration::days(8) {
                BUCKET_6H_SECS
            } else {
                BUCKET_1D_SECS
            };

            let current_bucket_end = floor_to_bucket(now, bucket_secs) + Duration::seconds(bucket_secs);
            let end = if start < now && end > current_bucket_end {
                current_bucket_end
            } else {
                end
            };

            let period_label = if display_start == display_end {
                display_start.format("%b %-d, %Y").to_string()
            } else if display_start.format("%Y").to_string() == display_end.format("%Y").to_string() {
                format!(
                    "{} – {}, {}",
                    display_start.format("%b %-d"),
                    display_end.format("%b %-d"),
                    display_end.format("%Y")
                )
            } else {
                format!("{} – {}", display_start.format("%b %-d, %Y"), display_end.format("%b %-d, %Y"))
            };

            Ok(TimeWindow {
                range_name: "custom".to_string(),
                period_label,
                start,
                end,
                bucket_secs,
            })
        }
        other => Err(Error::BadRequest {
            message: format!("Invalid range {other:?}: expected one of 24h, 7d, 30d, custom"),
        }),
    }
}

fn format_bucket_label(ts: DateTime<Utc>, bucket_secs: i64) -> String {
    if bucket_secs >= BUCKET_1D_SECS {
        ts.format("%b %-d").to_string()
    } else {
        ts.format("%b %-d %H:%M").to_string()
    }
}

#[derive(Debug, Deserialize)]
struct ChSiteStatusRow {
    site: String,
    external_id: String,
    platform: String,
    status: String,
    #[serde(default)]
    gpu_types: Vec<String>,
    #[serde(deserialize_with = "deserialize_ch_datetime")]
    last_seen_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
struct ChOfferedBucketRow {
    #[serde(deserialize_with = "deserialize_ch_datetime")]
    bucket: DateTime<Utc>,
    offered_gpus: f64,
}

#[derive(Debug, Deserialize)]
struct ChAccrualBucketRow {
    #[serde(deserialize_with = "deserialize_ch_datetime")]
    bucket: DateTime<Utc>,
    gpu_seconds: f64,
}

#[derive(Debug, Deserialize)]
struct ChRevenueBucketRow {
    #[serde(deserialize_with = "deserialize_ch_datetime")]
    bucket: DateTime<Utc>,
    revenue_usd: f64,
}

fn site_status_sql(db: &str) -> String {
    format!(
        "SELECT
             s.site AS site,
             argMax(s.external_id, s.timestamp) AS external_id,
             argMax(s.platform, s.timestamp) AS platform,
             argMax(s.status, s.timestamp) AS status,
             groupUniqArrayIf(s.gpu_type, s.gpu_type != '') AS gpu_types,
             max(s.timestamp) AS last_seen_at
         FROM {db}.supplier_site_status_current AS s
         INNER JOIN (
             SELECT site, max(timestamp) AS max_ts
             FROM {db}.supplier_site_status_current
             WHERE supplier = {{supplier:String}}
               AND timestamp >= now() - INTERVAL 30 DAY
             GROUP BY site
         ) AS latest ON s.site = latest.site AND s.timestamp = latest.max_ts
         WHERE s.supplier = {{supplier:String}}
           AND s.timestamp >= now() - INTERVAL 30 DAY
         GROUP BY s.site
         ORDER BY s.site ASC
         FORMAT JSONEachRow"
    )
}

fn offered_gpus_sql(db: &str) -> String {
    format!(
        "SELECT
             bucket,
             toFloat64(sum(site_avg_offered_gpus)) AS offered_gpus
         FROM (
             SELECT
                 bucket,
                 site,
                 avg(snapshot_offered_gpus) AS site_avg_offered_gpus
             FROM (
                 SELECT
                     toDateTime(intDiv(toInt64(toUnixTimestamp(timestamp)), {{bucket_secs:Int64}}) * {{bucket_secs:Int64}}, 'UTC') AS bucket,
                     site,
                     timestamp,
                     sum(offered_gpus) AS snapshot_offered_gpus
                 FROM {db}.supplier_site_status_current
                 WHERE supplier = {{supplier:String}}
                   AND timestamp >= {{start:DateTime64(3, 'UTC')}}
                   AND timestamp < {{end:DateTime64(3, 'UTC')}}
                   AND ({{site:String}} = 'all' OR site = {{site:String}})
                 GROUP BY bucket, site, timestamp
             )
             GROUP BY bucket, site
         )
         GROUP BY bucket
         ORDER BY bucket ASC
         FORMAT JSONEachRow"
    )
}

fn gpu_accruals_sql(db: &str) -> String {
    format!(
        "SELECT
             toDateTime(intDiv(toInt64(toUnixTimestamp(window_start)), {{bucket_secs:Int64}}) * {{bucket_secs:Int64}}, 'UTC') AS bucket,
             toFloat64(sum(gpu_seconds)) AS gpu_seconds
         FROM {db}.supplier_gpu_accruals_current
         WHERE supplier = {{supplier:String}}
           AND window_start >= {{start:DateTime64(3, 'UTC')}}
           AND window_start < {{end:DateTime64(3, 'UTC')}}
           AND ({{site:String}} = 'all' OR site = {{site:String}})
         GROUP BY bucket
         ORDER BY bucket ASC
         FORMAT JSONEachRow"
    )
}

fn pool_revenue_sql(db: &str, site_is_all: bool) -> String {
    let pool_predicate = if site_is_all {
        format!(
            "(pr.compute_pool IN (
                 SELECT DISTINCT pool
                 FROM {db}.supplier_gpu_accruals_current
                 WHERE supplier = {{supplier:String}}
                   AND pool != ''
             ) OR startsWith(pr.compute_pool, concat({{supplier:String}}, '-')))"
        )
    } else {
        format!(
            "(pr.compute_pool IN (
                 SELECT DISTINCT pool
                 FROM {db}.supplier_gpu_accruals_current
                 WHERE supplier = {{supplier:String}}
                   AND site = {{site:String}}
                   AND pool != ''
             ) OR startsWith(pr.compute_pool, concat({{supplier:String}}, '-', {{site:String}}, '-')))"
        )
    };

    format!(
        "SELECT
             toDateTime(intDiv(toInt64(toUnixTimestamp(pr.hour)), {{bucket_secs:Int64}}) * {{bucket_secs:Int64}}, 'UTC') AS bucket,
             toFloat64(sum(pr.gross_revenue_usd)) AS revenue_usd
         FROM {db}.supplier_pool_revenue_hourly AS pr
         WHERE pr.hour >= toDateTime(toStartOfHour({{start:DateTime64(3, 'UTC')}}), 'UTC')
           AND pr.hour < toDateTime({{end:DateTime64(3, 'UTC')}}, 'UTC')
           AND {pool_predicate}
         GROUP BY bucket
         ORDER BY bucket ASC
         FORMAT JSONEachRow"
    )
}

async fn query_site_status(reader: &ClickHouseReader, supplier: &str) -> std::result::Result<Vec<ChSiteStatusRow>, ClickHouseError> {
    let sql = site_status_sql(reader.database());
    reader.query_json(&sql, &[("supplier", supplier.to_string())]).await
}

async fn query_offered_gpus(
    reader: &ClickHouseReader,
    supplier: &str,
    site: &str,
    window: &TimeWindow,
) -> std::result::Result<Vec<ChOfferedBucketRow>, ClickHouseError> {
    let sql = offered_gpus_sql(reader.database());
    let params = [
        ("supplier", supplier.to_string()),
        ("site", site.to_string()),
        ("start", format_ch_datetime64_utc(window.start)),
        ("end", format_ch_datetime64_utc(window.end)),
        ("bucket_secs", window.bucket_secs.to_string()),
    ];
    reader.query_json(&sql, &params).await
}

async fn query_gpu_accruals(
    reader: &ClickHouseReader,
    supplier: &str,
    site: &str,
    window: &TimeWindow,
) -> std::result::Result<Vec<ChAccrualBucketRow>, ClickHouseError> {
    let sql = gpu_accruals_sql(reader.database());
    let params = [
        ("supplier", supplier.to_string()),
        ("site", site.to_string()),
        ("start", format_ch_datetime64_utc(window.start)),
        ("end", format_ch_datetime64_utc(window.end)),
        ("bucket_secs", window.bucket_secs.to_string()),
    ];
    reader.query_json(&sql, &params).await
}

async fn query_pool_revenue(
    reader: &ClickHouseReader,
    supplier: &str,
    site: &str,
    window: &TimeWindow,
) -> std::result::Result<Vec<ChRevenueBucketRow>, ClickHouseError> {
    let site_is_all = site == "all";
    let sql = pool_revenue_sql(reader.database(), site_is_all);
    let mut params = vec![
        ("supplier", supplier.to_string()),
        ("start", format_ch_datetime64_utc(window.start)),
        ("end", format_ch_datetime64_utc(window.end)),
        ("bucket_secs", window.bucket_secs.to_string()),
    ];
    if !site_is_all {
        params.push(("site", site.to_string()));
    }
    reader.query_json(&sql, &params).await
}

fn sanitize_non_negative_f64(v: f64) -> f64 {
    if v.is_finite() && v > 0.0 { v } else { 0.0 }
}

#[allow(clippy::too_many_arguments)]
fn build_overview_response(
    organization_name: String,
    show_revenue: bool,
    site_filter: &str,
    window: &TimeWindow,
    now: DateTime<Utc>,
    site_rows: Vec<ChSiteStatusRow>,
    offered_rows: Vec<ChOfferedBucketRow>,
    accrual_rows: Vec<ChAccrualBucketRow>,
    revenue_rows: Option<Vec<ChRevenueBucketRow>>,
) -> SupplierOverviewResponse {
    let mut sites_connected = 0u64;
    let mut sites_paused = 0u64;
    let mut sites_disconnected = 0u64;
    let mut sites_unknown = 0u64;
    let mut disconnected_sites = Vec::new();
    let mut sites = Vec::with_capacity(site_rows.len());

    for row in site_rows {
        let display_label = if !row.external_id.trim().is_empty() {
            row.external_id.clone()
        } else {
            row.site.clone()
        };

        let is_stale = (now - row.last_seen_at) > Duration::seconds(STALE_HEARTBEAT_SECS);
        let status = if is_stale {
            "unknown".to_string()
        } else {
            row.status.trim().to_ascii_lowercase()
        };

        match status.as_str() {
            "connected" => sites_connected += 1,
            "paused" => sites_paused += 1,
            "disconnected" => {
                sites_disconnected += 1;
                disconnected_sites.push(SupplierDisconnectedSite {
                    site: row.site.clone(),
                    display_label: display_label.clone(),
                    last_seen_at: row.last_seen_at,
                });
            }
            _ => {
                sites_unknown += 1;
            }
        }

        let mut gpu_types: Vec<String> = row.gpu_types.into_iter().filter(|g| !g.trim().is_empty()).collect();
        gpu_types.sort();
        gpu_types.dedup();

        sites.push(SupplierSiteSummary {
            site: row.site,
            display_label,
            external_id: row.external_id,
            platform: row.platform,
            status: match status.as_str() {
                "connected" | "paused" | "disconnected" => status,
                _ => "unknown".to_string(),
            },
            gpu_types,
            last_seen_at: row.last_seen_at,
        });
    }
    let sites_total = sites.len() as u64;

    let mut offered_by_bucket: HashMap<DateTime<Utc>, f64> = HashMap::with_capacity(offered_rows.len());
    for row in offered_rows {
        let bucket = floor_to_bucket(row.bucket, window.bucket_secs);
        *offered_by_bucket.entry(bucket).or_insert(0.0) += sanitize_non_negative_f64(row.offered_gpus);
    }

    let mut gpu_seconds_by_bucket: HashMap<DateTime<Utc>, f64> = HashMap::with_capacity(accrual_rows.len());
    let mut total_gpu_seconds = 0.0_f64;
    for row in accrual_rows {
        let secs = sanitize_non_negative_f64(row.gpu_seconds);
        let bucket = floor_to_bucket(row.bucket, window.bucket_secs);
        *gpu_seconds_by_bucket.entry(bucket).or_insert(0.0) += secs;
        total_gpu_seconds += secs;
    }

    let mut revenue_by_bucket: HashMap<DateTime<Utc>, f64> = HashMap::new();
    let mut total_revenue_usd = 0.0_f64;
    if let Some(rows) = revenue_rows {
        for row in rows {
            let rev = sanitize_non_negative_f64(row.revenue_usd);
            let bucket = floor_to_bucket(row.bucket, window.bucket_secs);
            *revenue_by_bucket.entry(bucket).or_insert(0.0) += rev;
            total_revenue_usd += rev;
        }
    }

    let bucket_duration_hours = window.bucket_secs as f64 / 3600.0;
    let mut timeseries = Vec::new();
    let mut cursor = floor_to_bucket(window.start, window.bucket_secs);
    let step = Duration::seconds(window.bucket_secs);
    while cursor < window.end {
        let is_partial = cursor <= now && now < cursor + step;
        let gpu_seconds = gpu_seconds_by_bucket.get(&cursor).copied().unwrap_or(0.0);
        let gpu_hours_used = gpu_seconds / 3600.0;
        let used_gpus = if is_partial {
            let elapsed_secs = (now - cursor).num_seconds().clamp(30, window.bucket_secs);
            gpu_hours_used / (elapsed_secs as f64 / 3600.0)
        } else {
            gpu_hours_used / bucket_duration_hours
        };
        let offered_gpus = offered_by_bucket.get(&cursor).copied().unwrap_or(0.0);

        let (revenue_usd, revenue_per_gpu_hr_usd) = if show_revenue {
            let rev = revenue_by_bucket.get(&cursor).copied().unwrap_or(0.0);
            let rev_per_hr = if gpu_hours_used > 0.0 {
                let ratio = rev / gpu_hours_used;
                if ratio.is_finite() { Some(ratio) } else { None }
            } else {
                None
            };
            (Some(rev), rev_per_hr)
        } else {
            (None, None)
        };

        timeseries.push(SupplierTimeseriesPoint {
            timestamp: cursor,
            label: format_bucket_label(cursor, window.bucket_secs),
            gpu_hours_used,
            used_gpus,
            offered_gpus,
            revenue_usd,
            revenue_per_gpu_hr_usd,
            is_partial,
        });

        cursor += step;
    }

    let total_gpu_hours_used = total_gpu_seconds / 3600.0;
    let kpis = if show_revenue {
        let rev_per_hr = if total_gpu_hours_used > 0.0 {
            let ratio = total_revenue_usd / total_gpu_hours_used;
            if ratio.is_finite() { Some(ratio) } else { None }
        } else {
            None
        };
        SupplierOverviewKpis {
            gpu_hours_used: total_gpu_hours_used,
            revenue_usd: Some(total_revenue_usd),
            revenue_per_gpu_hr_usd: rev_per_hr,
        }
    } else {
        SupplierOverviewKpis {
            gpu_hours_used: total_gpu_hours_used,
            revenue_usd: None,
            revenue_per_gpu_hr_usd: None,
        }
    };

    SupplierOverviewResponse {
        organization_name,
        show_revenue,
        range: window.range_name.clone(),
        site: site_filter.to_string(),
        period_label: window.period_label.clone(),
        sites_connected,
        sites_paused,
        sites_disconnected,
        sites_unknown,
        sites_total,
        disconnected_sites,
        sites,
        kpis,
        timeseries,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed_now() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-12-02T19:30:00Z").unwrap().with_timezone(&Utc)
    }

    #[test]
    fn resolve_time_window_presets_and_buckets() {
        let now = fixed_now();

        let w24 = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("24h".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(w24.bucket_secs, BUCKET_1H_SECS);
        assert_eq!(w24.end - w24.start, Duration::hours(24));
        assert_eq!(w24.period_label, "Last 24 hours");

        let w7 = resolve_time_window(&SupplierOverviewQuery::default(), now).unwrap();
        assert_eq!(w7.range_name, "7d");
        assert_eq!(w7.bucket_secs, BUCKET_6H_SECS);
        assert_eq!(w7.end - w7.start, Duration::days(7));
        assert_eq!(w7.period_label, "Last 7 days");

        let w30 = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("30d".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(w30.bucket_secs, BUCKET_1D_SECS);
        assert_eq!(w30.end - w30.start, Duration::days(30));
        assert_eq!(w30.period_label, "Last 30 days");
    }

    #[test]
    fn resolve_time_window_custom_validation_and_granularity() {
        let now = fixed_now();

        assert!(
            resolve_time_window(
                &SupplierOverviewQuery {
                    range: Some("custom".into()),
                    ..Default::default()
                },
                now
            )
            .is_err()
        );

        assert!(
            resolve_time_window(
                &SupplierOverviewQuery {
                    range: Some("custom".into()),
                    start_date: Some("2026-12-02".into()),
                    end_date: Some("2026-12-01".into()),
                    ..Default::default()
                },
                now
            )
            .is_err()
        );

        assert!(
            resolve_time_window(
                &SupplierOverviewQuery {
                    range: Some("custom".into()),
                    start_date: Some("2026-12-01T00:00:00Z".into()),
                    end_date: Some("2026-12-01T00:00:00Z".into()),
                    ..Default::default()
                },
                now
            )
            .is_err()
        );

        assert!(
            resolve_time_window(
                &SupplierOverviewQuery {
                    range: Some("custom".into()),
                    start_date: Some("2026-08-01".into()),
                    end_date: Some("2026-12-02".into()),
                    ..Default::default()
                },
                now
            )
            .is_err()
        );

        let short = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("custom".into()),
                start_date: Some("2026-12-01".into()),
                end_date: Some("2026-12-02".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(short.bucket_secs, BUCKET_1H_SECS);
        assert_eq!(short.period_label, "Dec 1 – Dec 2, 2026");

        let mid = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("custom".into()),
                start_date: Some("2026-11-25".into()),
                end_date: Some("2026-12-01".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(mid.bucket_secs, BUCKET_6H_SECS);

        let long = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("custom".into()),
                start_date: Some("2026-11-01".into()),
                end_date: Some("2026-11-20".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(long.bucket_secs, BUCKET_1D_SECS);
    }

    #[test]
    fn stale_heartbeat_overrides_status_to_unknown_without_duplicating_disconnected_sites() {
        let now = fixed_now();
        let window = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("24h".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();

        let resp = build_overview_response(
            "Acme Compute".into(),
            false,
            "all",
            &window,
            now,
            vec![
                ChSiteStatusRow {
                    site: "us-east-1".into(),
                    external_id: "cluster-fresh".into(),
                    platform: "kubernetes".into(),
                    status: "connected".into(),
                    gpu_types: vec!["H100".into(), "B200".into()],
                    last_seen_at: now - Duration::seconds(90),
                },
                ChSiteStatusRow {
                    site: "eu-west-2".into(),
                    external_id: "".into(),
                    platform: "kubernetes".into(),
                    status: "connected".into(),
                    gpu_types: vec!["H100".into()],
                    last_seen_at: now - Duration::seconds(91),
                },
                ChSiteStatusRow {
                    site: "ap-south-1".into(),
                    external_id: "cluster-paused".into(),
                    platform: "kubernetes".into(),
                    status: "paused".into(),
                    gpu_types: vec!["H200".into()],
                    last_seen_at: now - Duration::seconds(10),
                },
                ChSiteStatusRow {
                    site: "us-west-2".into(),
                    external_id: "".into(),
                    platform: "kubernetes".into(),
                    status: "disconnected".into(),
                    gpu_types: vec!["H100".into()],
                    last_seen_at: now - Duration::seconds(15),
                },
            ],
            vec![],
            vec![],
            None,
        );

        assert_eq!(resp.sites_connected, 1);
        assert_eq!(resp.sites_paused, 1);
        assert_eq!(resp.sites_disconnected, 1);
        assert_eq!(resp.sites_unknown, 1);
        assert_eq!(resp.sites_total, 4);
        assert_eq!(resp.disconnected_sites.len(), 1);
        assert_eq!(resp.disconnected_sites[0].site, "us-west-2");
        assert_eq!(resp.disconnected_sites[0].display_label, "us-west-2");
        assert_eq!(resp.sites[0].display_label, "cluster-fresh");
        assert_eq!(resp.sites[0].gpu_types, vec!["B200", "H100"]);
        assert_eq!(resp.sites[1].status, "unknown");
        assert_eq!(resp.sites[1].display_label, "eu-west-2");
        assert_eq!(resp.sites[3].status, "disconnected");
        assert_eq!(resp.kpis.revenue_usd, None);
        assert_eq!(resp.kpis.revenue_per_gpu_hr_usd, None);
    }

    #[test]
    fn partial_in_progress_bucket_divides_by_elapsed_time_and_sets_is_partial() {
        let now = DateTime::parse_from_rfc3339("2026-12-03T01:00:00Z").unwrap().with_timezone(&Utc);
        let window = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("30d".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();

        let partial_bucket = DateTime::parse_from_rfc3339("2026-12-03T00:00:00Z").unwrap().with_timezone(&Utc);
        let prior_bucket = DateTime::parse_from_rfc3339("2026-12-02T00:00:00Z").unwrap().with_timezone(&Utc);

        let resp = build_overview_response(
            "Acme Compute".into(),
            false,
            "all",
            &window,
            now,
            vec![],
            vec![
                ChOfferedBucketRow {
                    bucket: prior_bucket,
                    offered_gpus: 64.0,
                },
                ChOfferedBucketRow {
                    bucket: partial_bucket,
                    offered_gpus: 64.0,
                },
            ],
            vec![
                ChAccrualBucketRow {
                    bucket: prior_bucket,
                    gpu_seconds: 64.0 * 24.0 * 3600.0,
                },
                ChAccrualBucketRow {
                    bucket: partial_bucket,
                    gpu_seconds: 64.0 * 3600.0,
                },
            ],
            None,
        );

        assert_eq!(resp.timeseries.len(), 30);

        let last = resp.timeseries.last().unwrap();
        assert_eq!(last.timestamp, partial_bucket);
        assert!(last.is_partial);
        assert!((last.gpu_hours_used - 64.0).abs() < 1e-9);
        assert!((last.used_gpus - 64.0).abs() < 1e-9, "expected ~64.0 GPUs, got {}", last.used_gpus);

        let prev = &resp.timeseries[resp.timeseries.len() - 2];
        assert_eq!(prev.timestamp, prior_bucket);
        assert!(!prev.is_partial);
        assert!((prev.gpu_hours_used - 1536.0).abs() < 1e-9);
        assert!((prev.used_gpus - 64.0).abs() < 1e-9);

        assert!(resp.timeseries[..resp.timeseries.len() - 1].iter().all(|p| !p.is_partial));

        let boundary_now = partial_bucket;
        let boundary_window = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("30d".into()),
                ..Default::default()
            },
            boundary_now,
        )
        .unwrap();
        let boundary_resp = build_overview_response(
            "Acme Compute".into(),
            false,
            "all",
            &boundary_window,
            boundary_now,
            vec![],
            vec![],
            vec![ChAccrualBucketRow {
                bucket: partial_bucket,
                gpu_seconds: 64.0 * 30.0,
            }],
            None,
        );
        let boundary_last = boundary_resp.timeseries.last().unwrap();
        assert!(boundary_last.is_partial);
        assert!(boundary_last.used_gpus.is_finite());
        assert!((boundary_last.used_gpus - 64.0).abs() < 1e-9);
    }

    #[test]
    fn custom_range_ending_today_clamps_to_current_bucket_end_with_no_future_buckets() {
        let now = DateTime::parse_from_rfc3339("2026-12-03T01:00:00Z").unwrap().with_timezone(&Utc);
        let window = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("custom".into()),
                start_date: Some("2026-12-03".into()),
                end_date: Some("2026-12-03".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();

        assert_eq!(window.bucket_secs, BUCKET_1H_SECS);
        assert_eq!(
            window.start,
            DateTime::parse_from_rfc3339("2026-12-03T00:00:00Z").unwrap().with_timezone(&Utc)
        );
        assert_eq!(
            window.end,
            DateTime::parse_from_rfc3339("2026-12-03T02:00:00Z").unwrap().with_timezone(&Utc)
        );
        assert_eq!(window.period_label, "Dec 3, 2026");

        let resp = build_overview_response("Acme Compute".into(), false, "all", &window, now, vec![], vec![], vec![], None);
        assert_eq!(resp.timeseries.len(), 2);
        assert_eq!(
            resp.timeseries[0].timestamp,
            DateTime::parse_from_rfc3339("2026-12-03T00:00:00Z").unwrap().with_timezone(&Utc)
        );
        assert!(!resp.timeseries[0].is_partial);
        assert_eq!(
            resp.timeseries[1].timestamp,
            DateTime::parse_from_rfc3339("2026-12-03T01:00:00Z").unwrap().with_timezone(&Utc)
        );
        assert!(resp.timeseries[1].is_partial);

        let past_window = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("custom".into()),
                start_date: Some("2026-11-25".into()),
                end_date: Some("2026-11-25".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
        assert_eq!(past_window.end - past_window.start, Duration::hours(24));
        let past_resp = build_overview_response("Acme Compute".into(), false, "all", &past_window, now, vec![], vec![], vec![], None);
        assert_eq!(past_resp.timeseries.len(), 24);
        assert!(past_resp.timeseries.iter().all(|p| !p.is_partial));
    }

    #[test]
    fn zero_gpu_hours_yields_null_revenue_per_gpu_hr_never_nan_or_zero() {
        let now = fixed_now();
        let window = resolve_time_window(
            &SupplierOverviewQuery {
                range: Some("24h".into()),
                ..Default::default()
            },
            now,
        )
        .unwrap();

        let b0 = floor_to_bucket(window.start, window.bucket_secs);
        let b1 = b0 + Duration::seconds(window.bucket_secs);

        let resp_zero = build_overview_response(
            "Acme Compute".into(),
            true,
            "all",
            &window,
            now,
            vec![],
            vec![],
            vec![],
            Some(vec![ChRevenueBucketRow {
                bucket: b0,
                revenue_usd: 50.0,
            }]),
        );
        assert_eq!(resp_zero.kpis.gpu_hours_used, 0.0);
        assert_eq!(resp_zero.kpis.revenue_usd, Some(50.0));
        assert_eq!(resp_zero.kpis.revenue_per_gpu_hr_usd, None);
        assert_eq!(resp_zero.timeseries[0].revenue_usd, Some(50.0));
        assert_eq!(resp_zero.timeseries[0].revenue_per_gpu_hr_usd, None);

        let resp_mixed = build_overview_response(
            "Acme Compute".into(),
            true,
            "all",
            &window,
            now,
            vec![],
            vec![ChOfferedBucketRow {
                bucket: b1,
                offered_gpus: 16.0,
            }],
            vec![ChAccrualBucketRow {
                bucket: b1,
                gpu_seconds: 28_800.0,
            }],
            Some(vec![ChRevenueBucketRow {
                bucket: b1,
                revenue_usd: 160.0,
            }]),
        );
        assert_eq!(resp_mixed.timeseries[0].gpu_hours_used, 0.0);
        assert_eq!(resp_mixed.timeseries[0].revenue_per_gpu_hr_usd, None);
        assert_eq!(resp_mixed.timeseries[1].gpu_hours_used, 8.0);
        assert_eq!(resp_mixed.timeseries[1].used_gpus, 8.0);
        assert_eq!(resp_mixed.timeseries[1].offered_gpus, 16.0);
        assert_eq!(resp_mixed.timeseries[1].revenue_usd, Some(160.0));
        assert_eq!(resp_mixed.timeseries[1].revenue_per_gpu_hr_usd, Some(20.0));
        assert_eq!(resp_mixed.kpis.gpu_hours_used, 8.0);
        assert_eq!(resp_mixed.kpis.revenue_usd, Some(160.0));
        assert_eq!(resp_mixed.kpis.revenue_per_gpu_hr_usd, Some(20.0));

        let serialized = serde_json::to_value(&resp_mixed).unwrap();
        assert!(serialized["timeseries"][0]["revenue_per_gpu_hr_usd"].is_null());
        assert!(
            serialized["timeseries"][0]
                .as_object()
                .unwrap()
                .contains_key("revenue_per_gpu_hr_usd")
        );
    }

    #[test]
    fn validate_supplier_name_enforces_outpost_pattern() {
        for valid in ["a", "1", "acme", "acmecompute01", "a1234567890123456789"] {
            assert_eq!(validate_supplier_name(valid).unwrap(), valid);
        }
        let too_long = "a".repeat(21);
        for invalid in [
            "",
            "   ",
            "AcmeCompute",
            "acme-compute",
            "acme_compute",
            "acme.compute",
            "acme compute",
            " acme",
            "acme ",
            too_long.as_str(),
        ] {
            let err = validate_supplier_name(invalid).unwrap_err();
            assert_eq!(err.status_code(), StatusCode::BAD_REQUEST, "expected 400 for {invalid:?}");
        }
    }

    #[test]
    fn sql_queries_only_reference_frozen_supplier_objects_and_preserve_outage_revenue() {
        let s1 = site_status_sql("clay");
        let s2 = offered_gpus_sql("clay");
        let s3 = gpu_accruals_sql("clay");
        let s4_all = pool_revenue_sql("clay", true);
        let s4_site = pool_revenue_sql("clay", false);

        for sql in [&s1, &s2, &s3, &s4_all, &s4_site] {
            assert!(!sql.contains("http_analytics"), "must never query http_analytics: {sql}");
            assert!(!sql.contains("clay.users"), "must never query clay.users: {sql}");
            assert!(sql.contains("{supplier:String}"), "must bind supplier parameter: {sql}");
        }

        assert!(s1.contains("clay.supplier_site_status_current"));
        assert_eq!(
            s1.matches("INTERVAL 30 DAY").count(),
            2,
            "site_status_sql must apply 30-day bound to both inner and outer WHERE clauses: {s1}"
        );
        assert!(s2.contains("clay.supplier_site_status_current"));

        for (sql, expected_prefix) in [
            (&s4_all, "startsWith(pr.compute_pool, concat({supplier:String}, '-'))"),
            (
                &s4_site,
                "startsWith(pr.compute_pool, concat({supplier:String}, '-', {site:String}, '-'))",
            ),
        ] {
            assert!(
                !sql.contains("INNER JOIN"),
                "revenue query must not drop hours missing accruals: {sql}"
            );
            assert!(sql.contains("clay.supplier_pool_revenue_hourly"));
            assert!(sql.contains("pr.compute_pool IN ("));
            assert!(sql.contains("SELECT DISTINCT pool"));
            assert!(sql.contains("clay.supplier_gpu_accruals_current"));
            assert!(sql.contains(expected_prefix), "missing prefix match in: {sql}");
        }
        assert!(s4_site.contains("AND site = {site:String}"));
        assert!(!s4_all.contains("{site:String}"));
    }
}
