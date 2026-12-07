
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::{db::models::supplier_organizations::SupplierOrganizationDBResponse, types::UserId};

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SupplierOrganizationResponse {
    #[schema(value_type = String, format = "uuid")]
    pub organization_id: UserId,
    #[schema(example = "Acme Compute")]
    pub organization_name: Option<String>,
    #[schema(example = "acmecompute")]
    pub supplier_name: String,
    pub show_revenue: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<SupplierOrganizationDBResponse> for SupplierOrganizationResponse {
    fn from(db: SupplierOrganizationDBResponse) -> Self {
        Self {
            organization_id: db.organization_id,
            organization_name: db.organization_name,
            supplier_name: db.supplier_name,
            show_revenue: db.show_revenue,
            created_at: db.created_at,
            updated_at: db.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CreateSupplierOrganizationRequest {
    #[schema(value_type = String, format = "uuid")]
    pub organization_id: UserId,
    #[schema(example = "acmecompute")]
    pub supplier_name: String,
    #[serde(default)]
    pub show_revenue: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct UpdateSupplierOrganizationRequest {
    #[schema(example = "acmecompute")]
    pub supplier_name: Option<String>,
    pub show_revenue: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, IntoParams, ToSchema)]
pub struct SupplierMeQuery {
    #[param(value_type = Option<String>, format = "uuid")]
    #[schema(value_type = Option<String>, format = "uuid")]
    pub organization_id: Option<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SupplierMeResponse {
    #[schema(value_type = String, format = "uuid")]
    pub organization_id: UserId,
    #[schema(example = "Acme Compute")]
    pub organization_name: String,
    pub show_revenue: bool,
    #[serde(default)]
    pub is_staff_view: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, IntoParams, ToSchema)]
pub struct SupplierOverviewQuery {
    #[schema(example = "7d")]
    pub range: Option<String>,
    #[schema(example = "all")]
    pub site: Option<String>,
    #[schema(example = "2026-11-25")]
    pub start_date: Option<String>,
    #[schema(example = "2026-12-02")]
    pub end_date: Option<String>,
    #[param(value_type = Option<String>, format = "uuid")]
    #[schema(value_type = Option<String>, format = "uuid")]
    pub organization_id: Option<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SupplierDisconnectedSite {
    #[schema(example = "eu-west-2")]
    pub site: String,
    #[schema(example = "eu-west-2")]
    pub display_label: String,
    pub last_seen_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SupplierSiteSummary {
    #[schema(example = "us-east-1-k8s")]
    pub site: String,
    #[schema(example = "cluster-abc123")]
    pub display_label: String,
    #[schema(example = "cluster-abc123")]
    pub external_id: String,
    #[schema(example = "kubernetes")]
    pub platform: String,
    #[schema(example = "connected")]
    pub status: String,
    #[schema(example = json!(["H100"]))]
    pub gpu_types: Vec<String>,
    pub last_seen_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq)]
pub struct SupplierOverviewKpis {
    pub gpu_hours_used: f64,
    pub revenue_usd: Option<f64>,
    pub revenue_per_gpu_hr_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq)]
pub struct SupplierTimeseriesPoint {
    pub timestamp: DateTime<Utc>,
    #[schema(example = "Dec 2")]
    pub label: String,
    pub gpu_hours_used: f64,
    pub used_gpus: f64,
    pub offered_gpus: f64,
    pub revenue_usd: Option<f64>,
    pub revenue_per_gpu_hr_usd: Option<f64>,
    #[serde(default)]
    pub is_partial: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema, PartialEq)]
pub struct SupplierOverviewResponse {
    #[schema(example = "Acme Compute")]
    pub organization_name: String,
    pub show_revenue: bool,
    #[schema(example = "7d")]
    pub range: String,
    #[schema(example = "all")]
    pub site: String,
    #[schema(example = "Last 7 days")]
    pub period_label: String,
    pub sites_connected: u64,
    pub sites_paused: u64,
    pub sites_disconnected: u64,
    pub sites_unknown: u64,
    pub sites_total: u64,
    pub disconnected_sites: Vec<SupplierDisconnectedSite>,
    pub sites: Vec<SupplierSiteSummary>,
    pub kpis: SupplierOverviewKpis,
    pub timeseries: Vec<SupplierTimeseriesPoint>,
}
