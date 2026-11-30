
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GlobalFeatureFlagResponse {
    pub name: String,
    pub enabled_globally: bool,
    pub description: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SetGlobalFeatureFlagRequest {
    pub enabled: bool,
    #[serde(default)]
    pub description: Option<String>,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SetAccountFeatureFlagRequest {
    #[serde(default)]
    pub enabled: Option<bool>,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EffectiveFeatureFlagSource {
    Account,
    Global,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EffectiveFeatureFlagResponse {
    pub name: String,
    pub enabled: bool,
    pub source: EffectiveFeatureFlagSource,
    pub enabled_globally: bool,
    pub account_override: Option<bool>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EffectiveFeatureFlagsResponse {
    pub account_id: Uuid,
    pub flags: Vec<EffectiveFeatureFlagResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct FeatureFlagChangeResponse {
    pub change_id: Uuid,
    pub flag: String,
    pub account_id: Option<Uuid>,
    pub old_enabled: Option<bool>,
    pub new_enabled: Option<bool>,
    pub enabled_globally: bool,
    pub effective_enabled: bool,
    pub reason: String,
    pub changed_by: Uuid,
    pub changed_at: DateTime<Utc>,
}
