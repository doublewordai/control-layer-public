
use chrono::{DateTime, Utc};

use crate::types::UserId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupplierOrganizationDBResponse {
    pub organization_id: UserId,
    pub organization_name: Option<String>,
    pub supplier_name: String,
    pub show_revenue: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
