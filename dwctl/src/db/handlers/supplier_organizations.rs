
use sqlx::{PgConnection, Row};

use crate::{
    db::{errors::Result, models::supplier_organizations::SupplierOrganizationDBResponse},
    types::UserId,
};

pub struct SupplierOrganizations<'c> {
    db: &'c mut PgConnection,
}

impl<'c> SupplierOrganizations<'c> {
    pub fn new(db: &'c mut PgConnection) -> Self {
        Self { db }
    }

    pub async fn list(&mut self) -> Result<Vec<SupplierOrganizationDBResponse>> {
        let rows = sqlx::query(
            "SELECT
                 so.organization_id,
                 COALESCE(u.display_name, u.username) AS organization_name,
                 so.supplier_name,
                 so.show_revenue,
                 so.created_at,
                 so.updated_at
             FROM supplier_organizations so
             LEFT JOIN users u ON u.id = so.organization_id
             ORDER BY so.created_at ASC, so.organization_id ASC",
        )
        .fetch_all(&mut *self.db)
        .await?;

        Ok(rows.into_iter().map(row_to_model).collect())
    }

    pub async fn get_by_organization_id(&mut self, organization_id: UserId) -> Result<Option<SupplierOrganizationDBResponse>> {
        let row = sqlx::query(
            "SELECT
                 so.organization_id,
                 COALESCE(u.display_name, u.username) AS organization_name,
                 so.supplier_name,
                 so.show_revenue,
                 so.created_at,
                 so.updated_at
             FROM supplier_organizations so
             INNER JOIN users u ON u.id = so.organization_id
             WHERE so.organization_id = $1
               AND u.user_type = 'organization'
               AND u.is_deleted = false",
        )
        .bind(organization_id)
        .fetch_optional(&mut *self.db)
        .await?;

        Ok(row.map(row_to_model))
    }

    pub async fn get_first_active(&mut self) -> Result<Option<SupplierOrganizationDBResponse>> {
        let row = sqlx::query(
            "SELECT
                 so.organization_id,
                 COALESCE(u.display_name, u.username) AS organization_name,
                 so.supplier_name,
                 so.show_revenue,
                 so.created_at,
                 so.updated_at
             FROM supplier_organizations so
             INNER JOIN users u ON u.id = so.organization_id
             WHERE u.user_type = 'organization'
               AND u.is_deleted = false
             ORDER BY COALESCE(u.display_name, u.username) ASC, so.supplier_name ASC, so.organization_id ASC
             LIMIT 1",
        )
        .fetch_optional(&mut *self.db)
        .await?;

        Ok(row.map(row_to_model))
    }

    pub async fn get_active_for_member(
        &mut self,
        organization_id: UserId,
        user_id: UserId,
    ) -> Result<Option<SupplierOrganizationDBResponse>> {
        let row = sqlx::query(
            "SELECT
                 so.organization_id,
                 COALESCE(u.display_name, u.username) AS organization_name,
                 so.supplier_name,
                 so.show_revenue,
                 so.created_at,
                 so.updated_at
             FROM supplier_organizations so
             INNER JOIN users u ON u.id = so.organization_id
             INNER JOIN user_organizations uo ON uo.organization_id = so.organization_id
             WHERE so.organization_id = $1
               AND uo.user_id = $2
               AND uo.status = 'active'
               AND u.user_type = 'organization'
               AND u.is_deleted = false",
        )
        .bind(organization_id)
        .bind(user_id)
        .fetch_optional(&mut *self.db)
        .await?;

        Ok(row.map(row_to_model))
    }

    pub async fn is_supplier_organization(&mut self, organization_id: UserId) -> Result<bool> {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1
                 FROM supplier_organizations so
                 INNER JOIN users u ON u.id = so.organization_id
                 WHERE so.organization_id = $1
                   AND u.user_type = 'organization'
                   AND u.is_deleted = false
             )",
        )
        .bind(organization_id)
        .fetch_one(&mut *self.db)
        .await?;

        Ok(exists)
    }

    pub async fn list_supplier_org_ids_for_user(&mut self, user_id: UserId) -> Result<Vec<UserId>> {
        let ids: Vec<UserId> = sqlx::query_scalar(
            "SELECT so.organization_id
             FROM user_organizations uo
             INNER JOIN supplier_organizations so ON so.organization_id = uo.organization_id
             INNER JOIN users u ON u.id = so.organization_id
             WHERE uo.user_id = $1
               AND uo.status = 'active'
               AND u.user_type = 'organization'
               AND u.is_deleted = false
             ORDER BY uo.created_at ASC, so.organization_id ASC",
        )
        .bind(user_id)
        .fetch_all(&mut *self.db)
        .await?;

        Ok(ids)
    }

    pub async fn create(
        &mut self,
        organization_id: UserId,
        supplier_name: &str,
        show_revenue: bool,
    ) -> Result<SupplierOrganizationDBResponse> {
        let row = sqlx::query(
            "WITH inserted AS (
                 INSERT INTO supplier_organizations (organization_id, supplier_name, show_revenue)
                 VALUES ($1, $2, $3)
                 RETURNING organization_id, supplier_name, show_revenue, created_at, updated_at
             )
             SELECT
                 i.organization_id,
                 COALESCE(u.display_name, u.username) AS organization_name,
                 i.supplier_name,
                 i.show_revenue,
                 i.created_at,
                 i.updated_at
             FROM inserted i
             LEFT JOIN users u ON u.id = i.organization_id",
        )
        .bind(organization_id)
        .bind(supplier_name)
        .bind(show_revenue)
        .fetch_one(&mut *self.db)
        .await?;

        Ok(row_to_model(row))
    }

    pub async fn update(
        &mut self,
        organization_id: UserId,
        supplier_name: Option<&str>,
        show_revenue: Option<bool>,
    ) -> Result<Option<SupplierOrganizationDBResponse>> {
        let row = sqlx::query(
            "WITH updated AS (
                 UPDATE supplier_organizations
                 SET supplier_name = COALESCE($2, supplier_name),
                     show_revenue = COALESCE($3, show_revenue),
                     updated_at = NOW()
                 WHERE organization_id = $1
                 RETURNING organization_id, supplier_name, show_revenue, created_at, updated_at
             )
             SELECT
                 u_row.organization_id,
                 COALESCE(usr.display_name, usr.username) AS organization_name,
                 u_row.supplier_name,
                 u_row.show_revenue,
                 u_row.created_at,
                 u_row.updated_at
             FROM updated u_row
             LEFT JOIN users usr ON usr.id = u_row.organization_id",
        )
        .bind(organization_id)
        .bind(supplier_name)
        .bind(show_revenue)
        .fetch_optional(&mut *self.db)
        .await?;

        Ok(row.map(row_to_model))
    }

    pub async fn delete(&mut self, organization_id: UserId) -> Result<bool> {
        let result = sqlx::query("DELETE FROM supplier_organizations WHERE organization_id = $1")
            .bind(organization_id)
            .execute(&mut *self.db)
            .await?;

        Ok(result.rows_affected() > 0)
    }
}

fn row_to_model(row: sqlx::postgres::PgRow) -> SupplierOrganizationDBResponse {
    SupplierOrganizationDBResponse {
        organization_id: row.get("organization_id"),
        organization_name: row.get("organization_name"),
        supplier_name: row.get("supplier_name"),
        show_revenue: row.get("show_revenue"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}
