
use chrono::{DateTime, Utc};
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use crate::{db::errors::Result, types::UserId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeatureFlag {
    AllowNegativeBalance,
}

impl FeatureFlag {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AllowNegativeBalance => "ALLOW_NEGATIVE_BALANCE",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobalFlag {
    pub name: String,
    pub enabled_globally: bool,
    pub description: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveFlag {
    pub name: String,
    pub enabled: bool,
    pub source: EffectiveFlagSource,
    pub enabled_globally: bool,
    pub account_override: Option<bool>,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectiveFlagSource {
    Account,
    Global,
}

pub struct ChangeRecord<'a> {
    pub id: Uuid,
    pub action: &'static str,
    pub flag_name: &'a str,
    pub account_id: Option<Uuid>,
    pub old_enabled: Option<bool>,
    pub new_enabled: Option<bool>,
    pub reason: &'a str,
    pub changed_by: Uuid,
    pub changed_at: DateTime<Utc>,
}

pub struct FeatureFlags<'c> {
    db: &'c mut PgConnection,
}

impl<'c> FeatureFlags<'c> {
    pub fn new(db: &'c mut PgConnection) -> Self {
        Self { db }
    }

    pub async fn has_feature(&mut self, account_id: UserId, feature: FeatureFlag) -> Result<bool> {
        self.has_named_feature(account_id, feature.as_str()).await
    }

    pub async fn has_named_feature(&mut self, account_id: UserId, flag_name: &str) -> Result<bool> {
        Ok(
            sqlx::query_scalar!(r#"SELECT user_has_feature($1, $2) AS "enabled!""#, account_id, flag_name,)
                .fetch_one(&mut *self.db)
                .await?,
        )
    }

    pub async fn list_global(&mut self) -> Result<Vec<GlobalFlag>> {
        let rows = sqlx::query(
            "SELECT name, enabled_globally, description, created_at, updated_at
             FROM feature_flags ORDER BY name",
        )
        .fetch_all(&mut *self.db)
        .await?;
        Ok(rows.into_iter().map(global_flag).collect())
    }

    pub async fn get_global(&mut self, name: &str) -> Result<Option<GlobalFlag>> {
        let row = sqlx::query(
            "SELECT name, enabled_globally, description, created_at, updated_at
             FROM feature_flags WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(&mut *self.db)
        .await?;
        Ok(row.map(global_flag))
    }

    pub async fn effective_for_account(&mut self, account_id: UserId) -> Result<Vec<EffectiveFlag>> {
        let rows = sqlx::query(
            "SELECT names.name,
                    g.enabled_globally,
                    g.description,
                    f.enabled AS account_override
             FROM (
                 SELECT name FROM feature_flags
                 UNION
                 SELECT feature_flag AS name FROM user_feature_flags WHERE user_id = $1
             ) names
             LEFT JOIN feature_flags g ON g.name = names.name
             LEFT JOIN user_feature_flags f
                    ON f.user_id = $1 AND f.feature_flag = names.name
             ORDER BY names.name",
        )
        .bind(account_id)
        .fetch_all(&mut *self.db)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let account_override: Option<bool> = row.get("account_override");
                let enabled_globally: bool = row.get::<Option<bool>, _>("enabled_globally").unwrap_or(false);
                EffectiveFlag {
                    name: row.get("name"),
                    enabled: account_override.unwrap_or(enabled_globally),
                    source: if account_override.is_some() {
                        EffectiveFlagSource::Account
                    } else {
                        EffectiveFlagSource::Global
                    },
                    enabled_globally,
                    account_override,
                    description: row.get("description"),
                }
            })
            .collect())
    }

    pub async fn account_override(&mut self, account_id: UserId, flag_name: &str) -> Result<Option<bool>> {
        Ok(
            sqlx::query_scalar("SELECT enabled FROM user_feature_flags WHERE user_id = $1 AND feature_flag = $2")
                .bind(account_id)
                .bind(flag_name)
                .fetch_optional(&mut *self.db)
                .await?,
        )
    }

    pub async fn update_global(&mut self, name: &str, enabled: bool, description: Option<&str>) -> Result<Option<GlobalFlag>> {
        let row = sqlx::query(
            "UPDATE feature_flags
             SET enabled_globally = $2,
                 description = CASE WHEN $3::TEXT IS NULL THEN feature_flags.description ELSE $3 END
             WHERE name = $1
             RETURNING name, enabled_globally, description, created_at, updated_at",
        )
        .bind(name)
        .bind(enabled)
        .bind(description)
        .fetch_optional(&mut *self.db)
        .await?;
        Ok(row.map(global_flag))
    }

    pub async fn set_account_override(&mut self, account_id: UserId, flag_name: &str, enabled: bool) -> Result<()> {
        sqlx::query(
            "INSERT INTO user_feature_flags (user_id, feature_flag, enabled)
             VALUES ($1, $2, $3)
             ON CONFLICT (user_id, feature_flag) DO UPDATE SET enabled = EXCLUDED.enabled",
        )
        .bind(account_id)
        .bind(flag_name)
        .bind(enabled)
        .execute(&mut *self.db)
        .await?;
        Ok(())
    }

    pub async fn clear_account_override(&mut self, account_id: UserId, flag_name: &str) -> Result<u64> {
        let result = sqlx::query("DELETE FROM user_feature_flags WHERE user_id = $1 AND feature_flag = $2")
            .bind(account_id)
            .bind(flag_name)
            .execute(&mut *self.db)
            .await?;
        Ok(result.rows_affected())
    }

    pub async fn record_change(&mut self, change: &ChangeRecord<'_>) -> Result<()> {
        sqlx::query(
            "INSERT INTO feature_flag_changes
                 (id, scope, action, flag_name, account_id, old_enabled, new_enabled,
                  reason, changed_by, changed_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        )
        .bind(change.id)
        .bind(if change.account_id.is_some() { "account" } else { "global" })
        .bind(change.action)
        .bind(change.flag_name)
        .bind(change.account_id)
        .bind(change.old_enabled)
        .bind(change.new_enabled)
        .bind(change.reason)
        .bind(change.changed_by)
        .bind(change.changed_at)
        .execute(&mut *self.db)
        .await?;
        Ok(())
    }
}

fn global_flag(row: sqlx::postgres::PgRow) -> GlobalFlag {
    GlobalFlag {
        name: row.get("name"),
        enabled_globally: row.get("enabled_globally"),
        description: row.get("description"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::PgPool;
    use tokio::time::{Duration, timeout};

    #[dwctl_test_macros::test(fixtures(path = "../../sync/onwards_config/fixtures", scripts("cache_base")))]
    async fn test_feature_flags_lifecycle(pool: PgPool) {
        let account: uuid::Uuid = "00000000-0000-0000-0000-0000000000a1".parse().unwrap();
        let other: uuid::Uuid = "00000000-0000-0000-0000-0000000000b1".parse().unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let feature = FeatureFlag::AllowNegativeBalance;
        assert!(!FeatureFlags::new(&mut conn).has_feature(account, feature).await.unwrap());
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
        listener.listen("auth_config_changed").await.unwrap();

        for (sql, expected) in [
            (
                "INSERT INTO user_feature_flags (user_id, feature_flag) VALUES ($1, 'ALLOW_NEGATIVE_BALANCE')",
                false,
            ),
            ("UPDATE user_feature_flags SET enabled = true WHERE user_id = $1", true),
            ("UPDATE user_feature_flags SET enabled = false WHERE user_id = $1", false),
            ("UPDATE user_feature_flags SET enabled = true WHERE user_id = $1", true),
            ("DELETE FROM user_feature_flags WHERE user_id = $1", false),
        ] {
            sqlx::query(sql).bind(account).execute(&pool).await.unwrap();
            let notification = timeout(Duration::from_secs(5), listener.recv()).await.unwrap().unwrap();
            assert!(notification.payload().starts_with("user_feature_flags:"));
            assert_eq!(FeatureFlags::new(&mut conn).has_feature(account, feature).await.unwrap(), expected);
            assert!(!FeatureFlags::new(&mut conn).has_feature(other, feature).await.unwrap());
        }
        sqlx::query("INSERT INTO user_feature_flags (user_id, feature_flag, enabled) VALUES ($1, 'FUTURE_FEATURE', true)")
            .bind(account)
            .execute(&pool)
            .await
            .unwrap();
        assert!(!FeatureFlags::new(&mut conn).has_feature(account, feature).await.unwrap());
        sqlx::query("INSERT INTO user_feature_flags (user_id, feature_flag, enabled) VALUES ($1, 'ALLOW_NEGATIVE_BALANCE', true)")
            .bind(account)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE users SET is_deleted = true WHERE id = $1")
            .bind(account)
            .execute(&pool)
            .await
            .unwrap();
        assert!(!FeatureFlags::new(&mut conn).has_feature(account, feature).await.unwrap());
    }

    #[dwctl_test_macros::test(fixtures(path = "../../sync/onwards_config/fixtures", scripts("cache_base")))]
    async fn test_global_feature_flag_and_account_override(pool: PgPool) {
        let account: uuid::Uuid = "00000000-0000-0000-0000-0000000000a1".parse().unwrap();
        const TEST_FLAG: &str = "TEST_FLAG";
        let mut conn = pool.acquire().await.unwrap();
        sqlx::query("INSERT INTO feature_flags (name, enabled_globally, description) VALUES ('TEST_FLAG', true, 'test flag')")
            .execute(&pool)
            .await
            .unwrap();
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool).await.unwrap();
        listener.listen("auth_config_changed").await.unwrap();

        sqlx::query("UPDATE feature_flags SET enabled_globally = true WHERE name = 'TEST_FLAG'")
            .execute(&pool)
            .await
            .unwrap();
        let notification = timeout(Duration::from_secs(5), listener.recv()).await.unwrap().unwrap();
        assert!(notification.payload().starts_with("feature_flags:"));
        assert!(FeatureFlags::new(&mut conn).has_named_feature(account, TEST_FLAG).await.unwrap());

        sqlx::query("INSERT INTO user_feature_flags (user_id, feature_flag, enabled) VALUES ($1, 'TEST_FLAG', false)")
            .bind(account)
            .execute(&pool)
            .await
            .unwrap();
        assert!(!FeatureFlags::new(&mut conn).has_named_feature(account, TEST_FLAG).await.unwrap());

        sqlx::query("UPDATE feature_flags SET enabled_globally = false WHERE name = 'TEST_FLAG'")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE user_feature_flags SET enabled = true WHERE user_id = $1")
            .bind(account)
            .execute(&pool)
            .await
            .unwrap();
        assert!(FeatureFlags::new(&mut conn).has_named_feature(account, TEST_FLAG).await.unwrap());

        sqlx::query("DELETE FROM user_feature_flags WHERE user_id = $1")
            .bind(account)
            .execute(&pool)
            .await
            .unwrap();
        assert!(!FeatureFlags::new(&mut conn).has_named_feature(account, TEST_FLAG).await.unwrap());

        let flags = FeatureFlags::new(&mut conn).effective_for_account(account).await.unwrap();
        let flag = flags.iter().find(|flag| flag.name == TEST_FLAG).unwrap();
        assert!(!flag.enabled);
        assert_eq!(flag.source, EffectiveFlagSource::Global);
        assert_eq!(flag.account_override, None);

        assert!(
            FeatureFlags::new(&mut conn)
                .update_global("NO_SUCH_FLAG", true, None)
                .await
                .unwrap()
                .is_none()
        );
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM feature_flags WHERE name = 'NO_SUCH_FLAG'")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
}
