
use sqlx::PgConnection;

use crate::account_policies::AccountPolicies;
use crate::db::handlers::Organizations;
use crate::errors::{Error, Result};
use crate::modalities::Modality;
use crate::types::UserId;

pub async fn ensure_batch_enabled(conn: &mut PgConnection, policies: &AccountPolicies, account_id: UserId) -> Result<()> {
    if policies.get(account_id).disabled_modalities.contains(Modality::Batch) {
        return Err(Error::ModalityDisabled {
            modality: Modality::Batch,
            by_operator: true,
        });
    }
    let disabled = Organizations::new(conn).disabled_modalities(account_id).await?;
    if disabled.contains(Modality::Batch) {
        return Err(Error::ModalityDisabled {
            modality: Modality::Batch,
            by_operator: false,
        });
    }
    Ok(())
}
