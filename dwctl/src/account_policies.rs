
use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::modalities::{Modality, ModalitySet};
use crate::types::UserId;

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountPolicy {
    #[serde(default)]
    pub zero_data_retention: bool,
    #[serde(default)]
    pub disabled_modalities: Vec<Modality>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AccountLocks {
    pub zero_data_retention: bool,
    pub disabled_modalities: ModalitySet,
}

impl AccountLocks {
    pub fn is_empty(self) -> bool {
        !self.zero_data_retention && self.disabled_modalities.is_empty()
    }
}

impl From<&AccountPolicy> for AccountLocks {
    fn from(policy: &AccountPolicy) -> Self {
        Self {
            zero_data_retention: policy.zero_data_retention,
            disabled_modalities: policy.disabled_modalities.iter().copied().collect(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OperatorLocks {
    pub zero_data_retention: bool,
    pub disabled_modalities: Vec<Modality>,
}

impl From<AccountLocks> for OperatorLocks {
    fn from(locks: AccountLocks) -> Self {
        Self {
            zero_data_retention: locks.zero_data_retention,
            disabled_modalities: locks.disabled_modalities.to_vec(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct AccountPolicies(Arc<ArcSwap<HashMap<UserId, AccountLocks>>>);

impl AccountPolicies {
    pub fn new(config: &HashMap<UserId, AccountPolicy>) -> Self {
        let policies = Self::default();
        policies.load(config);
        policies
    }

    pub fn load(&self, config: &HashMap<UserId, AccountPolicy>) {
        let map = config
            .iter()
            .map(|(id, policy)| (*id, AccountLocks::from(policy)))
            .filter(|(_, locks)| !locks.is_empty())
            .collect();
        self.0.store(Arc::new(map));
    }

    pub fn get(&self, account: UserId) -> AccountLocks {
        self.0.load().get(&account).copied().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u128) -> UserId {
        uuid::Uuid::from_u128(n)
    }

    #[test]
    fn parses_from_yaml_and_rejects_unknown_fields() {
        let config: HashMap<UserId, AccountPolicy> = serde_yaml::from_str(
            "00000000-0000-0000-0000-000000000001:\n  zero_data_retention: true\n  disabled_modalities: [batch, flex]\n",
        )
        .unwrap();
        let policies = AccountPolicies::new(&config);
        let locks = policies.get(id(1));
        assert!(locks.zero_data_retention);
        assert_eq!(locks.disabled_modalities.to_vec(), vec![Modality::Batch, Modality::Flex]);
        assert!(policies.get(id(2)).is_empty());

        assert!(serde_yaml::from_str::<HashMap<UserId, AccountPolicy>>("00000000-0000-0000-0000-000000000001:\n  zdr: true\n").is_err());
        assert!(
            serde_yaml::from_str::<HashMap<UserId, AccountPolicy>>(
                "00000000-0000-0000-0000-000000000001:\n  disabled_modalities: [files]\n"
            )
            .is_err()
        );
    }

    #[test]
    fn reload_replaces_entries() {
        let mut config = HashMap::from([(
            id(1),
            AccountPolicy {
                zero_data_retention: true,
                disabled_modalities: vec![],
            },
        )]);
        let policies = AccountPolicies::new(&config);
        let clone = policies.clone();
        assert!(clone.get(id(1)).zero_data_retention);

        config.clear();
        policies.load(&config);
        assert!(clone.get(id(1)).is_empty(), "clones share the reloaded map");
    }
}
