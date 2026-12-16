//! One place that answers "what may this caller do", whether the caller is
//! defined in `sluice.toml` or is a relay user. Code that used to read
//! `config.callers`, `budget.callers` or `wallet.callers` asks here instead.
//!
//! Relay callers always start with `u_`, a prefix `sluice.toml` may not use
//! while the relay is enabled, so the two sources never overlap.
use super::directory::Access;
use crate::gateway::{CatalogSnapshot, Gateway};
use crate::usage_store::BudgetPolicy;

impl Gateway {
    /// Group and user of an active relay caller.
    pub(crate) fn relay_access(&self, caller: &str) -> Option<Access> {
        self.relay.as_ref()?.access(caller)
    }

    /// Whether the caller exists and is active, from either source. A relay
    /// caller created on another node since the last poll is loaded on demand.
    pub(crate) async fn caller_active(&self, caller: &str) -> bool {
        if self.catalog().config.callers.contains_key(caller) {
            return true;
        }
        let (Some(relay), Some(store)) = (self.relay.as_ref(), self.usage.as_ref()) else {
            return false;
        };
        relay.ensure_access(store, caller).await.is_some()
    }

    /// Public aliases the caller may use, in catalog order.
    pub(crate) fn caller_models(
        &self,
        catalog: &CatalogSnapshot,
        caller: &str,
    ) -> Option<Vec<String>> {
        if let Some(configured) = catalog.config.callers.get(caller) {
            return Some(configured.models.clone());
        }
        let access = self.relay_access(caller)?;
        Some(
            catalog
                .config
                .models
                .keys()
                .filter(|alias| access.group.allows(alias))
                .cloned()
                .collect(),
        )
    }

    pub(crate) fn caller_allows_model(
        &self,
        catalog: &CatalogSnapshot,
        caller: &str,
        alias: &str,
    ) -> bool {
        if let Some(configured) = catalog.config.callers.get(caller) {
            return configured.models.iter().any(|model| model == alias);
        }
        catalog.config.models.contains_key(alias)
            && self
                .relay_access(caller)
                .is_some_and(|access| access.group.allows(alias))
    }

    /// Daily budget and per-request hold, if the caller is budgeted.
    pub(crate) fn budget_policy(&self, caller: &str) -> Option<BudgetPolicy> {
        let usage = self.config.usage.as_ref()?;
        if let Some(policy) = usage
            .budget
            .as_ref()
            .and_then(|budget| budget.callers.get(caller))
        {
            return Some(policy.clone());
        }
        let relay = self.relay.as_ref()?;
        Some(relay.budget_policy(&relay.access(caller)?))
    }

    /// Whether requests spend from the caller's prepaid wallet.
    pub(crate) fn wallet_enabled(&self, caller: &str) -> bool {
        self.config
            .usage
            .as_ref()
            .and_then(|usage| usage.wallet.as_ref())
            .is_some_and(|wallet| {
                wallet.callers.contains(caller) || self.relay_access(caller).is_some()
            })
    }

    /// Wallet owner for admin tools: disabled relay users keep their wallet so
    /// an operator can still inspect and adjust it.
    pub(crate) async fn wallet_account(&self, caller: &str) -> bool {
        let Some(wallet) = self
            .config
            .usage
            .as_ref()
            .and_then(|usage| usage.wallet.as_ref())
        else {
            return false;
        };
        if wallet.callers.contains(caller) {
            return true;
        }
        let (Some(relay), Some(store)) = (self.relay.as_ref(), self.usage.as_ref()) else {
            return false;
        };
        if relay.user(caller).is_some() {
            return true;
        }
        matches!(store.relay_user(caller).await, Ok(Some(_)))
    }

    pub(crate) fn subscription_required(&self, caller: &str) -> bool {
        self.config
            .usage
            .as_ref()
            .and_then(|usage| usage.subscriptions.as_ref())
            .is_some_and(|plans| plans.required_callers.contains(caller))
    }
}

impl Gateway {
    /// Invitations and recovery tokens hand an account to whoever redeems
    /// them, so on the relay team a site `admin` session may issue them only
    /// for members without a site role. Roots and admin keys are not limited.
    pub(crate) async fn relay_member_guard(
        &self,
        team: &str,
        member: &str,
    ) -> Result<(), (axum::http::StatusCode, &'static str)> {
        use axum::http::StatusCode;
        let (Some(relay), Some(store)) = (self.relay.as_ref(), self.usage.as_ref()) else {
            return Ok(());
        };
        if team != relay.config.public_team
            || super::admin_session::current()
                .is_none_or(|session| session.role == super::SiteRole::Root)
        {
            return Ok(());
        }
        match tokio::time::timeout(std::time::Duration::from_secs(5), store.relay_user(member))
            .await
        {
            Ok(Ok(Some(user))) if user.site_role.is_some() => {
                Err((StatusCode::FORBIDDEN, "root_required"))
            }
            Ok(Ok(_)) => Ok(()),
            _ => Err((StatusCode::SERVICE_UNAVAILABLE, "directory_unavailable")),
        }
    }
}
