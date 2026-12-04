//! Admission for requests that carry no model, upstream account or tokens
//! (for example business MCP tool calls). It reuses the same IP, caller and
//! identity-rule windows as inference so one caller cannot exceed its quota by
//! switching protocol.
use super::{Admission, Limited, Transaction};

impl Transaction<'_> {
    pub fn check_protocol_request(
        &mut self,
        caller: &str,
        admission: &Admission,
    ) -> Result<(), Limited> {
        self.check_ip(admission)?;
        if let Some(entry) = self.state.callers.get_mut(caller) {
            entry.check(self.now, "caller")?;
        }
        for (rule, entry) in &mut self.state.rules {
            if rule.matches_request(caller, &admission.identity)
                && let Err(limit) = entry.check(self.now, rule.scope())
            {
                tracing::info!(event="traffic_policy_hit", policy=%rule.id, scope=limit.scope, kind=limit.kind, shadow=rule.shadow);
                crate::metrics::traffic_hit(limit.scope, limit.kind, rule.shadow);
                if !rule.shadow {
                    return Err(limit);
                }
            }
        }
        Ok(())
    }

    pub fn commit_protocol_request(&mut self, caller: &str, admission: &mut Admission) {
        debug_assert!(!admission.request_charged, "request is already admitted");
        if admission.request_charged {
            // Admitting twice would double-count; keep the first admission.
            return;
        }
        self.commit_ip(admission);
        for (rule, entry) in &mut self.state.rules {
            if rule.matches_request(caller, &admission.identity)
                && let Some(permit) = entry.commit(self.now)
            {
                admission.rules.push(permit);
            }
        }
        admission.caller = self
            .state
            .callers
            .get_mut(caller)
            .and_then(|entry| entry.commit(self.now));
        admission.request_charged = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::traffic::{Traffic, TrafficConfig};

    fn admit(
        traffic: &mut Traffic,
        caller: &str,
        admission: &mut Admission,
    ) -> Result<(), Limited> {
        let mut tx = traffic.transaction();
        tx.check_protocol_request(caller, admission)?;
        tx.commit_protocol_request(caller, admission);
        Ok(())
    }

    #[test]
    fn caller_concurrency_is_held_until_drop() {
        let config: TrafficConfig = toml::from_str("[callers.a]\nmax_concurrent=1\n").unwrap();
        let mut traffic = Traffic::new(&config);
        let mut first = Admission::default();
        admit(&mut traffic, "a", &mut first).unwrap();
        let limit = admit(&mut traffic, "a", &mut Admission::default()).unwrap_err();
        assert_eq!((limit.scope, limit.kind), ("caller", "concurrency"));
        assert!(admit(&mut traffic, "b", &mut Admission::default()).is_ok());
        drop(first);
        assert!(admit(&mut traffic, "a", &mut Admission::default()).is_ok());
    }

    #[test]
    fn identity_rules_apply_but_model_scoped_rules_do_not() {
        let config: TrafficConfig = toml::from_str(
            "[[rules]]\nid='team'\nteam='t'\nlimits={max_concurrent=1}\n[[rules]]\nid='model'\nmodel='m'\nlimits={max_concurrent=1}\n",
        )
        .unwrap();
        let mut traffic = Traffic::new(&config);
        let mut first = Admission::default();
        first.identity.team = Some("t".into());
        admit(&mut traffic, "a", &mut first).unwrap();
        let mut second = Admission::default();
        second.identity.team = Some("t".into());
        assert_eq!(
            admit(&mut traffic, "b", &mut second).unwrap_err().scope,
            "team"
        );
        // A model-scoped rule never counts a modelless request.
        assert!(admit(&mut traffic, "b", &mut Admission::default()).is_ok());
        assert!(admit(&mut traffic, "c", &mut Admission::default()).is_ok());
    }

    #[test]
    fn ip_limit_is_shared_with_inference_admission() {
        let config: TrafficConfig = toml::from_str("[ip]\nmax_concurrent=1\n").unwrap();
        let mut traffic = Traffic::new(&config);
        let mut first = Admission::default();
        first.identity.ip = Some("192.0.2.1".parse().unwrap());
        admit(&mut traffic, "a", &mut first).unwrap();
        let mut model = Admission::default();
        model.identity.ip = first.identity.ip;
        assert_eq!(
            traffic
                .transaction()
                .check_request("b", "m", &model)
                .unwrap_err()
                .scope,
            "ip"
        );
        let mut missing = Admission::default();
        assert_eq!(
            admit(&mut traffic, "a", &mut missing).unwrap_err().kind,
            "capacity"
        );
    }
}
