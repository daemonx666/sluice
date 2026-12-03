use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

const DENOMINATOR: u128 = 1_000_000;

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Pricing {
    pub currency: String,
    #[serde(default)]
    pub sales: BTreeMap<String, PricePlan>,
    #[serde(default)]
    pub costs: BTreeMap<String, BTreeMap<String, PricePlan>>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PricePlan {
    pub version: String,
    pub tiers: Vec<Tier>,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Tier {
    pub min_input_tokens: u64,
    pub input_micros_per_million: u64,
    pub cached_input_micros_per_million: Option<u64>,
    pub cache_write_input_micros_per_million: Option<u64>,
    pub output_micros_per_million: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Quote {
    pub version: String,
    pub amount_micros: Option<u64>,
    pub tier_min_input_tokens: Option<u64>,
    pub input_micros_per_million: Option<u64>,
    pub cached_input_micros_per_million: Option<u64>,
    pub cache_write_input_micros_per_million: Option<u64>,
    pub output_micros_per_million: Option<u64>,
    pub reason: Option<String>,
}

fn valid_name(value: &str) -> bool {
    !value.is_empty() && value.trim() == value && !value.chars().any(char::is_control)
}

impl Pricing {
    pub fn validate(&self) -> Result<(), String> {
        if self.currency.len() != 3 || !self.currency.bytes().all(|b| b.is_ascii_uppercase()) {
            return Err("pricing currency must contain three uppercase ASCII letters".into());
        }
        for (alias, plan) in &self.sales {
            if !valid_name(alias) {
                return Err("invalid pricing alias".into());
            }
            plan.validate()?;
        }
        for (upstream, models) in &self.costs {
            if !valid_name(upstream) || models.is_empty() {
                return Err("invalid pricing upstream".into());
            }
            for (model, plan) in models {
                if !valid_name(model) {
                    return Err("invalid pricing model".into());
                }
                plan.validate()?;
            }
        }
        Ok(())
    }

    pub fn sale(
        &self,
        alias: &str,
        prompt: Option<u64>,
        completion: Option<u64>,
        cached: Option<u64>,
        cache_write: Option<u64>,
    ) -> Option<Quote> {
        self.sales
            .get(alias)
            .map(|plan| plan.quote(prompt, completion, cached, cache_write))
    }

    pub fn cost(
        &self,
        upstream: &str,
        model: &str,
        prompt: Option<u64>,
        completion: Option<u64>,
        cached: Option<u64>,
        cache_write: Option<u64>,
    ) -> Option<Quote> {
        self.costs
            .get(upstream)?
            .get(model)
            .map(|plan| plan.quote(prompt, completion, cached, cache_write))
    }
}

impl PricePlan {
    fn validate(&self) -> Result<(), String> {
        if !valid_name(&self.version) {
            return Err("invalid pricing plan version".into());
        }
        if self
            .tiers
            .first()
            .is_none_or(|tier| tier.min_input_tokens != 0)
            || self
                .tiers
                .windows(2)
                .any(|w| w[0].min_input_tokens >= w[1].min_input_tokens)
        {
            return Err("pricing tiers must begin at zero and increase strictly".into());
        }
        Ok(())
    }

    fn quote(
        &self,
        prompt: Option<u64>,
        completion: Option<u64>,
        cached: Option<u64>,
        cache_write: Option<u64>,
    ) -> Quote {
        let mut quote = Quote {
            version: self.version.clone(),
            amount_micros: None,
            tier_min_input_tokens: None,
            input_micros_per_million: None,
            cached_input_micros_per_million: None,
            cache_write_input_micros_per_million: None,
            output_micros_per_million: None,
            reason: None,
        };
        let result = (|| -> Result<u64, &'static str> {
            let prompt = prompt.ok_or("missing_prompt_tokens")?;
            let tier = self
                .tiers
                .iter()
                .rev()
                .find(|tier| tier.min_input_tokens <= prompt)
                .ok_or("missing_tier")?;
            quote.tier_min_input_tokens = Some(tier.min_input_tokens);
            quote.input_micros_per_million = Some(tier.input_micros_per_million);
            quote.cached_input_micros_per_million = tier.cached_input_micros_per_million;
            quote.cache_write_input_micros_per_million = tier.cache_write_input_micros_per_million;
            quote.output_micros_per_million = Some(tier.output_micros_per_million);
            let completion = completion.ok_or("missing_completion_tokens")?;
            let writes = cache_write.unwrap_or(0);
            if cached
                .unwrap_or(0)
                .checked_add(writes)
                .is_none_or(|n| n > prompt)
            {
                return Err("invalid_cached_tokens");
            }
            let cache_rate = tier
                .cached_input_micros_per_million
                .unwrap_or(tier.input_micros_per_million);
            let cache = match cached {
                Some(tokens) => tokens,
                None if cache_rate == tier.input_micros_per_million => 0,
                None => return Err("missing_cached_tokens"),
            };
            let write_rate = if writes > 0 {
                tier.cache_write_input_micros_per_million
                    .ok_or("unpriced_cache_write_tokens")?
            } else {
                0
            };
            let normal = prompt
                .checked_sub(cache)
                .and_then(|n| n.checked_sub(writes))
                .ok_or("invalid_cached_tokens")?;
            let total = u128::from(normal)
                .checked_mul(u128::from(tier.input_micros_per_million))
                .and_then(|n| {
                    u128::from(cache)
                        .checked_mul(u128::from(cache_rate))
                        .and_then(|c| n.checked_add(c))
                })
                .and_then(|n| {
                    u128::from(writes)
                        .checked_mul(u128::from(write_rate))
                        .and_then(|c| n.checked_add(c))
                })
                .and_then(|n| {
                    u128::from(completion)
                        .checked_mul(u128::from(tier.output_micros_per_million))
                        .and_then(|c| n.checked_add(c))
                })
                .and_then(|n| n.checked_add(DENOMINATOR / 2))
                .ok_or("arithmetic_overflow")?
                / DENOMINATOR;
            u64::try_from(total).map_err(|_| "arithmetic_overflow")
        })();
        match result {
            Ok(amount) => quote.amount_micros = Some(amount),
            Err(reason) => quote.reason = Some(reason.into()),
        }
        quote
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pricing() -> Pricing {
        Pricing {
            currency: "USD".into(),
            sales: [(
                "public".into(),
                PricePlan {
                    version: "v1".into(),
                    tiers: vec![
                        Tier {
                            min_input_tokens: 0,
                            input_micros_per_million: 1_000_000,
                            cached_input_micros_per_million: Some(500_000),
                            cache_write_input_micros_per_million: None,
                            output_micros_per_million: 2_000_000,
                        },
                        Tier {
                            min_input_tokens: 10,
                            input_micros_per_million: 2_000_000,
                            cached_input_micros_per_million: None,
                            cache_write_input_micros_per_million: None,
                            output_micros_per_million: 3_000_000,
                        },
                    ],
                },
            )]
            .into_iter()
            .collect(),
            costs: BTreeMap::new(),
        }
    }

    #[test]
    fn whole_request_tiers_and_cache() {
        let p = pricing();
        assert!(p.validate().is_ok());
        let q = p.sale("public", Some(9), Some(2), Some(4), None).unwrap();
        assert_eq!(q.amount_micros, Some(11));
        assert_eq!(q.tier_min_input_tokens, Some(0));
        let q = p.sale("public", Some(10), Some(2), None, None).unwrap();
        assert_eq!(q.amount_micros, Some(26));
        assert_eq!(q.tier_min_input_tokens, Some(10));
        assert!(p.sale("missing", Some(1), Some(1), None, None).is_none());
    }

    #[test]
    fn missing_invalid_and_overflow_are_unknown() {
        let mut p = pricing();
        assert_eq!(
            p.sale("public", Some(3), Some(1), None, None)
                .unwrap()
                .reason
                .as_deref(),
            Some("missing_cached_tokens")
        );
        assert_eq!(
            p.sale("public", Some(3), Some(1), Some(4), None)
                .unwrap()
                .reason
                .as_deref(),
            Some("invalid_cached_tokens")
        );
        assert_eq!(
            p.sale("public", None, Some(1), None, None)
                .unwrap()
                .reason
                .as_deref(),
            Some("missing_prompt_tokens")
        );
        p.sales.get_mut("public").unwrap().tiers[1].input_micros_per_million = u64::MAX;
        assert_eq!(
            p.sale("public", Some(u64::MAX), Some(u64::MAX), None, None)
                .unwrap()
                .reason
                .as_deref(),
            Some("arithmetic_overflow")
        );
    }

    #[test]
    fn rounds_once_and_rejects_invalid_tiers() {
        let mut p = pricing();
        let tier = &mut p.sales.get_mut("public").unwrap().tiers[0];
        tier.input_micros_per_million = 500_000;
        tier.cached_input_micros_per_million = None;
        tier.output_micros_per_million = 0;
        assert_eq!(
            p.sale("public", Some(1), Some(0), None, None)
                .unwrap()
                .amount_micros,
            Some(1)
        );
        p.sales.get_mut("public").unwrap().tiers[1].min_input_tokens = 0;
        assert!(p.validate().is_err());
    }
    #[test]
    fn cache_writes_are_separate_and_fail_closed() {
        let mut p = pricing();
        let tier = &mut p.sales.get_mut("public").unwrap().tiers[0];
        tier.cache_write_input_micros_per_million = Some(1_500_000);
        let q = p
            .sale("public", Some(9), Some(2), Some(4), Some(2))
            .unwrap();
        assert_eq!(q.amount_micros, Some(12));
        assert_eq!(q.cache_write_input_micros_per_million, Some(1_500_000));
        assert_eq!(
            p.sale("public", Some(5), Some(0), Some(4), Some(2))
                .unwrap()
                .reason
                .as_deref(),
            Some("invalid_cached_tokens")
        );
        p.sales.get_mut("public").unwrap().tiers[0].cache_write_input_micros_per_million = None;
        assert_eq!(
            p.sale("public", Some(5), Some(0), Some(1), Some(1))
                .unwrap()
                .reason
                .as_deref(),
            Some("unpriced_cache_write_tokens")
        );
        let old = r#"{"version":"v1","amount_micros":1,"tier_min_input_tokens":0,"input_micros_per_million":1,"cached_input_micros_per_million":null,"output_micros_per_million":1,"reason":null}"#;
        assert_eq!(
            serde_json::from_str::<Quote>(old)
                .unwrap()
                .cache_write_input_micros_per_million,
            None
        );
    }
}
