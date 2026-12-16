use crate::{
    admin_http::{error, response},
    capabilities::{Input, Protocol},
    config::Config,
    gateway::Gateway,
    pricing::{PricePlan, SaleScope},
};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::Response,
};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

fn input_name(input: Input) -> &'static str {
    match input {
        Input::Text => "text",
        Input::Image => "image",
        Input::Audio => "audio",
        Input::File => "file",
    }
}

fn display_price(currency: &str, plan: &PricePlan) -> Value {
    let tiers: Vec<_> = plan
        .tiers
        .iter()
        .map(|tier| {
            json!({
                "min_input_tokens":tier.min_input_tokens,
                "input_micros_per_million":tier.input_micros_per_million,
                "cached_input_micros_per_million":tier.cached_input_micros_per_million,
                "cache_write_input_micros_per_million":tier.cache_write_input_micros_per_million,
                "output_micros_per_million":tier.output_micros_per_million,
            })
        })
        .collect();
    json!({"currency":currency,"version":plan.version,"tiers":tiers})
}

fn model(config: &Config, alias: &str, team: Option<&str>) -> Option<Value> {
    let targets = config.models.get(alias)?;
    let mut protocols = BTreeSet::new();
    let mut inputs = BTreeSet::new();
    let mut chat = false;
    let mut chat_stream = false;
    let mut tools = false;
    let mut conversions = Vec::new();
    for target in targets {
        let Some(upstream) = config.upstreams.get(&target.upstream) else {
            continue;
        };
        if let Some(profile) = upstream.models.get(&target.model) {
            protocols.extend(profile.protocols.iter().map(|p| p.name()));
            inputs.extend(profile.inputs.iter().copied().map(input_name));
            tools |= profile.tools;
            let native_chat = profile.protocols.contains(&Protocol::ChatCompletions);
            let destination = target.conversion_destination();
            let converted = target
                .convert_from
                .zip(destination)
                .filter(|(_, destination)| {
                    profile.protocols.contains(destination) && profile.inputs.contains(&Input::Text)
                });
            if let Some((source, destination)) = converted {
                protocols.insert(source.name());
                let streaming = if !profile.streaming
                    || source == Protocol::Messages
                        && matches!(destination, Protocol::ChatCompletions | Protocol::Responses)
                {
                    "unsupported"
                } else if source == Protocol::Messages && destination == Protocol::Gemini {
                    "requires_initial_usage"
                } else {
                    "supported"
                };
                conversions.push(
                    json!({"from":source.name(),"to":destination.name(),"streaming":streaming}),
                );
            }
            let converted_chat =
                converted.is_some_and(|(source, _)| source == Protocol::ChatCompletions);
            if (native_chat || converted_chat) && profile.inputs.contains(&Input::Text) {
                chat = true;
                chat_stream |= profile.streaming;
            }
        } else if upstream.models.is_empty() {
            protocols.insert(Protocol::ChatCompletions.name());
            inputs.insert(input_name(Input::Text));
            chat = true;
            chat_stream = true;
        }
    }
    let configured = config
        .usage
        .as_ref()
        .and_then(|usage| usage.pricing.as_ref());
    let pricing = configured.and_then(|pricing| {
        pricing
            .sale_plan(SaleScope {
                alias,
                team,
                upstream: None,
            })
            .map(|applied| display_price(&pricing.currency, applied.plan))
    });
    let mut upstream_pricing = Vec::new();
    if let Some(pricing_config) = configured {
        let upstreams: BTreeSet<_> = targets
            .iter()
            .map(|target| target.upstream.as_str())
            .collect();
        for upstream in upstreams {
            if let Some(applied) = pricing_config.sale_plan(SaleScope {
                alias,
                team,
                upstream: Some(upstream),
            }) && applied.upstream.is_some()
            {
                let mut entry = display_price(&pricing_config.currency, applied.plan);
                entry["upstream"] = json!(upstream);
                upstream_pricing.push(entry);
            }
        }
    }
    Some(json!({"id":alias,"protocols":protocols,"inputs":inputs,
        "chat":chat,"chat_stream":chat_stream,"tools":tools,"pricing":pricing,
        "upstream_pricing":upstream_pricing,"conversions":conversions}))
}

pub async fn list(State(g): State<Arc<Gateway>>, headers: HeaderMap) -> Response {
    let catalog = g.catalog();
    let id = uuid::Uuid::new_v4().to_string();
    let Some(caller) = g.auth.identify(&headers).await else {
        return error(&id, StatusCode::UNAUTHORIZED, "invalid_api_key");
    };
    let caller = caller.as_str();
    let Some(allowed) = g.caller_models(&catalog, caller) else {
        return error(
            &id,
            StatusCode::SERVICE_UNAVAILABLE,
            "marketplace_unavailable",
        );
    };
    let team = match g.pricing_team(caller).await {
        Ok(team) => team,
        Err(()) => {
            return error(
                &id,
                StatusCode::SERVICE_UNAVAILABLE,
                "marketplace_unavailable",
            );
        }
    };
    let aliases: BTreeSet<_> = allowed.iter().collect();
    let models: Vec<_> = aliases
        .into_iter()
        .filter_map(|alias| model(&catalog.config, alias, team.as_deref()))
        .collect();
    response(
        &id,
        StatusCode::OK,
        json!({"caller":caller,"models":models}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_conversion_and_legacy_chat_are_distinguished() {
        let config: Config = toml::from_str(
            r#"
listen = "127.0.0.1:3000"
[models]
legacy = [{ upstream = "old", model = "m" }]
converted = [{ upstream = "new", model = "r", convert_from = "chat_completions" }]
[upstreams.old]
base_url = "https://example.test/v1"
accounts = { a = "OLD_KEY" }
[upstreams.new]
base_url = "https://example.test/v1"
accounts = { a = "NEW_KEY" }
[upstreams.new.models.r]
protocols = ["responses"]
inputs = ["text"]
streaming = true
"#,
        )
        .unwrap();
        let legacy = model(&config, "legacy", None).unwrap();
        assert_eq!(legacy["chat"], true);
        assert_eq!(legacy["chat_stream"], true);
        let converted = model(&config, "converted", None).unwrap();
        assert_eq!(converted["chat"], true);
        assert_eq!(converted["chat_stream"], true);
        assert_eq!(
            converted["conversions"],
            json!([{"from":"chat_completions","to":"responses","streaming":"supported"}])
        );
        assert_eq!(
            converted["protocols"],
            json!(["chat_completions", "responses"])
        );
        assert!(converted.get("upstream").is_none());
        assert!(converted["pricing"].is_null());
    }
}
