use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeSet;

const MAX_TEXT_BYTES: usize = 64 * 1024;
const MASK: &str = "[REDACTED]";

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    #[serde(default)]
    blocked_literals: BTreeSet<String>,
    #[serde(default)]
    redacted_literals: BTreeSet<String>,
}

pub enum Rejection {
    Invalid,
    TooLarge,
    Blocked,
}

impl Policy {
    pub fn validate(&self) -> Result<(), String> {
        let size = self.blocked_literals.len() + self.redacted_literals.len();
        if !(1..=16).contains(&size)
            || self
                .blocked_literals
                .iter()
                .chain(&self.redacted_literals)
                .any(|entry| {
                    !(3..=128).contains(&entry.len())
                        || entry.trim().is_empty()
                        || entry.chars().any(char::is_control)
                })
        {
            return Err("invalid chat request policy literals".into());
        }
        Ok(())
    }

    pub fn apply(&self, body: &mut Value) -> Result<usize, Rejection> {
        let messages = body
            .get_mut("messages")
            .and_then(Value::as_array_mut)
            .ok_or(Rejection::Invalid)?;
        let mut texts = Vec::new();
        for message in messages {
            match message.get_mut("content") {
                Some(Value::String(value)) => texts.push(value),
                Some(Value::Array(parts)) => {
                    for part in parts {
                        if part["type"].as_str() == Some("text") {
                            let Some(Value::String(value)) = part.get_mut("text") else {
                                return Err(Rejection::Invalid);
                            };
                            texts.push(value);
                        }
                    }
                }
                Some(Value::Null) | None => {}
                Some(_) => return Err(Rejection::Invalid),
            }
        }
        if texts.iter().map(|value| value.len()).sum::<usize>() > MAX_TEXT_BYTES {
            return Err(Rejection::TooLarge);
        }
        for value in &texts {
            if self
                .blocked_literals
                .iter()
                .any(|literal| value.contains(literal))
            {
                return Err(Rejection::Blocked);
            }
        }
        Ok(texts.into_iter().map(|value| self.redact(value)).sum())
    }

    fn redact(&self, value: &mut String) -> usize {
        let mut spans: Vec<_> = self
            .redacted_literals
            .iter()
            .flat_map(|literal| {
                value
                    .match_indices(literal)
                    .map(|(start, matched)| (start, start + matched.len()))
            })
            .collect();
        if spans.is_empty() {
            return 0;
        }
        spans.sort_unstable();
        let mut count = 0;
        let mut replaced = String::with_capacity(value.len());
        let mut offset = 0;
        for (start, end) in spans {
            if start >= offset {
                replaced.push_str(&value[offset..start]);
                replaced.push_str(MASK);
                count += 1;
            }
            offset = offset.max(end);
        }
        replaced.push_str(&value[offset..]);
        *value = replaced;
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn overlapping_literals_are_masked_without_mutating_metadata() {
        let policy: Policy = serde_json::from_value(json!({
            "blocked_literals": ["do not send"],
            "redacted_literals": ["top-secret", "secret-42"],
        }))
        .unwrap();
        let mut body = json!({"messages":[{"content":"before top-secret-42 after"}], "metadata":{"name":"top-secret-42"}});
        assert_eq!(policy.apply(&mut body).ok(), Some(1));
        assert_eq!(body["messages"][0]["content"], "before [REDACTED] after");
        assert_eq!(body["metadata"]["name"], "top-secret-42");
        assert!(matches!(
            policy.apply(&mut json!({"messages":[{"content":"do not send"}]})),
            Err(Rejection::Blocked)
        ));
    }
}
