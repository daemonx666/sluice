use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

fn content(value: &Value) -> bool {
    matches!(value, Value::String(_) | Value::Object(_) | Value::Array(_))
}

fn fields(value: &Map<String, Value>, allowed: &[&str]) -> bool {
    value.keys().all(|key| allowed.contains(&key.as_str()))
}

pub fn valid_request(body: &Value) -> bool {
    let Some(object) = body.as_object() else {
        return false;
    };
    let Some(questions) = body.get("questions").and_then(Value::as_object) else {
        return false;
    };
    fields(object, &["model", "state", "questions", "stream"])
        && body
            .get("model")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
        && body.get("state").is_some_and(content)
        && !questions.is_empty()
        && questions.iter().all(|(name, item)| {
            !name.trim().is_empty() && !name.chars().any(char::is_control) && question(item)
        })
}

fn question(value: &Value) -> bool {
    let Some(question) = value.as_object() else {
        return false;
    };
    if !fields(question, &["type", "instructions", "criteria"])
        || question
            .get("instructions")
            .is_some_and(|v| !v.is_null() && !content(v))
    {
        return false;
    }
    let criteria = question.get("criteria");
    match question.get("type").and_then(Value::as_str) {
        Some("noul") => criteria.is_none_or(|v| {
            v.is_null()
                || v.as_object().is_some_and(|criteria| {
                    fields(criteria, &["true", "false"])
                        && criteria
                            .values()
                            .all(|value| value.is_null() || content(value))
                })
        }),
        Some("choice") => criteria.and_then(Value::as_object).is_some_and(|criteria| {
            (1..=255).contains(&criteria.len())
                && criteria.iter().all(|(key, value)| {
                    !key.trim().is_empty() && (value.is_null() || content(value))
                })
        }),
        Some("score") => criteria.and_then(Value::as_array).is_some_and(|criteria| {
            (1..=10).contains(&criteria.len()) && criteria.iter().all(content)
        }),
        _ => false,
    }
}

pub fn valid_reply(body: &Value) -> bool {
    body.get("model")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
        && body
            .get("answers")
            .and_then(Value::as_object)
            .is_some_and(|answers| {
                !answers.is_empty()
                    && answers.values().all(|answer| {
                        let number =
                            |name: &str| answer.get(name).and_then(Value::as_f64).is_some();
                        let object = |name: &str| answer.get(name).is_some_and(Value::is_object);
                        match answer.get("type").and_then(Value::as_str) {
                            Some("noul") => number("noul"),
                            Some("choice") => {
                                answer.get("choice").is_some_and(Value::is_string)
                                    && number("confidence")
                                    && object("probabilities")
                            }
                            Some("score") => {
                                number("score")
                                    && number("confidence")
                                    && object("legend")
                                    && object("probabilities")
                            }
                            _ => false,
                        }
                    })
            })
}

pub struct ExpectedAnswers(BTreeMap<String, ExpectedAnswer>);

enum ExpectedAnswer {
    Noul,
    Choice(BTreeSet<String>),
    Score,
}

impl ExpectedAnswers {
    pub fn from_request(value: &Value) -> Self {
        let expected = value
            .get("questions")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter_map(|(key, question)| {
                let answer = match question.get("type").and_then(Value::as_str)? {
                    "noul" => ExpectedAnswer::Noul,
                    "choice" => ExpectedAnswer::Choice(
                        question
                            .get("criteria")?
                            .as_object()?
                            .keys()
                            .cloned()
                            .collect(),
                    ),
                    "score" => ExpectedAnswer::Score,
                    _ => return None,
                };
                Some((key.clone(), answer))
            })
            .collect();
        Self(expected)
    }

    pub fn matches(&self, response: &Value) -> bool {
        response
            .get("answers")
            .and_then(Value::as_object)
            .is_some_and(|answers| {
                !answers.is_empty()
                    && answers.len() == self.0.len()
                    && self.0.iter().all(|(key, target)| {
                        answers.get(key).is_some_and(|reply| {
                            match (target, reply.get("type").and_then(Value::as_str)) {
                                (ExpectedAnswer::Noul, Some("noul"))
                                | (ExpectedAnswer::Score, Some("score")) => true,
                                (ExpectedAnswer::Choice(options), Some("choice")) => reply
                                    .get("choice")
                                    .and_then(Value::as_str)
                                    .is_some_and(|choice| options.contains(choice)),
                                _ => false,
                            }
                        })
                    })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_supported_questions_and_requires_corresponding_answer_keys_and_types() {
        let mut request = json!({
            "model":"public","state":{"input":"example"},
            "questions":{"billing":{"type":"noul"},
                "case":{"type":"choice","criteria":{"red":"red","blue":"blue"}},
                "urgency":{"type":"score","criteria":["now","later"]}}
        });
        assert!(valid_request(&request));
        request["assets"] = json!([]);
        assert!(!valid_request(&request));
        request.as_object_mut().unwrap().remove("assets");
        let mut reply = json!({
            "model":"real",
            "answers":{"billing":{"type":"noul","noul":0.8},
                "case":{"type":"choice","choice":"red","confidence":0.9,"probabilities":{}},
                "urgency":{"type":"score","score":1,"confidence":0.8,"legend":{},"probabilities":{}}}
        });
        assert!(valid_reply(&reply));
        let expected = ExpectedAnswers::from_request(&request);
        assert!(expected.matches(&reply));
        reply["answers"]["case"]["choice"] = json!("unexpected");
        assert!(!expected.matches(&reply));
    }
}
