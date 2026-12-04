//! A small JSON Schema subset for approved tool schemas.
//!
//! Administrators approve schemas written in this subset. Unsupported
//! keywords are rejected when the configuration loads, so an approved schema
//! never silently stops enforcing a constraint it appears to declare.
use serde_json::Value;

const MAX_DEPTH: usize = 12;
const MAX_ENUM: usize = 64;
const KEYWORDS: &[&str] = &[
    "$schema",
    "type",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "enum",
    "const",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "description",
    "title",
    "default",
    "examples",
];
const TYPES: &[&str] = &[
    "string", "number", "integer", "boolean", "object", "array", "null",
];

/// Checks that `schema` is an object schema in the supported subset and fits
/// the configured byte limit.
pub(crate) fn check_approved(schema: &Value, max_bytes: usize) -> Result<(), String> {
    let size = serde_json::to_vec(schema)
        .map_err(|_| "schema is not valid JSON".to_owned())?
        .len();
    if size > max_bytes {
        return Err("schema is too large".into());
    }
    if schema.get("type").and_then(Value::as_str) != Some("object") {
        return Err("schema must declare type object".into());
    }
    check_node(schema, 0)
}

fn check_node(node: &Value, depth: usize) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err("schema is nested too deeply".into());
    }
    let object = node.as_object().ok_or("schema node must be an object")?;
    for (key, value) in object {
        if !KEYWORDS.contains(&key.as_str()) {
            return Err(format!("unsupported schema keyword {key}"));
        }
        let valid = match key.as_str() {
            "type" => match value {
                Value::String(name) => TYPES.contains(&name.as_str()),
                Value::Array(names) => {
                    !names.is_empty()
                        && names
                            .iter()
                            .all(|name| name.as_str().is_some_and(|n| TYPES.contains(&n)))
                }
                _ => false,
            },
            "properties" => {
                let properties = value.as_object().ok_or("properties must be an object")?;
                for child in properties.values() {
                    check_node(child, depth + 1)?;
                }
                true
            }
            "required" => value
                .as_array()
                .is_some_and(|names| names.iter().all(Value::is_string)),
            "additionalProperties" => {
                if !value.is_boolean() {
                    check_node(value, depth + 1)?;
                }
                true
            }
            "items" => {
                check_node(value, depth + 1)?;
                true
            }
            "enum" => value
                .as_array()
                .is_some_and(|items| !items.is_empty() && items.len() <= MAX_ENUM),
            "minimum" | "maximum" => value.is_number(),
            "minLength" | "maxLength" | "minItems" | "maxItems" => value.is_u64(),
            "$schema" | "description" | "title" => value.is_string(),
            _ => true,
        };
        if !valid {
            return Err(format!("invalid schema keyword {key}"));
        }
    }
    Ok(())
}

fn type_matches(name: &str, value: &Value) -> bool {
    match name {
        "string" => value.is_string(),
        "number" => value.is_number(),
        "integer" => {
            value.is_i64()
                || value.is_u64()
                || value
                    .as_f64()
                    .is_some_and(|number| number.is_finite() && number.fract() == 0.0)
        }
        "boolean" => value.is_boolean(),
        "object" => value.is_object(),
        "array" => value.is_array(),
        "null" => value.is_null(),
        _ => false,
    }
}

/// Validates an instance against an approved schema. Errors name only the
/// JSON path and the violated keyword, never the instance data.
pub(crate) fn validate(schema: &Value, value: &Value) -> Result<(), String> {
    check(schema, value, "", 0)
}

fn fail(path: &str, rule: &str) -> String {
    let path = if path.is_empty() { "/" } else { path };
    format!("{path}: {rule}")
}

fn check(schema: &Value, value: &Value, path: &str, depth: usize) -> Result<(), String> {
    if depth > MAX_DEPTH + 2 {
        return Err(fail(path, "nested too deeply"));
    }
    let Some(rules) = schema.as_object() else {
        return Ok(());
    };
    match rules.get("type") {
        Some(Value::String(name)) if !type_matches(name, value) => {
            return Err(fail(path, "wrong type"));
        }
        Some(Value::Array(names))
            if !names
                .iter()
                .any(|name| name.as_str().is_some_and(|n| type_matches(n, value))) =>
        {
            return Err(fail(path, "wrong type"));
        }
        _ => {}
    }
    if let Some(Value::Array(allowed)) = rules.get("enum")
        && !allowed.contains(value)
    {
        return Err(fail(path, "not an allowed value"));
    }
    if rules.get("const").is_some_and(|expected| expected != value) {
        return Err(fail(path, "not the required value"));
    }
    if let Some(number) = value.as_f64() {
        if rules
            .get("minimum")
            .and_then(Value::as_f64)
            .is_some_and(|min| number < min)
        {
            return Err(fail(path, "below minimum"));
        }
        if rules
            .get("maximum")
            .and_then(Value::as_f64)
            .is_some_and(|max| number > max)
        {
            return Err(fail(path, "above maximum"));
        }
    }
    if let Some(text) = value.as_str() {
        let length = text.chars().count() as u64;
        if rules
            .get("minLength")
            .and_then(Value::as_u64)
            .is_some_and(|min| length < min)
        {
            return Err(fail(path, "too short"));
        }
        if rules
            .get("maxLength")
            .and_then(Value::as_u64)
            .is_some_and(|max| length > max)
        {
            return Err(fail(path, "too long"));
        }
    }
    if let Some(items) = value.as_array() {
        let length = items.len() as u64;
        if rules
            .get("minItems")
            .and_then(Value::as_u64)
            .is_some_and(|min| length < min)
        {
            return Err(fail(path, "too few items"));
        }
        if rules
            .get("maxItems")
            .and_then(Value::as_u64)
            .is_some_and(|max| length > max)
        {
            return Err(fail(path, "too many items"));
        }
        if let Some(item_schema) = rules.get("items") {
            for (index, item) in items.iter().enumerate() {
                check(item_schema, item, &format!("{path}/{index}"), depth + 1)?;
            }
        }
    }
    if let Some(object) = value.as_object() {
        let properties = rules.get("properties").and_then(Value::as_object);
        if let Some(Value::Array(required)) = rules.get("required") {
            for name in required.iter().filter_map(Value::as_str) {
                if !object.contains_key(name) {
                    return Err(fail(&format!("{path}/{name}"), "required"));
                }
            }
        }
        for (name, child) in object {
            let child_path = format!("{path}/{name}");
            match properties.and_then(|properties| properties.get(name)) {
                Some(child_schema) => check(child_schema, child, &child_path, depth + 1)?,
                None => match rules.get("additionalProperties") {
                    Some(Value::Bool(false)) => {
                        return Err(fail(&child_path, "property is not allowed"));
                    }
                    Some(extra @ Value::Object(_)) => check(extra, child, &child_path, depth + 1)?,
                    _ => {}
                },
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> Value {
        json!({"type":"object","properties":{
            "id":{"type":"string","minLength":2,"maxLength":8},
            "limit":{"type":"integer","minimum":1,"maximum":10},
            "tags":{"type":"array","items":{"type":"string"},"maxItems":2},
            "mode":{"enum":["fast","slow"]}
        },"required":["id"],"additionalProperties":false})
    }

    #[test]
    fn approved_subset_rejects_unsupported_keywords_and_depth() {
        assert!(check_approved(&schema(), 4096).is_ok());
        assert!(check_approved(&json!({"type":"object","$ref":"#/x"}), 4096).is_err());
        assert!(check_approved(&json!({"type":"object","pattern":"x"}), 4096).is_err());
        assert!(check_approved(&json!({"type":"string"}), 4096).is_err());
        assert!(check_approved(&schema(), 16).is_err());
        let mut deep = json!({"type":"string"});
        for _ in 0..20 {
            deep = json!({"type":"object","properties":{"x":deep}});
        }
        assert!(check_approved(&deep, 1 << 20).is_err());
    }

    #[test]
    fn instances_are_checked_without_echoing_values() {
        let schema = schema();
        assert!(validate(&schema, &json!({"id":"ab","limit":3,"tags":["x"]})).is_ok());
        for bad in [
            json!({}),
            json!({"id":"a"}),
            json!({"id":"ab","limit":0}),
            json!({"id":"ab","limit":2.5}),
            json!({"id":"ab","tags":["a","b","c"]}),
            json!({"id":"ab","mode":"other"}),
            json!({"id":"ab","extra":1}),
            json!({"id":7}),
        ] {
            assert!(validate(&schema, &bad).is_err(), "{bad}");
        }
        let error = validate(&schema, &json!({"id":"secret-value-too-long"})).unwrap_err();
        assert!(!error.contains("secret"));
    }

    #[test]
    fn integers_accept_whole_floats_and_unions_work() {
        assert!(validate(&json!({"type":"integer"}), &json!(3.0)).is_ok());
        assert!(validate(&json!({"type":["string","null"]}), &json!(null)).is_ok());
        assert!(validate(&json!({"type":["string","null"]}), &json!(1)).is_err());
    }
}
