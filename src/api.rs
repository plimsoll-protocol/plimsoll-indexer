use serde_json::Value;
use std::collections::HashSet;

/// Filters a JSON value (object, array, or primitive) to only include the specified fields.
/// If `fields` is empty or contains wildcards/no restriction, all fields are kept.
pub fn select_fields(value: &Value, fields: &HashSet<String>) -> Value {
    if fields.is_empty() {
        return value.clone();
    }

    match value {
        Value::Object(map) => {
            let mut filtered = serde_json::Map::new();
            for (k, v) in map {
                // Check if this key is directly selected
                if fields.contains(k) {
                    filtered.insert(k.clone(), v.clone());
                    continue;
                }

                // Check for nested selections (e.g. "parent.child")
                let prefix = format!("{}.", k);
                let nested_fields: HashSet<String> = fields
                    .iter()
                    .filter_map(|f| {
                        if f.starts_with(&prefix) {
                            Some(f[prefix.len()..].to_string())
                        } else {
                            None
                        }
                    })
                    .collect();

                if !nested_fields.is_empty() {
                    filtered.insert(k.clone(), select_fields(v, &nested_fields));
                }
            }
            Value::Object(filtered)
        }
        Value::Array(arr) => {
            Value::Array(arr.iter().map(|item| select_fields(item, fields)).collect())
        }
        _ => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_select_fields_basic() {
        let data = json!({
            "id": 1,
            "name": "Plimsoll",
            "secret": "hidden"
        });

        let mut fields = HashSet::new();
        fields.insert("id".to_string());
        fields.insert("name".to_string());

        let result = select_fields(&data, &fields);
        assert_eq!(result["id"], 1);
        assert_eq!(result["name"], "Plimsoll");
        assert!(result.get("secret").is_none());
    }

    #[test]
    fn test_select_fields_nested() {
        let data = json!({
            "id": 1,
            "meta": {
                "author": "Plimsoll",
                "internal": 42
            }
        });

        let mut fields = HashSet::new();
        fields.insert("meta.author".to_string());

        let result = select_fields(&data, &fields);
        assert!(result.get("id").is_none());
        assert_eq!(result["meta"]["author"], "Plimsoll");
        assert!(result["meta"].get("internal").is_none());
    }
}
