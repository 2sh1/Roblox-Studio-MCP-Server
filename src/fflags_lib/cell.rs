use serde_json::Value;

pub fn bit(value: &Value, fallback: bool) -> bool {
    value
        .as_bool()
        .or_else(|| {
            value
                .as_str()
                .and_then(|value| value.to_ascii_lowercase().parse().ok())
        })
        .unwrap_or(fallback)
}
