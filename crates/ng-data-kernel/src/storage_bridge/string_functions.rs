use ng_model::Value;

use super::super::error::DataError;

const SUPPORTED_FUNCTIONS: &[&str] = &[
    "len",
    "slice",
    "find",
    "index",
    "startswith",
    "endswith",
    "strip",
    "replace",
    "upper",
    "lower",
    "contains",
    "split",
];

/// Mirrors the Python `check_supported_function_with_params` scan: returns true
/// only when the segment contains at least one `&function` and every function
/// name in the segment is a supported string operation.
pub(crate) fn is_supported_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let mut start = 0usize;
    let mut has_match = false;
    while start < bytes.len() {
        let Some(relative) = segment[start..].find('&') else {
            break;
        };
        let func_start = start + relative + 1;
        let mut func_end = func_start;
        while func_end < bytes.len() {
            let ch = bytes[func_end];
            if !(ch.is_ascii_alphanumeric() || ch == b'_') {
                break;
            }
            func_end += 1;
        }
        if func_end == func_start {
            start = func_start;
            continue;
        }
        let func_name = &segment[func_start..func_end];
        if !SUPPORTED_FUNCTIONS.contains(&func_name) {
            return false;
        }
        has_match = true;
        let mut next_pos = func_end;
        if next_pos < bytes.len()
            && bytes[next_pos] == b'('
            && let Some(close) = segment[next_pos + 1..].find(')')
        {
            next_pos = next_pos + 1 + close + 1;
        }
        start = next_pos;
    }
    has_match
}

pub(crate) fn execute_string_operations(
    original: &str,
    config_text: &str,
) -> Result<Value, DataError> {
    let config = config_text
        .trim()
        .chars()
        .filter(|ch| *ch != ' ')
        .collect::<String>();
    if config.is_empty() {
        return Ok(Value::String(original.to_string()));
    }
    let mut current = original.to_string();
    let items = config
        .split('|')
        .filter(|item| !item.is_empty())
        .collect::<Vec<_>>();
    for (index, item) in items.iter().enumerate() {
        let item = *item;
        if !item.starts_with('&') {
            return Err(DataError::invalid_data(format!(
                "invalid string function config[{item}]"
            )));
        }
        let body = &item[1..];
        let (func_name, params_str) = match body.find('(') {
            Some(paren_start) => {
                if !body.ends_with(')') {
                    return Err(DataError::invalid_data(format!(
                        "invalid string function config[{item}]"
                    )));
                }
                (
                    &body[..paren_start],
                    Some(&body[paren_start + 1..body.len() - 1]),
                )
            }
            None => (body, None),
        };
        if !SUPPORTED_FUNCTIONS.contains(&func_name) {
            return Err(DataError::invalid_data(format!(
                "not supported string function[{func_name}]"
            )));
        }
        let mut params: Vec<String> = Vec::new();
        if let Some(params_str) = params_str
            && !params_str.is_empty()
        {
            params = params_str
                .split(',')
                .map(|part| part.trim().to_string())
                .collect();
        }
        if !matches!(func_name, "split" | "slice" | "replace")
            && params.iter().any(|param| param.is_empty())
        {
            return Err(DataError::invalid_data(format!(
                "empty parameter in string function[{item}]"
            )));
        }
        let value =
            apply_string_function(func_name, &current, &params).map_err(DataError::invalid_data)?;
        match value {
            Value::String(text) => current = text,
            other => {
                if index + 1 < items.len() {
                    return Err(DataError::invalid_data(format!(
                        "string function[{func_name}] returned non-string value[{other}] for chained operation"
                    )));
                }
                return Ok(other);
            }
        }
    }
    Ok(Value::String(current))
}

fn apply_string_function(name: &str, value: &str, params: &[String]) -> Result<Value, String> {
    match name {
        "len" => {
            if !params.is_empty() {
                return Err(format!("len takes no parameters, got {}", params.len()));
            }
            Ok(Value::Int(value.chars().count() as i64))
        }
        "slice" => {
            if params.len() > 2 {
                return Err(format!(
                    "slice takes at most 2 parameters, got {}",
                    params.len()
                ));
            }
            let chars: Vec<char> = value.chars().collect();
            let len = chars.len() as isize;
            let start_raw = params
                .first()
                .filter(|param| !param.is_empty())
                .map(|param| {
                    param
                        .parse::<isize>()
                        .map_err(|_| format!("invalid slice start[{param}]"))
                })
                .transpose()?
                .unwrap_or(0);
            let end_raw = params
                .get(1)
                .filter(|param| !param.is_empty())
                .map(|param| {
                    param
                        .parse::<isize>()
                        .map_err(|_| format!("invalid slice end[{param}]"))
                })
                .transpose()?
                .unwrap_or(len);
            let normalize = |index: isize| -> usize {
                let normalized = if index < 0 { len + index } else { index };
                normalized.clamp(0, len) as usize
            };
            let start = normalize(start_raw);
            let end = normalize(end_raw);
            if end <= start {
                Ok(Value::String(String::new()))
            } else {
                Ok(Value::String(chars[start..end].iter().collect()))
            }
        }
        "find" => {
            if params.len() > 1 {
                return Err(format!(
                    "find takes at most 1 parameter, got {}",
                    params.len()
                ));
            }
            let needle = params.first().map(String::as_str).unwrap_or("");
            let result = match value.find(needle) {
                Some(byte_index) => value[..byte_index].chars().count() as i64,
                None => -1,
            };
            Ok(Value::Int(result))
        }
        "index" => {
            if params.len() != 1 {
                return Err(format!("index expects 1 parameter, got {}", params.len()));
            }
            let needle = params[0].as_str();
            if needle.is_empty() {
                return Ok(Value::Int(-1));
            }
            let byte_index = value
                .find(needle)
                .ok_or_else(|| format!("substring[{needle}] not found"))?;
            Ok(Value::Int(value[..byte_index].chars().count() as i64))
        }
        "startswith" => {
            if params.len() > 1 {
                return Err(format!(
                    "startswith takes at most 1 parameter, got {}",
                    params.len()
                ));
            }
            let prefix = params.first().map(String::as_str).unwrap_or("");
            Ok(Value::Bool(value.starts_with(prefix)))
        }
        "endswith" => {
            if params.len() > 1 {
                return Err(format!(
                    "endswith takes at most 1 parameter, got {}",
                    params.len()
                ));
            }
            let suffix = params.first().map(String::as_str).unwrap_or("");
            Ok(Value::Bool(value.ends_with(suffix)))
        }
        "strip" => {
            if params.len() > 1 {
                return Err(format!(
                    "strip takes at most 1 parameter, got {}",
                    params.len()
                ));
            }
            let stripped = match params.first() {
                Some(chars) if !chars.is_empty() => value
                    .trim_matches(|ch: char| chars.contains(ch))
                    .to_string(),
                _ => value.trim().to_string(),
            };
            Ok(Value::String(stripped))
        }
        "replace" => {
            if params.len() > 2 {
                return Err(format!(
                    "replace takes at most 2 parameters, got {}",
                    params.len()
                ));
            }
            let old = params.first().map(String::as_str).unwrap_or("");
            let new = params.get(1).map(String::as_str).unwrap_or("");
            Ok(Value::String(value.replace(old, new)))
        }
        "upper" => {
            if !params.is_empty() {
                return Err(format!("upper takes no parameters, got {}", params.len()));
            }
            Ok(Value::String(value.to_uppercase()))
        }
        "lower" => {
            if !params.is_empty() {
                return Err(format!("lower takes no parameters, got {}", params.len()));
            }
            Ok(Value::String(value.to_lowercase()))
        }
        "contains" => {
            if params.len() > 1 {
                return Err(format!(
                    "contains takes at most 1 parameter, got {}",
                    params.len()
                ));
            }
            let needle = params.first().map(String::as_str).unwrap_or("");
            Ok(Value::Bool(value.contains(needle)))
        }
        "split" => {
            if params.len() > 1 {
                return Err(format!(
                    "split takes at most 1 parameter, got {}",
                    params.len()
                ));
            }
            let separator = params.first().map(String::as_str).unwrap_or(",");
            if separator.is_empty() {
                return Err("empty separator".to_string());
            }
            Ok(Value::Array(
                value
                    .split(separator)
                    .map(|part| Value::String(part.to_string()))
                    .collect(),
            ))
        }
        other => Err(format!("not supported string function[{other}]")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_config_returns_original_and_invalid_direct_calls_error() {
        assert_eq!(
            execute_string_operations("abc", "   ").unwrap(),
            Value::String("abc".to_string())
        );
        assert_eq!(
            execute_string_operations("abc", "").unwrap(),
            Value::String("abc".to_string())
        );
        assert_eq!(
            apply_string_function("slice", "abc", &[]).unwrap(),
            Value::String("abc".to_string())
        );
        assert!(
            apply_string_function("split", "abc", &["".to_string()])
                .unwrap_err()
                .contains("empty separator")
        );
        assert_eq!(
            apply_string_function("index", "abc", &["".to_string()]).unwrap(),
            Value::Int(-1)
        );
        assert!(
            apply_string_function("unknown", "abc", &[])
                .unwrap_err()
                .contains("not supported")
        );
        assert!(!is_supported_segment("no-functions"));
        assert!(is_supported_segment("&len"));
    }

    #[test]
    fn execute_and_apply_cover_all_supported_operations_and_errors() {
        let run = |input: &str, config: &str| execute_string_operations(input, config);

        assert_eq!(run("abc", "").unwrap(), Value::String("abc".into()));
        assert_eq!(run("abc", "   ").unwrap(), Value::String("abc".into()));
        assert!(run("abc", "bad").is_err());
        assert!(run("abc", "&len(").is_err());
        assert!(run("abc", "&bogus").is_err());
        assert_eq!(run("abc", "&len").unwrap(), Value::Int(3));
        assert_eq!(run("abc", "&len()").unwrap(), Value::Int(3));
        assert!(run("abc", "&len(1)").is_err());
        assert!(run("abc", "&len(,)").is_err());
        assert!(run("abc", "&len|&upper").is_err());
        assert_eq!(run("abc", "&upper|&len").unwrap(), Value::Int(3));
        assert_eq!(
            run("abc", "&upper|&lower").unwrap(),
            Value::String("abc".into())
        );

        assert_eq!(
            run("a,b", "&split").unwrap(),
            Value::Array(vec![Value::String("a".into()), Value::String("b".into())])
        );
        assert_eq!(
            run("a,b,c", "&split(b)").unwrap(),
            Value::Array(vec![Value::String("a,".into()), Value::String(",c".into())])
        );
        assert!(run("a,b", "&split(a,b)").is_err());
        assert_eq!(run("abc", "&find(b)").unwrap(), Value::Int(1));
        assert_eq!(run("abc", "&find").unwrap(), Value::Int(0));
        assert_eq!(run("abc", "&find(z)").unwrap(), Value::Int(-1));
        assert!(run("abc", "&find(a,b)").is_err());
        assert_eq!(run("abc", "&index(b)").unwrap(), Value::Int(1));
        assert!(run("abc", "&index(z)").is_err());
        assert!(run("abc", "&index").is_err());
        assert!(run("abc", "&index(a,b)").is_err());
        assert_eq!(
            run("abc", "&startswith(ab)").unwrap(),
            Value::Bool(true)
        );
        assert_eq!(run("abc", "&startswith").unwrap(), Value::Bool(true));
        assert!(run("abc", "&startswith(a,b)").is_err());
        assert_eq!(run("abc", "&endswith(bc)").unwrap(), Value::Bool(true));
        assert_eq!(run("abc", "&endswith").unwrap(), Value::Bool(true));
        assert!(run("abc", "&endswith(a,b)").is_err());
        assert_eq!(
            run("  abc  ", "&strip").unwrap(),
            Value::String("abc".into())
        );
        assert_eq!(
            run("xxabcxx", "&strip(x)").unwrap(),
            Value::String("abc".into())
        );
        assert!(run("abc", "&strip(a,b)").is_err());
        assert_eq!(
            run("a-b", "&replace(-,+)").unwrap(),
            Value::String("a+b".into())
        );
        assert_eq!(
            run("abc", "&replace").unwrap(),
            Value::String("abc".into())
        );
        assert!(run("abc", "&replace(a,b,c)").is_err());
        assert_eq!(run("AbC", "&upper").unwrap(), Value::String("ABC".into()));
        assert_eq!(run("AbC", "&lower").unwrap(), Value::String("abc".into()));
        assert!(run("AbC", "&upper(x)").is_err());
        assert!(run("AbC", "&lower(x)").is_err());
        assert_eq!(run("abc", "&contains(b)").unwrap(), Value::Bool(true));
        assert_eq!(run("abc", "&contains").unwrap(), Value::Bool(true));
        assert_eq!(run("abc", "&contains(z)").unwrap(), Value::Bool(false));
        assert!(run("abc", "&contains(a,b)").is_err());

        assert_eq!(
            run("abcdef", "&slice(1,3)").unwrap(),
            Value::String("bc".into())
        );
        assert_eq!(
            run("abcdef", "&slice(,3)").unwrap(),
            Value::String("abc".into())
        );
        assert_eq!(
            run("abcdef", "&slice(3,)").unwrap(),
            Value::String("def".into())
        );
        assert_eq!(
            run("abcdef", "&slice(-3)").unwrap(),
            Value::String("def".into())
        );
        assert_eq!(
            run("abcdef", "&slice(-100,100)").unwrap(),
            Value::String("abcdef".into())
        );
        assert_eq!(
            run("abcdef", "&slice(5,2)").unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            run("abcdef", "&slice(100)").unwrap(),
            Value::String(String::new())
        );
        assert_eq!(
            run("abcdef", "&slice").unwrap(),
            Value::String("abcdef".into())
        );
        assert!(run("abcdef", "&slice(1,2,3)").is_err());
        assert!(run("abcdef", "&slice(x)").is_err());
        assert!(run("abcdef", "&slice(0,x)").is_err());

        assert_eq!(
            apply_string_function("strip", "  abc  ", &["".to_string()]).unwrap(),
            Value::String("abc".into())
        );
        assert!(
            apply_string_function("split", "abc", &["".to_string()])
                .unwrap_err()
                .contains("empty separator")
        );
        assert_eq!(
            apply_string_function("index", "abc", &["".to_string()]).unwrap(),
            Value::Int(-1)
        );
        assert!(
            apply_string_function("unknown", "abc", &[])
                .unwrap_err()
                .contains("not supported")
        );

        assert!(!is_supported_segment("no-functions"));
        assert!(!is_supported_segment("&"));
        assert!(!is_supported_segment("&bogus"));
        assert!(is_supported_segment("&len"));
        assert!(is_supported_segment("&&len"));
        assert!(is_supported_segment("&slice(2)"));
        assert!(is_supported_segment("&slice(2"));
        assert!(is_supported_segment("&len "));
        assert!(is_supported_segment("&len(x)abc"));
    }
}
