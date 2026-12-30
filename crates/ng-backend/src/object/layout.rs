use chrono::{Datelike, NaiveDateTime, Timelike};
use ng_model::{Row, Value};
use ng_storage::{BackendKind, StorageConfig, StorageError, TableRef};

fn invalid_key(backend: &BackendKind, message: impl Into<String>) -> StorageError {
    StorageError::backend(backend.clone(), message.into(), false)
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn value_to_key_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::Bool(value) => Some(value.to_string()),
        Value::Int(value) => Some(value.to_string()),
        Value::Decimal(value) => Some(value.to_string()),
        Value::String(value) => Some(value.clone()),
        Value::Date(value) => Some(value.format("%Y-%m-%d").to_string()),
        Value::Time(value) => Some(value.format("%H:%M:%S%.f").to_string()),
        Value::DateTime(value) => Some(value.format("%Y-%m-%dT%H:%M:%S%.f").to_string()),
        Value::Object(_) | Value::Array(_) => None,
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ObjectLayout {
    backend: BackendKind,
    prefix: Option<String>,
    filename_template: Option<String>,
    date_directory: bool,
    suffix: String,
    now: NaiveDateTime,
}

impl ObjectLayout {
    pub fn from_config(
        config: &StorageConfig,
        backend: BackendKind,
        now: NaiveDateTime,
    ) -> Result<Self, StorageError> {
        let prefix = config
            .param("prefix")
            .or_else(|| config.param("s3_prefix"))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        if let Some(prefix) = &prefix {
            Self::validate_segments(prefix, &backend, "prefix")?;
        }
        let filename_template = config
            .param("filename")
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let date_directory = config
            .param("date_directory")
            .map(|value| {
                parse_bool(value).ok_or_else(|| {
                    invalid_key(
                        &backend,
                        format!("invalid date_directory value[{value}]"),
                    )
                })
            })
            .transpose()?
            .unwrap_or(false);
        let suffix = config
            .param("suffix")
            .map(str::to_string)
            .unwrap_or_else(|| match &backend {
                BackendKind::Oss => ".json".to_string(),
                _ => String::new(),
            });
        Ok(Self {
            backend,
            prefix,
            filename_template,
            date_directory,
            suffix,
            now,
        })
    }

    fn validate_segments(
        value: &str,
        backend: &BackendKind,
        label: &str,
    ) -> Result<(), StorageError> {
        if value.starts_with('/') || value.ends_with('/') {
            return Err(invalid_key(
                backend,
                format!("{label} must not start or end with '/'"),
            ));
        }
        for segment in value.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(invalid_key(
                    backend,
                    format!("{label}[{value}] contains an invalid path segment"),
                ));
            }
            if segment.contains('\\') {
                return Err(invalid_key(
                    backend,
                    format!("{label}[{value}] contains a backslash"),
                ));
            }
        }
        Ok(())
    }

    fn validate_table_name(&self, table: &TableRef) -> Result<(), StorageError> {
        if table.name.contains('/') {
            return Err(invalid_key(
                &self.backend,
                format!("table name[{}] must be a single path segment", table.name),
            ));
        }
        Self::validate_segments(&table.name, &self.backend, "table name")
    }

    pub fn table_prefix(&self, table: &TableRef) -> Result<String, StorageError> {
        self.validate_table_name(table)?;
        Ok(match &self.prefix {
            Some(prefix) => format!("{prefix}/{}/", table.name),
            None => format!("{}/", table.name),
        })
    }

    fn row_id(&self, row: &Row) -> Result<String, StorageError> {
        let value = row
            .get("id_")
            .or_else(|| row.get("id"))
            .ok_or_else(|| {
                StorageError::invalid_criteria("object storage row requires id_ or id column")
            })?;
        value_to_key_string(value).ok_or_else(|| {
            StorageError::invalid_criteria("object storage id must be a scalar value")
        })
    }

    fn expand_template(&self, template: &str, row: &Row) -> Result<String, StorageError> {
        let mut output = String::with_capacity(template.len());
        let mut rest = template;
        while let Some(start) = rest.find("${") {
            output.push_str(&rest[..start]);
            let after = &rest[start + 2..];
            let end = after.find('}').ok_or_else(|| {
                invalid_key(&self.backend, "unclosed placeholder in filename template")
            })?;
            let name = &after[..end];
            let replacement = match name {
                "year" => format!("{:04}", self.now.year()),
                "month" => format!("{:02}", self.now.month()),
                "day" => format!("{:02}", self.now.day()),
                "hour" => format!("{:02}", self.now.hour()),
                "minute" => format!("{:02}", self.now.minute()),
                "second" => format!("{:02}", self.now.second()),
                other => row
                    .get(other)
                    .and_then(value_to_key_string)
                    .ok_or_else(|| {
                        invalid_key(
                            &self.backend,
                            format!("filename template placeholder[{other}] is not resolved"),
                        )
                    })?,
            };
            output.push_str(&replacement);
            rest = &after[end + 1..];
        }
        output.push_str(rest);
        Ok(output)
    }

    pub fn key_for_row(&self, table: &TableRef, row: &Row) -> Result<String, StorageError> {
        self.validate_table_name(table)?;
        let mut parts = Vec::new();
        if let Some(prefix) = &self.prefix {
            parts.push(prefix.clone());
        }
        parts.push(table.name.clone());
        if self.date_directory {
            parts.push(self.now.format("%Y/%m/%d").to_string());
        }
        let filename = match &self.filename_template {
            Some(template) => self.expand_template(template, row)?,
            None => format!("{}{}", self.row_id(row)?, self.suffix),
        };
        parts.push(filename);
        let key = parts.join("/");
        Self::validate_segments(&key, &self.backend, "object key")?;
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn build_layout(backend: BackendKind, params: &[(&str, &str)]) -> ObjectLayout {
        let mut config = StorageConfig::new(backend.clone());
        for (key, value) in params {
            config.params.insert((*key).to_string(), value.to_string());
        }
        let now = NaiveDate::from_ymd_opt(2024, 3, 5)
            .unwrap()
            .and_hms_opt(6, 7, 8)
            .unwrap();
        ObjectLayout::from_config(&config, backend, now).unwrap()
    }

    fn row() -> Row {
        let mut row = Row::new();
        row.insert("id_".to_string(), Value::Int(42));
        row.insert("name".to_string(), Value::String("alice".to_string()));
        row
    }

    #[test]
    fn default_layouts_build_provider_specific_keys() {
        let table = TableRef::new("topic_orders");
        assert_eq!(
            build_layout(BackendKind::S3, &[])
                .key_for_row(&table, &row())
                .unwrap(),
            "topic_orders/42"
        );
        assert_eq!(
            build_layout(BackendKind::Oss, &[])
                .key_for_row(&table, &row())
                .unwrap(),
            "topic_orders/42.json"
        );
        assert_eq!(
            build_layout(BackendKind::Oss, &[("date_directory", "true")])
                .key_for_row(&table, &row())
                .unwrap(),
            "topic_orders/2024/03/05/42.json"
        );
        assert_eq!(
            build_layout(BackendKind::S3, &[("prefix", "root")])
                .key_for_row(&table, &row())
                .unwrap(),
            "root/topic_orders/42"
        );
        assert_eq!(
            build_layout(BackendKind::S3, &[("s3_prefix", "root")])
                .table_prefix(&table)
                .unwrap(),
            "root/topic_orders/"
        );
        assert_eq!(
            build_layout(BackendKind::Adls, &[])
                .table_prefix(&table)
                .unwrap(),
            "topic_orders/"
        );
    }

    #[test]
    fn filename_templates_expand_row_and_date_tokens() {
        let table = TableRef::new("items");
        let templated = build_layout(
            BackendKind::S3,
            &[("filename", "${year}/${month}/${name}/${id_}-${day}-${hour}${minute}${second}")],
        );
        assert_eq!(
            templated.key_for_row(&table, &row()).unwrap(),
            "items/2024/03/alice/42-05-060708"
        );
        let with_suffix = build_layout(BackendKind::Oss, &[("suffix", ".json")]);
        assert_eq!(
            with_suffix.key_for_row(&table, &row()).unwrap(),
            "items/42.json"
        );
        let plain = build_layout(BackendKind::S3, &[("filename", "plain/${id}")]);
        let mut id_row = Row::new();
        id_row.insert("id".to_string(), Value::String("abc".to_string()));
        assert_eq!(
            plain.key_for_row(&table, &id_row).unwrap(),
            "items/plain/abc"
        );
    }

    #[test]
    fn layout_rejects_unsafe_or_missing_paths() {
        let table = TableRef::new("items");
        for (backend, params) in [
            (BackendKind::S3, vec![("prefix", "../bad")]),
            (BackendKind::S3, vec![("prefix", "/absolute")]),
            (BackendKind::S3, vec![("prefix", "a//b")]),
            (BackendKind::S3, vec![("prefix", "a\\b")]),
            (BackendKind::S3, vec![("prefix", "a/")]),
            (BackendKind::S3, vec![("date_directory", "bogus")]),
        ] {
            let mut config = StorageConfig::new(backend.clone());
            for (key, value) in params {
                config.params.insert(key.to_string(), value.to_string());
            }
            assert!(ObjectLayout::from_config(
                &config,
                backend,
                NaiveDate::from_ymd_opt(2024, 1, 1)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap()
            )
            .is_err());
        }
        let default_layout = build_layout(BackendKind::S3, &[]);
        assert!(default_layout
            .key_for_row(&TableRef::new("bad/name"), &row())
            .is_err());
        assert!(default_layout
            .key_for_row(&table, &Row::new())
            .is_err());
        let mut invalid_id = Row::new();
        invalid_id.insert("id_".to_string(), Value::Null);
        assert!(default_layout.key_for_row(&table, &invalid_id).is_err());
        let mut object_id = Row::new();
        object_id.insert("id_".to_string(), Value::Object(Default::default()));
        assert!(default_layout.key_for_row(&table, &object_id).is_err());
        let mut slash_id = Row::new();
        slash_id.insert("id_".to_string(), Value::String("../escape".to_string()));
        assert!(default_layout.key_for_row(&table, &slash_id).is_err());
        let template = build_layout(BackendKind::S3, &[("filename", "a/${missing}")]);
        assert!(template.key_for_row(&table, &row()).is_err());
        let unclosed = build_layout(BackendKind::S3, &[("filename", "a/${id_")]);
        assert!(unclosed.key_for_row(&table, &row()).is_err());
    }

    #[test]
    fn value_key_conversion_covers_scalar_types() {
        for (value, expected) in [
            (Value::Bool(true), Some("true".to_string())),
            (Value::Int(1), Some("1".to_string())),
            (Value::String("s".to_string()), Some("s".to_string())),
            (
                Value::Date(NaiveDate::from_ymd_opt(2024, 1, 2).unwrap()),
                Some("2024-01-02".to_string()),
            ),
            (Value::Array(Vec::new()), None),
        ] {
            assert_eq!(value_to_key_string(&value), expected);
        }
        assert_eq!(value_to_key_string(&Value::Null), None);
        assert_eq!(parse_bool("on"), Some(true));
        assert_eq!(parse_bool("no"), Some(false));
        assert_eq!(parse_bool("maybe"), None);
    }
}
