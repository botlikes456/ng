use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use indexmap::IndexMap;

use ng_model::{
    Factor, FactorEncryptMethod, FactorType, Row, Topic, TopicKind, TopicType, Value,
};
use ng_storage::TableRef;

use super::context::DataContext;
use super::date_time::{cast_value_for_factor, translate_temporal_value};
use super::encryption::Encryptor;
use super::error::DataError;
use super::internal_id::IdGenerator;

const MONITOR_LOG_TOPIC_NAME: &str = "raw_pipeline_monitor_log";
const AID_ME: &str = "aid_me";
const AID_ROOT: &str = "aid_root";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TopicSchemaKind {
    Raw,
    Regular,
}

impl TopicSchemaKind {
    pub fn from_topic(topic: &Topic) -> Self {
        if topic.topic_type == TopicType::Raw {
            Self::Raw
        } else {
            Self::Regular
        }
    }
}

pub fn canonical_column_name(factor_name: &str) -> String {
    factor_name
        .trim()
        .to_lowercase()
        .chars()
        .map(|ch| {
            if ch == '.' || ch == '-' || ch.is_whitespace() {
                '_'
            } else {
                ch
            }
        })
        .collect()
}

pub fn table_name_for_topic(topic: &Topic) -> String {
    let name = topic.name.trim().to_lowercase();
    if topic.kind == TopicKind::Synonym {
        name
    } else {
        format!("topic_{name}")
    }
}

#[derive(Clone, Debug)]
pub struct TopicSchema {
    topic: Topic,
    kind: TopicSchemaKind,
    table_name: String,
    column_factors: Vec<Factor>,
    column_factor_types: Vec<FactorType>,
    column_factor_columns: Vec<String>,
    flatten_factors: Vec<Factor>,
    factor_by_id: HashMap<String, Factor>,
    factor_by_name: HashMap<String, Factor>,
    factor_to_column: HashMap<String, String>,
    column_to_factor: HashMap<String, String>,
    default_fields: Vec<(Factor, Value)>,
    temporal_factors: Vec<(Factor, FactorType)>,
    encrypt_factors: Vec<(Factor, FactorEncryptMethod)>,
    aid_hierarchy: bool,
}

impl TopicSchema {
    pub fn new(topic: Topic) -> Result<Self, DataError> {
        let topic_name = topic.name.trim();
        if topic_name.is_empty() {
            return Err(DataError::invalid_topic("topic name cannot be blank"));
        }
        let kind = TopicSchemaKind::from_topic(&topic);
        let table_name = table_name_for_topic(&topic);
        let mut factor_by_id = HashMap::new();
        let mut factor_by_name = HashMap::new();
        for factor in &topic.factors {
            let name = factor.name.trim();
            if name.is_empty() {
                return Err(DataError::invalid_factor(format!(
                    "factor in topic[{topic_name}] has blank name"
                )));
            }
            if factor_by_name.contains_key(name) {
                return Err(DataError::invalid_factor(format!(
                    "duplicate factor name[{name}] in topic[{topic_name}]"
                )));
            }
            factor_by_name.insert(name.to_string(), factor.clone());
            if !factor.factor_id.is_blank() {
                if factor_by_id.contains_key(factor.factor_id.as_str()) {
                    return Err(DataError::invalid_factor(format!(
                        "duplicate factor id[{}] in topic[{topic_name}]",
                        factor.factor_id
                    )));
                }
                factor_by_id.insert(factor.factor_id.to_string(), factor.clone());
            }
        }
        let mut column_factors = Vec::new();
        let mut column_factor_types = Vec::new();
        let mut column_factor_columns = Vec::new();
        let mut factor_to_column = HashMap::new();
        let mut column_to_factor = HashMap::new();
        for factor in &topic.factors {
            if !is_column_factor(&topic, kind, factor) {
                continue;
            }
            let name = factor.name.trim();
            let Some(factor_type) = factor.factor_type else {
                return Err(DataError::invalid_factor(format!(
                    "factor[name={name}] in topic[{topic_name}] has no type"
                )));
            };
            let column = canonical_column_name(name);
            if let Some(existing) = column_to_factor.get(&column)
                && existing != name
            {
                return Err(DataError::invalid_topic(format!(
                    "factor[{name}] and factor[{existing}] both map to column[{column}]"
                )));
            }
            factor_to_column.insert(name.to_string(), column.clone());
            column_to_factor.insert(column.clone(), name.to_string());
            column_factors.push(factor.clone());
            column_factor_types.push(factor_type);
            column_factor_columns.push(column);
        }
        let flatten_factors: Vec<Factor> = topic
            .factors
            .iter()
            .filter(|factor| factor.flatten)
            .cloned()
            .collect();
        let mut default_fields = Vec::new();
        if !topic.is_raw() {
            for factor in &topic.factors {
                if let Some(default_value) = &factor.default_value {
                    let value =
                        cast_value_for_factor(&Value::String(default_value.clone()), factor)?;
                    default_fields.push((factor.clone(), value));
                }
            }
        }
        let temporal_factors: Vec<(Factor, FactorType)> = topic
            .factors
            .iter()
            .filter_map(|factor| {
                factor
                    .factor_type
                    .filter(|factor_type| factor_type.is_date_or_time())
                    .map(|factor_type| (factor.clone(), factor_type))
            })
            .collect();
        let encrypt_factors: Vec<(Factor, FactorEncryptMethod)> = topic
            .factors
            .iter()
            .filter_map(|factor| match factor.encrypt {
                Some(method) if method != FactorEncryptMethod::None => {
                    Some((factor.clone(), method))
                }
                _ => None,
            })
            .collect();
        let aid_hierarchy =
            topic.topic_type == TopicType::Raw && topic_name != MONITOR_LOG_TOPIC_NAME;
        Ok(Self {
            topic,
            kind,
            table_name,
            column_factors,
            column_factor_types,
            column_factor_columns,
            flatten_factors,
            factor_by_id,
            factor_by_name,
            factor_to_column,
            column_to_factor,
            default_fields,
            temporal_factors,
            encrypt_factors,
            aid_hierarchy,
        })
    }

    pub fn topic(&self) -> &Topic {
        &self.topic
    }

    pub fn kind(&self) -> TopicSchemaKind {
        self.kind
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    pub fn table_ref(&self, namespace: Option<String>) -> TableRef {
        TableRef {
            namespace,
            name: self.table_name.clone(),
        }
    }

    pub fn all_factors(&self) -> &[Factor] {
        &self.topic.factors
    }

    pub fn column_factors(&self) -> &[Factor] {
        &self.column_factors
    }

    pub fn column_factor_entries(&self) -> impl Iterator<Item = (&Factor, FactorType, &str)> {
        self.column_factors
            .iter()
            .zip(self.column_factor_types.iter().copied())
            .zip(self.column_factor_columns.iter().map(String::as_str))
            .map(|((factor, factor_type), column)| (factor, factor_type, column))
    }

    pub fn flatten_factors(&self) -> &[Factor] {
        &self.flatten_factors
    }

    pub fn factor_by_id(&self, factor_id: &str) -> Option<&Factor> {
        self.factor_by_id.get(factor_id)
    }

    pub fn factor_by_name(&self, factor_name: &str) -> Option<&Factor> {
        self.factor_by_name.get(factor_name.trim())
    }

    pub fn column_for_factor(&self, factor_name: &str) -> Option<&str> {
        self.factor_to_column
            .get(factor_name.trim())
            .map(String::as_str)
    }

    pub fn factor_for_column(&self, column_name: &str) -> Option<&str> {
        self.column_to_factor.get(column_name).map(String::as_str)
    }

    pub fn is_column_factor(&self, factor_name: &str) -> bool {
        self.factor_to_column.contains_key(factor_name.trim())
    }

    pub fn should_initialize_default_values(&self) -> bool {
        self.topic.name.trim() != MONITOR_LOG_TOPIC_NAME
    }

    pub fn should_encrypt(&self) -> bool {
        self.topic.kind != TopicKind::System
    }

    pub fn should_aid_hierarchy(&self) -> bool {
        self.aid_hierarchy
    }

    pub fn initialize_default_values(&self, row: &mut Row) {
        if !self.should_initialize_default_values() {
            return;
        }
        for (factor, default) in &self.default_fields {
            let segments = path_segments(&factor.name);
            if segments.is_empty() {
                continue;
            }
            default_on_object(row, &segments, default);
        }
    }

    pub fn cast_date_or_time(&self, row: &mut Row) {
        for (factor, factor_type) in &self.temporal_factors {
            let segments = path_segments(&factor.name);
            if segments.is_empty() {
                continue;
            }
            temporal_on_object(row, &segments, *factor_type);
        }
    }

    pub async fn encrypt(&self, row: &mut Row, ctx: &DataContext) -> Result<(), DataError> {
        if !self.should_encrypt() || self.encrypt_factors.is_empty() {
            return Ok(());
        }
        let methods = self
            .encrypt_factors
            .iter()
            .map(|(_, method)| *method)
            .collect::<Vec<_>>();
        let resolved = ctx
            .encryption
            .resolve_methods(methods, &ctx.principal)
            .await?;
        self.apply_encrypt_factors(row, &resolved, false)
    }

    pub async fn decrypt(&self, row: &mut Row, ctx: &DataContext) -> Result<(), DataError> {
        if !self.should_encrypt() || self.encrypt_factors.is_empty() {
            return Ok(());
        }
        let methods = self
            .encrypt_factors
            .iter()
            .map(|(_, method)| *method)
            .collect::<Vec<_>>();
        let resolved = ctx
            .encryption
            .resolve_methods(methods, &ctx.principal)
            .await?;
        self.apply_encrypt_factors(row, &resolved, true)
    }

    fn apply_encrypt_factors(
        &self,
        row: &mut Row,
        resolved: &HashMap<FactorEncryptMethod, Arc<dyn Encryptor>>,
        decrypting: bool,
    ) -> Result<(), DataError> {
        for (factor, method) in &self.encrypt_factors {
            let segments = path_segments(&factor.name);
            if segments.is_empty() {
                continue;
            }
            encrypt_on_object(row, &segments, *method, resolved, decrypting)?;
        }
        Ok(())
    }

    pub async fn aid_hierarchy(
        &self,
        row: &mut Row,
        ids: &dyn IdGenerator,
    ) -> Result<(), DataError> {
        if !self.should_aid_hierarchy() {
            return Ok(());
        }
        aid_object(row, &[], ids).await
    }

    pub fn flatten(&self, row: &mut Row) {
        if !self.topic.is_raw() {
            return;
        }
        for factor in &self.flatten_factors {
            let name = factor.name.trim();
            let segments = path_segments(name);
            let value = extract_path(row, &segments).cloned().unwrap_or(Value::Null);
            row.insert(name.to_string(), value);
        }
    }

    pub async fn prepare_trigger_data(
        &self,
        row: &mut Row,
        ctx: &DataContext,
    ) -> Result<(), DataError> {
        self.initialize_default_values(row);
        self.cast_date_or_time(row);
        self.encrypt(row, ctx).await?;
        self.aid_hierarchy(row, ctx.ids.as_ref()).await?;
        self.flatten(row);
        Ok(())
    }

    pub async fn prepare_action_data(
        &self,
        row: &mut Row,
        ctx: &DataContext,
    ) -> Result<(), DataError> {
        self.initialize_default_values(row);
        self.cast_date_or_time(row);
        self.encrypt(row, ctx).await?;
        Ok(())
    }

    pub async fn decrypt_row(&self, row: &mut Row, ctx: &DataContext) -> Result<(), DataError> {
        self.decrypt(row, ctx).await
    }
}

fn is_column_factor(topic: &Topic, kind: TopicSchemaKind, factor: &Factor) -> bool {
    if topic.kind == TopicKind::Synonym {
        return !factor.name.contains('.');
    }
    match kind {
        TopicSchemaKind::Raw => factor.flatten,
        TopicSchemaKind::Regular => !factor.name.contains('.'),
    }
}

fn path_segments(name: &str) -> Vec<String> {
    name.trim()
        .split('.')
        .filter(|segment| !segment.is_empty())
        .map(str::to_string)
        .collect()
}

fn extract_path<'a>(row: &'a Row, segments: &[String]) -> Option<&'a Value> {
    let (first, rest) = segments.split_first()?;
    let mut current = row.get(first)?;
    for segment in rest {
        match current {
            Value::Object(map) => current = map.get(segment)?,
            _ => return None,
        }
    }
    Some(current)
}

fn default_on_object(object: &mut IndexMap<String, Value>, segments: &[String], default: &Value) {
    let Some((first, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        match object.get(first) {
            None => {
                object.insert(first.clone(), default.clone());
            }
            Some(Value::Null) => {
                object.insert(first.clone(), default.clone());
            }
            _ => {}
        }
        return;
    }
    if let Some(child) = object.get_mut(first) {
        match child {
            Value::Object(inner) => default_on_object(inner, rest, default),
            Value::Array(items) => {
                for item in items {
                    default_on_value(item, rest, default);
                }
            }
            _ => {}
        }
    }
}

fn default_on_value(value: &mut Value, segments: &[String], default: &Value) {
    match value {
        Value::Object(map) => default_on_object(map, segments, default),
        Value::Array(items) => {
            for item in items {
                default_on_value(item, segments, default);
            }
        }
        _ => {}
    }
}

fn temporal_on_object(
    object: &mut IndexMap<String, Value>,
    segments: &[String],
    factor_type: FactorType,
) {
    let Some((first, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        if let Some(value) = object.get_mut(first)
            && !matches!(value, Value::Object(_) | Value::Array(_) | Value::Null)
        {
            let translated = translate_temporal_value(value, factor_type);
            *value = translated;
        }
        return;
    }
    if let Some(child) = object.get_mut(first) {
        match child {
            Value::Object(inner) => temporal_on_object(inner, rest, factor_type),
            Value::Array(items) => {
                for item in items {
                    temporal_on_value(item, rest, factor_type);
                }
            }
            _ => {}
        }
    }
}

fn temporal_on_value(value: &mut Value, segments: &[String], factor_type: FactorType) {
    match value {
        Value::Object(map) => temporal_on_object(map, segments, factor_type),
        Value::Array(items) => {
            for item in items {
                temporal_on_value(item, segments, factor_type);
            }
        }
        _ => {}
    }
}

fn encrypt_on_object(
    object: &mut IndexMap<String, Value>,
    segments: &[String],
    method: FactorEncryptMethod,
    resolved: &HashMap<FactorEncryptMethod, Arc<dyn Encryptor>>,
    decrypting: bool,
) -> Result<(), DataError> {
    let Some((first, rest)) = segments.split_first() else {
        return Ok(());
    };
    if rest.is_empty() {
        if let Some(value) = object.get_mut(first) {
            if matches!(value, Value::Object(_) | Value::Array(_) | Value::Null) {
                return Ok(());
            }
            let encryptor = resolved.get(&method).ok_or_else(|| {
                DataError::cipher(format!(
                    "no resolved encryptor for method[{}]",
                    method.as_str()
                ))
            })?;
            let transformed = if decrypting {
                encryptor.decrypt(value)?
            } else {
                encryptor.encrypt(value)?
            };
            *value = transformed;
        }
        return Ok(());
    }
    let Some(child) = object.get_mut(first) else {
        return Ok(());
    };
    match child {
        Value::Object(inner) => encrypt_on_object(inner, rest, method, resolved, decrypting)?,
        Value::Array(items) => {
            for item in items {
                encrypt_on_value(item, rest, method, resolved, decrypting)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn encrypt_on_value(
    value: &mut Value,
    segments: &[String],
    method: FactorEncryptMethod,
    resolved: &HashMap<FactorEncryptMethod, Arc<dyn Encryptor>>,
    decrypting: bool,
) -> Result<(), DataError> {
    match value {
        Value::Object(map) => encrypt_on_object(map, segments, method, resolved, decrypting),
        Value::Array(items) => {
            for item in items {
                encrypt_on_value(item, segments, method, resolved, decrypting)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

#[derive(Clone, Debug)]
struct Ancestor {
    name: String,
    aid_id: i64,
}

fn apply_ancestor_aid_id(
    object: &mut IndexMap<String, Value>,
    my_hierarchy_number: usize,
    ancestor: &Ancestor,
    used: &mut HashSet<String>,
) {
    let used_count = used.len();
    let name = if used.is_empty() {
        AID_ROOT.to_string()
    } else {
        let base = format!("aid_{}", ancestor.name);
        if used.contains(&base) {
            format!("{base}_{}", my_hierarchy_number - used_count)
        } else {
            base
        }
    };
    object.insert(name.clone(), Value::Int(ancestor.aid_id));
    used.insert(name);
}

async fn aid_object(
    object: &mut IndexMap<String, Value>,
    ancestors: &[Ancestor],
    ids: &dyn IdGenerator,
) -> Result<(), DataError> {
    let aid_me = ids.next_id().await?;
    object.insert(AID_ME.to_string(), Value::Int(aid_me));
    let my_hierarchy_number = ancestors.len();
    let mut used = HashSet::new();
    for ancestor in ancestors {
        apply_ancestor_aid_id(object, my_hierarchy_number, ancestor, &mut used);
    }
    for (key, value) in object.iter_mut() {
        let mut my_ancestors = ancestors.to_vec();
        my_ancestors.push(Ancestor {
            name: key.clone(),
            aid_id: aid_me,
        });
        match value {
            Value::Object(inner) => Box::pin(aid_object(inner, &my_ancestors, ids)).await?,
            Value::Array(items) => Box::pin(aid_array(items, &my_ancestors, ids)).await?,
            _ => {}
        }
    }
    Ok(())
}

async fn aid_array(
    items: &mut Vec<Value>,
    ancestors: &[Ancestor],
    ids: &dyn IdGenerator,
) -> Result<(), DataError> {
    for item in items {
        match item {
            Value::Object(map) => Box::pin(aid_object(map, ancestors, ids)).await?,
            Value::Array(inner) => Box::pin(aid_array(inner, ancestors, ids)).await?,
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    struct UnitEncryptor {
        fail_encrypt: bool,
        fail_decrypt: bool,
    }

    impl Encryptor for UnitEncryptor {
        fn accept(&self, method: &str) -> bool {
            method == "TEST"
        }

        fn is_encrypted(&self, value: &Value) -> bool {
            matches!(value, Value::String(text) if text.starts_with("enc:"))
        }

        fn do_encrypt(&self, value: &Value) -> Result<Value, DataError> {
            if self.fail_encrypt {
                Err(DataError::cipher("encrypt failed"))
            } else {
                Ok(Value::String(format!("enc:{value}")))
            }
        }

        fn do_decrypt(&self, value: &Value) -> Result<Value, DataError> {
            if self.fail_decrypt {
                Err(DataError::cipher("decrypt failed"))
            } else {
                match value {
                    Value::String(text) => Ok(Value::String(
                        text.strip_prefix("enc:").unwrap_or(text).to_string(),
                    )),
                    other => Ok(other.clone()),
                }
            }
        }

        fn key_type(&self) -> &str {
            "TEST"
        }
    }

    fn encryptor_map(fail_encrypt: bool, fail_decrypt: bool) -> HashMap<FactorEncryptMethod, Arc<dyn Encryptor>> {
        let mut resolved: HashMap<FactorEncryptMethod, Arc<dyn Encryptor>> = HashMap::new();
        resolved.insert(
            FactorEncryptMethod::MaskMail,
            Arc::new(UnitEncryptor {
                fail_encrypt,
                fail_decrypt,
            }),
        );
        resolved
    }

    #[test]
    fn encrypt_on_object_reports_missing_encryptor() {
        let mut row = Row::new();
        row.insert("email".to_string(), Value::String("a@b.com".to_string()));
        let resolved: HashMap<FactorEncryptMethod, Arc<dyn Encryptor>> = HashMap::new();
        let encrypt_error = encrypt_on_object(
            &mut row,
            &["email".to_string()],
            FactorEncryptMethod::MaskMail,
            &resolved,
            false,
        )
        .unwrap_err();
        assert!(matches!(
            encrypt_error,
            DataError::Cipher { message } if message.contains("no resolved encryptor")
        ));
        let decrypt_error = encrypt_on_object(
            &mut row,
            &["email".to_string()],
            FactorEncryptMethod::MaskMail,
            &resolved,
            true,
        )
        .unwrap_err();
        assert!(decrypt_error.to_string().contains("encryption failed"));
    }

    #[test]
    fn encrypt_on_object_covers_success_and_error_paths() {
        let resolved = encryptor_map(false, false);
        let nested_secret = || {
            let mut inner = Row::new();
            inner.insert("secret".to_string(), Value::String("plain".into()));
            inner
        };
        let mut array_item = Row::new();
        array_item.insert("secret".to_string(), Value::String("plain".into()));

        let mut row = Row::new();
        row.insert("scalar".to_string(), Value::String("plain".into()));
        row.insert(
            "object".to_string(),
            Value::Object(
                [("secret".to_string(), Value::String("plain".into()))]
                    .into_iter()
                    .collect(),
            ),
        );
        row.insert(
            "array".to_string(),
            Value::Array(vec![
                Value::Null,
                Value::Int(7),
                Value::String("plain".into()),
                Value::Object(nested_secret()),
                Value::Array(vec![Value::Object(array_item)]),
            ]),
        );
        row.insert("null_value".to_string(), Value::Null);
        row.insert("scalar_child".to_string(), Value::String("x".into()));

        for segments in [
            vec!["scalar".to_string()],
            vec!["object".to_string()],
            vec!["array".to_string()],
            vec!["object".to_string(), "secret".to_string()],
            vec!["array".to_string(), "secret".to_string()],
            vec!["null_value".to_string()],
            vec!["missing".to_string()],
            vec!["missing".to_string(), "secret".to_string()],
            vec!["scalar_child".to_string(), "deep".to_string()],
        ] {
            encrypt_on_object(
                &mut row,
                &segments,
                FactorEncryptMethod::MaskMail,
                &resolved,
                false,
            )
            .unwrap();
        }
        assert_eq!(
            row.get("scalar"),
            Some(&Value::String("enc:plain".into()))
        );
        assert_eq!(
            row.get("object")
                .and_then(Value::as_object)
                .and_then(|map| map.get("secret")),
            Some(&Value::String("enc:plain".into()))
        );
        let array = row.get("array").unwrap().as_array().unwrap();
        assert_eq!(array[0], Value::Null);
        assert_eq!(array[1], Value::Int(7));
        assert_eq!(array[2], Value::String("plain".into()));
        assert_eq!(
            array[3]
                .as_object()
                .unwrap()
                .get("secret"),
            Some(&Value::String("enc:plain".into()))
        );
        assert_eq!(
            array[4].as_array().unwrap()[0]
                .as_object()
                .unwrap()
                .get("secret"),
            Some(&Value::String("enc:plain".into()))
        );
        assert_eq!(row.get("null_value"), Some(&Value::Null));

        let mut decrypt_row = Row::new();
        decrypt_row.insert("scalar".to_string(), Value::String("enc:plain".into()));
        decrypt_row.insert(
            "object".to_string(),
            Value::Object(
                [("secret".to_string(), Value::String("enc:plain".into()))]
                    .into_iter()
                    .collect(),
            ),
        );
        decrypt_row.insert(
            "array".to_string(),
            Value::Array(vec![Value::Object(
                [("secret".to_string(), Value::String("enc:plain".into()))]
                    .into_iter()
                    .collect(),
            )]),
        );
        for segments in [
            vec!["scalar".to_string()],
            vec!["object".to_string(), "secret".to_string()],
            vec!["array".to_string(), "secret".to_string()],
        ] {
            encrypt_on_object(
                &mut decrypt_row,
                &segments,
                FactorEncryptMethod::MaskMail,
                &resolved,
                true,
            )
            .unwrap();
        }
        assert_eq!(
            decrypt_row.get("scalar"),
            Some(&Value::String("plain".into()))
        );

        let failing_encrypt = encryptor_map(true, false);
        let mut encrypt_error_row = Row::new();
        encrypt_error_row.insert("secret".to_string(), Value::String("plain".into()));
        assert!(encrypt_on_object(
            &mut encrypt_error_row,
            &["secret".to_string()],
            FactorEncryptMethod::MaskMail,
            &failing_encrypt,
            false,
        )
        .is_err());

        let failing_decrypt = encryptor_map(false, true);
        let mut scalar_error = Row::new();
        scalar_error.insert("secret".to_string(), Value::String("enc:bad".into()));
        assert!(encrypt_on_object(
            &mut scalar_error,
            &["secret".to_string()],
            FactorEncryptMethod::MaskMail,
            &failing_decrypt,
            true,
        )
        .is_err());

        let mut nested_object_error = Row::new();
        nested_object_error.insert(
            "inner".to_string(),
            Value::Object(
                [("secret".to_string(), Value::String("enc:bad".into()))]
                    .into_iter()
                    .collect(),
            ),
        );
        assert!(encrypt_on_object(
            &mut nested_object_error,
            &["inner".to_string(), "secret".to_string()],
            FactorEncryptMethod::MaskMail,
            &failing_decrypt,
            true,
        )
        .is_err());

        let mut nested_array_error = Row::new();
        nested_array_error.insert(
            "items".to_string(),
            Value::Array(vec![
                Value::Object(
                    [("secret".to_string(), Value::String("enc:bad".into()))]
                        .into_iter()
                        .collect(),
                ),
                Value::Array(vec![Value::Object(
                    [("secret".to_string(), Value::String("enc:bad".into()))]
                        .into_iter()
                        .collect(),
                )]),
            ]),
        );
        assert!(encrypt_on_object(
            &mut nested_array_error,
            &["items".to_string(), "secret".to_string()],
            FactorEncryptMethod::MaskMail,
            &failing_decrypt,
            true,
        )
        .is_err());
    }
    #[test]
    fn unit_encryptor_covers_required_trait_methods() {
        let encryptor = UnitEncryptor {
            fail_encrypt: false,
            fail_decrypt: false,
        };
        assert!(encryptor.accept("TEST"));
        assert!(!encryptor.accept("OTHER"));
        assert_eq!(encryptor.key_type(), "TEST");
        assert_eq!(
            encryptor.do_decrypt(&Value::Int(7)).unwrap(),
            Value::Int(7)
        );
        assert!(encryptor.is_encrypted(&Value::String("enc:value".to_string())));
        assert!(!encryptor.is_encrypted(&Value::String("plain".to_string())));
        assert!(encryptor
            .create_particular(&serde_json::json!({}))
            .is_err());
    }

    #[test]
    fn invalid_default_value_is_rejected_in_schema() {
        let topic = Topic {
            name: "t".to_string(),
            factors: vec![Factor {
                name: "amount".to_string(),
                factor_type: Some(FactorType::Number),
                default_value: Some("not-a-number".to_string()),
                ..Factor::default()
            }],
            ..Topic::default()
        };
        assert!(TopicSchema::new(topic).is_err());
    }

    #[test]
    fn empty_path_segment_helpers_are_noops() {
        let mut map = IndexMap::new();
        default_on_object(&mut map, &[], &Value::Int(1));
        temporal_on_object(&mut map, &[], FactorType::Date);
        let resolved = HashMap::new();
        assert!(
            encrypt_on_object(&mut map, &[], FactorEncryptMethod::MaskMail, &resolved, false)
                .is_ok()
        );
        assert!(map.is_empty());
    }

    #[tokio::test]
    async fn schema_encrypt_decrypt_and_prepare_error_paths() {
        let topic = Topic {
            name: "t".to_string(),
            factors: vec![Factor {
                name: "secret".to_string(),
                factor_type: Some(FactorType::Text),
                encrypt: Some(FactorEncryptMethod::Aes256Pkcs5Padding),
                ..Factor::default()
            }],
            ..Topic::default()
        };
        let schema = TopicSchema::new(topic).unwrap();
        let failing_encryption = Arc::new(
            crate::encryption::EncryptionService::with_keys(None, "short", "short"),
        );
        let ctx = DataContext::new(crate::Principal::new("t"))
            .with_encryption(failing_encryption);
        let mut row = Row::new();
        row.insert("secret".to_string(), Value::String("plain".into()));
        assert!(schema.encrypt(&mut row, &ctx).await.is_err());
        assert!(schema.decrypt(&mut row, &ctx).await.is_err());
        assert!(schema.prepare_trigger_data(&mut row, &ctx).await.is_err());
        assert!(schema.prepare_action_data(&mut row, &ctx).await.is_err());

        // apply_encrypt_factors error propagation and nested array recursion.
        let encrypt_topic = Topic {
            name: "t".to_string(),
            factors: vec![Factor {
                name: "items.secret".to_string(),
                factor_type: Some(FactorType::Text),
                encrypt: Some(FactorEncryptMethod::MaskMail),
                ..Factor::default()
            }],
            ..Topic::default()
        };
        let schema = TopicSchema::new(encrypt_topic).unwrap();
        let mut resolved: HashMap<FactorEncryptMethod, Arc<dyn Encryptor>> = HashMap::new();
        resolved.insert(
            FactorEncryptMethod::MaskMail,
            Arc::new(UnitEncryptor {
                fail_encrypt: false,
                fail_decrypt: true,
            }),
        );
        let mut inner = IndexMap::new();
        inner.insert("secret".to_string(), Value::String("enc:bad".into()));
        let mut row = Row::new();
        row.insert(
            "items".to_string(),
            Value::Array(vec![Value::Array(vec![Value::Object(inner.clone())])]),
        );
        assert!(schema
            .apply_encrypt_factors(&mut row, &resolved, true)
            .is_err());
        assert!(schema
            .apply_encrypt_factors(&mut Row::new(), &resolved, false)
            .is_ok());
    }

    #[tokio::test]
    async fn extract_path_and_aid_recursion_cover_nested_values() {
        let mut nested = IndexMap::new();
        nested.insert("value".to_string(), Value::Int(1));
        let mut row = Row::new();
        row.insert("outer".to_string(), Value::Object(nested));
        assert!(extract_path(&row, &["outer".to_string(), "missing".to_string()]).is_none());
        assert!(extract_path(&row, &["outer".to_string(), "value".to_string()]).is_some());

        let mut child = IndexMap::new();
        child.insert("leaf".to_string(), Value::Int(1));
        let mut object = IndexMap::new();
        object.insert("object".to_string(), Value::Object(child.clone()));
        object.insert(
            "array".to_string(),
            Value::Array(vec![
                Value::Object(child.clone()),
                Value::Array(vec![Value::Object(child.clone())]),
            ]),
        );
        let ids = crate::internal_id::SequenceIdGenerator::new(1);
        aid_object(&mut object, &[], &ids).await.unwrap();
        assert!(object.get(AID_ME).is_some());
    }

    struct FailAfterOneId(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl crate::internal_id::IdGenerator for FailAfterOneId {
        async fn next_id(&self) -> Result<i64, DataError> {
            let call = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if call == 0 {
                Ok(1)
            } else {
                Err(DataError::id_generation("id boom"))
            }
        }
    }

    #[tokio::test]
    async fn aid_recursion_propagates_id_errors() {
        let mut child = IndexMap::new();
        child.insert("leaf".to_string(), Value::Int(1));
        let mut object = IndexMap::new();
        object.insert(
            "array".to_string(),
            Value::Array(vec![
                Value::Object(child.clone()),
                Value::Array(vec![Value::Object(child.clone())]),
            ]),
        );
        let ids = FailAfterOneId(std::sync::atomic::AtomicUsize::new(0));
        assert!(aid_object(&mut object, &[], &ids).await.is_err());

        let mut nested_object = IndexMap::new();
        nested_object.insert(
            "array".to_string(),
            Value::Array(vec![Value::Array(vec![Value::Object(child.clone())])]),
        );
        let ids = FailAfterOneId(std::sync::atomic::AtomicUsize::new(0));
        assert!(aid_object(&mut nested_object, &[], &ids).await.is_err());

        let mut object = IndexMap::new();
        object.insert("inner".to_string(), Value::Object(child));
        let ids = FailAfterOneId(std::sync::atomic::AtomicUsize::new(0));
        assert!(aid_object(&mut object, &[], &ids).await.is_err());
    }

}
