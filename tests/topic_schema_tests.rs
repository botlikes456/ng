use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use chrono::NaiveDate;

use ng::data::encryption::EncryptionService;
use ng::data::{
    DataContext, FixedClock, Principal, SequenceIdGenerator, TopicSchema, build_topic_table_spec,
    canonical_column_name,
};
use ng::model::{Factor, FactorEncryptMethod, FactorType, Topic, TopicKind, TopicType, Value};
use ng::storage::{ColumnType, TableRef};

fn context() -> DataContext {
    DataContext::new(Principal::new("tenant-1"))
        .with_ids(Arc::new(SequenceIdGenerator::new(500)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )))
}

fn factor(id: &str, name: &str, factor_type: FactorType) -> Factor {
    Factor::new(id, name, factor_type)
}

#[tokio::test]
async fn raw_topic_prepare_flattens_and_builds_hierarchy_aids() {
    let mut city = factor("f2", "address.city", FactorType::Text);
    city.flatten = true;
    let mut email = factor("f3", "email", FactorType::Text);
    email.encrypt = Some(FactorEncryptMethod::MaskMail);
    let topic = Topic {
        topic_id: "raw-1".into(),
        name: "raw_events".to_string(),
        topic_type: TopicType::Raw,
        kind: TopicKind::Business,
        factors: vec![
            factor("f1", "address", FactorType::Object),
            city,
            email,
            factor("f4", "created", FactorType::Datetime),
        ],
        ..Topic::default()
    };
    let schema = TopicSchema::new(topic.clone()).unwrap();
    assert_eq!(schema.kind(), ng::data::TopicSchemaKind::Raw);
    let column_names: Vec<String> = schema
        .column_factors()
        .iter()
        .map(|factor| factor.name.clone())
        .collect();
    assert_eq!(column_names, vec!["address.city"]);
    assert_eq!(
        schema.column_for_factor("address.city"),
        Some("address_city")
    );
    assert_eq!(schema.column_for_factor("email"), None);

    let mut data = ng::model::Row::new();
    data.insert(
        "address".to_string(),
        Value::Object(
            [("city".to_string(), Value::String("Shanghai".to_string()))]
                .into_iter()
                .collect(),
        ),
    );
    data.insert("email".to_string(), Value::String("a@b.com".to_string()));
    data.insert(
        "created".to_string(),
        Value::String("20260102030405".to_string()),
    );

    let ctx = context();
    schema.prepare_trigger_data(&mut data, &ctx).await.unwrap();

    assert_eq!(
        data.get("email"),
        Some(&Value::String("*****@b.com".to_string()))
    );
    assert_eq!(
        data.get("created"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap()
        ))
    );
    assert_eq!(
        data.get("address.city"),
        Some(&Value::String("Shanghai".to_string()))
    );
    assert_eq!(data.get("aid_me"), Some(&Value::Int(500)));
    let address = data.get("address").unwrap().as_object().unwrap();
    assert_eq!(address.get("aid_me"), Some(&Value::Int(501)));
    assert_eq!(address.get("aid_root"), Some(&Value::Int(500)));

    let spec = build_topic_table_spec(&topic, None).unwrap();
    let column_names: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        column_names,
        vec![
            "id_",
            "address_city",
            "data_",
            "tenant_id_",
            "insert_time_",
            "update_time_"
        ]
    );
    assert!(matches!(
        spec.column("address_city").unwrap().data_type,
        ColumnType::Factor {
            factor_type: FactorType::Text,
            ..
        }
    ));
    assert!(matches!(
        spec.column("data_").unwrap().data_type,
        ColumnType::Json
    ));
}

#[tokio::test]
async fn regular_topic_defaults_cast_and_hierarchy_mapping() {
    let mut name = factor("f1", "name", FactorType::Text);
    name.default_value = Some("guest".to_string());
    let mut amount = factor("f2", "amount", FactorType::Number);
    amount.default_value = Some("1.50".to_string());
    let mut created = factor("f3", "created", FactorType::Date);
    created.default_value = Some("20260203".to_string());
    let mut flag = factor("f4", "flag", FactorType::Boolean);
    flag.default_value = Some("yes".to_string());
    let mut email = factor("f5", "email", FactorType::Text);
    email.encrypt = Some(FactorEncryptMethod::MaskMail);
    let topic = Topic {
        topic_id: "reg-1".into(),
        name: "customers".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![
            name,
            amount,
            created,
            flag,
            email,
            factor("f6", "address", FactorType::Object),
            factor("f7", "address.city", FactorType::Text),
        ],
        ..Topic::default()
    };
    let schema = TopicSchema::new(topic.clone()).unwrap();
    let column_names: Vec<&str> = schema
        .column_factors()
        .iter()
        .map(|factor| factor.name.as_str())
        .collect();
    assert_eq!(
        column_names,
        vec!["name", "amount", "created", "flag", "email", "address"]
    );
    assert_eq!(schema.column_for_factor("address.city"), None);

    let mut data = ng::model::Row::new();
    data.insert("email".to_string(), Value::String("a@b.com".to_string()));
    let ctx = context();
    schema.prepare_trigger_data(&mut data, &ctx).await.unwrap();
    assert_eq!(data.get("name"), Some(&Value::String("guest".to_string())));
    assert_eq!(
        data.get("amount"),
        Some(&Value::Decimal(BigDecimal::from_str("1.50").unwrap()))
    );
    assert_eq!(
        data.get("created"),
        Some(&Value::Date(NaiveDate::from_ymd_opt(2026, 2, 3).unwrap()))
    );
    assert_eq!(data.get("flag"), Some(&Value::Bool(true)));
    assert_eq!(
        data.get("email"),
        Some(&Value::String("*****@b.com".to_string()))
    );

    let spec = build_topic_table_spec(&topic, None).unwrap();
    let column_names: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        column_names,
        vec![
            "id_",
            "name",
            "amount",
            "created",
            "flag",
            "email",
            "address",
            "tenant_id_",
            "insert_time_",
            "update_time_"
        ]
    );
    assert!(matches!(
        spec.column("address").unwrap().data_type,
        ColumnType::Factor {
            factor_type: FactorType::Object,
            ..
        }
    ));
}

#[test]
fn column_name_normalization_is_unified() {
    assert_eq!(canonical_column_name(" Order-No "), "order_no");
    assert_eq!(canonical_column_name("address.city"), "address_city");
    assert_eq!(canonical_column_name("a b-c.D"), "a_b_c_d");
}

#[tokio::test]
async fn encryption_methods_match_vectors() {
    let service = EncryptionService::default();
    let principal = Principal::new("tenant-1");

    let aes = service
        .encrypt_value(
            FactorEncryptMethod::Aes256Pkcs5Padding,
            &Value::String("hello world".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(aes, Value::String("{AES}zZR8kHrooJiIZeo=".to_string()));
    let decrypted = service
        .decrypt_value(FactorEncryptMethod::Aes256Pkcs5Padding, &aes, &principal)
        .await
        .unwrap();
    assert_eq!(decrypted, Value::String("hello world".to_string()));

    let md5 = service
        .encrypt_value(
            FactorEncryptMethod::Md5,
            &Value::String("hello".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(md5, Value::String("XUFAKrxLKna5cZ2REBfFkg==".to_string()));

    let sha = service
        .encrypt_value(
            FactorEncryptMethod::Sha256,
            &Value::String("hello".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(
        sha,
        Value::String(
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824".to_string()
        )
    );

    let mail = service
        .encrypt_value(
            FactorEncryptMethod::MaskMail,
            &Value::String("user@example.com".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(mail, Value::String("*****@example.com".to_string()));

    let center = service
        .encrypt_value(
            FactorEncryptMethod::MaskCenter3,
            &Value::String("13800138000".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(center, Value::String("***00138000".to_string()));

    let last = service
        .encrypt_value(
            FactorEncryptMethod::MaskLast6,
            &Value::String("13800138000".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(last, Value::String("13800138***".to_string()));

    let month_day = service
        .encrypt_value(
            FactorEncryptMethod::MaskMonthDay,
            &Value::String("2026-02-15".to_string()),
            &principal,
        )
        .await
        .unwrap();
    assert_eq!(month_day, Value::String("2026-01-01".to_string()));
}

#[test]
fn topic_table_synonym_uses_raw_name_and_no_fixed_columns() {
    let topic = Topic {
        topic_id: "syn-1".into(),
        name: "External_Table".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Synonym,
        factors: vec![factor("f1", "name", FactorType::Text)],
        ..Topic::default()
    };
    let spec = build_topic_table_spec(&topic, Some("public".to_string())).unwrap();
    assert_eq!(
        spec.table,
        TableRef {
            namespace: Some("public".to_string()),
            name: "external_table".to_string()
        }
    );
    assert_eq!(spec.columns.len(), 1);
    assert!(spec.primary_key.is_empty());
    assert!(spec.indexes.is_empty());
}

#[tokio::test]
async fn golden_topic_schema_prepare_matches_fixture() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("golden/topic_schema_prepare.json")).unwrap();
    let topic: Topic = serde_json::from_value(fixture["topic"].clone()).unwrap();
    let schema = TopicSchema::new(topic).unwrap();
    let mut data = ng::model::row_from_json(&fixture["input"]).unwrap();
    let ctx = context();
    schema.prepare_trigger_data(&mut data, &ctx).await.unwrap();
    assert_eq!(
        ng::model::row_to_json(&data),
        fixture["expected"],
        "golden fixture topic_schema_prepare.json"
    );
}
