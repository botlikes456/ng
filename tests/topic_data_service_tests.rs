use std::str::FromStr;
use std::sync::Arc;

use bigdecimal::BigDecimal;
use chrono::NaiveDate;

use ng::backend::memory::MemoryStorage;
use ng::data::{
    DataContext, FixedClock, Principal, SequenceIdGenerator, TopicDataService, TopicSchema,
    build_topic_table_spec,
};
use ng::model::{
    Factor, FactorEncryptMethod, FactorType, Row, Topic, TopicKind, TopicType, Value,
};
use ng::storage::{Criteria, Pageable, SchemaChange, Storage};

fn context(next_id: i64) -> DataContext {
    DataContext::new(Principal::new("tenant-1"))
        .with_ids(Arc::new(SequenceIdGenerator::new(next_id)))
        .with_clock(Arc::new(FixedClock::new(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap(),
        )))
}

async fn setup_table(topic: &Topic) -> (Arc<MemoryStorage>, Arc<TopicSchema>) {
    let storage = Arc::new(MemoryStorage::new());
    let spec = build_topic_table_spec(topic, None).unwrap();
    storage
        .apply_schema(&SchemaChange::create_table(spec))
        .await
        .unwrap();
    let schema = Arc::new(TopicSchema::new(topic.clone()).unwrap());
    (storage, schema)
}

#[tokio::test]
async fn raw_topic_trigger_insert_merge_delete_roundtrip() {
    let mut name = Factor::new("f1", "name", FactorType::Text);
    name.flatten = true;
    let mut city = Factor::new("f3", "address.city", FactorType::Text);
    city.flatten = true;
    let mut email = Factor::new("f4", "email", FactorType::Text);
    email.encrypt = Some(FactorEncryptMethod::MaskMail);
    let topic = Topic {
        topic_id: "raw-1".into(),
        name: "raw_events".to_string(),
        topic_type: TopicType::Raw,
        kind: TopicKind::Business,
        factors: vec![
            name,
            Factor::new("f2", "address", FactorType::Object),
            city,
            email,
        ],
        ..Topic::default()
    };
    let (storage, schema) = setup_table(&topic).await;
    let spec = storage
        .describe_table(&ng::storage::TableRef::new("topic_raw_events"))
        .await
        .unwrap()
        .unwrap();
    let columns: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        columns,
        vec![
            "id_",
            "name",
            "address_city",
            "data_",
            "tenant_id_",
            "insert_time_",
            "update_time_"
        ]
    );

    let ctx = context(1);
    let service =
        TopicDataService::with_storage(schema.clone(), storage.clone(), None, ctx.clone());
    let mut data = Row::new();
    data.insert("name".to_string(), Value::String("n1".into()));
    data.insert(
        "address".to_string(),
        Value::Object(
            [("city".to_string(), Value::String("C".into()))]
                .into_iter()
                .collect(),
        ),
    );
    data.insert("email".to_string(), Value::String("a@b.com".into()));
    schema.prepare_trigger_data(&mut data, &ctx).await.unwrap();
    assert_eq!(
        data.get("email"),
        Some(&Value::String("*****@b.com".into()))
    );
    let trigger = service.trigger_by_insert(&mut data).await.unwrap();
    assert_eq!(trigger.internal_data_id, 3);
    assert_eq!(trigger.previous, None);
    let current = trigger.current.as_ref().unwrap();
    assert_eq!(current.get("name"), Some(&Value::String("n1".into())));
    assert_eq!(current.get("id_"), None);

    let found = service.find_by_id(3).await.unwrap().unwrap();
    assert_eq!(found.get("id_"), Some(&Value::Int(3)));
    assert_eq!(found.get("name"), Some(&Value::String("n1".into())));
    assert_eq!(found.get("address.city"), Some(&Value::String("C".into())));
    let payload = found.get("data_").unwrap().as_object().unwrap();
    assert_eq!(
        payload.get("email"),
        Some(&Value::String("*****@b.com".into()))
    );

    let mut merged = Row::new();
    merged.insert("id_".to_string(), Value::Int(3));
    merged.insert("name".to_string(), Value::String("n2".into()));
    merged.insert(
        "address".to_string(),
        Value::Object(
            [("city".to_string(), Value::String("D".into()))]
                .into_iter()
                .collect(),
        ),
    );
    merged.insert("email".to_string(), Value::String("b@c.com".into()));
    schema
        .prepare_trigger_data(&mut merged, &ctx)
        .await
        .unwrap();
    let merge_trigger = service.trigger_by_merge(&mut merged).await.unwrap();
    assert_eq!(merge_trigger.internal_data_id, 3);
    let previous = merge_trigger.previous.as_ref().unwrap();
    assert_eq!(previous.get("id_"), Some(&Value::Int(3)));
    assert_eq!(previous.get("name"), Some(&Value::String("n1".into())));
    assert_eq!(
        previous.get("email"),
        Some(&Value::String("*****@b.com".into()))
    );
    let found = service.find_by_id(3).await.unwrap().unwrap();
    assert_eq!(found.get("name"), Some(&Value::String("n2".into())));
    assert_eq!(found.get("address.city"), Some(&Value::String("D".into())));
    assert_eq!(
        found.get("insert_time_"),
        Some(&Value::DateTime(
            NaiveDate::from_ymd_opt(2026, 1, 2)
                .unwrap()
                .and_hms_opt(3, 4, 5)
                .unwrap()
        ))
    );

    let mut delete_row = Row::new();
    delete_row.insert("id_".to_string(), Value::Int(3));
    let delete_trigger = service.trigger_by_delete(&delete_row).await.unwrap();
    assert_eq!(delete_trigger.internal_data_id, 3);
    assert_eq!(
        delete_trigger.previous.as_ref().unwrap().get("name"),
        Some(&Value::String("n2".into()))
    );
    assert!(delete_trigger.current.is_none());
    assert!(service.find_by_id(3).await.unwrap().is_none());
}

#[tokio::test]
async fn aggregation_topic_versions_updates_and_deletes() {
    let topic = Topic {
        topic_id: "agg-1".into(),
        name: "aggregate_events".to_string(),
        topic_type: TopicType::Aggregate,
        kind: TopicKind::Business,
        factors: vec![
            Factor::new("f1", "key", FactorType::Text),
            Factor::new("f2", "total", FactorType::Number),
        ],
        ..Topic::default()
    };
    let (storage, schema) = setup_table(&topic).await;
    let ctx = context(100);
    let service =
        TopicDataService::with_storage(schema.clone(), storage.clone(), None, ctx.clone());
    let mut data = Row::new();
    data.insert("key".to_string(), Value::String("k1".into()));
    data.insert(
        "total".to_string(),
        Value::Decimal(BigDecimal::from_str("10").unwrap()),
    );
    let inserted = service.insert(&mut data).await.unwrap();
    let id = inserted.get("id_").unwrap().as_i64().unwrap();
    assert_eq!(inserted.get("version_"), Some(&Value::Int(1)));

    let mut current = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(current.get("version_"), Some(&Value::Int(1)));
    current.insert(
        "total".to_string(),
        Value::Decimal(BigDecimal::from_str("20").unwrap()),
    );
    let (updated, criteria) = service
        .update_by_id_and_version(&mut current, None)
        .await
        .unwrap();
    assert_eq!(updated, 1);
    assert_eq!(current.get("version_"), Some(&Value::Int(2)));
    assert!(
        criteria
            .0
            .iter()
            .any(|condition| format!("{condition:?}").contains("version_"))
    );
    let found = service.find_by_id(id).await.unwrap().unwrap();
    assert_eq!(found.get("version_"), Some(&Value::Int(2)));
    assert_eq!(
        found.get("total"),
        Some(&Value::Decimal(BigDecimal::from_str("20").unwrap()))
    );

    let mut stale = found.clone();
    stale.insert("version_".to_string(), Value::Int(1));
    stale.insert(
        "total".to_string(),
        Value::Decimal(BigDecimal::from_str("30").unwrap()),
    );
    let (updated, _) = service
        .update_by_id_and_version(&mut stale, None)
        .await
        .unwrap();
    assert_eq!(updated, 0);
    assert_eq!(stale.get("version_"), Some(&Value::Int(1)));

    let mut locked = found.clone();
    let (updated, _) = service.update_with_lock_by_id(&mut locked).await.unwrap();
    assert_eq!(updated, 1);
    assert_eq!(locked.get("version_"), Some(&Value::Int(3)));

    let mut stale_delete = locked.clone();
    stale_delete.insert("version_".to_string(), Value::Int(2));
    let (deleted, _) = service
        .delete_by_id_and_version(&stale_delete)
        .await
        .unwrap();
    assert_eq!(deleted, 0);
    let (deleted, _) = service.delete_by_id_and_version(&locked).await.unwrap();
    assert_eq!(deleted, 1);
    assert!(service.find_by_id(id).await.unwrap().is_none());
}

#[tokio::test]
async fn regular_topic_page_clamps_and_counts() {
    let topic = Topic {
        topic_id: "reg-1".into(),
        name: "page_items".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        factors: vec![Factor::new("f1", "name", FactorType::Text)],
        ..Topic::default()
    };
    let (storage, schema) = setup_table(&topic).await;
    let ctx = context(200);
    let service = TopicDataService::with_storage(schema, storage, None, ctx);
    for index in 0..5 {
        let mut data = Row::new();
        data.insert("name".to_string(), Value::String(format!("n{index}")));
        service.insert(&mut data).await.unwrap();
    }
    let page = service
        .page(None, Vec::new(), Pageable::new(1, 2))
        .await
        .unwrap();
    assert_eq!(page.item_count, 5);
    assert_eq!(page.page_count, 3);
    assert_eq!(page.page_number, 1);
    assert_eq!(page.data.len(), 2);
    let page = service
        .page(None, Vec::new(), Pageable::new(99, 2))
        .await
        .unwrap();
    assert_eq!(page.page_number, 3);
    assert_eq!(page.data.len(), 1);
    let empty_service = TopicDataService::with_storage(
        Arc::new(TopicSchema::new(topic.clone()).unwrap()),
        {
            let empty = Arc::new(MemoryStorage::new());
            empty
                .apply_schema(&SchemaChange::create_table(
                    build_topic_table_spec(&topic, None).unwrap(),
                ))
                .await
                .unwrap();
            empty
        },
        None,
        context(300),
    );
    let page = empty_service
        .page(None, Vec::new(), Pageable::new(1, 10))
        .await
        .unwrap();
    assert_eq!(page.item_count, 0);
    assert_eq!(page.page_number, 1);
    assert_eq!(page.page_count, 0);
    assert!(page.data.is_empty());
    assert!(!empty_service.exists(&Criteria::empty()).await.unwrap());
    assert_eq!(empty_service.count().await.unwrap(), 0);
}
