use ng::data::build_topic_table_spec;
use ng::model::{
    Factor, FactorIndexGroup, FactorType, MappingFactor, Parameter, Pipeline, PipelineAction,
    PipelineStage, PipelineTriggerType, PipelineUnit, Topic, TopicKind, TopicType,
};

#[test]
fn golden_model_shapes_roundtrip() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("golden/model_shapes.json")).unwrap();
    let topic: Topic = serde_json::from_value(fixture["topic"].clone()).unwrap();
    assert_eq!(serde_json::to_value(&topic).unwrap(), fixture["topic"]);
    let pipeline: Pipeline = serde_json::from_value(fixture["pipeline"].clone()).unwrap();
    assert_eq!(
        serde_json::to_value(&pipeline).unwrap(),
        fixture["pipeline"]
    );
}

#[test]
fn golden_topic_table_spec_matches_fixture() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("golden/topic_table.json")).unwrap();
    let mut order_no = Factor::new("f-1", "order-no", FactorType::Text);
    order_no.index_group = Some(FactorIndexGroup::Index1);
    let mut amount = Factor::new("f-2", "amount", FactorType::Number);
    amount.index_group = Some(FactorIndexGroup::UniqueIndex1);
    amount.precision = Some("10,2".to_string());
    let topic = Topic {
        topic_id: "topic-1".into(),
        name: "orders".to_string(),
        topic_type: TopicType::Distinct,
        kind: TopicKind::Business,
        data_source_id: Some("ds-1".into()),
        factors: vec![
            order_no,
            amount,
            Factor::new("f-3", "address", FactorType::Object),
            Factor::new("f-4", "address.city", FactorType::Text),
        ],
        ..Topic::default()
    };
    let spec = build_topic_table_spec(&topic, None).unwrap();
    assert_eq!(
        serde_json::to_value(&spec).unwrap(),
        fixture,
        "golden fixture topic_table.json"
    );
}

#[allow(dead_code)]
fn _keep_model_imports(
    _: MappingFactor,
    _: Parameter,
    _: PipelineAction,
    _: PipelineStage,
    _: PipelineUnit,
    _: PipelineTriggerType,
) {
}
