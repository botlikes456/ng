use ng_model::{
    AccumulateMode, AggregateArithmetic, Factor, FactorIndexGroup, FactorType, MappingFactor,
    Parameter, ParameterCondition, ParameterExpression, ParameterExpressionOperator,
    ParameterJoint, ParameterJointType, Pipeline, PipelineAction, PipelineStage, PipelineStageId,
    PipelineTriggerType, PipelineUnit, PipelineUnitId, Topic, TopicKind, TopicSnapshotFrequency,
    TopicSnapshotScheduler, TopicType, Value,
};

pub fn redress_factor_id(mut factor: Factor, index: usize) -> Factor {
    factor.index_group = None;
    factor.factor_id = format!("ss-{}", index + 1).into();
    factor
}

pub fn build_target_topic_factors(source_topic: &Topic) -> Vec<Factor> {
    let mut factors = source_topic
        .factors
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, factor)| redress_factor_id(factor, index))
        .collect::<Vec<_>>();
    factors.push(Factor {
        factor_id: format!("ss-{}", source_topic.factors.len() + 1).into(),
        factor_type: Some(FactorType::Text),
        name: "snapshottag".to_string(),
        label: Some("Snapshot Tag".to_string()),
        index_group: Some(FactorIndexGroup::Index1),
        precision: Some("10".to_string()),
        ..Factor::default()
    });
    factors
}

pub fn create_snapshot_target_topic(
    scheduler: &TopicSnapshotScheduler,
    source_topic: &Topic,
) -> Topic {
    Topic {
        name: scheduler.target_topic_name.clone(),
        topic_type: source_topic.topic_type,
        kind: source_topic.kind,
        data_source_id: if source_topic.kind == TopicKind::Synonym {
            None
        } else {
            source_topic.data_source_id.clone()
        },
        factors: build_target_topic_factors(source_topic),
        description: Some(format!(
            "Snapshot of [{}], never change me manually.",
            source_topic.name
        )),
        tenant_id: source_topic.tenant_id.clone(),
        version: 1,
        ..Topic::default()
    }
}

pub fn rebuild_snapshot_target_topic(target_topic: &mut Topic, source_topic: &Topic) -> Topic {
    target_topic.factors = build_target_topic_factors(source_topic);
    target_topic.clone()
}

pub fn as_snapshot_task_topic_name(source_topic: &Topic) -> String {
    format!("ss_{}", source_topic.name)
}

pub fn build_task_topic_factors(source_topic: &Topic) -> Vec<Factor> {
    let mut factors = vec![Factor {
        factor_id: "ss-0".into(),
        factor_type: Some(FactorType::Text),
        name: "originaldataid".to_string(),
        flatten: true,
        label: Some("Original Data Id".to_string()),
        precision: Some("50".to_string()),
        ..Factor::default()
    }];
    factors.extend(
        source_topic
            .factors
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, factor)| redress_factor_id(factor, index)),
    );
    let base = source_topic.factors.len();
    let extras = [
        ("status", "Status of task", FactorIndexGroup::Index1, "20"),
        (
            "snapshottag",
            "Snapshot Tag",
            FactorIndexGroup::Index2,
            "10",
        ),
        (
            "targettopicname",
            "Target topic name",
            FactorIndexGroup::Index3,
            "50",
        ),
        ("jobid", "Job Id", FactorIndexGroup::Index4, "50"),
        (
            "schedulerid",
            "Job Scheduler Id",
            FactorIndexGroup::Index5,
            "50",
        ),
    ];
    for (offset, (name, label, index_group, precision)) in extras.into_iter().enumerate() {
        factors.push(Factor {
            factor_id: format!("ss-{}", base + offset + 1).into(),
            factor_type: Some(FactorType::Text),
            name: name.to_string(),
            label: Some(label.to_string()),
            flatten: true,
            index_group: Some(index_group),
            precision: Some(precision.to_string()),
            ..Factor::default()
        });
    }
    factors
}

pub fn create_snapshot_task_topic(source_topic: &Topic) -> Topic {
    Topic {
        name: as_snapshot_task_topic_name(source_topic),
        topic_type: TopicType::Raw,
        kind: source_topic.kind,
        data_source_id: if source_topic.kind == TopicKind::Synonym {
            None
        } else {
            source_topic.data_source_id.clone()
        },
        factors: build_task_topic_factors(source_topic),
        description: Some(format!(
            "Snapshot task of [{}], never change me manually.",
            source_topic.name
        )),
        tenant_id: source_topic.tenant_id.clone(),
        version: 1,
        ..Topic::default()
    }
}

pub fn rebuild_snapshot_task_topic(task_topic: &mut Topic, source_topic: &Topic) -> Topic {
    task_topic.factors = build_task_topic_factors(source_topic);
    task_topic.clone()
}

pub fn to_mapping_factor(target_factor: &Factor) -> MappingFactor {
    MappingFactor {
        source: Some(Parameter::Constant {
            conditional: false,
            on: None,
            value: Some(format!("{{{}}}", target_factor.name)),
        }),
        arithmetic: Some(AggregateArithmetic::None),
        factor_id: target_factor.factor_id.clone(),
    }
}

pub fn build_pipeline_prerequisite(target_topic: &Topic) -> ParameterJoint {
    ParameterJoint {
        joint_type: ParameterJointType::And,
        filters: vec![ParameterCondition::Expression(ParameterExpression {
            left: Some(Parameter::constant("{targettopicname}")),
            operator: Some(ParameterExpressionOperator::Equals),
            right: Some(Parameter::constant(target_topic.name.clone())),
        })],
    }
}

pub fn build_pipeline_stages(target_topic: &Topic) -> Vec<PipelineStage> {
    vec![PipelineStage {
        stage_id: PipelineStageId::new("ss-s-1"),
        name: "Copy data to target topic".to_string(),
        units: vec![PipelineUnit {
            unit_id: PipelineUnitId::new("ss-u-1"),
            name: "Copy data to target topic".to_string(),
            actions: vec![PipelineAction::InsertRow {
                action_id: "ss-a-1".into(),
                topic_id: target_topic.topic_id.clone(),
                mapping: target_topic.factors.iter().map(to_mapping_factor).collect(),
                accumulate_mode: AccumulateMode::Standard,
            }],
            ..PipelineUnit::default()
        }],
        ..PipelineStage::default()
    }]
}

pub fn create_snapshot_pipeline(task_topic: &Topic, target_topic: &Topic) -> Pipeline {
    Pipeline {
        topic_id: task_topic.topic_id.clone(),
        name: "Snapshot catcher, never change me manually".to_string(),
        trigger_type: Some(PipelineTriggerType::InsertOrMerge),
        conditional: true,
        on: Some(build_pipeline_prerequisite(target_topic)),
        stages: build_pipeline_stages(target_topic),
        enabled: Some(true),
        validated: Some(true),
        tenant_id: task_topic.tenant_id.clone(),
        version: 1,
        ..Pipeline::default()
    }
}

pub fn rebuild_snapshot_pipeline(
    pipeline: &mut Pipeline,
    task_topic: &Topic,
    target_topic: &Topic,
) -> Pipeline {
    pipeline.topic_id = task_topic.topic_id.clone();
    pipeline.name = "Snapshot catcher, never change me manually".to_string();
    pipeline.trigger_type = Some(PipelineTriggerType::InsertOrMerge);
    pipeline.conditional = true;
    pipeline.on = Some(build_pipeline_prerequisite(target_topic));
    pipeline.stages = build_pipeline_stages(target_topic);
    pipeline.enabled = Some(true);
    pipeline.validated = Some(true);
    pipeline.clone()
}

pub fn build_snapshot_tag(
    process_date: chrono::NaiveDate,
    frequency: TopicSnapshotFrequency,
) -> String {
    use chrono::Datelike;
    match frequency {
        TopicSnapshotFrequency::Daily => format!(
            "d{:04}{:02}{:02}",
            process_date.year(),
            process_date.month(),
            process_date.day()
        ),
        TopicSnapshotFrequency::Weekly => format!(
            "w{:04}{:02}",
            process_date.year(),
            process_date
                .format("%U")
                .to_string()
                .parse::<u32>()
                .unwrap_or(0)
        ),
        TopicSnapshotFrequency::Monthly => {
            format!("m{:04}{:02}", process_date.year(), process_date.month())
        }
    }
}

fn last_day_of_month(date: chrono::NaiveDate) -> chrono::NaiveDate {
    use chrono::Datelike;
    let year = date.year();
    let month = date.month();
    let day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
    };
    chrono::NaiveDate::from_ymd_opt(year, month, day).unwrap_or(date)
}

pub fn build_variables(
    process_date: chrono::NaiveDate,
    frequency: TopicSnapshotFrequency,
) -> ng_data_kernel::PipelineVariables {
    use chrono::Datelike;
    let mut variables = ng_data_kernel::PipelineVariables::new(None, None);
    variables.put("processStartYear", Value::Int(process_date.year() as i64));
    variables.put("processStartMonth", Value::Int(process_date.month() as i64));
    variables.put("processStartDay", Value::Int(process_date.day() as i64));
    variables.put("processStartDate", Value::Date(process_date));
    let end_date = match frequency {
        TopicSnapshotFrequency::Daily => process_date,
        TopicSnapshotFrequency::Weekly => process_date
            .checked_add_signed(chrono::Duration::days(6))
            .unwrap_or(process_date),
        TopicSnapshotFrequency::Monthly => last_day_of_month(process_date),
    };
    variables.put("processEndYear", Value::Int(end_date.year() as i64));
    variables.put("processEndMonth", Value::Int(end_date.month() as i64));
    variables.put("processEndDay", Value::Int(end_date.day() as i64));
    variables.put("processEndDate", Value::Date(end_date));
    variables
}
