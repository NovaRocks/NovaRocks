// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Inspect statistics ownership for private auxiliary write inputs.

use super::*;
use novarocks_connector_api::connector::{
    StatisticsArtifactIdentity, StatisticsRequiredAggregation,
};
use novarocks_connector_types::StatisticsScanColumn;
use novarocks_functions::{AggregateOverloadMetadata, EngineFunctionCatalog, FunctionVisibility};

fn binary_catalog() -> EngineFunctionCatalog {
    let overload = AggregateOverloadMetadata::try_new(
        "test.binary_stat.int64.v1",
        [DataType::Int64],
        DataType::Binary,
        DataType::Binary,
        "test.binary_stat.state.v1",
    )
    .expect("overload");
    crate::functions::test_exact_aggregate_catalog(
        "binary_stat",
        FunctionVisibility::Hidden,
        [overload],
    )
}

fn requirement(field_id: i32) -> StatisticsRequiredAggregation {
    StatisticsRequiredAggregation::try_new(
        StatisticsScanColumn::try_new(
            0,
            "k",
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        )
        .expect("input"),
        "binary_stat",
        StatisticsArtifactIdentity::try_new(vec![field_id], "generic-binary").expect("identity"),
    )
    .expect("requirement")
}

fn input_columns() -> Vec<novarocks_catalog_types::schema::ColumnDef> {
    vec![novarocks_catalog_types::schema::ColumnDef {
        name: "k".into(),
        data_type: DataType::Int64,
        nullable: false,
        write_default: None,
        logical_type: Some(novarocks_catalog_types::schema::SqlType::BigInt),
    }]
}

fn input_schema() -> Schema {
    Schema::new(vec![arrow::datatypes::Field::new(
        "k",
        DataType::Int64,
        false,
    )])
}

#[test]
fn requirements_lower_to_resolved_plan_facts_and_a_nonempty_typed_tail() {
    let input_schema = input_schema();
    let required = vec![
        StatisticsRequiredAggregation::try_new(
            StatisticsScanColumn::try_new(
                0,
                "k",
                novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            )
            .expect("input"),
            "count",
            StatisticsArtifactIdentity::try_new(vec![11], "generic-binary").expect("identity"),
        )
        .expect("requirement"),
    ];
    let target = WriteTargetOrdinal::try_new(0).expect("target");
    let plan = plan_writer_statistics(
        &[WriterStatisticsTargetInput {
            target,
            input_schema: &input_schema,
            input_columns: &input_columns(),
            requirements: &required,
        }],
        &test_metadata![Aggregate].clone(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect_err("count does not produce a binary artifact body");
    assert!(plan.to_string().contains("binary Root value slot"));
}

#[test]
fn writer_auxiliary_validation_rejects_same_carrier_with_changed_state_domain() {
    let schema = input_schema();
    let required = vec![requirement(11)];
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let plan = plan_writer_statistics(
        &[WriterStatisticsTargetInput {
            target,
            input_schema: &schema,
            input_columns: &input_columns(),
            requirements: &required,
        }],
        &binary_catalog(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let original = &plan.schema().auxiliary_channels()[0];
    let changed = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
        original.data_type().clone(),
        true,
        novarocks_scalar_types::ValueLogicalType::Object,
    )
    .unwrap();
    let changed_schema = WriterMultiplexSchema::try_new(vec![
        WriterAuxiliaryChannel::try_new(original.slot_id(), original.name(), changed).unwrap(),
    ])
    .unwrap();
    let error = super::validate_plan(
        &changed_schema,
        &plan.partial_by_target,
        plan.final_plan.calls(),
        plan.final_plan.unpivot().unwrap(),
    )
    .unwrap_err();
    assert!(
        error.contains("intermediate type differs from its typed tail"),
        "{error}"
    );
}

#[test]
fn identical_multi_target_aggregates_share_one_typed_channel() {
    let schema = input_schema();
    let first = vec![requirement(11)];
    let second = vec![requirement(12)];
    let target = |value| WriteTargetOrdinal::try_new(value).expect("target");
    let plan = plan_writer_statistics(
        &[
            WriterStatisticsTargetInput {
                target: target(0),
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &first,
            },
            WriterStatisticsTargetInput {
                target: target(1),
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &second,
            },
        ],
        &binary_catalog(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("plan");
    assert_eq!(
        plan.partial_for(target(0)).expect("known target").calls()[0].input_slot_id(),
        1,
        "aggregate input is the one-based target-schema ordinal, not a child-plan column id"
    );
    assert_eq!(plan.schema().auxiliary_channels().len(), 1);
    assert_eq!(plan.final_plan().calls().len(), 1);
    assert_eq!(plan.final_plan().unpivot().unwrap().mappings().len(), 2);
    assert_eq!(
        plan.final_plan().unpivot().unwrap().max_output_bytes(),
        novarocks_connector_types::MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES
    );
    let unknown = plan
        .partial_for(target(2))
        .expect_err("unknown target must not inherit an empty partial plan");
    assert!(unknown.contains("no partial aggregate entry for target 2"));
}

#[test]
fn repeated_same_signature_within_one_target_keeps_distinct_channels() {
    let schema = input_schema();
    let requirements = vec![requirement(11), requirement(12)];
    let plan = plan_writer_statistics(
        &[WriterStatisticsTargetInput {
            target: WriteTargetOrdinal::try_new(0).expect("target"),
            input_schema: &schema,
            input_columns: &input_columns(),
            requirements: &requirements,
        }],
        &binary_catalog(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("plan");
    assert_eq!(plan.schema().auxiliary_channels().len(), 2);
    assert_eq!(plan.final_plan().calls().len(), 2);
}

#[test]
fn multi_target_width_is_the_max_occurrence_count_not_the_sum() {
    let schema = input_schema();
    let first = vec![requirement(11), requirement(12)];
    let second = vec![requirement(13)];
    let target = |value| WriteTargetOrdinal::try_new(value).expect("target");
    let plan = plan_writer_statistics(
        &[
            WriterStatisticsTargetInput {
                target: target(0),
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &first,
            },
            WriterStatisticsTargetInput {
                target: target(1),
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &second,
            },
        ],
        &binary_catalog(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect("plan");
    assert_eq!(plan.schema().auxiliary_channels().len(), 2);
    assert_eq!(plan.final_plan().calls().len(), 2);
    let unpivot = plan.final_plan().unpivot().expect("unpivot");
    let target_zero_first = unpivot
        .mappings()
        .iter()
        .find(|mapping| mapping.target() == target(0))
        .expect("target zero occurrence zero");
    let target_one_first = unpivot
        .mappings()
        .iter()
        .find(|mapping| mapping.target() == target(1))
        .expect("target one occurrence zero");
    assert_eq!(
        target_zero_first.input_value_slot_id(),
        target_one_first.input_value_slot_id()
    );
}

#[test]
fn target_order_is_part_of_the_canonical_plan_contract() {
    let schema = input_schema();
    let first = vec![requirement(11)];
    let second = vec![requirement(12)];
    let target = |value| WriteTargetOrdinal::try_new(value).expect("target");
    let error = plan_writer_statistics(
        &[
            WriterStatisticsTargetInput {
                target: target(1),
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &second,
            },
            WriterStatisticsTargetInput {
                target: target(0),
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &first,
            },
        ],
        &binary_catalog(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .expect_err("unordered targets");
    assert!(error.to_string().contains("strictly ascending"));
}

#[test]
fn writer_statistics_partial_and_final_keep_the_authored_statement_policy() {
    use novarocks_scalar_types::DecimalOverflowPolicy::{OutputNull, ReportError};

    let schema = input_schema();
    let requirements = vec![requirement(11)];
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let mut authored = Vec::new();
    for policy in [OutputNull, ReportError] {
        let plan = plan_writer_statistics(
            &[WriterStatisticsTargetInput {
                target,
                input_schema: &schema,
                input_columns: &input_columns(),
                requirements: &requirements,
            }],
            &binary_catalog(),
            policy,
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let partial = plan.partial_for(target).unwrap();
        let partial = &partial.calls()[0];
        let final_call = &plan.final_plan().calls()[0];
        assert_eq!(partial.source.binding().decimal_overflow_policy(), policy);
        assert_eq!(
            final_call.source.binding().decimal_overflow_policy(),
            policy
        );
        assert!(std::ptr::eq(partial.resolved(), final_call.resolved()));
        assert_eq!(
            partial.intermediate_slot_id(),
            final_call.intermediate_input_slot_id()
        );
        authored.push(final_call.source.binding().clone());
    }
    assert_eq!(authored[0].resolved(), authored[1].resolved());
    assert_ne!(authored[0], authored[1]);
}
