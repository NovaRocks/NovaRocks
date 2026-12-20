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

//! Materialize every frozen statistics mapping at the compiled aggregate port.

use arrow::array::{Array, ArrayRef, BinaryArray, Int32Array, ListArray, MapArray, StringArray};
use arrow::datatypes::DataType;
use novarocks_execution::exec::operators::StatisticsMaterializerForTest;
use novarocks_execution::exec::pipeline::step::{NextStep, RootPending, RootStep, StepResult};
use novarocks_local_program::{LocalProgram, ProgramNodeKind, UnpivotConstant};
use novarocks_result_types::{
    FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
};
use std::sync::Arc;

fn sql_authored_statistics_program(label: &str, artifact_count: i32) -> Arc<LocalProgram> {
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::ConnectorReadBinding;
    use novarocks_connector_types::StatisticsScanColumn;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory,
        ConnectorEncodedPayload, ConnectorEnvelopeHeader, ConnectorName,
        ConnectorReadRelationPayload,
    };
    use novarocks_functions::{ConstantValidation, EngineFunctionCatalogBuilder};
    use novarocks_local_compiler::compile_fragment;
    use novarocks_physical_plan::{
        ConnectorColumnReference, ConnectorReadReference, ExactInputVersion, PipelineDopDomain,
        PlanVersionId,
    };
    use novarocks_plan_codec::physical_package_v2::{
        PackageDecodeLimits, decode_fragment_package, encode_fragment_package,
    };
    use novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel;
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};
    use novarocks_sql::{
        binding::SqlTableBindingAllocator,
        compiler::{
            ConnectorReadColumnFact, ConnectorReadFact, ConnectorReadLimitFact,
            ConnectorReadRequestBinding, ConnectorReadStaticContract, ProjectedReadProperties,
            SessionOptimizerSettings, SqlCompileControl,
        },
        planning::dml::{
            DmlFinalPlanContext, DmlFinalizedConnectorReadSet, StatisticsConnectorScan,
            build_final_statistics_connector_plan, statistics_connector_read_need,
        },
    };
    use novarocks_test_compile_to_execute::compiler_results::{
        compile_options, source_packages, validate_package,
    };
    use prost::Message;

    let control = SqlCompileControl::unbounded();
    let mut catalog = EngineFunctionCatalogBuilder::new();
    catalog
        .register(novarocks_iceberg_functions::iceberg_theta_pure_definition().unwrap())
        .unwrap();
    let theta = catalog.seal_bound().unwrap();
    let mut combined = EngineFunctionCatalogBuilder::new();
    for definition in theta.definitions() {
        combined.register(definition.clone()).unwrap();
    }
    let functions = Arc::new(
        combined
            .seal_checked_pure(theta.checked_pure_installations())
            .unwrap(),
    );
    let column =
        StatisticsScanColumn::try_new(0, "id", FunctionValueType::new(DataType::Int64, true))
            .unwrap();
    let requirements = (1..=artifact_count)
        .map(|id| {
            StatisticsRequiredAggregation::try_new(
                column.clone(),
                novarocks_iceberg_functions::ICEBERG_THETA_AGGREGATE_NAME,
                StatisticsArtifactIdentity::try_new(vec![id], label).unwrap(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let sql_binding = SqlTableBindingAllocator::new_unique()
        .unwrap()
        .allocate()
        .unwrap();
    let scan = StatisticsConnectorScan {
        binding: sql_binding,
        catalog: "iceberg".into(),
        namespace: "test".into(),
        table: "statistics".into(),
        version_ordinal: 42,
        columns: vec![column],
    };
    let need = statistics_connector_read_need(&scan).unwrap();
    let selected_catalog_name = CatalogName::parse("iceberg").unwrap();
    let connector = ConnectorName::parse("iceberg").unwrap();
    let catalog_handle = CatalogHandle::new(
        selected_catalog_name.clone(),
        CatalogVersion::from_bytes([3; 32]),
    );
    let encoded = |category| {
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(connector.clone(), catalog_handle.clone(), category),
            vec![category as u8 + 1].into(),
        )
    };
    let connector_read = ConnectorReadFact::negotiated(
        &need,
        ConnectorReadStaticContract {
            sql_binding,
            request: ConnectorReadRequestBinding::from_need(&need),
            read: ConnectorReadReference {
                binding: ConnectorReadBinding::new(catalog_handle.clone(), connector.clone()),
                input_version: ExactInputVersion::try_new([9]).unwrap(),
                relation: ConnectorReadRelationPayload::new(
                    need.relation().relation_kind(),
                    encoded(ConnectorCodecCategory::ReadTable),
                    encoded(ConnectorCodecCategory::ReadView),
                ),
            },
            metadata_kind: None,
            selection_digest: [8; 32],
            schema: Box::from([ConnectorReadColumnFact::new(
                0,
                ConnectorColumnReference {
                    column_payload: encoded(ConnectorCodecCategory::ReadColumn),
                },
                need.columns()[0].engine_type().clone(),
            )]),
            predicates: Box::default(),
            limit: ConnectorReadLimitFact::NotRequested,
            provided_properties: ProjectedReadProperties::unconstrained(),
            coverage_evidence: Box::default(),
        },
    )
    .unwrap();
    let context = DmlFinalPlanContext::new(
        PlanVersionId::try_new([31; 16]).unwrap(),
        PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: true,
        },
        DmlFinalizedConnectorReadSet::try_new([connector_read]).unwrap(),
    );
    let source = build_final_statistics_connector_plan(
        scan,
        &requirements,
        &theta,
        Arc::clone(&functions),
        &SessionOptimizerSettings::default(),
        context,
        DecimalOverflowPolicy::OutputNull,
        ConstantValidation::INPUT_DERIVED,
        &control,
    )
    .unwrap()
    .with_root_output(RootOutputContract::new(
        RootProfileId::V1,
        FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1),
    ))
    .unwrap();
    let target = source.plan().result_port().unwrap().fragment;
    let original = source_packages(&source).remove(&target).unwrap();
    let frozen = encode_fragment_package(&original, &control)
        .unwrap()
        .encode_to_vec();
    let decode = FragmentDecodeResourceModel::try_new(&control).unwrap();
    let package =
        decode_fragment_package(&frozen, &decode, &PackageDecodeLimits::FROZEN, &control).unwrap();
    let mut options = compile_options();
    options.constants = ConstantValidation::INPUT_DERIVED;
    Arc::new(
        compile_fragment(
            validate_package(Arc::new(package)),
            &functions,
            options,
            &control,
        )
        .unwrap(),
    )
}

#[test]
fn frozen_statistics_mappings_emit_all_artifacts_past_the_old_metadata_limit() {
    let label = "x".repeat(65_520);
    let local = sql_authored_statistics_program(&label, 256);
    let root = &local.graph().nodes()[local.graph().root().index()];
    let ProgramNodeKind::Unpivot {
        input,
        value_mappings,
        ..
    } = root.kind()
    else {
        panic!("SQL-authored statistics must lower its original Unpivot arm");
    };
    assert_eq!(value_mappings.len(), 256);
    for mapping in value_mappings {
        for literal in &mapping.constants {
            if let UnpivotConstant::Utf8Map(entries) = literal {
                assert!(entries.is_empty(), "ANALYZE must use empty properties");
            }
        }
    }
    let input = local.graph().nodes()[input.index()].output_layout();
    // Isolate the materializer by supplying the original compiled final
    // aggregate port. The bound fields and constants come from the same
    // frozen package; the short body is this fixture's independent input.
    let arrays: Vec<ArrayRef> = input
        .schema()
        .fields()
        .iter()
        .map(|field| {
            assert_eq!(field.data_type(), &DataType::Binary);
            Arc::new(BinaryArray::from_iter_values([
                b"actual decoded aggregate".as_slice()
            ])) as ArrayRef
        })
        .collect();
    let mut materializer = StatisticsMaterializerForTest::try_new(local, arrays).unwrap();
    assert_eq!(
        materializer.batch_target_bytes(),
        novarocks_connector_types::MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES
    );

    let mut next_id = 1;
    let mut metadata_bytes = 0;
    let mut batches = 0;
    while next_id <= 256 {
        let permit = StatisticsMaterializerForTest::permit();
        loop {
            match materializer.drive(&permit).unwrap() {
                RootStep::Pending(RootPending::Runnable) => {}
                RootStep::Complete(StepResult {
                    output: Some(chunk),
                    ..
                }) => {
                    batches += 1;
                    let columns = chunk.record_batch().columns();
                    let ids = columns[0].as_any().downcast_ref::<ListArray>().unwrap();
                    let labels = columns[1].as_any().downcast_ref::<StringArray>().unwrap();
                    let bodies = columns[2].as_any().downcast_ref::<BinaryArray>().unwrap();
                    let properties = columns[3].as_any().downcast_ref::<MapArray>().unwrap();
                    assert_eq!(bodies.null_count(), 0);
                    for row in 0..chunk.len() {
                        let id = ids.value(row);
                        let id = id.as_any().downcast_ref::<Int32Array>().unwrap();
                        assert_eq!(id.values().as_ref(), &[next_id]);
                        assert_eq!(labels.value(row), label);
                        assert_eq!(bodies.value(row), b"actual decoded aggregate");
                        assert_eq!(properties.value_length(row), 0);
                        metadata_bytes += 24 + 4 * id.len() + labels.value(row).len();
                        next_id += 1;
                    }
                    break;
                }
                _ => panic!("frozen statistics did not reach the materializer output"),
            }
        }
    }
    assert_eq!(next_id, 257);
    assert!(batches > 1);
    assert_eq!(metadata_bytes, (16 << 20) + 3072);
    let last = StatisticsMaterializerForTest::permit();
    assert!(matches!(
        materializer.drive(&last).unwrap(),
        RootStep::Complete(StepResult {
            output: None,
            next: NextStep::Finished,
            ..
        })
    ));
}
