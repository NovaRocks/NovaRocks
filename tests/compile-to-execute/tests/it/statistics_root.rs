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

//! Check the compiled final statistics aggregate at its actual result boundary.
use arrow::array::{ArrayRef, BinaryArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use novarocks_execution::exec::chunk::{Chunk, ChunkSchema};
use novarocks_local_program::{LocalProgram, ProgramNodeKind};
use novarocks_result_types::{
    FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
};
use std::sync::Arc;

fn sql_authored_statistics_program(label: &str, artifact_count: i32) -> Arc<LocalProgram> {
    use crate::compiler_results::{compile_options, validate_package};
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
    use novarocks_sql_testkit::packages::source_packages;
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
        schema_id: 3,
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
        novarocks_physical_plan::PipelineDopRequest {
            requested: 1,
            domain: PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: true,
            },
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
fn final_aggregate_projects_one_body_per_manifest_ordinal() {
    let local = sql_authored_statistics_program("theta", 256);
    let root = &local.graph().nodes()[local.graph().root().index()];
    let ProgramNodeKind::Aggregate {
        functions,
        group_by,
        need_finalize,
        input_is_intermediate,
        ..
    } = root.kind()
    else {
        panic!("expected final aggregate")
    };
    assert!(group_by.is_empty() && *need_finalize && *input_is_intermediate);
    assert_eq!(functions.len(), 256);
    let layout = root.output_layout();
    assert_eq!(layout.schema().fields().len(), 256);
    let columns = (0..256u16)
        .map(|i| Arc::new(BinaryArray::from_vec(vec![i.to_le_bytes().as_slice()])) as ArrayRef)
        .collect();
    let input = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(layout.schema().clone(), columns).unwrap(),
        ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap();
    let output = crate::project_materialization::run_project(local, None, input);
    assert_eq!(output.len(), 1);
    assert_eq!(output.columns().len(), 256);
    for (i, array) in output.columns().iter().enumerate() {
        assert_eq!(
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0),
            (i as u16).to_le_bytes()
        );
    }
}
