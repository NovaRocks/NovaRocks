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

use arrow::{
    array::{Array, StringViewArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_coordinator::test_encoding;
use novarocks_physical_plan as p;
use novarocks_plan_codec::physical_package_v2::{PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits};
use novarocks_scalar_types::{FunctionValueType, SemanticParameters, ValueTypeStorageLifetime};
use novarocks_sql::compiler::SqlCompileControl;
use prost::Message;
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

#[test]
fn mv_write_preserves_session_node_limit_through_worker_decode() {
    for expected in [None, Some(7), Some(0), Some(i64::MAX)] {
        for _ in 0..2 {
            let wire = test_encoding::mv_write_options_for_test(expected);
            let backend = novarocks_worker_execution::query_options::decode_query_options(&wire);
            assert_eq!(backend.query_memory_limit_per_node_bytes, expected);
        }
    }
}

fn receive_and_run(
    bytes: &[u8],
    control: &SqlCompileControl,
) -> Vec<novarocks_execution::exec::chunk::Chunk> {
    use novarocks_execution::runtime::{
        execution_runtime::{ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig},
        function_set::ExecutionFunctionSetBuilder,
        layout_probe::LayoutProbe,
        query_memory::QueryMemoryBinding,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use novarocks_worker_execution::worker_task_execution::*;
    let manager =
        Arc::new(LocalMemoryManager::for_worker(512 << 20, 128 << 20, 256 << 20).unwrap());
    let execution =
        QueryExecutionId::new(QueryId::new(53, 65536), AttemptId::new(1).unwrap()).unwrap();
    let query = manager
        .open_query(ExternalRef::new(53, 65536), None)
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding = QueryMemoryBinding::for_worker_context(execution, &manager, scope).unwrap();
    let task = novarocks_execution_types::TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let original = node_test_support::RpcNodePreparation::new(task);
    let loan = original.loan();
    let mut type_journal = TypeMaterializationJournal::default();
    let mut project_journal = ProjectMetadataJournal::default();
    let mut type_host = TypeMaterializationHost::new(&loan, &mut type_journal);
    let mut project_host = ProjectMetadataHost::new(&loan, &mut project_journal);
    let model =
        novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel::try_new(control)
            .unwrap();
    let connectors =
        novarocks_connector_api::PureConnectorProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            control,
        )
        .unwrap();
    let compiler = CompiledPackageInterpreter::new(
        model,
        PackageDecodeLimits::FROZEN,
        novarocks_functions::testkit::installed_bundles(&[
            &novarocks_functions::testkit::TextIdentity,
        ]),
        Arc::new(connectors),
    );
    let tracker = LayoutProbe::new("system snapshot component");
    tracker.reject_above(256 << 20);
    let received = binding
        .run_attributed(|| {
            compile_rpc_package_with_metadata_hosts_for_test(
                &compiler,
                bytes,
                CompiledTaskOptions {
                    pipeline_dop: NonZeroUsize::MIN,
                },
                control,
                &mut type_host,
                &mut project_host,
            )
            .unwrap()
        })
        .unwrap();
    binding.check_publication().unwrap();
    let mut builder = ExecutionFunctionSetBuilder::new();
    novarocks_functions::FunctionBundleContributor::contribute(
        &novarocks_functions::testkit::TextIdentity,
        builder.catalog_builder_mut(),
    )
    .unwrap();
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                driver_time_slice:
                    novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 1 << 20,
                partitioning_buffer_bytes: novarocks_execution::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                operator_buffer_chunks: 1,
                local_exchange_buffer_mem_limit_per_driver: 1 << 20,
                local_exchange_max_buffered_rows: 4096,
                runtime_filter_scan_wait_time_ms_override: None,
                runtime_filter_wait_timeout_ms_override: None,
                sink_io_worker_threads: 1,
                sink_io_max_blocking_threads: 1,
            },
            Arc::new(builder.seal().unwrap()),
            manager,
            ExchangeFlowLimits::default(),
        )
        .unwrap(),
    );
    let chunks = novarocks_execution::exec::pipeline::executor::run_compiled_component_for_test(
        Arc::new(received.into_local_program_for_test()),
        runtime.clone(),
    )
    .unwrap();
    runtime.shutdown_driver_execution().unwrap();
    runtime.shutdown_sink_io().unwrap();
    // Retain the original preparation loan through real driver and sink shutdown.
    drop(loan);
    drop(original);
    chunks
}

fn round_trip(rows: usize, padding_bytes: usize) {
    let control = SqlCompileControl::unbounded();
    let node = p::NodeId::new(0);
    let mut builder = p::FragmentBuilder::new(p::FragmentId::new(1));
    let ty = FunctionValueType::new(DataType::Utf8View, false);
    let value = builder
        .add_value(
            ty.clone(),
            p::ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let field = Arc::new(Field::new("table_name", DataType::Utf8View, false));
    let schema = Arc::new(Schema::new(vec![field.clone()]));
    let (_, names) = test_encoding::listing_for_test(rows, padding_bytes);
    let batch_rows = novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY
        .max_rows
        .get() as usize;
    let source_batches = names
        .chunks(batch_rows)
        .map(|entries| {
            let column = StringViewArray::from_iter_values(entries.iter().map(String::as_str));
            RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap()
        })
        .collect::<Vec<_>>();
    let sizes = source_batches
        .iter()
        .map(RecordBatch::num_rows)
        .collect::<Vec<_>>();
    builder
        .add_system_relation(
            node,
            Box::from([value]),
            Arc::from([field]),
            p::SystemRelationData::Batches {
                batches: Arc::from(source_batches.clone()),
                storage: ValueTypeStorageLifetime::pure(),
            },
        )
        .unwrap();
    let fragment = builder
        .finish_definition(
            node,
            p::FragmentSink::Result,
            p::PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            p::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let pruning = p::FrozenFragmentPruning::try_new(fragment.id(), vec![], &control).unwrap();
    let result = p::ResultPort {
        fragment: fragment.id(),
        output: fragment.nodes()[&node].output.clone(),
        fields: Box::from([p::ResultField {
            domain: p::ResultValueDomain::from_logical_type(ty.logical_type()),
            name: "table_name".into(),
            alias: None,
            value,
            ty,
        }]),
    };
    let package = p::FragmentPackage::try_new(
        p::FragmentPackageInput {
            version: p::PlanVersionId::try_new([0x72; 16]).unwrap(),
            fragment,
            pruning,
            constants: p::ConstantPools::empty(),
            cuts: p::FragmentCuts::default(),
            result: Some(result),
            parameters: SemanticParameters::default(),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            annotations: Box::default(),
            layouts: Default::default(),
        },
        novarocks_plan_codec::physical_package_v2::PACKAGE_ADMISSION_FIXTURE,
        &control,
    )
    .unwrap();

    let carrier = novarocks_coordinator::CompiledPackageCarrier::new(
        PACKAGE_ADMISSION_FIXTURE.plan_limits,
        Arc::new(
            novarocks_plan_codec::resource_preflight_v2::FragmentDecodeResourceModel::try_new(
                &control,
            )
            .unwrap(),
        ),
        PackageDecodeLimits::FROZEN.wire,
    );
    let artifact = test_encoding::freeze_fragment_for_test(&package, &carrier, &control);
    let envelope = novarocks_proto::novarocks::FrozenFragment::decode(artifact).unwrap();
    if padding_bytes != 0 {
        assert!(envelope.package.len() > 16 << 20);
    }
    let chunks = receive_and_run(&envelope.package, &control);
    assert_eq!(
        chunks.iter().map(|chunk| chunk.len()).collect::<Vec<_>>(),
        sizes,
        "the actual compiled Source keeps every original batch"
    );
    for (chunk, original) in chunks.iter().zip(source_batches.iter()) {
        let column = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        let original = original
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(column.null_count(), 0);
        assert!(
            column.iter().eq(original.iter()),
            "the compiled cursor preserves every projected table name"
        );
    }
    drop(chunks);
}
#[test]
fn original_fe_snapshot_65536_rows_reaches_funded_receiver_and_actual_cursor() {
    round_trip(65_536, 0);
}
#[test]
fn original_fe_system_package_above_16_mib_reaches_funded_receiver_and_actual_cursor() {
    round_trip(32_768, 512);
}
