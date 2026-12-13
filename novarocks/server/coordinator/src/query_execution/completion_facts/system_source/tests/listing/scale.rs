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

//! Large snapshots cross the real FE fact rounds and funded package encoder,
//! the funded receiver, LocalCompiler, and actual compiled pipeline.
//! The collector substitutes only the producer's external sink; socket delivery
//! and distributed admission remain separate integration obligations.
use super::completion::{NoExternalScans, request};
use super::*;
use arrow::{
    array::{Array, StringViewArray},
    datatypes::DataType,
};
use novarocks_plan_codec::physical_package_v2::{PACKAGE_ADMISSION_FIXTURE, PackageDecodeLimits};
use novarocks_query::{
    preparation::{FinalPlanCompletionDriver, ReadAccessSink},
    system_tables::{SystemTableRegistration, SystemTableRegistry, SystemTableScope},
};
use novarocks_scalar_types::FunctionValueType;
use novarocks_sql::{
    compiler::*,
    system_table::{SystemTableBinding, SystemTableColumn},
};
use prost::Message;
use std::collections::BTreeMap;

fn registry(entries: usize, padding: &str) -> Arc<SystemTableRegistry> {
    let columns: Arc<[SystemTableColumn]> = Arc::from([SystemTableColumn {
        name: "value".into(),
        hidden: false,
        value_type: FunctionValueType::new(DataType::Utf8, false),
    }]);
    Arc::new(
        SystemTableRegistry::try_new((0..entries).map(|index| SystemTableRegistration {
            scope: SystemTableScope::System,
            schema: "runtime".into(),
            table: format!("entry_{index:05}_{padding}"),
            columns: columns.clone(),
            key_columns: Arc::from([]),
        }))
        .unwrap(),
    )
}
fn functions() -> novarocks_functions::PureEngineFunctionCatalog {
    use novarocks_functions::*;
    let actual = novarocks_builtin_functions::build_builtin_engine_function_catalog().unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder
        .register(
            actual
                .definition("rand", FunctionKind::Scalar)
                .unwrap()
                .clone(),
        )
        .unwrap();
    builder
        .seal_pure(
            [
                "builtin.scalar/rand/()->f64;strict;legacy",
                "builtin.scalar/rand/(i8)->i8;strict;coerce",
                "builtin.scalar/rand/(i16)->i16;strict;coerce",
                "builtin.scalar/rand/(i32)->i32;strict;coerce",
                "builtin.scalar/rand/(i64)->i64;strict;coerce",
            ]
            .into_iter()
            .map(|overload| InstalledPureKernel {
                function: FunctionId::try_new("builtin.scalar/rand/v1").unwrap(),
                kind: FunctionKind::Scalar,
                implementation: PureImplementationDeclaration {
                    overload: FunctionOverloadId::try_new(overload).unwrap(),
                    implementation: PureImplementationId::try_new(
                        "builtin.scalar/rand/selected-v1",
                    )
                    .unwrap(),
                    abi: PureKernelAbi::ScalarV1,
                },
                aggregate_state_format: None,
            }),
        )
        .unwrap()
}
fn receive_and_run(
    bytes: &[u8],
    control: &SqlCompileControl,
) -> Vec<novarocks_execution::exec::chunk::Chunk> {
    use novarocks_execution::runtime::{
        execution_runtime::{ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig},
        function_set::ExecutionFunctionSetBuilder,
        mem_tracker::MemTracker,
        query_memory::QueryMemoryBinding,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
    use novarocks_native_adapter::worker_task_execution::*;
    let manager =
        Arc::new(LocalMemoryManager::for_worker(512 << 20, 128 << 20, 256 << 20).unwrap());
    let execution =
        QueryExecutionId::new(QueryId::new(53, 65536), AttemptId::new(1).unwrap()).unwrap();
    let query = manager
        .open_query(ExternalRef::new(53, 65536), None)
        .unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let binding = QueryMemoryBinding::for_worker_scope(execution, &manager, scope).unwrap();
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
    let providers =
        novarocks_connector_api::PureProviderProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            control,
        )
        .unwrap();
    let compiler = CompiledPackageInterpreter::new(
        model,
        PackageDecodeLimits::FROZEN,
        Arc::new(functions()),
        Arc::new(providers),
    );
    let tracker = MemTracker::new_root("system snapshot component");
    tracker.install_limit_once(256 << 20).unwrap();
    let received = binding
        .run_attributed(|| {
            compile_rpc_package_with_metadata_hosts_for_test(
                &compiler,
                bytes,
                CompiledTaskOptions {
                    pipeline_dop: NonZeroUsize::MIN,
                },
                tracker.clone(),
                control,
                &mut type_host,
                &mut project_host,
            )
            .unwrap()
        })
        .unwrap();
    binding.check_publication().unwrap();
    let mut builder = ExecutionFunctionSetBuilder::new();
    novarocks_builtin_functions::contribute_builtin_functions(builder.catalog_builder_mut())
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
        tracker,
    )
    .unwrap();
    runtime.shutdown_driver_execution().unwrap();
    runtime.shutdown_sink_io().unwrap();
    // Retain the original preparation loan through real driver and sink shutdown.
    drop(loan);
    drop(original);
    chunks
}
async fn round_trip(rows: usize, padding_bytes: usize) {
    let padding = "a".repeat(padding_bytes);
    let provider = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let mut config = ResultCapacityConfig::V1;
    // These explicit component grants cover the retained source, the locked
    // IPC operation's complete requests, and both coexisting prost buffers.
    // They are fixture inputs, not new product defaults or system-table caps.
    config.all_objects_bytes[0] = if padding_bytes == 0 {
        16 << 20
    } else {
        192 << 20
    };
    let standard_rows = SystemTableRegistry::try_new([])
        .unwrap()
        .declarations(&SystemTableBinding::System)
        .count();
    let mut fixture = Fixture::new_in(
        &provider,
        ResultWindowClass::Client,
        registry(rows - standard_rows, &padding),
        config,
        Duration::from_secs(30),
    )
    .await;
    let source = fixture.source();
    let cpu = source
        .scope
        .planning
        .as_ref()
        .unwrap()
        .cpu
        .as_ref()
        .unwrap()
        .clone();
    let control = source.scope.planning.as_ref().unwrap().control.clone();
    let facts = Arc::new(statement_fact_source(
        source.owners.clone(),
        source.scope.clone(),
        Arc::new(NoExternalScans),
        source.clone(),
    ));
    let driver = FinalPlanCompletionDriver::new(facts.clone());
    let taken = ReadAccessSink::new();
    let completed = tokio::time::timeout(
        Duration::from_secs(30),
        driven(
            &fixture.control,
            &mut fixture.driver,
            driver.complete(
                request(
                    "SELECT table_name FROM system.information_schema.tables",
                    SqlCompileIntent::Query,
                    control.clone(),
                ),
                source.scope.capacity.scope(),
                &taken,
                cpu.as_ref(),
            ),
        ),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert!(taken.into_taken().is_empty());
    let packages = crate::query_execution::package_freeze::extract_checked_packages(
        &completed,
        &BTreeMap::new(),
        &BTreeMap::new(),
        PACKAGE_ADMISSION_FIXTURE.plan_limits,
        &control,
    )
    .unwrap();
    let carrier = crate::query_execution::package_freeze::CompiledPackageCarrier::for_test(
        PACKAGE_ADMISSION_FIXTURE,
    );
    let mut producers = 0;
    for package in packages.values() {
        let Some(source_batches) = package
            .fragment()
            .nodes()
            .values()
            .find_map(|node| match &node.kind {
                novarocks_physical_plan::NodeKind::SystemRelation {
                    data: novarocks_physical_plan::SystemRelationData::Batches { batches, .. },
                    ..
                } => Some(batches),
                _ => None,
            })
        else {
            continue;
        };
        producers += 1;
        let sizes = source_batches
            .iter()
            .map(|batch| batch.num_rows())
            .collect::<Vec<_>>();
        assert!(sizes.len() > 1);
        assert_eq!(sizes.iter().sum::<usize>(), rows);
        let window = source.scope.capacity.window_alias();
        let before = window.retained_payload_bytes();
        let artifact =
            crate::rpc::fragment_encoder::frozen::FragmentArtifact::freeze_statement_package(
                source.scope.capacity.root_scope(),
                package,
                completed.plan().edges(),
                &carrier,
                &control,
            )
            .unwrap();
        assert_eq!(window.retained_payload_bytes(), before);
        let envelope =
            novarocks_proto::novarocks::FrozenFragment::decode(artifact.content().bytes().clone())
                .unwrap();
        if padding_bytes != 0 {
            assert!(
                envelope.package.len() > 16 << 20,
                "this real FE package crosses the retired descriptor ceiling"
            );
            assert!(
                artifact.content().bytes().len()
                    < novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
                "default RPC message geometry includes the indivisible package"
            );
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
        drop(envelope);
        drop(artifact);
    }
    assert_eq!(producers, 1);
    assert!(provider.calls().is_empty());
    drop(packages);
    drop(completed);
    drop(driver);
    drop(facts);
    drop(cpu);
    drop(source);
    fixture.finish(false).await;
}
#[tokio::test]
async fn original_fe_snapshot_65536_rows_reaches_funded_receiver_and_actual_cursor() {
    round_trip(65_536, 0).await;
}
#[tokio::test]
async fn original_fe_system_package_above_16_mib_reaches_funded_receiver_and_actual_cursor() {
    round_trip(32_768, 512).await;
}

#[tokio::test]
async fn indivisible_system_value_above_the_empty_original_window_keeps_typed_resource_refusal() {
    let provider = ListingFixture::new(FailurePoint::Views, ConnectorErrorKind::Unavailable);
    let fixture = Fixture::new(&provider, ResultWindowClass::Client).await;
    let source = fixture.source();
    let declaration = match source.owners.system_relations().declare(
        &novarocks_sql::system_table::SystemTableBinding::System,
        "metadata",
        "materialized_views",
    ) {
        novarocks_query::system_tables::SystemTableLookup::Declared(declaration) => declaration,
        _ => panic!("standard materialized-view declaration"),
    };
    source.begin_snapshot(declaration, &[9]).unwrap();
    let input = "x".repeat(9 << 20);
    let mut values = [None; 10];
    values[9] = Some(input.as_str());
    let error = source
        .stage_row(&values.map(crate::system_tables::SystemValueRef::from))
        .unwrap_err();
    let SqlCompileError::CompilationSource(cause) = sql_error(error) else {
        panic!("original resource author must survive the snapshot adapter")
    };
    assert_eq!(
        cause.failure_fact().class(),
        novarocks_failure_types::FailureClass::Resource
    );
    assert_eq!(
        input.len(),
        9 << 20,
        "the borrowed input is unchanged by refusal"
    );
    assert!(provider.calls().is_empty());
    drop(source);
    fixture.finish(false).await;
}
