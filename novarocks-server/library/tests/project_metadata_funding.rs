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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0218."
)]

//! Actual Server GLOBAL and the two original Project metadata birth scopes.
//! Isolated with --test-threads=1; explicit retirement is protocol evidence,
//! not production retirement or MEM cost acceptance.
use arrow::{
    array::{ArrayRef, StructArray, new_null_array},
    datatypes::{DataType, Field},
};
use novarocks_execution::runtime::{
    preparation_metadata::CompiledSchemaSite, query_memory::QueryMemoryBinding,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::{
    EngineFunctionCatalogBuilder, FunctionKind, InstalledPureKernel, PureEngineFunctionCatalog,
};
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    lane::{RecordRef, global_store},
};
use novarocks_native_adapter::worker_task_execution::node_test_support::RpcNodePreparation;
use novarocks_native_adapter::worker_task_execution::{
    CompiledPackageInterpreter, CompiledTaskOptions, CompiledTaskProgram,
    PreparedProjectMetadataForTest, ProjectMetadataHost, ProjectMetadataJournal,
    TypeMaterializationHost, TypeMaterializationJournal, prepare_project_metadata_for_test,
};
use novarocks_physical_plan::*;
use novarocks_plan_codec::{
    physical_package_v2::{encode_fragment_package, test_support::decode_limits},
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::*;
use prost::Message;
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn binding(bytes: u64) -> QueryMemoryBinding {
    let process_bytes = bytes;
    let manager =
        LocalMemoryManager::for_worker(process_bytes, process_bytes / 4, bytes / 2).unwrap();
    let query_id = QueryId::new(37, 5);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let query = manager.open_query(ExternalRef::new(37, 5), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    QueryMemoryBinding::for_worker_scope(execution, &manager, scope).unwrap()
}
fn interpreter() -> CompiledPackageInterpreter<std::convert::Infallible> {
    let providers =
        novarocks_connector_api::PureProviderProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            &Control,
        )
        .unwrap();
    CompiledPackageInterpreter::new(
        FragmentDecodeResourceModel::try_new(&Control).unwrap(),
        decode_limits(),
        Arc::new(functions()),
        Arc::new(providers),
    )
}
fn json() -> FunctionValueType {
    FunctionValueType::try_with_logical_type(DataType::LargeBinary, true, ValueLogicalType::Json)
        .unwrap()
}
fn nested() -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let json = json();
    let mut fields = vec![ValueField::new(
        "child_".repeat(100),
        json.value_type().clone(),
        storage.clone(),
    )];
    let mut physical = vec![Arc::new(Field::new(
        "child_".repeat(100),
        json.data_type().clone(),
        json.nullable(),
    ))];
    let leaf = FunctionValueType::new(DataType::Int64, true);
    fields.push(ValueField::new(
        "leaf",
        leaf.value_type().clone(),
        storage.clone(),
    ));
    physical.push(Arc::new(Field::new("leaf", DataType::Int64, true)));
    let value = ValueTypeRef::try_new(
        ValueKind::Struct(fields.into_boxed_slice()),
        true,
        storage.clone(),
    )
    .unwrap();
    let layout = ValueLayout::try_new(&DataType::Struct(physical.into()), storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}
// A legal zero-row Values input and a computing Project value root. No data
// calculation is necessary to exercise the original immutable metadata births.
fn source(
    ty: FunctionValueType,
    label_bytes: usize,
    outbound: Option<(EdgeId, NodeId)>,
) -> Vec<u8> {
    let values = NodeId::new(1);
    let project = NodeId::new(2);
    let mut builder = FragmentBuilder::new(FragmentId::new(57));
    let input = builder
        .add_value(
            ty.clone(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_values(values, Box::default(), Box::from([input]))
        .unwrap();
    let expression = builder
        .unit(project)
        .unwrap()
        .add(None, ty.clone(), ExprKind::input(input))
        .unwrap();
    let root = builder
        .unit(project)
        .unwrap()
        .root(expression, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let output = builder
        .add_value(
            ty.clone(),
            ValueOrigin::Expr {
                node: project,
                root,
            },
        )
        .unwrap();
    builder
        .add_project(
            project,
            values,
            Box::from([(root, output)]),
            Box::from([output]),
        )
        .unwrap();
    let ports = builder.node_ports(project).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = builder
        .take_unit_builder(project)
        .unwrap()
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(project, Arc::new(unit)).unwrap();
    let mut cuts = FragmentCuts::default();
    let sink = if let Some((edge, destination_node)) = outbound {
        let projection = CutValue {
            value: output,
            ty: ty.clone(),
        };
        cuts.outbound = Box::from([OutboundFragmentCut {
            edge,
            kind: EdgeKind::Stream,
            destination_fragment: FragmentId::new(58),
            destination_node,
            projection: Box::from([projection.clone()]),
            destination_imports: Box::from([CutImport {
                source: projection,
                destination: ValueId::new(0),
            }]),
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Singleton,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
            source_port: FragmentOutputPort::Root,
            payload: ExchangePayloadContract::Relational,
            delivery: DeliveryRequirement::DemandDriven,
        }]);
        FragmentSink::Stream { edge }
    } else {
        FragmentSink::Result
    };
    let fragment = builder
        .finish_definition(
            project,
            sink,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let result = outbound.is_none().then(|| ResultPort {
        scalar_schema: None,
        fragment: fragment.id(),
        output: fragment.nodes()[&project].output.clone(),
        fields: Box::from([ResultField {
            domain: if ty.logical_type() == ValueLogicalType::Json {
                ResultValueDomain::Json
            } else {
                ResultValueDomain::Plain
            },
            name: "r".repeat(label_bytes).into_boxed_str(),
            alias: None,
            value: output,
            ty,
        }]),
    });
    let id = fragment.id();
    let package = FragmentPackage::try_new(
        FragmentPackageInput {
            version: PlanVersionId::try_new([57; 16]).unwrap(),
            fragment,
            constants: ConstantPools::empty(),

            pruning: FrozenFragmentPruning::try_new(id, vec![], &Control).unwrap(),
            cuts,
            result,
            parameters: SemanticParameters::try_new([]).unwrap(),
            scans: BTreeMap::new(),
            writes: BTreeMap::new(),
            annotations: Box::default(),
            layouts: Default::default(),
        },
        FragmentPackageAdmission {
            plan_limits: PlanLimits::FROZEN,
            source_retained_bytes: 64 << 20,
            property_projection_limits: PropertyProofProjectionLimits {
                max_request_bytes: 16 << 20,
                max_coexisting_bytes: 256 << 20,
                max_projection_work: 16 << 20,
            },
        },
        &Control,
    )
    .unwrap();
    encode_fragment_package(&package, &Control)
        .unwrap()
        .encode_to_vec()
}
fn construction_tracker() -> Arc<novarocks_execution::runtime::mem_tracker::MemTracker> {
    let tracker = novarocks_execution::runtime::mem_tracker::MemTracker::new_root(
        "typed schema funding test",
    );
    tracker.install_limit_once(64 << 20).unwrap();
    tracker
}
fn compile(
    bytes: &[u8],
    binding: &QueryMemoryBinding,
    tracker: &Arc<novarocks_execution::runtime::mem_tracker::MemTracker>,
    preparation: &novarocks_worker::PreparationControlLoan<'_>,
    journal: &mut ProjectMetadataJournal,
) -> CompiledTaskProgram {
    let mut types = TypeMaterializationJournal::default();
    let mut type_host = TypeMaterializationHost::new(preparation, &mut types);
    let mut project_host = ProjectMetadataHost::new(preparation, journal);
    let interpreter = interpreter();
    let program = binding.run_attributed(|| {
        novarocks_native_adapter::worker_task_execution::compile_rpc_package_with_metadata_hosts_for_test(
            &interpreter,
            bytes,
            CompiledTaskOptions {
                pipeline_dop: NonZeroUsize::MIN,
            },
            Arc::clone(tracker),
            &Control,
            &mut type_host,
            &mut project_host,
        )
        .unwrap()
    }).unwrap();
    binding.check_publication().unwrap();
    program
}
fn token(value: &String) -> RecordRef {
    assert!(value.capacity() >= 512);
    // SAFETY: this isolated target links Server's sole GLOBAL wrapper. The
    // initialized tag immediately follows this live original String backing.
    unsafe { RecordRef::read_allocation_owner(value.as_ptr().add(value.capacity())) }
}
fn observed_original_facts(journal: &ProjectMetadataJournal) {
    assert!(journal.phase.is_some());
    assert!(journal.facts.is_some());
}
#[test]
fn project_original_compile_and_schema_aliases_keep_tagged_origin_to_cross_thread_last_free() {
    let _ = novarocks_server_application::memory_observation::snapshot();
    for ty in [json(), nested()] {
        let binding = binding(64 << 20);
        let tracker = construction_tracker();
        let bytes = source(ty.clone(), 512, None);
        let owner = RpcNodePreparation::new(preparation_identity(binding.execution()));
        let loan = owner.loan();
        let mut journal = ProjectMetadataJournal::default();
        let compiled = compile(&bytes, &binding, &tracker, &loan, &mut journal);
        observed_original_facts(&journal);
        let root = compiled.program().graph().root();
        let first = Arc::clone(
            &compiled.program().graph().nodes()[root.index()]
                .output_layout()
                .schema()
                .fields()[0],
        );
        let first_token = token(first.name());
        assert_eq!(
            compiled.program().graph().nodes()[root.index()]
                .output_layout()
                .value_binding_at(0),
            Some(ty.typed_binding()),
        );
        assert!(first.metadata().as_arc().is_none());
        if let DataType::Struct(children) = first.data_type() {
            for child in children {
                assert!(child.metadata().as_arc().is_none());
            }
        }
        let PreparedProjectMetadataForTest {
            program,
            factory,
            schema,
        } = prepare_project_metadata_for_test(
            compiled,
            CompiledSchemaSite::Project(root),
            &binding,
            Arc::clone(&tracker),
            &loan,
            &Control,
            &mut journal,
        )
        .unwrap();
        observed_original_facts(&journal);
        let last = Arc::clone(&schema.arrow_schema_ref().fields()[0]);
        let last_token = token(last.name());
        assert!(
            Arc::ptr_eq(&first, &last),
            "runtime shares the accurately bound immutable Field"
        );
        assert_eq!(
            first_token, last_token,
            "shared backing keeps its original funded record"
        );
        assert_eq!(first.as_ref(), last.as_ref());
        for reference in [first_token, last_token] {
            let snapshot = global_store().snapshot_ref(reference).unwrap();
            assert_eq!(reference, binding.memory_scope().unwrap().record_ref());
            assert!(snapshot.outstanding > 0 && snapshot.tagged_bytes > 0);
        }
        let array = StructArray::new(
            vec![Arc::clone(&last)].into(),
            vec![new_null_array(last.data_type(), 1) as ArrayRef],
            None,
        );
        drop(program);
        drop(factory);
        drop(schema);
        drop(array);
        drop(bytes);
        novarocks_memory::attribution::binding::flush_current();
        for reference in [first_token, last_token] {
            assert!(global_store().snapshot_ref(reference).unwrap().outstanding > 0);
        }
        let expected_origin = binding.memory_scope().unwrap().record_ref();
        let query = binding.memory_scope().unwrap().query().clone();
        let retained_bytes = query.accounted_bytes();
        assert!(retained_bytes > 0);
        assert_eq!(query.pool().residual_bytes(), 0);
        drop(binding);
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(query.pool().residual_bytes(), retained_bytes);
        for reference in [first_token, last_token] {
            let retained = global_store().snapshot_ref(reference).unwrap();
            assert!(retained.outstanding > 0 && retained.tagged_bytes > 0);
            assert_eq!(reference, expected_origin);
        }
        std::thread::spawn(move || {
            drop(first);
            assert!(
                global_store().snapshot_ref(last_token).unwrap().outstanding > 0,
                "the last independent Field alias still retains the original backing"
            );
            drop(last);
        })
        .join()
        .unwrap();
        assert_eq!(query.pool().residual_bytes(), 0);
        assert_eq!(query.pool().accounted_bytes(), 0);
        let remaining = global_store().snapshot_ref(last_token);
        assert!(
            remaining.is_none_or(|record| record.outstanding == 0 && record.tagged_bytes == 0),
            "the Task record still has live backing after the last alias: {remaining:?}"
        );
    }
}
#[test]
fn native_install_refuses_retained_projection_metadata_at_the_original_task_limit() {
    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::execution_runtime::{
        DEFAULT_DRIVER_TIME_SLICE, ExchangeFlowLimits, ExecutionRuntime, ExecutionRuntimeConfig,
    };
    use novarocks_execution::runtime::function_set::ExecutionFunctionSetBuilder;
    use novarocks_execution_types::task_execution::descriptor::{
        DataStreamPartitionType, ExchangeDestination, ExchangeEdge, ExchangeTopology,
        RuntimeEndpoint,
    };
    use novarocks_execution_types::{ExchangeEdgeId, FragmentNodeId};
    use novarocks_execution_types::{StageId, TaskId};
    use novarocks_native_adapter::worker_task_execution::observe_original_native_preparation;
    let _allocator = novarocks_server_application::memory_observation::snapshot();
    const LIMIT: u64 = 8 << 10;
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    let manager = Arc::new(LocalMemoryManager::for_worker(64 << 20, 0, LIMIT).unwrap());
    let query = manager.open_query(ExternalRef::new(37, 5), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Named("RuntimeFilter"),
        )
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(37, 5), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::for_worker_scope(execution, &manager, scope.clone()).unwrap();
    let mut runtime_functions = ExecutionFunctionSetBuilder::new();
    let actual = novarocks_functions::builtin::catalogue::builtin_engine_function_catalog();
    let rand = actual.definition("rand", FunctionKind::Scalar).unwrap();
    runtime_functions
        .catalog_builder_mut()
        .register(rand.clone())
        .unwrap();
    let runtime = Arc::new(
        ExecutionRuntime::new_worker(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                driver_time_slice: DEFAULT_DRIVER_TIME_SLICE,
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
            Arc::new(runtime_functions.seal().unwrap()),
            manager.clone(),
            ExchangeFlowLimits::default(),
        )
        .unwrap(),
    );
    // A stream needs no prepaid Root backing before publication. The fixture
    // stops the dormant task before it can send to this declared peer.
    let edge = ExchangeEdgeId::new(1).unwrap();
    let destination_node = FragmentNodeId::new(11);
    let destination_task = novarocks_execution_types::TaskIdentity::new(
        binding.execution(),
        StageId::new(2).unwrap(),
        TaskId::new(2).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let outbound = ExchangeEdge::try_new(
        edge,
        destination_node,
        DataStreamPartitionType::Unpartitioned,
        vec![ExchangeDestination::new(
            destination_task,
            UniqueId::new(1, 3),
            RuntimeEndpoint::new("127.0.0.1", 1).unwrap(),
            destination_node,
        )],
        0,
        std::num::NonZeroU32::MIN,
    )
    .unwrap();
    let _pump = runtime
        .node_memory()
        .attach_pool(manager.pool_handle().unwrap())
        .unwrap();
    let result = observe_original_native_preparation(
        &binding,
        manager.clone(),
        runtime.clone(),
        Arc::new(interpreter()),
        source(
            nested(),
            0,
            Some((
                EdgeId::new(edge.get()),
                NodeId::new(u32::try_from(destination_node.get()).unwrap()),
            )),
        ),
        ExchangeTopology::try_new(vec![outbound], vec![]).unwrap(),
    );
    assert!(!result.installed);
    assert!(result.program.is_none());
    use novarocks_execution_types::failure::memory_reason;
    let refusal = result
        .refusal
        .expect("the original Task preparation reported its memory limit");
    assert_eq!(refusal.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
    let bytes = refusal.resource().unwrap();
    assert_eq!(bytes.limit, Some(LIMIT));
    assert!(bytes.committed.unwrap() + bytes.requested.unwrap() > LIMIT);
    let reported = scope.check_limit().unwrap_err();
    assert_eq!(bytes.limit, Some(reported.limit_bytes));
    assert_eq!(
        bytes.committed,
        u64::try_from(reported.allocated_bytes).ok()
    );
    assert_eq!(bytes.requested, Some(reported.delta_bytes));
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
    runtime.shutdown_driver_execution().unwrap();
}

fn functions() -> PureEngineFunctionCatalog {
    let actual = novarocks_functions::builtin::catalogue::builtin_engine_function_catalog();
    let definition = actual
        .definition("rand", FunctionKind::Scalar)
        .expect("rand");
    let binding = definition.binding_declaration().expect("rand binding");
    let installed = binding.overloads().iter().map(|overload| {
        let declaration = actual
            .pure_overload_declaration_observed(
                binding.function_id(),
                definition.kind(),
                &overload.identity,
                &Control,
            )
            .expect("installed rand overload");
        InstalledPureKernel {
            function: binding.function_id().clone(),
            kind: definition.kind(),
            implementation: declaration.implementation().clone(),
            aggregate_state_format: None,
        }
    });
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition.clone()).expect("register rand");
    builder.seal_pure(installed).expect("sealed rand subset")
}

fn preparation_identity(
    execution: novarocks_execution_types::QueryExecutionId,
) -> novarocks_execution_types::TaskIdentity {
    use novarocks_execution_types::{StageId, TaskId};
    novarocks_execution_types::TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}
