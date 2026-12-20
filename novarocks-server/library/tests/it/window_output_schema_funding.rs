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

//! Actual original Analytic constructor under Server's sole GLOBAL allocator.
//! Live schema aliases survive the last original Task memory context.
use arrow::datatypes::{DataType, Field};
use novarocks_execution::{
    runtime::function_set::ExecutionFunctionSetBuilder,
    runtime::{preparation_metadata::CompiledSchemaSite, query_memory::QueryMemoryBinding},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_expression_types::{BoundFunction, LegacyBindingMetadata, PhysicalCallRequest};
use novarocks_functions::{
    CallArgumentUses, CallEffectInput, EngineFunctionCatalogBuilder, FunctionBindingRequest,
    FunctionKind, FunctionResultType, InstalledPureKernel, PureCallPreparation,
    PureEngineFunctionCatalog, ScopedRelationalEffects, WindowCallOptions,
};
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    lane::{RecordRef, global_store},
};
use novarocks_physical_plan::*;
use novarocks_plan_codec::{
    physical_package_v2::{encode_fragment_package, testkit::decode_limits},
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::*;
use novarocks_worker_execution::worker_task_execution::node_test_support::RpcNodePreparation;
use novarocks_worker_execution::worker_task_execution::{
    CompiledPackageInterpreter, CompiledTaskOptions, CompiledTaskProgram,
    PreparedWindowMetadataForTest, ProjectMetadataHost, ProjectMetadataJournal,
    TypeMaterializationHost, TypeMaterializationJournal, prepare_window_metadata_for_test,
    prepare_window_metadata_graph_for_test,
};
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
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    QueryMemoryBinding::for_worker_context(execution, &manager, scope).unwrap()
}

fn functions() -> PureEngineFunctionCatalog {
    let actual = novarocks_builtin_functions::builtin_engine_function_catalog();
    let definition = actual
        .definition("row_number", FunctionKind::Window)
        .unwrap();
    let declaration = definition.binding_declaration().unwrap();
    let installed = declaration
        .overloads()
        .iter()
        .map(|overload| {
            let record = actual
                .pure_overload_declaration_observed(
                    declaration.function_id(),
                    declaration.kind(),
                    &overload.identity,
                    &Control,
                )
                .unwrap();
            InstalledPureKernel {
                function: declaration.function_id().clone(),
                kind: declaration.kind(),
                implementation: record.implementation().clone(),
                aggregate_state_format: None,
            }
        })
        .collect::<Vec<_>>();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition.clone()).unwrap();
    builder.seal_pure(installed).unwrap()
}
fn interpreter() -> CompiledPackageInterpreter<std::convert::Infallible> {
    let connectors =
        novarocks_connector_api::PureConnectorProgramCatalog::<std::convert::Infallible>::try_new(
            &[],
            vec![],
            &Control,
        )
        .unwrap();
    CompiledPackageInterpreter::new(
        FragmentDecodeResourceModel::try_new(&Control).unwrap(),
        decode_limits(),
        Arc::new(functions()),
        Arc::new(connectors),
    )
}
fn bigint() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, true)
}
fn nested() -> FunctionValueType {
    let storage = ValueTypeStorageLifetime::pure();
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let fields = vec![ValueField::new(
        "child_".repeat(100),
        json.value_type().clone(),
        storage.clone(),
    )];
    let physical = vec![Arc::new(Field::new(
        "child_".repeat(100),
        json.data_type().clone(),
        json.nullable(),
    ))];
    let value = ValueTypeRef::try_new(
        ValueKind::Struct(fields.into_boxed_slice()),
        true,
        storage.clone(),
    )
    .unwrap();
    let layout = ValueLayout::try_new(&DataType::Struct(physical.into()), storage).unwrap();
    FunctionValueType::try_from_value(value, layout).unwrap()
}
// A legal public builtin binding and a complete original Window result port.
// The root labels are authored before encoding, never patched after compilation.
fn source(input_type: FunctionValueType, label_bytes: usize) -> Vec<u8> {
    let catalog = functions();
    let request = FunctionBindingRequest {
        arguments: &[],
        logical_argument_count: 0,
        expected_result_type: None,
    };
    let bound = catalog
        .metadata()
        .resolve_bound_user("row_number", FunctionKind::Window, request, &Control)
        .unwrap();
    let selection = Arc::new(bound.selected.clone());
    let FunctionResultType::Scalar(result_type) = &selection.result_type else {
        panic!("window scalar result")
    };
    let mut function = BoundFunction::from_exact_signature(
        bound.function_id.clone(),
        selection.overload.clone(),
        FunctionKind::Window,
        selection.argument_types.clone(),
        result_type.clone(),
    );
    function.legacy_metadata = Some(LegacyBindingMetadata {
        volatility: bound.semantics.volatility,
        argument_evaluation: bound.semantics.argument_evaluation,
        failure_behavior: bound.semantics.failure_behavior,
        intrinsic_row_error: bound.semantics.intrinsic_row_error,
        semantic_parameters: Box::default(),
    });
    let values = NodeId::new(1);
    let window = NodeId::new(2);
    let mut builder = FragmentBuilder::new(FragmentId::new(374));
    let input = builder
        .add_value(
            input_type.clone(),
            ValueOrigin::NodeOutput {
                node: values,
                output_ordinal: 0,
            },
        )
        .unwrap();
    builder
        .add_values(values, Box::default(), Box::from([input]))
        .unwrap();
    let output = builder
        .add_value(
            result_type.clone(),
            ValueOrigin::NodeOutput {
                node: window,
                output_ordinal: 1,
            },
        )
        .unwrap();
    builder
        .add_row_widening(
            window,
            values,
            Box::from([input, output]),
            NodeKind::Window(WindowSpec {
                partition_by: Box::default(),
                order_by: Box::default(),
                calls: Box::from([WindowCallSpec {
                    binding: function,
                    distinct: false,
                    arguments: Box::default(),
                    order_by: Box::default(),
                    frame: None,
                    ignore_nulls: false,
                    aggregate_binding: None,
                    output,
                }]),
            }),
        )
        .unwrap();
    let site = PhysicalCallSite::Window {
        node: window,
        call: 0,
    };
    let fragment = builder
        .finish_structure(
            window,
            FragmentSink::RootResult(Box::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::CountOnly,
            ))),
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            PlanLimits::FROZEN,
            &Control,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap()
        .with_call_requests_observed(
            vec![(
                site,
                PhysicalCallRequest {
                    arguments: Box::default(),
                    logical_argument_count: 0,
                    expected_result_type: None,
                    json_path: None,
                },
            )],
            &Control,
        )
        .unwrap();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let context = RelationEffectContext::call(RelationCallId::new(0));
    let token = catalog
        .prepare_fresh(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&[]),
                function_id: &bound.function_id,
                kind: FunctionKind::Window,
                selected: &selection,
                request,
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            Arc::clone(&selection),
            PureCallPreparation::Window {
                arguments: ScopedRelationalEffects::pure_value(context),
                options: WindowCallOptions::try_new(None, false, &Control).unwrap(),
            },
            &Control,
        )
        .unwrap();
    let fragment = fragment
        .with_calls_observed(
            vec![FrozenPhysicalCall {
                site,
                context,
                effects: token.call_contract().effects().clone(),
                materialized_writer_input: None,
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
            }],
            &Control,
        )
        .unwrap();
    let result = ResultPort {
        fragment: fragment.id(),
        output: fragment.nodes()[&window].output.clone(),
        fields: Box::from([
            ResultField {
                domain: ResultValueDomain::Plain,
                name: "input".into(),
                alias: None,
                value: input,
                ty: input_type,
            },
            ResultField {
                domain: ResultValueDomain::Plain,
                name: "r".repeat(label_bytes).into_boxed_str(),
                alias: None,
                value: output,
                ty: result_type.clone(),
            },
        ]),
    };
    let id = fragment.id();
    let package = FragmentPackage::try_new(
        FragmentPackageInput {
            version: PlanVersionId::try_new([74; 16]).unwrap(),
            fragment,
            constants: ConstantPools::empty(),

            pruning: FrozenFragmentPruning::try_new(id, vec![], &Control).unwrap(),
            cuts: FragmentCuts::default(),
            result: Some(result),
            parameters,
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
fn construction_tracker() -> Arc<novarocks_execution::runtime::layout_probe::LayoutProbe> {
    let tracker =
        novarocks_execution::runtime::layout_probe::LayoutProbe::new("typed schema funding test");
    tracker.reject_above(64 << 20);
    tracker
}
fn compile(
    bytes: &[u8],
    binding: &QueryMemoryBinding,
    preparation: &novarocks_worker::PreparationControlLoan<'_>,
    journal: &mut ProjectMetadataJournal,
) -> CompiledTaskProgram {
    let mut types = TypeMaterializationJournal::default();
    let mut type_host = TypeMaterializationHost::new(preparation, &mut types);
    let mut project_host = ProjectMetadataHost::new(preparation, journal);
    let program = binding.run_attributed(|| {
        novarocks_worker_execution::worker_task_execution::compile_rpc_package_with_metadata_hosts_for_test(
            &interpreter(),
            bytes,
            CompiledTaskOptions {
                pipeline_dop: NonZeroUsize::MIN,
            },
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
    // SAFETY: this target links Server's sole GLOBAL wrapper. The
    // initialized tag immediately follows this live original String backing.
    unsafe { RecordRef::read_allocation_owner(value.as_ptr().add(value.capacity())) }
}
fn observed_original_facts(journal: &ProjectMetadataJournal) {
    assert!(journal.phase.is_some());
    assert!(journal.facts.is_some());
}

#[test]
fn analytic_original_schema_independent_aliases_keep_query_origin_to_last_free() {
    let _ = novarocks_server_application::memory_observation::snapshot();
    for (input_type, schema_first) in [
        (bigint(), true),
        (nested(), true),
        (bigint(), false),
        (nested(), false),
    ] {
        let binding = binding(64 << 20);
        let tracker = construction_tracker();
        let bytes = source(input_type, 512);
        let owner = RpcNodePreparation::new(preparation_identity(binding.execution()));
        let loan = owner.loan();
        let mut compile_journal = ProjectMetadataJournal::default();
        let compiled = compile(&bytes, &binding, &loan, &mut compile_journal);
        let node = compiled.program().graph().root();
        assert!(matches!(
            compiled.program().graph().nodes()[node.index()].kind(),
            novarocks_local_program::ProgramNodeKind::Analytic { .. }
        ));
        let earlier = Arc::clone(
            &compiled.program().graph().nodes()[node.index()]
                .output_layout()
                .schema()
                .fields()[1],
        );
        let PreparedWindowMetadataForTest {
            program,
            factory,
            occurrence,
        } = prepare_window_metadata_for_test(
            compiled,
            node,
            &binding,
            Arc::clone(&tracker),
            &loan,
            &Control,
        )
        .unwrap();
        observed_original_facts(&occurrence.journal);
        assert_eq!(occurrence.site, CompiledSchemaSite::AnalyticOutput(node));
        let arrow = occurrence.schema.arrow_schema_ref();
        let root_field = Arc::clone(occurrence.schema.slots()[1].field_ref());
        let arrow_field = &arrow.fields()[1];
        assert_eq!(root_field.as_ref(), earlier.as_ref());
        assert_eq!(arrow_field.as_ref(), earlier.as_ref());
        assert!(Arc::ptr_eq(&root_field, &earlier));
        assert!(Arc::ptr_eq(arrow_field, &earlier));
        assert!(Arc::ptr_eq(&root_field, arrow_field));
        let first = token(root_field.name());
        let second = token(arrow_field.name());
        assert_eq!(
            first, second,
            "all aliases retain the actual funded label origin"
        );
        eprintln!(
            "WINDOW_GLOBAL scope={:?} schema_first={} slot_base={:p} slot_capacity={} arrow_base={:p} arrow_capacity={} slot_token={:?} arrow_token={:?} facts={:?}",
            binding.memory_context().record_ref(),
            schema_first,
            root_field.name().as_ptr(),
            root_field.name().capacity(),
            arrow_field.name().as_ptr(),
            arrow_field.name().capacity(),
            first,
            second,
            occurrence.journal.facts,
        );
        for reference in [first, second] {
            let snapshot = global_store().snapshot_ref(reference).unwrap();
            eprintln!("WINDOW_GLOBAL live token={reference:?} snapshot={snapshot:?}");
            assert_eq!(reference, binding.memory_context().record_ref());
            assert!(snapshot.outstanding > 0 && snapshot.tagged_bytes > 0);
        }
        if let (DataType::Struct(original), DataType::Struct(copied)) = (
            program.graph().nodes()[node.index()]
                .output_layout()
                .schema()
                .fields()[0]
                .data_type(),
            occurrence.schema.slots()[0].field_ref().data_type(),
        ) {
            assert!(
                Arc::ptr_eq(&original[0], &copied[0]),
                "shared descendants are not reconstructed or retagged"
            );
        }
        drop(program);
        drop(factory);
        drop(occurrence);
        drop(earlier);
        drop(bytes);
        let query = binding.memory_context().query().clone();
        let retained_bytes = query.accounted_bytes();
        assert!(retained_bytes > 0);
        assert_eq!(query.pool().residual_bytes(), 0);
        drop(binding);
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(query.pool().residual_bytes(), retained_bytes);
        if schema_first {
            std::thread::spawn(move || drop(arrow)).join().unwrap();
            assert!(global_store().snapshot_ref(first).unwrap().outstanding > 0);
            assert_eq!(root_field.name(), &"r".repeat(512));
            std::thread::spawn(move || drop(root_field)).join().unwrap();
        } else {
            std::thread::spawn(move || drop(root_field)).join().unwrap();
            assert!(global_store().snapshot_ref(second).unwrap().outstanding > 0);
            assert_eq!(arrow.fields()[1].name(), &"r".repeat(512));
            std::thread::spawn(move || drop(arrow)).join().unwrap();
        }
        for reference in [first, second] {
            assert!(
                global_store()
                    .snapshot_ref(reference)
                    .is_none_or(|record| record.outstanding == 0 && record.tagged_bytes == 0)
            );
        }
        assert_eq!(query.pool().residual_bytes(), 0);
        assert_eq!(query.pool().accounted_bytes(), 0);
    }
}
#[test]
fn analytic_actual_private_host_and_original_builder_capture_separate_occurrences() {
    super::run_with_process_counters(
        module_path!(),
        "analytic_actual_private_host_and_original_builder_capture_separate_occurrences",
        check_window_metadata_occurrences,
    );
}

fn check_window_metadata_occurrences() {
    let _ = novarocks_server_application::memory_observation::snapshot();
    for label_bytes in [1, 512] {
        let binding = binding(64 << 20);
        let tracker = construction_tracker();
        let bytes = source(bigint(), label_bytes);
        let owner = RpcNodePreparation::new(preparation_identity(binding.execution()));
        let loan = owner.loan();
        let mut journal = ProjectMetadataJournal::default();
        let compiled = compile(&bytes, &binding, &loan, &mut journal);
        let node = compiled.program().graph().root();
        let original_label = Arc::clone(
            &compiled.program().graph().nodes()[node.index()]
                .output_layout()
                .schema()
                .fields()[1],
        );
        let mut functions = ExecutionFunctionSetBuilder::new();
        functions
            .catalog_builder_mut()
            .register(
                novarocks_builtin_functions::builtin_engine_function_catalog()
                    .definition("row_number", FunctionKind::Window)
                    .unwrap()
                    .clone(),
            )
            .unwrap();
        let process_before =
            novarocks_server_application::memory_observation::attribution_snapshot().process;
        let output = prepare_window_metadata_graph_for_test(
            compiled,
            Arc::new(functions.seal().unwrap()),
            1,
            Some(1),
            &binding,
            Arc::clone(&tracker),
            &loan,
            &Control,
        )
        .unwrap();
        let process_after =
            novarocks_server_application::memory_observation::attribution_snapshot().process;
        if label_bytes < 512 {
            assert!(
                output.occurrences.iter().all(|o| o.schema.slots()[1]
                    .field_ref()
                    .name()
                    .capacity()
                    < 512)
            );
            assert!(
                process_after.small.allocated_total_bytes
                    > process_before.small.allocated_total_bytes
            );
            eprintln!(
                "WINDOW_GRAPH process_small_inclusive before={:?} after={:?}; this includes original graph/test scaffolding, not per-query small lifetime",
                process_before.small, process_after.small
            );
        }
        let sites = output
            .occurrences
            .iter()
            .map(|o| o.site)
            .collect::<Vec<_>>();
        assert_eq!(
            sites,
            vec![
                CompiledSchemaSite::AnalyticOutput(node),
                CompiledSchemaSite::FinalResult
            ]
        );
        for occurrence in &output.occurrences {
            eprintln!(
                "WINDOW_GRAPH scope={:?} label_bytes={} site={:?} facts={:?}",
                binding.memory_context().record_ref(),
                label_bytes,
                occurrence.site,
                occurrence.journal.facts,
            );
            observed_original_facts(&occurrence.journal);
            assert!(Arc::ptr_eq(
                occurrence.schema.slots()[1].field_ref(),
                &original_label,
            ));
            assert_eq!(
                occurrence.schema.arrow_schema_ref().fields()[1].name(),
                &"r".repeat(label_bytes)
            );
        }
        assert_ne!(
            Arc::as_ptr(&output.occurrences[0].schema),
            Arc::as_ptr(&output.occurrences[1].schema)
        );
        if label_bytes == 512 {
            let a = token(output.occurrences[0].schema.slots()[1].field_ref().name());
            let b = token(output.occurrences[1].schema.slots()[1].field_ref().name());
            assert_eq!(
                a, b,
                "distinct runtime schemas retain the original funded label"
            );
            assert_eq!(a, binding.memory_context().record_ref());
            assert_eq!(b, binding.memory_context().record_ref());
        }
        drop(output);
    }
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
