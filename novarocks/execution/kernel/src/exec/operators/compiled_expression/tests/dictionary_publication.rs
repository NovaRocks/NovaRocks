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

use super::super::CompiledProjectProcessorFactory;
use crate::exec::{
    chunk::{Chunk, ChunkConstructionFailure, ChunkSchema, ChunkSlotSchema},
    pipeline::{
        input::RawInput, operator::Operator,
        operator::input_construction::try_runtime_input_construction_factory,
        operator_factory::OperatorFactory, pipeline::representation_construction_profile,
        step::InputResult,
    },
};
use crate::runtime::{
    mem_tracker::MemTracker, query_memory::QueryMemoryBinding, runtime_state::RuntimeState,
};
use arrow::{
    array::{Array, ArrayRef, DictionaryArray, StringArray, StringViewArray},
    datatypes::{DataType, Field, Int32Type, Schema},
    record_batch::RecordBatch,
};
use futures::StreamExt;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_expression::{
    CompiledExprSet, ScopeLayouts,
    testkit::{
        HarnessControl, constant_policy,
        expression_text::{TextColumn, TextContext, type_expression_text},
    },
};
use novarocks_expression_types::{RootOrdinal, ValueId};
use novarocks_local_program::SlotId;
use novarocks_local_program::*;
use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, FunctionArgumentType,
    FunctionValueType, SemanticParameters, ValueTypeStorageLifetime,
};
use std::{
    collections::BTreeSet,
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
};

fn unit(text: &str, input: FunctionValueType) -> (Arc<CompiledExprSet>, FunctionValueType) {
    let functions = novarocks_functions::testkit::shared_installed_builtin_owner_catalogue();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let context = TextContext {
        functions: &functions,
        constant_policy: constant_policy(),
        decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
        parameters: &parameters,
    };
    let text = type_expression_text(
        text,
        &[TextColumn {
            name: "city".to_owned(),
            value: ValueId::new(1),
            value_type: input,
        }],
        &context,
        &HarnessControl,
    )
    .unwrap();
    let mut work =
        CompileCheckpoints::try_new(&HarnessControl, CompilePhase::LowerProgram).unwrap();
    let program = novarocks_expression::compile_expr_set_pure(
        text.unit(),
        text.environment(),
        ScopeLayouts {
            ports: std::slice::from_ref(text.layout().unwrap()),
            all_ports: None,
        },
        constant_policy(),
        &functions,
        &mut work,
    )
    .unwrap();
    let root = program.root(RootOrdinal::new(0)).unwrap();
    let FunctionArgumentType::Value(output) = &program.types()[root.definition.index()] else {
        panic!("Project output must be scalar");
    };
    let output = output.clone();
    (program, output)
}

fn layout(slot: u32, ty: &FunctionValueType) -> StaticLayout {
    StaticLayout::try_new_typed_for_compile(
        Arc::new(Schema::new(vec![ty.try_to_field("city").unwrap()])),
        Arc::from([SlotId::new(slot)]),
        vec![(ty.typed_binding().clone(), None)],
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &HarnessControl,
    )
    .unwrap()
}

fn adjacent_projects() -> Arc<LocalProgram> {
    let ty = FunctionValueType::new(DataType::Utf8View, true);
    let (first, first_type) = unit("upper(city)", ty.clone());
    let (second, second_type) = unit("city", first_type.clone());
    let units = vec![first, second];
    let source = layout(1, &ty);
    let values = StaticValues::try_new(
        RecordBatch::try_new(
            source.schema().clone(),
            vec![Arc::new(StringViewArray::from(Vec::<&str>::new()))],
        )
        .unwrap(),
        source.clone(),
    )
    .unwrap();
    let id = ProgramNodeId::new;
    let mut nodes = vec![ProgramNode::new_local(
        id(0),
        vec![DiagnosticSourceNodeId::new(1)],
        ProgramNodeKind::Values { values },
        source,
    )];
    for (index, ty) in [&first_type, &second_type].into_iter().enumerate() {
        let slot = (index + 2) as u32;
        nodes.push(ProgramNode::new_local(
            id(index + 1),
            vec![DiagnosticSourceNodeId::new(slot)],
            ProgramNodeKind::Project {
                input: id(index),
                is_subordinate: false,
                validate_final_result_input: false,
                exprs: vec![ProgramRootRef {
                    unit: ProgramUnitId::new(index),
                    root: RootOrdinal::new(0),
                }],
                expr_slot_ids: vec![SlotId::new(slot)],
                expr_slot_schemas: None,
                output_indices: None,
            },
            layout(slot, ty),
        ));
    }
    let result = nodes.last().unwrap().output_layout().clone();
    let graph = LocalProgramGraph::try_new_with_sink(
        nodes,
        id(2),
        &units,
        CompileProfile::new(
            NonZeroUsize::MIN,
            None,
            result.identity().unwrap(),
            KernelAbiVersion::CURRENT,
        ),
        BindingRequirements::try_new(vec![BindingRequirement::ResultSink { layout: result }])
            .unwrap(),
        Some(StaticSinkProgram::Result),
    )
    .unwrap();
    let channels = [ty, first_type, second_type]
        .into_iter()
        .enumerate()
        .map(|(node, ty)| {
            (
                ProgramChannelSite::Layout {
                    node: id(node),
                    role: ProgramChannelLayoutRole::NodeOutput,
                    ordinal: 0,
                },
                ty,
            )
        })
        .collect();
    let provenance = (0..=2u32)
        .map(|index| LocalOperatorProvenance {
            id: LocalOperatorId::new(index),
            lowered_nodes: Box::from([id(index as usize)]),
            sources: Box::from([DiagnosticSourceNodeId::new(index + 1)]),
            origin: LocalOperatorOrigin::Direct,
            cost_owner: LocalOperatorId::new(index),
            metrics: OperatorMetricAggregation {
                cpu_time: MetricAggregation::Sum,
                wall_time: MetricAggregation::Maximum,
                peak_retained_bytes: MetricAggregation::Maximum,
            },
        })
        .collect();
    Arc::new(
        LocalProgram::try_new(
            graph,
            units,
            vec![],
            channels,
            provenance,
            &BTreeSet::from([
                DiagnosticSourceNodeId::new(1),
                DiagnosticSourceNodeId::new(2),
                DiagnosticSourceNodeId::new(3),
            ]),
            CompiledProgramFacts::default(),
            &HarnessControl,
        )
        .unwrap(),
    )
}

fn install(program: &Arc<LocalProgram>, node: usize, state: &RuntimeState) -> Box<dyn Operator> {
    let error = Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default());
    let tracker = MemTracker::new_root("adjacent dictionary projects");
    tracker.install_limit_once(32 << 20).unwrap();
    let factory = CompiledProjectProcessorFactory::try_new(
        program.clone(),
        ProgramNodeId::new(node),
        error.clone(),
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    operator.set_mem_tracker(tracker.clone());
    operator.set_construction_factory(
        try_runtime_input_construction_factory(
            representation_construction_profile().unwrap(),
            tracker,
            error,
        )
        .unwrap(),
    );
    operator.bind_runtime_state(state).unwrap();
    operator.prepare().unwrap();
    operator
}

fn project(operator: &mut dyn Operator, state: &RuntimeState, input: Chunk) -> Chunk {
    assert!(matches!(
        operator.try_push_for_test(state, RawInput::for_test(input)),
        InputResult::Accepted(Ok(_))
    ));
    operator.drive_for_test(state).unwrap().output.unwrap()
}

#[test]
fn actual_iceberg_dictionary_flows_through_adjacent_projects() {
    use novarocks_iceberg::typed_read::reader_test_fixture::{
        FIRST_VALUE, SECOND_VALUE, open_view_scan_with_batch_size,
    };
    use novarocks_spi::connector::read_stack::ConnectorTurnControl;

    let program = adjacent_projects();
    let mut config = AuthorityConfig::new(128 << 20, 128 << 20, 0);
    config.max_accounts = 16;
    config.max_active_owners = 16;
    config.metadata_budget_bytes = 64 << 10;
    let authority = Arc::new(MemoryAuthority::new(config).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(16 << 20).unwrap())
        .unwrap();
    let identity = QueryExecutionId::new(QueryId::new(23, 24), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(identity, authority, work).unwrap();
    let state = RuntimeState::default().with_query_memory(Some(binding));
    let mut first = install(&program, 1, &state);
    let mut second = install(&program, 2, &state);

    struct File(std::path::PathBuf);
    impl Drop for File {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let file = File(std::env::temp_dir().join(format!(
        "novarocks-adjacent-projects-{}.parquet",
        uuid::Uuid::now_v7()
    )));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (mut host, turn) = ConnectorTurnControl::new();
    let mut reader = open_view_scan_with_batch_size(
        &file.0,
        runtime.handle(),
        &turn,
        true,
        NonZeroUsize::new(2).unwrap(),
    );
    let ty = FunctionValueType::new(DataType::Utf8View, true);
    struct BatchStorage;
    impl novarocks_scalar_types::ValueTypeStorageHold for BatchStorage {}
    let mut previous_bottom: Option<ArrayRef> = None;
    let mut previous_group_bottom: Option<ArrayRef> = None;
    for (round, expected) in [FIRST_VALUE; 4]
        .into_iter()
        .chain([SECOND_VALUE; 4])
        .enumerate()
    {
        host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
        let page = runtime.block_on(reader.next()).unwrap().unwrap();
        let (rows, columns) = page.into_columns().unwrap();
        let slot = ChunkSlotSchema::try_new_typed(
            SlotId::new(1),
            Arc::new(Field::new("city", columns[0].data_type().clone(), true)),
            ty.typed_binding().clone(),
            None,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let schema = Arc::new(
            ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap(),
        );
        let input_hold = Arc::new(BatchStorage);
        let weak_input_hold = Arc::downgrade(&input_hold);
        let input =
            Chunk::try_new_typed_with_columns_owned_observed::<ChunkConstructionFailure, _>(
                schema,
                columns,
                rows,
                ValueTypeStorageLifetime::held(input_hold),
                |_| Ok(()),
            )
            .unwrap();
        let output = project(first.as_mut(), &state, input);
        let first_values: ArrayRef = output.columns()[0].clone();
        let intermediate_hold = Arc::new(BatchStorage);
        let weak_intermediate_hold = Arc::downgrade(&intermediate_hold);
        let storage = output
            .source_storage_lifetime_observed::<ChunkConstructionFailure>(
                ValueTypeStorageLifetime::held(intermediate_hold),
                |_| Ok(()),
            )
            .unwrap();
        let output =
            Chunk::try_new_typed_with_columns_owned_observed::<ChunkConstructionFailure, _>(
                output.chunk_schema_ref(),
                output.columns().to_vec(),
                rows,
                storage,
                |_| Ok(()),
            )
            .unwrap();
        let output = project(second.as_mut(), &state, output);
        let expected = expected.to_uppercase();
        let actual = &output.columns()[0];
        if round % 4 == 0 {
            previous_group_bottom = previous_bottom.take();
            let plain = actual.as_any().downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(plain.value(0), expected);
            assert!(plain.is_null(1));
        } else {
            assert!(weak_input_hold.upgrade().is_none());
            assert!(weak_intermediate_hold.upgrade().is_some());
            let dictionary = actual
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            let first = first_values
                .as_any()
                .downcast_ref::<DictionaryArray<Int32Type>>()
                .unwrap();
            assert!(Arc::ptr_eq(first.values(), dictionary.values()));
            assert_eq!(first.keys().values(), dictionary.keys().values());
            assert_eq!(
                first.keys().values().as_ptr(),
                dictionary.keys().values().as_ptr()
            );
            if let Some(previous) = &previous_bottom {
                assert!(Arc::ptr_eq(previous, dictionary.values()));
            }
            if let Some(previous) = &previous_group_bottom {
                assert!(!Arc::ptr_eq(previous, dictionary.values()));
            }
            previous_bottom = Some(dictionary.values().clone());
            let values = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(values.value(0), expected);
            assert_eq!(dictionary.is_null(1), round % 2 == 0);
            drop(output);
            assert!(weak_intermediate_hold.upgrade().is_none());
        }
    }
    host.begin(std::time::Instant::now() + std::time::Duration::from_secs(3600));
    assert!(runtime.block_on(reader.next()).is_none());
    runtime.block_on(reader.close()).unwrap();

    let values = previous_bottom.unwrap();
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(arrow::array::Int32Array::from(vec![0]), values)
            .unwrap(),
    );
    let layout = first.prepared_schema_for_test().unwrap();
    let slot = &layout.slots()[0];
    let wrong = ChunkSlotSchema::try_new_typed(
        slot.slot_id(),
        Arc::new(Field::new(
            "different",
            dictionary.data_type().clone(),
            true,
        )),
        slot.typed_binding().clone(),
        None,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let malformed = Chunk::try_new_typed_with_columns_observed::<ChunkConstructionFailure, _>(
        Arc::new(
            ChunkSchema::try_new_typed(vec![wrong], ValueTypeStorageLifetime::pure()).unwrap(),
        ),
        vec![dictionary],
        1,
        |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        second.try_push_for_test(&state, RawInput::for_test(malformed)),
        InputResult::Accepted(Ok(_))
    ));
    let Err(failure) = second.drive_for_test(&state) else {
        panic!("an input with a different field was forwarded");
    };
    assert!(matches!(
        failure.cause(),
        crate::runtime::task::ExecutionFailureCause::Kernel(
            novarocks_functions::KernelFailure::InvalidProgram(_)
        )
    ));
}
