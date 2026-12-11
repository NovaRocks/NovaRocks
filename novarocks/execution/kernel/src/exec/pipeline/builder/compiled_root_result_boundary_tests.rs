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

//! RootResult boundary probes using the original checked package fixture.
use super::*;
use novarocks_failure_types::FailureProjection;

pub(crate) fn boundary_program(project: Option<bool>) -> Arc<LocalProgram> {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(57),
            &fixture_sources,
        );
    let values = super::super::family_fixture::values(
        &mut builder,
        VALUES,
        &[FunctionValueType::new(DataType::Int64, false)],
        &[vec![
            crate::exec::operators::family_fixture::constant_sources::i64(7),
        ]],
    );
    let root = if let Some(computed) = project {
        let ty = FunctionValueType::new(DataType::Int64, false);
        let kind = if computed {
            builder.constant_kind(
                &ty,
                &crate::exec::operators::family_fixture::constant_sources::i64(19),
            )
        } else {
            ExprKind::input(values[0])
        };
        let expr = builder
            .unit(PROJECT)
            .unwrap()
            .add(None, ty.clone(), kind)
            .unwrap();
        let expr = builder
            .unit(PROJECT)
            .unwrap()
            .root(expr, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
        let output = builder
            .add_value(
                ty,
                ValueOrigin::Expr {
                    node: PROJECT,
                    root: expr,
                },
            )
            .unwrap();
        builder
            .add_project(
                PROJECT,
                VALUES,
                Box::from([(expr, output)]),
                Box::from([output]),
            )
            .unwrap();
        PROJECT
    } else {
        VALUES
    };
    super::super::family_fixture::seal_no_call_units(&mut builder);
    let fragment = builder
        .finish_definition(
            root,
            FragmentSink::RootResult(Box::new(novarocks_result_types::RootOutputContract::new(
                novarocks_result_types::RootProfileId::V1,
                novarocks_result_types::FrozenRootOutput::CountOnly,
            ))),
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    compile(
        package_with_parameters(
            fragment,
            ConstantPools::empty(),
            SemanticParameters::try_new([]).unwrap(),
        ),
        1,
    )
}

#[test]
fn compiled_root_result_boundary_computes_nonidentity_project_before_validation() {
    let program = boundary_program(Some(true));
    let node = &program.graph().nodes()[program.graph().root().index()];
    assert!(matches!(
        node.kind(),
        ProgramNodeKind::Project {
            validate_final_result_input: false,
            ..
        }
    ));
    assert_eq!(int64_rows(&run(&program)), vec![vec![Some(19)]]);
}

#[test]
fn compiled_root_result_boundary_preserves_identity_project_output() {
    let program = boundary_program(Some(false));
    assert_eq!(int64_rows(&run(&program)), vec![vec![Some(7)]]);
}

#[test]
fn compiled_root_result_boundary_covers_nonproject_values_root() {
    let program = boundary_program(None);
    assert!(matches!(
        program.graph().nodes()[program.graph().root().index()].kind(),
        ProgramNodeKind::Values { .. }
    ));
    assert_eq!(int64_rows(&run(&program)), vec![vec![Some(7)]]);
}

#[test]
fn final_project_retires_unreferenced_dictionary_body_before_root_admission() {
    use crate::exec::{
        chunk::{
            Chunk, ChunkConstructionFailure, ChunkSlotSchema, RootArrayStorageError,
            RootArrayStorageLimits, borrowed_root_chunk_storage,
        },
        pipeline::{
            input::RawInput,
            step::{InputResult, NextStep},
        },
    };
    use crate::runtime::{mem_tracker::MemTracker, runtime_state::RuntimeState};
    use arrow::{
        array::{Array, ArrayRef, DictionaryArray, Int32Array, StringArray, StringViewArray},
        buffer::{MutableBuffer, OffsetBuffer},
        datatypes::Field,
    };
    use novarocks_result_types::{FrozenRootOutput, RootOutputContract, RootProfileId};
    use novarocks_scalar_types::ValueTypeStorageLifetime;

    let root_limit = novarocks_execution_types::result_support::ResultSupportGeometry::V1
        .root_original_input_backing_capacity_bytes as usize;
    let limits = RootArrayStorageLimits {
        bytes: root_limit,
        nodes: 32,
        depth: 8,
    };
    let splittable = root_limit / 2 + 4096;
    let oversized = root_limit + 1024;
    let offsets = [
        0,
        4,
        4 + splittable,
        4 + 2 * splittable,
        4 + 2 * splittable + oversized,
    ];
    let mut payload = MutableBuffer::from_len_zeroed(offsets[4]);
    payload[..4].copy_from_slice(b"rome");
    payload[offsets[1]] = b'L';
    payload[offsets[2]] = b'R';
    let values: ArrayRef = Arc::new(StringArray::new(
        OffsetBuffer::new(
            offsets
                .map(|offset| i32::try_from(offset).unwrap())
                .to_vec()
                .into(),
        ),
        payload.into(),
        None,
    ));
    for mixed in [false, true] {
        let storage = ValueTypeStorageLifetime::pure();
        let ty = FunctionValueType::new(DataType::Utf8View, true);
        let count = if mixed { 2 } else { 1 };
        let make_schema = |first: Option<&DataType>| {
            Arc::new(
                ChunkSchema::try_new_typed(
                    (0..count)
                        .map(|index| {
                            let carrier = if index == 0 {
                                first.unwrap_or(ty.data_type())
                            } else {
                                ty.data_type()
                            };
                            ChunkSlotSchema::try_new_typed(
                                novarocks_local_program::SlotId::new(index as u32 + 1),
                                Arc::new(Field::new(
                                    format!("column_{index}"),
                                    carrier.clone(),
                                    true,
                                )),
                                ty.typed_binding().clone(),
                                None,
                                storage.clone(),
                            )
                            .unwrap()
                        })
                        .collect(),
                    storage.clone(),
                )
                .unwrap(),
            )
        };
        let fixture = Chunk::try_new_typed_with_columns_observed::<ChunkConstructionFailure, _>(
            make_schema(None),
            (0..count)
                .map(|_| Arc::new(StringViewArray::from(vec!["seed"])) as ArrayRef)
                .collect(),
            1,
            |_| Ok(()),
        )
        .unwrap();
        let program = super::super::family_fixture::values_chunk_program(
            &fixture,
            FragmentSink::RootResult(Box::new(RootOutputContract::new(
                RootProfileId::V1,
                FrozenRootOutput::CountOnly,
            ))),
        );
        let error = Arc::new(RuntimeErrorState::default());
        let factory = CompiledProjectProcessorFactory::try_new_final_result_boundary(
            program.clone(),
            error.clone(),
        )
        .unwrap();
        let mut boundary = factory.create(1, 0);
        let tracker = MemTracker::new_root("root dictionary prefix fixture");
        tracker.install_limit_once(384 * 1024 * 1024).unwrap();
        boundary.set_construction_factory(
            super::super::aggregate_fixture::runtime_construction_factory(tracker, error),
        );
        boundary.prepare().unwrap();
        let output_schema = boundary.prepared_schema_for_test().unwrap();
        let state = RuntimeState::default();

        let input = |keys: &[i32]| {
            let dictionary = Arc::new(
                DictionaryArray::try_new(Int32Array::from(keys.to_vec()), values.clone()).unwrap(),
            );
            let source = &output_schema.slots()[0];
            let encoded = ChunkSlotSchema::try_new_typed(
                source.slot_id(),
                Arc::new(Field::new(
                    source.name(),
                    dictionary.data_type().clone(),
                    true,
                )),
                source.typed_binding().clone(),
                source.unique_id(),
                storage.clone(),
            )
            .unwrap();
            let mut slots = vec![encoded];
            let mut arrays: Vec<ArrayRef> = vec![dictionary];
            if mixed {
                slots.push(output_schema.slots()[1].clone());
                arrays.push(Arc::new(StringViewArray::from(vec![
                    "a view value retained beside the dictionary";
                    keys.len()
                ])));
            }
            Chunk::try_new_typed_with_columns_observed::<ChunkConstructionFailure, _>(
                Arc::new(ChunkSchema::try_new_typed(slots, storage.clone()).unwrap()),
                arrays,
                keys.len(),
                |_| Ok(()),
            )
            .unwrap()
        };
        let sparse = input(&[0]);
        assert_eq!(
            borrowed_root_chunk_storage(&sparse, limits),
            Err(RootArrayStorageError::CapacityExceeded)
        );
        assert!(matches!(
            boundary.try_push_for_test(&state, RawInput::for_test(sparse)),
            InputResult::Accepted(Ok(_))
        ));
        let result = boundary.drive_for_test(&state).unwrap().output.unwrap();
        assert!(borrowed_root_chunk_storage(&result, limits).is_ok());
        let dictionary = result.columns()[0]
            .as_any()
            .downcast_ref::<DictionaryArray<arrow::datatypes::Int32Type>>()
            .unwrap();
        let bottom = dictionary
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(bottom.len(), 1);
        assert_eq!(bottom.value(0), "rome");
        assert_eq!(bottom.values().capacity(), b"rome".len());
        if mixed {
            let view = result.columns()[1]
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(view.value(0), "a view value retained beside the dictionary");
            assert_eq!(
                view.data_buffers()
                    .iter()
                    .map(|buffer| buffer.capacity())
                    .sum::<usize>(),
                view.value(0).len(),
            );
        }
        assert!(matches!(
            boundary.try_push_for_test(&state, RawInput::for_test(input(&[1, 2]))),
            InputResult::Accepted(Ok(_))
        ));
        for (prefix, initial) in b"LR".iter().copied().enumerate() {
            let output = boundary.drive_for_test(&state).unwrap();
            assert!(matches!(
                (prefix, output.next),
                (0, NextStep::Runnable) | (1, NextStep::NeedInput)
            ));
            let chunk = output.output.unwrap();
            assert_eq!(chunk.len(), 1);
            assert!(borrowed_root_chunk_storage(&chunk, limits).is_ok());
            let dictionary = chunk.columns()[0]
                .as_any()
                .downcast_ref::<DictionaryArray<arrow::datatypes::Int32Type>>()
                .unwrap();
            let value = dictionary
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0);
            assert_eq!(value.len(), splittable);
            assert_eq!(value.as_bytes()[0], initial);
        }
        assert!(matches!(
            boundary.try_push_for_test(&state, RawInput::for_test(input(&[3]))),
            InputResult::Accepted(Ok(_))
        ));
        let Err(failure) = boundary.drive_for_test(&state) else {
            panic!("a single genuinely oversized Root row was admitted");
        };
        assert_eq!(
            failure.failure_fact().reason(),
            crate::runtime::task::ExecutionReason::RootStorageByteBound.reason()
        );
    }
}

use crate::exec::chunk::{ChunkSchema, ChunkSchemaRef};
use crate::exec::operators::compiled_expression::CompiledProjectProcessorFactory;
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::runtime::preparation_metadata::{CompiledSchemaPreparationScope, CompiledSchemaSite};
use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::{ExecutionFailureCause, ExecutionResult};
use novarocks_local_program::{ProgramNodeId, StaticLayout};

struct RecordingSchemaScope {
    program: Arc<LocalProgram>,
    expected: CompiledSchemaSite,
    refuse: bool,
    calls: usize,
    bodies: usize,
    output: Option<ChunkSchemaRef>,
}
impl CompiledSchemaPreparationScope for RecordingSchemaScope {
    fn prepare(
        &mut self,
        program: &Arc<LocalProgram>,
        site: CompiledSchemaSite,
        layout: &StaticLayout,
        body: &mut dyn FnMut() -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        self.calls += 1;
        assert!(Arc::ptr_eq(program, &self.program));
        assert_eq!(site, self.expected);
        let node = match site {
            CompiledSchemaSite::Project(node) | CompiledSchemaSite::AnalyticOutput(node) => node,
            CompiledSchemaSite::FinalResult => program.graph().root(),
        };
        assert!(std::ptr::eq(
            layout,
            program.graph().nodes()[node.index()].output_layout(),
        ));
        if self.refuse {
            return Err(novarocks_functions::KernelFailure::ResourceExhausted.into());
        }
        self.bodies += 1;
        body()
    }
}

fn schema_scope(program: &Arc<LocalProgram>, site: CompiledSchemaSite) -> RecordingSchemaScope {
    RecordingSchemaScope {
        program: Arc::clone(program),
        expected: site,
        refuse: false,
        calls: 0,
        bodies: 0,
        output: None,
    }
}

fn hosted_project_factory(
    program: Arc<LocalProgram>,
    node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
    host: &mut RecordingSchemaScope,
) -> ExecutionResult<Box<dyn crate::exec::pipeline::operator::Operator>> {
    let factory = CompiledProjectProcessorFactory::try_new(program, node, error)?;
    prepare_project(factory, host)
}
fn hosted_final_factory(
    program: Arc<LocalProgram>,
    error: Arc<RuntimeErrorState>,
    host: &mut RecordingSchemaScope,
) -> ExecutionResult<Box<dyn crate::exec::pipeline::operator::Operator>> {
    let factory = CompiledProjectProcessorFactory::try_new_final_result_boundary(program, error)?;
    prepare_project(factory, host)
}
fn prepare_project(
    factory: CompiledProjectProcessorFactory,
    host: &mut RecordingSchemaScope,
) -> ExecutionResult<Box<dyn crate::exec::pipeline::operator::Operator>> {
    let mut operator = factory.create(1, 0);
    let tracker =
        crate::runtime::mem_tracker::MemTracker::new_root("Project schema observer fixture");
    tracker.install_limit_once(64 * 1024 * 1024).unwrap();
    operator.set_construction_factory(
        super::super::aggregate_fixture::runtime_construction_factory(
            tracker,
            Arc::new(RuntimeErrorState::default()),
        ),
    );
    crate::runtime::preparation_metadata::prepare_operator_schema_for_test(
        operator.as_mut(),
        host,
    )?;
    let output = operator
        .prepared_schema_for_test()
        .expect("the real Project prepared its output");
    let node = match host.expected {
        CompiledSchemaSite::Project(node) | CompiledSchemaSite::AnalyticOutput(node) => node,
        CompiledSchemaSite::FinalResult => host.program.graph().root(),
    };
    let direct = ChunkSchema::from_compiled_layout(
        host.program.graph().nodes()[node.index()].output_layout(),
    )
    .unwrap();
    assert_eq!(output.slot_ids(), direct.slot_ids());
    assert_eq!(output.arrow_schema_ref(), direct.arrow_schema_ref());
    host.output = Some(output);
    Ok(operator)
}

#[test]
fn compiled_project_schema_scope_preserves_both_actual_factory_sites() {
    for computed in [false, true] {
        let program = boundary_program(Some(computed));
        let node = program.graph().root();
        let error = Arc::new(RuntimeErrorState::default());
        let mut host = schema_scope(&program, CompiledSchemaSite::Project(node));
        let direct = CompiledProjectProcessorFactory::try_new(
            Arc::clone(&program),
            node,
            Arc::clone(&error),
        )
        .unwrap();
        let hosted =
            hosted_project_factory(Arc::clone(&program), node, Arc::clone(&error), &mut host)
                .unwrap();
        assert_eq!(hosted.name(), direct.name());
        assert_eq!((host.calls, host.bodies), (1, 1));
        assert!(host.output.is_some());

        let mut host = schema_scope(&program, CompiledSchemaSite::FinalResult);
        let direct = CompiledProjectProcessorFactory::try_new_final_result_boundary(
            Arc::clone(&program),
            Arc::clone(&error),
        )
        .unwrap();
        let hosted = hosted_final_factory(program, error, &mut host).unwrap();
        assert_eq!(hosted.name(), direct.name());
        assert_eq!((host.calls, host.bodies), (1, 1));
    }
    // The terminal boundary may borrow a Values root. It does not claim a
    // Project constructor merely because its schema uses the same port.
    let program = boundary_program(None);
    let mut host = schema_scope(&program, CompiledSchemaSite::FinalResult);
    hosted_final_factory(program, Arc::new(RuntimeErrorState::default()), &mut host).unwrap();
    assert_eq!((host.calls, host.bodies), (1, 1));
}

#[test]
fn compiled_project_schema_scope_refusal_runs_neither_original_body() {
    let program = boundary_program(Some(true));
    for site in [
        CompiledSchemaSite::Project(program.graph().root()),
        CompiledSchemaSite::FinalResult,
    ] {
        let mut host = schema_scope(&program, site);
        host.refuse = true;
        let error = Arc::new(RuntimeErrorState::default());
        let result = match site {
            CompiledSchemaSite::Project(node) => {
                hosted_project_factory(Arc::clone(&program), node, error, &mut host)
            }
            CompiledSchemaSite::FinalResult => {
                hosted_final_factory(Arc::clone(&program), error, &mut host)
            }
            CompiledSchemaSite::AnalyticOutput(_) => {
                panic!("the Project fixture contains no Analytic schema site")
            }
        };
        let failure = result
            .err()
            .expect("the host refused before schema construction");
        assert_eq!(
            failure.cause(),
            &ExecutionFailureCause::Kernel(novarocks_functions::KernelFailure::ResourceExhausted)
        );
        assert_eq!((host.calls, host.bodies), (1, 0));
        assert!(host.output.is_none());
    }
}

#[test]
fn compiled_project_schema_scope_keeps_original_early_factory_errors() {
    let program = boundary_program(None);
    for (node, expected) in [
        (program.graph().root(), "compiled node is not a Project"),
        (
            ProgramNodeId::new(usize::MAX),
            "compiled Project node is absent",
        ),
    ] {
        let mut host = schema_scope(&program, CompiledSchemaSite::Project(node));
        let error = Arc::new(RuntimeErrorState::default());
        let direct = CompiledProjectProcessorFactory::try_new(
            Arc::clone(&program),
            node,
            Arc::clone(&error),
        )
        .err()
        .unwrap();
        let failure = hosted_project_factory(Arc::clone(&program), node, error, &mut host)
            .err()
            .unwrap();
        let ExecutionFailureCause::Domain(source) = direct.cause() else {
            panic!("the factory must preserve its binding author");
        };
        let cause = source
            .downcast_ref::<crate::exec::fragment::error::FragmentBindingError>()
            .expect("the actual program binding source");
        let expected_kind = if node == program.graph().root() {
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment
        } else {
            crate::exec::fragment::error::FragmentBindingErrorKind::MissingAssignment
        };
        assert_eq!(cause.kind(), expected_kind);
        assert_eq!(cause.detail(), expected);
        assert_eq!(
            direct.failure_fact().class(),
            novarocks_failure_types::FailureClass::Invariant
        );
        assert_eq!(failure.failure_fact(), direct.failure_fact());
        assert_eq!(failure.detail(), direct.detail());
        assert_eq!((host.calls, host.bodies), (0, 0));
    }
    let program = crate::exec::expr::fixtures::program(
        crate::exec::expr::fixtures::RandArgument::Input,
        false,
    );
    let mut host = schema_scope(&program, CompiledSchemaSite::FinalResult);
    let error = Arc::new(RuntimeErrorState::default());
    let direct = CompiledProjectProcessorFactory::try_new_final_result_boundary(
        Arc::clone(&program),
        Arc::clone(&error),
    )
    .err()
    .unwrap();
    let failure = hosted_final_factory(program, error, &mut host)
        .err()
        .unwrap();
    let ExecutionFailureCause::Domain(source) = direct.cause() else {
        panic!("the final boundary must preserve its binding author");
    };
    let cause = source
        .downcast_ref::<crate::exec::fragment::error::FragmentBindingError>()
        .unwrap();
    assert_eq!(
        cause.kind(),
        crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment
    );
    assert_eq!(
        cause.detail(),
        "final result boundary requires its actual RootResult sink"
    );
    assert_eq!(failure.failure_fact(), direct.failure_fact());
    assert_eq!(failure.detail(), direct.detail());
    assert_eq!((host.calls, host.bodies), (0, 0));
}
