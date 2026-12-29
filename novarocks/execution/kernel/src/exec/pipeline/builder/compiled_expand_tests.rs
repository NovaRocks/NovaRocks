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

//! Compiled row-expanding families: Repeat (grouping sets) and
//! ChangeEventExpand, each compiled by local-compiler and run through the
//! compiled pipeline. Every oracle is computed from the literal rows.

use crate::exec::pipeline::{step::NextStep, test_driver::TestDriver};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::sync::Arc;

use arrow::array::{Array, Int8Array, Int64Array};
use arrow::datatypes::{DataType, Field};
use novarocks_connector_types::ConnectorRowMutationEffect;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::ConstantPool;
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_physical_plan::{
    ChangeEventSpec, ConstantPoolId, ConstantPools, ConstantReference, FragmentId, GroupingOutput,
    NodeId, NodeKind, ValueId, ValueOrigin,
};
use novarocks_scalar_types::EvaluationDemand;
use novarocks_scalar_types::{CompilePhase, FunctionValueType};

use super::family_fixture::{
    FixtureControl, boolean, cell, compile, constant_policy, int64, int64_rows, package, run,
    values,
};
use crate::exec::chunk::Chunk;
use crate::exec::operators::compiled_change_events::ChangeEventOperatorFactory;
use crate::exec::operators::compiled_repeat::RepeatOperatorFactory;

use crate::runtime::runtime_state::RuntimeErrorState;

fn node_output(
    builder: &mut crate::exec::operators::family_fixture::constant_sources::FragmentBuilder,
    node: NodeId,
    ordinal: u32,
    ty: FunctionValueType,
) -> ValueId {
    builder
        .add_value(
            ty,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: ordinal,
            },
        )
        .unwrap()
}

// ---------------------------------------------------------------- Repeat

const REPEAT_ROWS: [(i64, i64, i64); 2] = [(1, 10, 100), (2, 20, 200)];

/// `Values(k1, k2, v) -> Repeat(ROLLUP(k1, k2)) -> Result` with outputs
/// `(k1', k2', v, GROUPING_ID(k1, k2), GROUPING(k2))`.
fn repeat_program() -> Arc<LocalProgram> {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(61),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let repeat = NodeId::new(1);
    let rows = REPEAT_ROWS
        .iter()
        .map(|(k1, k2, v)| vec![cell(Some(*k1)), cell(Some(*k2)), cell(Some(*v))])
        .collect::<Vec<_>>();
    let columns = values(
        &mut builder,
        source,
        &[int64(false), int64(false), int64(false)],
        &rows,
    );
    let (k1, k2, v) = (columns[0], columns[1], columns[2]);
    let k1_null = builder
        .add_value(
            int64(true),
            ValueOrigin::NullExtended {
                node: repeat,
                of: k1,
            },
        )
        .unwrap();
    let k2_null = builder
        .add_value(
            int64(true),
            ValueOrigin::NullExtended {
                node: repeat,
                of: k2,
            },
        )
        .unwrap();
    let grouping_id = node_output(&mut builder, repeat, 3, int64(false));
    let grouping_k2 = node_output(&mut builder, repeat, 4, int64(false));
    builder
        .add_repeat(
            repeat,
            source,
            Box::from([k1, k2]),
            Box::from([
                Box::from([k1, k2]),
                Box::from([k1]),
                Box::<[ValueId]>::default(),
            ]),
            Box::from([(k1, k1_null), (k2, k2_null)]),
            Box::from([
                GroupingOutput {
                    output: grouping_id,
                    arguments: Box::from([k1, k2]),
                },
                GroupingOutput {
                    output: grouping_k2,
                    arguments: Box::from([k2]),
                },
            ]),
            Box::from([k1_null, k2_null, v, grouping_id, grouping_k2]),
        )
        .unwrap();
    compile(package(builder, repeat, ConstantPools::empty(), 1), 1)
}

/// Each row once per grouping set; an omitted key is NULL and GROUPING bits
/// are 1 for omitted arguments, the last argument in the low bit.
fn repeat_oracle() -> Vec<Vec<Option<i64>>> {
    let sets: [&[usize]; 3] = [&[0, 1], &[0], &[]];
    let mut rows = Vec::new();
    for set in sets {
        let omitted = |key: usize| i64::from(!set.contains(&key));
        for (k1, k2, v) in REPEAT_ROWS {
            rows.push(vec![
                set.contains(&0).then_some(k1),
                set.contains(&1).then_some(k2),
                Some(v),
                Some((omitted(0) << 1) | omitted(1)),
                Some(omitted(1)),
            ]);
        }
    }
    rows
}

#[test]
fn compiled_repeat_expands_each_row_per_grouping_set_with_exact_grouping_values() {
    let program = repeat_program();
    let ProgramNodeKind::Repeat {
        repeat_times,
        grouping_list,
        ..
    } = program.graph().nodes()[1].kind()
    else {
        panic!("the compiler emits a local Repeat");
    };
    assert_eq!(*repeat_times, 3);
    assert_eq!(grouping_list, &vec![vec![0, 1, 3], vec![0, 1, 1]]);
    let chunks = run(&program);
    // The output is exactly the frozen layout: widened keys, Int64 groupings.
    let layout = program.graph().nodes()[1].output_layout();
    for chunk in &chunks {
        assert_eq!(chunk.record_batch().schema(), layout.schema().clone());
    }
    let mut rows = int64_rows(&chunks);
    let mut expected = repeat_oracle();
    rows.sort();
    expected.sort();
    assert_eq!(rows, expected);
}

#[test]
fn compiled_repeat_steps_drain_one_accepted_input_before_eos_without_replaying_sets() {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        operator_factory::OperatorFactory,
        step::{InputResult, NextStep},
    };
    use crate::runtime::runtime_state::RuntimeState;
    let program = repeat_program();
    let factory = RepeatOperatorFactory::try_new(&program, ProgramNodeId::new(1)).unwrap();
    let runtime = RuntimeState::default();
    let control = runtime.error_state();
    let tracker = LayoutProbe::new("repeat cursor steps");
    tracker.reject_above(64 * 1024 * 1024);
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        tracker,
        control.clone(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(&runtime).unwrap();
    let layout = program.graph().nodes()[0].output_layout();
    let batch = arrow::record_batch::RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(Int64Array::from(
                REPEAT_ROWS.iter().map(|row| row.0).collect::<Vec<_>>(),
            )) as arrow::array::ArrayRef,
            Arc::new(Int64Array::from(
                REPEAT_ROWS.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                REPEAT_ROWS.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let input = Chunk::try_new_with_chunk_schema(
        batch,
        crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap();
    let second = input.clone();
    let original = second.columns()[0].clone();
    let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut turn, &mut value_conversions);
    let step = operator.as_mut();
    assert!(matches!(
        step.try_push(&mut ctx, RawInput::for_test(input)),
        InputResult::Accepted(Ok(_))
    ));
    let installed = step.drive(&mut ctx).unwrap();
    assert!(installed.output.is_none());
    assert_eq!(installed.committed_rows, 2);
    let InputResult::Deferred {
        input: returned, ..
    } = step.try_push(&mut ctx, RawInput::for_test(second))
    else {
        panic!("the active repeat cursor must defer another original input");
    };
    assert!(Arc::ptr_eq(&original, &returned.original().columns()[0]));
    step.finish(&mut ctx).unwrap();
    let mut outputs = Vec::new();
    for _ in 0..3 {
        let output = step.drive(&mut ctx).unwrap();
        assert!(matches!(output.next, NextStep::Runnable));
        outputs.push(output.output.expect("one complete grouping set"));
    }
    let ended = step.drive(&mut ctx).unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::Finished));
    step.finish(&mut ctx).unwrap();
    assert!(step.drive(&mut ctx).unwrap().output.is_none());
    assert_eq!(int64_rows(&outputs), repeat_oracle());
    assert!(matches!(
        step.drive(&mut ctx).unwrap().next,
        NextStep::Finished
    ));
}

#[test]
fn compiled_repeat_factory_refuses_a_node_that_is_not_a_repeat() {
    let program = repeat_program();
    let error = match RepeatOperatorFactory::try_new(&program, ProgramNodeId::new(0)) {
        Ok(_) => panic!("a Values node is not a Repeat"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("is not a Repeat"), "{error}");
}

#[test]
fn compiled_repeat_prepare_requires_actual_creator_and_releases_schema_at_last_reference() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::exec::pipeline::operator_factory::OperatorFactory;
    use crate::runtime::task::ExecutionFailureCause;
    let program = repeat_program();
    let factory = RepeatOperatorFactory::try_new(&program, ProgramNodeId::new(1)).unwrap();
    let mut missing = factory.create(1, 0);
    assert!(matches!(
        missing.prepare().unwrap_err().cause(),
        ExecutionFailureCause::Construction(ConstructionFailure::MissingOwner)
    ));
    let tracker = LayoutProbe::new("repeat schema creator");
    tracker.reject_above(64 * 1024 * 1024);
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        Arc::new(RuntimeErrorState::default()),
    ));
    operator.prepare().unwrap();
    let layout = program.graph().nodes()[0].output_layout();
    let batch = arrow::record_batch::RecordBatch::try_new(
        layout.schema().clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])) as arrow::array::ArrayRef,
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(Int64Array::from(vec![100])),
        ],
    )
    .unwrap();
    let input = Chunk::try_new_with_chunk_schema(
        batch,
        crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap();
    let state = crate::runtime::runtime_state::RuntimeState::default();
    let mut processor = TestDriver::new(operator.as_mut(), &state);
    processor.accept_without_output(input).unwrap();
    let output = processor
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
        .unwrap();
    let schema = output.chunk_schema_ref();
    assert!(
        schema
            .slots()
            .iter()
            .all(|slot| slot.field_ref().metadata().as_arc().is_none())
    );
    drop(output);
    drop(processor);
    drop(operator);
    drop(factory);
    drop(program);
    assert!(tracker.current() > 0);
    drop(schema);
    assert_eq!(tracker.current(), 0);
}

// ------------------------------------------------------ ChangeEventExpand

const CHANGE_ROWS: [(i64, Option<i64>, Option<bool>); 4] = [
    (1, Some(10), Some(true)),
    (2, None, Some(false)),
    (3, Some(30), None),
    (4, Some(40), Some(true)),
];

/// `Values(k, v, flag) -> ChangeEventExpand -> Result` with outputs
/// `(k', v', effect)`: a Delete event for rows whose `flag` is TRUE that
/// assigns only `k'`, then an unconditional Insert event assigning both.
fn change_program() -> Arc<LocalProgram> {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(63),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let expand = NodeId::new(1);
    let rows = CHANGE_ROWS
        .iter()
        .map(|(k, v, flag)| {
            vec![
                cell(Some(*k)),
                cell(*v),
                flag.map_or(
                    crate::exec::operators::family_fixture::constant_sources::null(),
                    crate::exec::operators::family_fixture::constant_sources::boolean,
                ),
            ]
        })
        .collect::<Vec<_>>();
    let columns = values(
        &mut builder,
        source,
        &[int64(false), int64(true), boolean(true)],
        &rows,
    );
    let flag = builder
        .unit(expand)
        .unwrap()
        .add(None, boolean(true), ExprKind::input(columns[2]))
        .unwrap();
    let flag = builder
        .unit(expand)
        .unwrap()
        .root(flag, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    let delete_k = builder
        .unit(expand)
        .unwrap()
        .add(None, int64(false), ExprKind::input(columns[0]))
        .unwrap();
    let delete_k = builder
        .unit(expand)
        .unwrap()
        .root(delete_k, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let insert_k = builder
        .unit(expand)
        .unwrap()
        .add(None, int64(false), ExprKind::input(columns[0]))
        .unwrap();
    let insert_k = builder
        .unit(expand)
        .unwrap()
        .root(insert_k, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let insert_v = builder
        .unit(expand)
        .unwrap()
        .add(None, int64(true), ExprKind::input(columns[1]))
        .unwrap();
    let insert_v = builder
        .unit(expand)
        .unwrap()
        .root(insert_v, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let k_out = node_output(&mut builder, expand, 0, int64(true));
    let v_out = node_output(&mut builder, expand, 1, int64(true));
    let effect = node_output(
        &mut builder,
        expand,
        2,
        FunctionValueType::new(DataType::Int8, false),
    );
    builder
        .add_row_rewriting(
            expand,
            source,
            None,
            Box::from([k_out, v_out, effect]),
            NodeKind::ChangeEventExpand {
                events: Box::from([
                    ChangeEventSpec {
                        predicate: Some(flag),
                        effect: ConnectorRowMutationEffect::Delete,
                        assignments: Box::from([
                            novarocks_physical_plan::ChangeAssignment::exact(k_out, Some(delete_k)),
                            novarocks_physical_plan::ChangeAssignment::exact(v_out, None),
                        ]),
                    },
                    ChangeEventSpec {
                        predicate: None,
                        effect: ConnectorRowMutationEffect::Insert,
                        assignments: Box::from([
                            novarocks_physical_plan::ChangeAssignment::exact(k_out, Some(insert_k)),
                            novarocks_physical_plan::ChangeAssignment::exact(v_out, Some(insert_v)),
                        ]),
                    },
                ]),
                effect_output: effect,
            },
        )
        .unwrap();
    compile(package(builder, expand, ConstantPools::empty(), 1), 1)
}

#[test]
fn compiled_change_events_emit_selected_rows_per_event_with_exact_effects() {
    let program = change_program();
    assert!(matches!(
        program.graph().nodes()[1].kind(),
        ProgramNodeKind::ChangeEventExpand { .. }
    ));
    let chunks = run(&program);
    let mut rows = Vec::new();
    for chunk in &chunks {
        let k = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let v = chunk
            .record_batch()
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let effect = chunk
            .record_batch()
            .column(2)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        for row in 0..chunk.len() {
            rows.push((
                (!k.is_null(row)).then(|| k.value(row)),
                (!v.is_null(row)).then(|| v.value(row)),
                effect.value(row),
            ));
        }
    }
    // Events run in frozen order per input batch; each keeps input order.
    let delete = ConnectorRowMutationEffect::Delete as i8;
    let insert = ConnectorRowMutationEffect::Insert as i8;
    let mut expected = CHANGE_ROWS
        .iter()
        .filter(|(_, _, flag)| *flag == Some(true))
        .map(|(k, _, _)| (Some(*k), None, delete))
        .collect::<Vec<_>>();
    expected.extend(CHANGE_ROWS.iter().map(|(k, v, _)| (Some(*k), *v, insert)));
    assert_eq!(rows, expected);
}

#[test]
fn compiled_change_event_steps_keep_one_input_until_each_event_is_delivered() {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        operator_factory::OperatorFactory,
        step::{InputResult, NextStep},
    };
    use crate::runtime::runtime_state::RuntimeState;
    let program = change_program();
    let runtime = RuntimeState::default();
    let control = runtime.error_state();
    let tracker = LayoutProbe::new("change event cursor steps");
    tracker.reject_above(64 * 1024 * 1024);
    let input = super::family_fixture::paid_input(&program, &tracker);
    let duplicate = input.clone();
    let original = duplicate.columns()[0].clone();
    let factory =
        ChangeEventOperatorFactory::try_new(program, ProgramNodeId::new(1), control.clone())
            .unwrap();
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        control.clone(),
    ));
    operator.prepare().unwrap();
    operator.bind_runtime_state(&runtime).unwrap();
    let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut value_conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut turn, &mut value_conversions);
    let step = operator.as_mut();
    assert!(matches!(
        step.try_push(&mut ctx, RawInput::for_test(input)),
        InputResult::Accepted(Ok(_))
    ));
    let installed = step.drive(&mut ctx).unwrap();
    assert!(installed.output.is_none());
    assert_eq!(installed.committed_rows, CHANGE_ROWS.len() as u64);
    let InputResult::Deferred {
        input: returned, ..
    } = step.try_push(&mut ctx, RawInput::for_test(duplicate))
    else {
        panic!("one accepted input owns both events");
    };
    assert!(Arc::ptr_eq(&original, &returned.original().columns()[0]));
    step.finish(&mut ctx).unwrap();
    for (length, effect) in [
        (2, ConnectorRowMutationEffect::Delete as i8),
        (4, ConnectorRowMutationEffect::Insert as i8),
    ] {
        let result = step.drive(&mut ctx).unwrap();
        assert!(matches!(result.next, NextStep::Runnable));
        let output = result.output.expect("one event per work call");
        assert_eq!(output.len(), length);
        let effects = output.columns()[2]
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        assert!(effects.values().iter().all(|value| *value == effect));
    }
    let ended = step.drive(&mut ctx).unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::Finished));
    assert!(step.drive(&mut ctx).unwrap().output.is_none());
    drop(returned);
    drop(original);
    drop(operator);
    drop(factory);
    assert_eq!(tracker.current(), 0);
}

fn nested_change_program(
    children: Vec<Option<i64>>,
    parents: Vec<bool>,
    selected: Vec<bool>,
) -> Arc<LocalProgram> {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    use arrow::{array::StructArray, buffer::NullBuffer};
    assert_eq!(children.len(), parents.len());
    assert_eq!(children.len(), selected.len());
    let array = StructArray::try_new(
        vec![Field::new("f", DataType::Int64, true)].into(),
        vec![Arc::new(Int64Array::from(children))],
        Some(NullBuffer::from(parents)),
    )
    .unwrap();
    let source_ty = FunctionValueType::new(array.data_type().clone(), true);
    let target_ty = FunctionValueType::new(
        DataType::Struct(vec![Field::new("f", DataType::Int64, false)].into()),
        true,
    );
    let pool = ConstantPool::try_new(
        Arc::new(source_ty.try_to_field("nullable-source").unwrap()),
        source_ty.clone(),
        array.to_data(),
        constant_policy(),
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let pool_id = ConstantPoolId::new(903);
    let mut constants = ConstantPools::empty();
    constants.insert(pool_id, pool).unwrap();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(65),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let expand = NodeId::new(1);
    let value = node_output(&mut builder, source, 0, source_ty.clone());
    let flag = node_output(&mut builder, source, 1, boolean(false));
    let cells = selected
        .iter()
        .enumerate()
        .map(|(row, selected)| {
            vec![
                {
                    let definition = builder
                        .unit(source)
                        .unwrap()
                        .add(
                            None,
                            source_ty.clone(),
                            ExprKind::Constant(ConstantReference {
                                pool: pool_id,
                                ordinal: u32::try_from(row).unwrap(),
                            }),
                        )
                        .unwrap();
                    builder
                        .unit(source)
                        .unwrap()
                        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                        .unwrap()
                },
                {
                    let definition = builder.constant(
                        source,
                        boolean(false),
                        crate::exec::operators::family_fixture::constant_sources::boolean(
                            *selected,
                        ),
                    );
                    builder
                        .unit(source)
                        .unwrap()
                        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                        .unwrap()
                },
            ]
            .into_boxed_slice()
        })
        .collect::<Vec<_>>();
    builder
        .add_values(source, cells.into_boxed_slice(), Box::from([value, flag]))
        .unwrap();
    let predicate = builder
        .unit(expand)
        .unwrap()
        .add(None, boolean(false), ExprKind::input(flag))
        .unwrap();
    let predicate = builder
        .unit(expand)
        .unwrap()
        .root(predicate, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    let assignment = builder
        .unit(expand)
        .unwrap()
        .add(None, source_ty, ExprKind::input(value))
        .unwrap();
    let assignment = builder
        .unit(expand)
        .unwrap()
        .root(assignment, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let output = node_output(&mut builder, expand, 0, target_ty);
    let effect = node_output(
        &mut builder,
        expand,
        1,
        FunctionValueType::new(DataType::Int8, false),
    );
    builder
        .add_row_rewriting(
            expand,
            source,
            None,
            Box::from([output, effect]),
            NodeKind::ChangeEventExpand {
                events: Box::from([ChangeEventSpec {
                    predicate: Some(predicate),
                    effect: ConnectorRowMutationEffect::Insert,
                    assignments: Box::from([novarocks_physical_plan::ChangeAssignment::exact(
                        output,
                        Some(assignment),
                    )]),
                }]),
                effect_output: effect,
            },
        )
        .unwrap();
    compile(package(builder, expand, constants, 1), 1)
}

// The existing whole-pipeline fixture projects failures to String. Drive the
// real compiled processor here to keep the original Data fact inspectable.
fn run_nested_change(program: Arc<LocalProgram>) -> crate::runtime::task::ExecutionResult<Chunk> {
    run_nested_change_after(program, |_| {})
}

/// `installed` runs after the operator holds its input, before the event.
fn run_nested_change_after(
    program: Arc<LocalProgram>,
    installed: impl FnOnce(&RuntimeErrorState),
) -> crate::runtime::task::ExecutionResult<Chunk> {
    use crate::exec::pipeline::{
        driver_step::{DriverStep, DriverTurn},
        input::RawInput,
        operator_factory::OperatorFactory,
        step::InputResult,
    };
    use crate::runtime::runtime_state::RuntimeState;
    let runtime = RuntimeState::default();
    let control = runtime.error_state();
    let tracker = LayoutProbe::new("nested change-event target obligation");
    tracker.reject_above(64 * 1024 * 1024);
    let input = super::family_fixture::paid_input(&program, &tracker);
    let factory =
        ChangeEventOperatorFactory::try_new(program, ProgramNodeId::new(1), control.clone())?;
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        tracker,
        control.clone(),
    ));
    operator.prepare()?;
    operator.bind_runtime_state(&runtime)?;
    let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
    let mut conversions = novarocks_value_arrays::decode::ValueConversionContext::default();
    let mut ctx = DriverStep::new(&control, &mut turn, &mut conversions);
    let step = operator.as_mut();
    assert!(matches!(
        step.try_push(&mut ctx, RawInput::for_test(input)),
        InputResult::Accepted(Ok(_))
    ));
    let first = step.drive(&mut ctx)?;
    assert!(first.output.is_none());
    installed(&control);
    step.finish(&mut ctx)?;
    let output = step.drive(&mut ctx)?.output.expect("one selected event");
    assert!(matches!(step.drive(&mut ctx)?.next, NextStep::Finished));
    Ok(output)
}

#[test]
fn compiled_change_required_nested_null_preserves_data_and_original_selected_row() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    // Row 0 is an unselected NULL; the selected NULL is original input row 2,
    // not row 1 of the compact assignment result.
    let program = nested_change_program(
        vec![None, Some(7), None],
        vec![true, true, true],
        vec![false, true, true],
    );
    let error = run_nested_change(program).expect_err("active required child is NULL");
    assert_eq!(error.failure_fact().class(), FailureClass::Data);
    assert_eq!(error.failure_fact().reason().code(), 498);
    assert!(error.detail().contains(".f'"), "{error}");
    assert!(error.detail().contains("column=0"), "{error}");
    assert!(error.detail().contains("row=Some(2)"), "{error}");
}

#[test]
fn compiled_change_nullable_source_constructs_exact_target_and_masks_null_parent() {
    use arrow::array::StructArray;
    let program = nested_change_program(vec![Some(7), None], vec![true, false], vec![true, true]);
    let output = run_nested_change(program).expect("present child and NULL parent are legal");
    assert_eq!(output.len(), 2);
    let values = output.columns()[0]
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        values.data_type(),
        &DataType::Struct(vec![Field::new("f", DataType::Int64, false)].into())
    );
    assert!(values.is_valid(0));
    assert!(values.is_null(1));
    let child = values
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(child.value(0), 7);
    assert_eq!(child.null_count(), 0, "required target carrier is legal");
    let effects = output.columns()[1]
        .as_any()
        .downcast_ref::<Int8Array>()
        .unwrap();
    assert!(
        effects
            .values()
            .iter()
            .all(|effect| *effect == ConnectorRowMutationEffect::Insert as i8)
    );
}

fn licensed_change_program(
    children: Vec<Option<[u8; 4]>>,
    parents: Vec<bool>,
    selected: Vec<bool>,
    root_required: bool,
) -> Arc<LocalProgram> {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    use arrow::{array::StructArray, buffer::NullBuffer};
    assert_eq!(children.len(), parents.len());
    assert_eq!(children.len(), selected.len());
    let array = StructArray::try_new(
        vec![Field::new("f", DataType::FixedSizeBinary(4), true)].into(),
        vec![Arc::new(
            arrow::array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                children.into_iter(),
                4,
            )
            .unwrap(),
        )],
        Some(NullBuffer::from(parents)),
    )
    .unwrap();
    let source_ty = FunctionValueType::new(array.data_type().clone(), true);
    let target_ty = FunctionValueType::new(
        DataType::Struct(vec![Field::new("f", DataType::Binary, false)].into()),
        true,
    );
    let pool = ConstantPool::try_new(
        Arc::new(source_ty.try_to_field("nullable-source").unwrap()),
        source_ty.clone(),
        array.to_data(),
        constant_policy(),
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let pool_id = ConstantPoolId::new(903);
    let mut constants = ConstantPools::empty();
    constants.insert(pool_id, pool).unwrap();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(65),
            &fixture_sources,
        );
    let source = NodeId::new(0);
    let expand = NodeId::new(1);
    let value = node_output(&mut builder, source, 0, source_ty.clone());
    let flag = node_output(&mut builder, source, 1, boolean(false));
    let cells = selected
        .iter()
        .enumerate()
        .map(|(row, selected)| {
            vec![
                {
                    let definition = builder
                        .unit(source)
                        .unwrap()
                        .add(
                            None,
                            source_ty.clone(),
                            ExprKind::Constant(ConstantReference {
                                pool: pool_id,
                                ordinal: u32::try_from(row).unwrap(),
                            }),
                        )
                        .unwrap();
                    builder
                        .unit(source)
                        .unwrap()
                        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                        .unwrap()
                },
                {
                    let definition = builder.constant(
                        source,
                        boolean(false),
                        crate::exec::operators::family_fixture::constant_sources::boolean(
                            *selected,
                        ),
                    );
                    builder
                        .unit(source)
                        .unwrap()
                        .root(definition, EvaluationDemand::Value, RootScope::AllPorts)
                        .unwrap()
                },
            ]
            .into_boxed_slice()
        })
        .collect::<Vec<_>>();
    builder
        .add_values(source, cells.into_boxed_slice(), Box::from([value, flag]))
        .unwrap();
    let predicate = builder
        .unit(expand)
        .unwrap()
        .add(None, boolean(false), ExprKind::input(flag))
        .unwrap();
    let predicate = builder
        .unit(expand)
        .unwrap()
        .root(predicate, EvaluationDemand::TruthOnly, RootScope::Port(0))
        .unwrap();
    let assignment = builder
        .unit(expand)
        .unwrap()
        .add(None, source_ty, ExprKind::input(value))
        .unwrap();
    let assignment = builder
        .unit(expand)
        .unwrap()
        .root(assignment, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let input = FunctionValueType::new(target_ty.data_type().clone(), !root_required);
    let storage = FunctionValueType::new(
        DataType::Struct(vec![Field::new("f", DataType::FixedSizeBinary(8), false)].into()),
        !root_required,
    );
    let output = node_output(&mut builder, expand, 0, target_ty);
    let effect = node_output(
        &mut builder,
        expand,
        1,
        FunctionValueType::new(DataType::Int8, false),
    );
    builder
        .add_row_rewriting(
            expand,
            source,
            None,
            Box::from([output, effect]),
            NodeKind::ChangeEventExpand {
                events: Box::from([ChangeEventSpec {
                    predicate: Some(predicate),
                    effect: ConnectorRowMutationEffect::Insert,
                    assignments: Box::from([novarocks_physical_plan::ChangeAssignment {
                        output,
                        expression: Some(assignment),
                        write_input: Some(novarocks_scalar_types::WriteInputDeclaration {
                            input,
                            storage: Some(storage),
                        }),
                    }]),
                }]),
                effect_output: effect,
            },
        )
        .unwrap();
    compile(package(builder, expand, constants, 1), 1)
}

#[test]
fn licensed_change_materializes_only_selected_values_and_keeps_original_data_row() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let program = licensed_change_program(
        vec![None, Some([0, 255, 128, 1]), None],
        vec![true, true, true],
        vec![false, true, true],
        false,
    );
    let error = run_nested_change(program).expect_err("selected required NULL");
    assert_eq!(error.failure_fact().class(), FailureClass::Data);
    assert_eq!(error.failure_fact().reason().code(), 498);
    assert!(error.detail().contains(".f"), "{error}");
    assert!(error.detail().contains("row=Some(2)"), "{error}");
}

#[test]
fn licensed_change_keeps_non_utf8_bytes_and_legal_null_parent() {
    let program = licensed_change_program(
        vec![Some([0, 255, 128, 1]), None],
        vec![true, false],
        vec![true, true],
        false,
    );
    let output = run_nested_change(program).expect("legal parent masking");
    let outer = output.columns()[0]
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert!(outer.is_valid(0));
    assert!(outer.is_null(1));
    let bytes = outer
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::BinaryArray>()
        .unwrap();
    assert_eq!(bytes.value(0), &[0, 255, 128, 1]);
    assert_eq!(bytes.null_count(), 0);
    assert!(!outer.fields()[0].is_nullable());
}

#[test]
fn licensed_change_strict_assignment_root_is_independent_of_nullable_global_output() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let program = licensed_change_program(
        vec![None, Some([0, 255, 128, 1])],
        vec![false, true],
        vec![false, true],
        true,
    );
    let output =
        run_nested_change(program).expect("unselected NULL root has no assignment obligation");
    assert_eq!(output.len(), 1);
    let program = licensed_change_program(
        vec![Some([0, 255, 128, 1]), None],
        vec![true, false],
        vec![true, true],
        true,
    );
    let error = run_nested_change(program)
        .expect_err("selected NULL root violates W despite nullable global slot");
    assert_eq!(error.failure_fact().class(), FailureClass::Data);
    assert_eq!(error.failure_fact().reason().code(), 498);
    assert!(error.detail().contains("row=Some(1)"), "{error}");
}

#[test]
fn licensed_change_cancelled_before_its_event_keeps_the_cancellation() {
    use crate::runtime::task::ExecutionFailure;
    let program = licensed_change_program(vec![None], vec![true], vec![true], false);
    let cancelled = ExecutionFailure::from(novarocks_functions::KernelFailure::Cancelled);
    let error = run_nested_change_after(program, |control| {
        control.set_error(cancelled.clone());
    })
    .expect_err("the stopped event publishes nothing");
    assert!(error.same_occurrence(&cancelled), "{error}");
}

#[test]
fn compiled_change_event_factory_refuses_a_node_that_is_not_an_expansion() {
    let program = change_program();
    let error = match ChangeEventOperatorFactory::try_new(
        Arc::clone(&program),
        ProgramNodeId::new(0),
        Arc::new(RuntimeErrorState::default()),
    ) {
        Ok(_) => panic!("a Values node is not a ChangeEventExpand"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("is not a ChangeEventExpand"),
        "{error}"
    );
}

#[test]
fn compiled_change_prepare_refuses_missing_owner_and_first_real_memory_limit() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::exec::pipeline::operator_factory::OperatorFactory;
    use crate::runtime::task::ExecutionFailureCause;
    let program = change_program();
    let factory = ChangeEventOperatorFactory::try_new(
        program.clone(),
        program.graph().root(),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let mut missing = factory.create(1, 0);
    assert!(matches!(
        missing.prepare().unwrap_err().cause(),
        ExecutionFailureCause::Construction(ConstructionFailure::MissingOwner)
    ));
    let tracker = LayoutProbe::new("change actual schema first refusal");
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(super::aggregate_fixture::runtime_construction_factory(
        tracker.clone(),
        Arc::new(RuntimeErrorState::default()),
    ));
    let baseline = tracker.current();
    assert!(baseline > 0);
    tracker.reject_above(baseline + 1);
    let first = operator.prepare().unwrap_err();
    assert!(matches!(
        first.cause(),
        ExecutionFailureCause::Construction(ConstructionFailure::Memory(_))
    ));
    assert_eq!(operator.prepare().unwrap_err(), first);
    assert!(
        operator
            .drive_for_test(&crate::runtime::runtime_state::RuntimeState::default())
            .is_err()
    );
    assert_eq!(tracker.current(), baseline);
    drop(operator);
    assert_eq!(tracker.current(), 0);
}
