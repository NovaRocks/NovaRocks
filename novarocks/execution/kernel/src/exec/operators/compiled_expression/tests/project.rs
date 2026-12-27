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

//! Observe Project's prepared schema, allocation rollback and the storage
//! retained by a single slot after the operator and its input are gone.
#![cfg(novarocks_dev_controls)]

use super::super::prepare_project_factory_for_test;
use crate::exec::chunk::{Chunk, ChunkSchema};
use crate::exec::operators::family_fixture::{
    FragmentBuilder, compile,
    constant_sources::{Sources, utf8},
    package, values,
};
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory,
    input_construction::try_runtime_input_construction_factory,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::pipeline::representation_construction_profile;
use crate::exec::pipeline::test_driver::TestDriver;
use crate::runtime::layout_probe::LayoutProbe;
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionFailureCause;
use arrow::array::StringArray;
use arrow::datatypes::DataType;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_physical_plan::{ConstantPools, FragmentId, NodeId, ValueOrigin};
use novarocks_scalar_types::{EvaluationDemand, FunctionValueType};
use std::sync::Arc;

fn identity_fixture() -> (Arc<LocalProgram>, ProgramNodeId, Chunk) {
    let mut builder = FragmentBuilder::new(FragmentId::new(1), &Sources::new());
    let source = NodeId::new(0);
    let project = NodeId::new(1);
    let ty = FunctionValueType::new(DataType::Utf8, true);
    let columns = values(
        &mut builder,
        source,
        std::slice::from_ref(&ty),
        &[vec![utf8("{}".into())], vec![utf8("[]".into())]],
    );
    let unit = builder.unit(project).unwrap();
    let input = unit
        .add(None, ty.clone(), ExprKind::input(columns[0]))
        .unwrap();
    let root = unit
        .root(input, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let output = builder
        .add_value(
            ty,
            ValueOrigin::Expr {
                node: project,
                root,
            },
        )
        .unwrap();
    builder
        .add_project(
            project,
            source,
            Box::from([(root, output)]),
            Box::from([output]),
        )
        .unwrap();

    let program = compile(package(builder, project, ConstantPools::empty(), 1), 1);
    let node = program.graph().root();
    let ProgramNodeKind::Project { input, exprs, .. } =
        program.graph().nodes()[node.index()].kind()
    else {
        panic!("expected the identity Project");
    };
    assert_eq!(exprs.len(), 1);
    let source = &program.graph().nodes()[input.index()];
    let ProgramNodeKind::Values { values } = source.kind() else {
        panic!("expected the Project's Values input");
    };
    let layout = source.output_layout();
    assert_eq!(layout.schema().fields().len(), 1);
    assert_eq!(layout.schema().field(0).data_type(), &DataType::Utf8);
    assert!(layout.schema().field(0).is_nullable());
    let chunk = Chunk::try_new_with_chunk_schema(
        values.batch().expect("constant Values input").clone(),
        ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap();
    (program, node, chunk)
}

fn real_creation(tracker: Arc<LayoutProbe>) -> Arc<dyn InputConstructionFactory> {
    try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        tracker,
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap()
}

#[test]
fn project_prepare_requires_actual_factory_before_input() {
    let (program, node, input) = identity_fixture();
    let factory = prepare_project_factory_for_test(
        program,
        Some(node),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let mut operator = factory.create(1, 0);
    assert!(operator.prepared_schema_for_test().is_none());
    let failure = operator.prepare().unwrap_err();
    assert_eq!(
        failure.cause(),
        &ExecutionFailureCause::Construction(ConstructionFailure::MissingOwner)
    );
    let original = input.columns()[0].clone();
    let state = RuntimeState::default();
    let after_input = TestDriver::new(operator.as_mut(), &state)
        .input_and_collect(input)
        .unwrap_err();
    assert_eq!(after_input.cause(), failure.cause());
    assert!(operator.prepared_schema_for_test().is_none());
    assert_eq!(
        original.as_any().downcast_ref::<StringArray>().unwrap(),
        &StringArray::from(vec!["{}", "[]"])
    );
}

#[test]
fn compiled_project_prepare_header_refusal_rolls_back_owned_storage() {
    let (program, node, _) = identity_fixture();
    let factory = prepare_project_factory_for_test(
        program,
        Some(node),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let tracker = LayoutProbe::new("compiled project prepare refusal");
    let creation = real_creation(tracker.clone());
    let baseline = tracker.current();
    tracker.reject_above(baseline + 1);
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(creation.clone());
    let failure = operator.prepare().unwrap_err();
    assert!(matches!(
        failure.cause(),
        ExecutionFailureCause::Construction(ConstructionFailure::Memory(_))
    ));
    assert_eq!(tracker.current(), baseline);
    assert!(operator.prepared_schema_for_test().is_none());
    drop(operator);
    drop(creation);
    drop(factory);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn project_prepared_independent_slot_keeps_only_finite_creator_until_last_reference() {
    let (program, node, input) = identity_fixture();
    let expected = program.graph().nodes()[node.index()]
        .output_layout()
        .value_binding_at(0)
        .unwrap()
        .clone();
    let factory = prepare_project_factory_for_test(
        program.clone(),
        Some(node),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let tracker = LayoutProbe::new("compiled project independent slot");
    let creation = real_creation(tracker.clone());
    let mut operator = factory.create(1, 0);
    operator.set_construction_factory(creation.clone());
    operator.prepare().unwrap();
    let output = operator
        .prepared_schema_for_test()
        .expect("actual prepared compiled output");
    let slot = output.slots()[0].clone();
    assert_eq!(slot.typed_binding(), &expected);
    assert_eq!(slot.data_type(), &DataType::Utf8);
    assert!(slot.nullable());
    let source_array = Arc::downgrade(&input.columns()[0]);
    drop(output);
    drop(operator);
    drop(factory);
    drop(program);
    drop(input);
    drop(creation);
    assert!(source_array.upgrade().is_none());
    assert!(tracker.current() > 0);
    assert_eq!(slot.typed_binding(), &expected);
    drop(slot);
    assert_eq!(tracker.current(), 0);
}
