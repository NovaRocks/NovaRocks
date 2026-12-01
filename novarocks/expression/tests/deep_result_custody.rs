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
    array::{BooleanArray, Int64Array},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_constant_contract::ConstantPools;
use novarocks_expression::{
    CompiledExpressionInstance, EvaluationEnvironment, EvaluationInput, ScopeLayouts,
    testkit::{
        CountingAllocator, HarnessControl, PassThroughCallHost, TestInputSourceStorage, add_call,
        compile_fixture_unit, constant_policy, declare_call_controls, finish_unit, fixture_scope,
        guarded_fixtures::{argument, author},
        register_call_requests,
    },
};
use novarocks_expression_contract::{
    BoundExprSetBuilder, ExprKind, ExprPort, RootOrdinal, RootScope, UnitLimits, ValueId,
};
use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
use novarocks_type_contract::{
    CompileCheckpoints, CompilePhase, ControlShape, EvaluationDemand, FunctionValueType,
    SemanticParameters, ValueTypeStorageHold, ValueTypeStorageLifetime,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

struct Source(Arc<AtomicUsize>);
impl ValueTypeStorageHold for Source {}
impl Drop for Source {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn release_deep_finite_if_alias_on_driver_stack() {
    const DEPTH: usize = 4096;
    let (program, batch) = std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(|| {
            let functions =
                novarocks_functions::testkit::shared_installed_builtin_owner_catalogue();
            let parameters = SemanticParameters::default();
            let mut constants = ConstantPools::empty();
            let policy = constant_policy();
            let boolean = FunctionValueType::new(DataType::Boolean, false);
            let integer = FunctionValueType::new(DataType::Int64, false);
            let mut draft = BoundExprSetBuilder::new(UnitLimits {
                expression_semantic_depth: 256,
            });
            let b = ValueId::new(1);
            let x = ValueId::new(2);
            let condition = draft
                .add(None, boolean.clone(), ExprKind::input(b))
                .unwrap();
            let value = draft
                .add(None, integer.clone(), ExprKind::input(x))
                .unwrap();
            let mut expression = value;
            let mut authors = BTreeMap::new();
            for _ in 0..DEPTH {
                let owner = author(
                    &functions,
                    "if",
                    vec![
                        argument(boolean.clone(), None),
                        argument(integer.clone(), None),
                        argument(integer.clone(), None),
                    ],
                    ControlShape::If,
                );
                expression = add_call(
                    &mut draft,
                    &mut authors,
                    owner,
                    vec![condition, expression, value],
                );
            }
            draft
                .root(expression, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            let port = ExprPort {
                values: Box::new([(b, boolean), (x, integer)]),
            };
            let layout = fixture_scope(
                &port,
                Arc::new(Schema::new(vec![
                    Field::new("b", DataType::Boolean, false),
                    Field::new("x", DataType::Int64, false),
                ])),
            );
            register_call_requests(&mut draft, &authors, &mut constants);
            let mut work =
                CompileCheckpoints::try_new(&HarnessControl, CompilePhase::Validate).unwrap();
            declare_call_controls(&mut draft, &functions, &constants, &parameters, &mut work);
            let sealed = draft.seal(vec![port], &mut work).unwrap();
            let unit = finish_unit(
                &functions,
                sealed,
                &authors,
                &constants,
                &parameters,
                &mut work,
            );
            work.finish().unwrap();
            assert_eq!(unit.control_flow().physical_use_depth(), DEPTH + 1);
            let program = compile_fixture_unit(
                &unit,
                EvaluationEnvironment {
                    constants: &constants,
                    parameters: &parameters,
                },
                ScopeLayouts {
                    ports: std::slice::from_ref(&layout),
                    all_ports: None,
                },
                policy,
                &functions,
            );
            let batch = RecordBatch::try_new(
                Arc::clone(layout.schema()),
                vec![
                    Arc::new(BooleanArray::from(vec![true, true])),
                    Arc::new(Int64Array::from(vec![7, 11])),
                ],
            )
            .unwrap();
            (program, batch)
        })
        .unwrap()
        .join()
        .unwrap();
    std::thread::Builder::new()
        .name("finite-input-result-drop".into())
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let allocator = Arc::new(CountingAllocator::new(usize::MAX));
            let mut evaluator = CompiledExpressionInstance::try_new_with_allocator(
                program,
                RootOrdinal::new(0),
                &HarnessControl,
                Some(allocator.clone()),
            )
            .unwrap();
            let exits = Arc::new(AtomicUsize::new(0));
            let source = TestInputSourceStorage::new(ValueTypeStorageLifetime::held(Arc::new(
                Source(exits.clone()),
            )));
            let selection = Selection::all(2);
            let output = evaluator
                .evaluate(
                    EvaluationInput::Batch {
                        batch: &batch,
                        source: Some(&source),
                    },
                    ScalarInvocationScope::new(selection, selection),
                    ScalarInvocationActivation::Activated,
                    &HarnessControl,
                    &mut PassThroughCallHost,
                )
                .unwrap();
            assert_eq!(output.values().as_ref(), &Int64Array::from(vec![7, 11]));
            let final_alias = output
                .values()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .inner()
                .clone();
            drop(source);
            drop(output);
            drop(evaluator);
            assert_eq!(exits.load(Ordering::SeqCst), 0);
            assert_ne!(allocator.outstanding(), 0);
            drop(final_alias);
            assert_eq!(exits.load(Ordering::SeqCst), 1);
            assert_eq!(allocator.outstanding(), 0);
        })
        .unwrap()
        .join()
        .unwrap();
}
