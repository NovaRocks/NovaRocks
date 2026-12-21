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

//! Follow the SQL argument types and installed bitwise call through evaluation
//! of the original project, guarded project or ordered predicate.

use std::{collections::BTreeMap, sync::Arc};

use crate::compiler_results::compiler_results;
use arrow::{
    array::{Array, ArrayRef, BooleanArray, Int8Array, Int16Array, Int32Array, Int64Array},
    datatypes::DataType,
    record_batch::RecordBatch,
};
use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_conversion_functions::ConversionFunctions;
use novarocks_execution::runtime::scalar_memory::test_support::{
    RuntimeScalarControlForTest, query_memory_for_test,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_expression::{
    CompiledExpressionInstance, CompiledFilterConjunctionInstance, EvaluationInput,
};
use novarocks_expression_types::ExprKind;
use novarocks_functions::{
    FunctionKind, PureKernelAbi, ScalarInvocationActivation, ScalarInvocationScope, Selection,
    testkit::installed_bundles,
};
use novarocks_local_program::{LocalProgram, ProgramNodeKind, ProgramRootRef, ProgramUnitId};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_physical_plan::{FunctionArgumentType, StaticFunctionArgument};
use novarocks_scalar_types::ValueLogicalType;
use novarocks_sql_testkit::packages::source_packages;
use novarocks_value_functions::ValueFunctions;

const NAMES: [&str; 4] = ["bitwise_and", "bitwise_or", "bitwise_xor", "bitwise_not"];

fn arity(name: &str) -> usize {
    if name == "bitwise_not" { 1 } else { 2 }
}

fn value(name: &str) -> i64 {
    match name {
        "bitwise_and" => 1,
        "bitwise_or" => -5,
        "bitwise_xor" => -6,
        "bitwise_not" => 6,
        _ => panic!("exact SQL bitwise fixture"),
    }
}

fn array(ty: &DataType, values: &[Option<i64>]) -> ArrayRef {
    macro_rules! narrow {
        ($array:ty, $native:ty) => {
            Arc::new(<$array>::from(
                values
                    .iter()
                    .map(|v| v.map(|v| <$native>::try_from(v).unwrap()))
                    .collect::<Vec<_>>(),
            )) as ArrayRef
        };
    }
    match ty {
        DataType::Int8 => narrow!(Int8Array, i8),
        DataType::Int16 => narrow!(Int16Array, i16),
        DataType::Int32 => narrow!(Int32Array, i32),
        DataType::Int64 => Arc::new(Int64Array::from(values.to_vec())),
        _ => panic!("accurate SQL physical column"),
    }
}

#[derive(Clone, Copy)]
enum Shape {
    Project,
    Guarded,
    Predicate,
}

fn compiled_input(
    name: &str,
    ty: DataType,
    shape: Shape,
) -> (Arc<LocalProgram>, ProgramRootRef, RecordBatch) {
    let invocation = if arity(name) == 1 {
        format!("{name}(a)")
    } else {
        format!("{name}(a,b)")
    };
    let sql = match shape {
        Shape::Project => format!("SELECT {invocation} AS r FROM fixture.ndv_null_contract"),
        Shape::Guarded => {
            format!("SELECT IF(f,{invocation},a) AS r FROM fixture.ndv_null_contract")
        }
        Shape::Predicate => {
            format!("SELECT a FROM fixture.ndv_null_contract WHERE f AND {invocation} > a")
        }
    };
    let functions = installed_bundles(&[
        &AggregateFunctions,
        &NumericFunctions,
        &ValueFunctions,
        &ConversionFunctions,
    ]);
    let source = novarocks_sql_testkit::sql_source_with_columns_in(
        functions.clone(),
        &sql,
        &[
            ("a", ty.clone()),
            ("b", ty.clone()),
            ("f", DataType::Boolean),
        ],
    );
    let metadata = functions.metadata();
    let id = metadata
        .definition(name, FunctionKind::Scalar)
        .unwrap()
        .binding_declaration()
        .unwrap()
        .function_id()
        .clone();
    let mut source_calls = 0;
    let mut column_arguments = BTreeMap::new();
    for fragment in source.plan().fragments().values() {
        for (_source_node, unit, expression_id, expression) in
            novarocks_sql_testkit::unit_definitions(fragment)
        {
            let ExprKind::FunctionCall { function, args } = &expression.kind else {
                continue;
            };
            if function.function_id != id {
                continue;
            }
            source_calls += 1;
            assert_eq!(args.len(), arity(name));
            assert_eq!(function.argument_types.len(), arity(name));
            assert_eq!(function.result_type.data_type(), &DataType::Int64);
            assert!(function.result_type.nullable());
            assert_eq!(
                function.result_type.logical_type(),
                ValueLogicalType::Physical
            );
            let request = unit.requests().get(expression_id).unwrap();
            assert_eq!(request.logical_argument_count, arity(name));
            assert_eq!(request.arguments.len(), arity(name));
            for (argument_ordinal, ((child, bound), requested)) in args
                .iter()
                .zip(&function.argument_types)
                .zip(&request.arguments)
                .enumerate()
            {
                let FunctionArgumentType::Value(bound) = bound else {
                    panic!("ordinary value channel")
                };
                let StaticFunctionArgument::Value {
                    value_type,
                    constant: None,
                } = requested
                else {
                    panic!("actual typed column, not folded constant")
                };
                assert_eq!(bound, value_type);
                assert_eq!(value_type.data_type(), &DataType::Int64);
                assert_eq!(value_type.logical_type(), ValueLogicalType::Physical);
                assert_eq!(&unit.definition(*child).unwrap().ty, bound);
                let input = if ty == DataType::Int64 {
                    *child
                } else {
                    let ExprKind::Cast {
                        expr,
                        target: DataType::Int64,
                        cast_mode: novarocks_scalar_types::TrinoCastMode::Implicit,
                    } = &unit.definition(*child).unwrap().kind
                    else {
                        panic!("the narrow SQL column is implicitly widened to BIGINT");
                    };
                    *expr
                };
                let input = unit.definition(input).unwrap();
                assert_eq!(input.ty.data_type(), &ty);
                let Some(value) = input.kind.input_value() else {
                    panic!("the original typed SQL column remains a Value leaf")
                };
                let scan = fragment
                    .nodes()
                    .values()
                    .find_map(|node| match &node.kind {
                        novarocks_physical_plan::NodeKind::Scan {
                            connector_outputs, ..
                        } => connector_outputs
                            .iter()
                            .position(|(_, output)| *output == value),
                        _ => None,
                    })
                    .expect("actual ordered argument belongs to its original scan output");
                assert!(
                    column_arguments
                        .insert(format!("fixture_column_{scan}"), argument_ordinal)
                        .is_none()
                );
            }
        }
    }
    assert_eq!(
        source_calls, 1,
        "actual SQL must retain its scalar occurrence"
    );
    let packages = source_packages(&source);
    assert_eq!(packages.len(), source.plan().fragments().len());
    let mut found = None;
    for program in compiler_results(&source, &functions).into_values() {
        let program = Arc::new(program.unwrap());
        for (unit_index, unit) in program.units().iter().enumerate() {
            for (use_id, call) in unit.calls() {
                let novarocks_functions::PreparedPureKernel::Scalar(kernel) = call.prepared()
                else {
                    continue;
                };
                if kernel.contract().function_id() != &id {
                    continue;
                }
                assert_eq!(call.implementation().abi, PureKernelAbi::ScalarV1);
                assert!(kernel.invocation_resource_profile().is_some());
                assert_eq!(kernel.contract().value_argument_types().len(), arity(name));
                for argument in kernel.contract().value_argument_types() {
                    assert_eq!(argument.data_type(), &DataType::Int64);
                    assert_eq!(argument.logical_type(), ValueLogicalType::Physical);
                }
                assert_eq!(
                    kernel.contract().result_type().data_type(),
                    &DataType::Int64
                );
                assert!(kernel.contract().result_type().nullable());
                assert_eq!(kernel.contract().call(), call.call_contract());
                assert_eq!(kernel.contract().effects(), call.call_contract().effects());
                let root = ProgramRootRef::new(
                    ProgramUnitId::new(unit_index),
                    unit.root_of_use(*use_id).unwrap(),
                );
                assert!(found.replace((program.clone(), root)).is_none());
            }
        }
    }
    let (program, root) = found.expect("actual SQL installs exactly one bitwise ScalarV1");
    let unit = program.unit(root.unit).unwrap();
    let layout = unit.scope(unit.root(root.root).unwrap().scope).unwrap();
    let input = RecordBatch::try_new(
        layout.schema().clone(),
        layout
            .schema()
            .fields()
            .iter()
            .map(|field| {
                if field.data_type() == &DataType::Boolean {
                    assert!(matches!(shape, Shape::Guarded | Shape::Predicate));
                    Arc::new(BooleanArray::from(vec![
                        Some(true),
                        Some(true),
                        Some(false),
                        Some(false),
                    ])) as ArrayRef
                } else {
                    assert_eq!(field.data_type(), &ty);
                    match column_arguments[field.name()] {
                        0 => array(&ty, &[Some(-7), None, Some(-7), Some(-7)]),
                        1 => array(&ty, &[Some(3), Some(3), None, Some(3)]),
                        _ => panic!("actual bitwise argument ordinal"),
                    }
                }
            })
            .collect(),
    )
    .unwrap();
    (program, root, input)
}

fn assert_bitwise(name: &str, ty: DataType, shape: Shape) {
    let (program, root, input) = compiled_input(name, ty, shape);
    let filter = matches!(shape, Shape::Predicate);
    let guarded = matches!(shape, Shape::Guarded);
    let binding = query_memory_for_test(
        QueryExecutionId::new(QueryId::new(37, 306), AttemptId::new(1).unwrap()).unwrap(),
    );
    let funded = RuntimeScalarControlForTest::new(Some(binding.clone()), None);
    for sparse in [false, true] {
        let selection = if sparse {
            Selection::try_sparse(4, &[0, 3]).unwrap()
        } else {
            Selection::all(4)
        };
        let mut frame = CompiledExpressionInstance::try_new(
            program.unit(root.unit).unwrap().clone(),
            root.root,
            funded.control(),
        )
        .unwrap();

        let result = frame
            .evaluate(
                EvaluationInput::Batch {
                    batch: &input,
                    source: None,
                },
                ScalarInvocationScope::new(selection, selection),
                ScalarInvocationActivation::Activated,
                funded.control(),
                &mut funded.scope(),
            )
            .unwrap();
        assert!(result.errors().is_empty());
        let ordinals = if sparse { vec![0, 3] } else { vec![0, 1, 2, 3] };
        if filter {
            assert_eq!(
                result
                    .values()
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                ordinals
                    .iter()
                    .map(|row| match row {
                        0 | 3 => Some(true),
                        1 => None,
                        2 if arity(name) == 2 => None,
                        2 => Some(true),
                        _ => unreachable!(),
                    })
                    .collect::<Vec<_>>()
            );
        } else {
            assert_eq!(result.values().data_type(), &DataType::Int64);
            assert_eq!(
                result
                    .values()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                ordinals
                    .iter()
                    .map(|row| {
                        if *row == 1 || (!guarded && arity(name) == 2 && *row == 2) {
                            None
                        } else if guarded && *row >= 2 {
                            Some(-7)
                        } else {
                            Some(value(name))
                        }
                    })
                    .collect::<Vec<_>>()
            );
        }
    }
    let missing = RuntimeScalarControlForTest::new(None, None);
    let mut frame = CompiledExpressionInstance::try_new(
        program.unit(root.unit).unwrap().clone(),
        root.root,
        missing.control(),
    )
    .unwrap();
    let actual = missing.evaluate_all(&mut frame, root, &input).unwrap();
    assert_eq!(actual.len(), input.num_rows());
    if filter {
        let node = program
            .graph()
            .nodes()
            .iter()
            .find(|node| match node.kind() {
                ProgramNodeKind::Filter { predicates, .. } => predicates.contains(&root),
                ProgramNodeKind::Scan { residuals, .. } => residuals.contains(&root),
                _ => false,
            })
            .expect("actual ordered Filter or Scan owns this root");
        assert!(matches!(
            node.kind(),
            ProgramNodeKind::Filter { .. } | ProgramNodeKind::Scan { .. }
        ));
        let predicates = match node.kind() {
            ProgramNodeKind::Filter { predicates, .. } => predicates.as_ref(),
            ProgramNodeKind::Scan { residuals, .. } => residuals.as_slice(),
            _ => unreachable!("actual filtered node checked above"),
        };
        let roots = predicates
            .iter()
            .map(|site| (program.unit(site.unit).unwrap().clone(), site.root))
            .collect::<Vec<_>>();
        for has_binding in [false, true] {
            let host = RuntimeScalarControlForTest::new(has_binding.then(|| binding.clone()), None);
            let mut filter = CompiledFilterConjunctionInstance::try_new_with_allocator(
                &roots,
                host.control(),
                None,
            )
            .unwrap();

            let result = filter.evaluate(
                EvaluationInput::Batch {
                    batch: &input,
                    source: None,
                },
                Selection::all(4),
                host.control(),
                &mut host.scope(),
            );
            assert_eq!(
                result
                    .unwrap()
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![Some(true), Some(false), Some(false), Some(false)]
            );
        }
    }
}

#[test]
fn runtime_scalar_memory_actual_sql_bitwise_all_16_project_and_guarded_sources() {
    for ty in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        for name in NAMES {
            for shape in [Shape::Project, Shape::Guarded] {
                assert_bitwise(name, ty.clone(), shape);
            }
        }
    }
}

#[test]
fn runtime_scalar_memory_actual_sql_bitwise_all_16_ordered_predicate_sources() {
    for ty in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
    ] {
        for name in NAMES {
            assert_bitwise(name, ty.clone(), Shape::Predicate);
        }
    }
}
