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

//! Actual SQL source publication with scalar and aggregate OVER definitions.
use arrow::datatypes::DataType;
use novarocks_sql_testkit::sql_source_in;

#[test]
fn e08s1_late_original_full_source_has_scalar_and_aggregate_over_definitions() {
    let source = sql_source_in(
        crate::fixtures::product_functions(),
        "SELECT reverse(CAST(k AS VARCHAR)), count(k) OVER () FROM fixture",
        DataType::Int32,
    );
    assert!(!source.plan().fragments().is_empty());
}

use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};

pub(super) struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert!(units <= 256);
        Ok(())
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= 256);
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("unexpected wait in scalar evaluation")
    }
}

pub(super) fn decoded_programs(
    source: &novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
) -> Vec<novarocks_local_program::LocalProgram> {
    use novarocks_plan_codec::{
        physical_package_v2::{
            decode_fragment_package, encode_fragment_package, testkit::decode_limits,
        },
        resource_preflight_v2::FragmentDecodeResourceModel,
    };
    use novarocks_test_compile_to_execute::compiler_results::{
        compile_options, source_packages, validate_package,
    };
    use prost::Message;
    use std::sync::Arc;

    let model = FragmentDecodeResourceModel::try_new(&Control).unwrap();
    let functions = novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue();
    source_packages(source)
        .into_values()
        .map(|package| {
            let wire = encode_fragment_package(&package, &Control)
                .unwrap()
                .encode_to_vec();
            let package =
                decode_fragment_package(&wire, &model, &decode_limits(), &Control).unwrap();
            novarocks_local_compiler::compile_fragment(
                validate_package(Arc::new(package)),
                &functions,
                compile_options(),
                &Control,
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn wide_coalesce_preserves_the_last_cast_through_the_package_and_active_frame() {
    use arrow::{
        array::{ArrayRef, Int32Array, StringArray, StringViewArray},
        datatypes::Field,
        record_batch::RecordBatch,
    };
    use novarocks_expression::{
        CompiledExpressionInstance, EvaluationInput,
        testkit::{CountingAllocator, PassThroughCallHost},
    };
    use novarocks_expression_types::ExprKind;
    use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
    use novarocks_physical_plan::StaticFunctionArgument;
    use novarocks_scalar_types::ControlShape;
    use novarocks_test_compile_to_execute::programs::compiled_roots;
    use std::sync::Arc;

    for width in [4096, 4097] {
        let sql = format!(
            "SELECT COALESCE({}CAST(s AS INTEGER)) AS result FROM t",
            "x,".repeat(width - 1)
        );
        let source = novarocks_sql_testkit::sql_source_with_declared_fields_in(
            crate::fixtures::product_functions(),
            &sql,
            &[
                Field::new("x", DataType::Int32, true),
                Field::new("s", DataType::Utf8, true),
            ],
        );
        let mut frozen = 0;
        for fragment in source.plan().fragments().values() {
            for (_, unit, id, node) in novarocks_sql_testkit::unit_definitions(fragment) {
                let ExprKind::FunctionCall { function, args } = &node.kind else {
                    continue;
                };
                if function.function_id.as_str() != "builtin.scalar/coalesce/v1" {
                    continue;
                }
                let request = unit.requests().get(id).unwrap();
                assert_eq!(args.len(), width);
                assert_eq!(request.logical_argument_count, width);
                assert_eq!(request.arguments.len(), width);
                assert!(
                    matches!(request.arguments.last(), Some(StaticFunctionArgument::Value { constant: None, value_type }) if value_type.data_type() == &DataType::Int32)
                );
                assert!(matches!(
                    unit.definition(args[width - 1]).unwrap().kind,
                    ExprKind::Cast { .. }
                ));
                frozen += 1;
            }
        }
        assert_eq!(frozen, 1);
        let mut evaluated = 0;
        for program in decoded_programs(&source) {
            for (site, unit, root) in compiled_roots(&program) {
                let invocation = &unit.control_flow().uses()[&root.use_id];
                if invocation.control != ControlShape::Coalesce {
                    continue;
                }
                assert_eq!(invocation.arguments.len(), width);
                let schema = unit.scopes()[0].schema().clone();
                let columns = schema
                    .fields()
                    .iter()
                    .map(|field| -> ArrayRef {
                        let strings = vec![Some("bad"), Some("9"), None];
                        match field.data_type() {
                            DataType::Int32 => {
                                Arc::new(Int32Array::from(vec![Some(7), None, None]))
                            }
                            DataType::Utf8 => Arc::new(StringArray::from(strings)),
                            DataType::Utf8View => Arc::new(StringViewArray::from(strings)),
                            ty => panic!("unexpected input {ty:?}"),
                        }
                    })
                    .collect();
                let batch = RecordBatch::try_new(schema, columns).unwrap();
                let mut frame = CompiledExpressionInstance::try_new_with_allocator(
                    unit.clone(),
                    site.root,
                    &Control,
                    Some(Arc::new(CountingAllocator::new(usize::MAX))),
                )
                .unwrap();
                let selection = Selection::all(batch.num_rows());
                let values = frame
                    .evaluate(
                        EvaluationInput::Batch {
                            batch: &batch,
                            source: None,
                        },
                        ScalarInvocationScope::new(selection, selection),
                        ScalarInvocationActivation::Activated,
                        &Control,
                        &mut PassThroughCallHost,
                    )
                    .unwrap();
                assert!(values.errors().is_empty());
                assert_eq!(
                    values
                        .values()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .iter()
                        .collect::<Vec<_>>(),
                    [Some(7), Some(9), None]
                );
                evaluated += 1;
            }
        }
        assert_eq!(evaluated, 1);
    }
}
