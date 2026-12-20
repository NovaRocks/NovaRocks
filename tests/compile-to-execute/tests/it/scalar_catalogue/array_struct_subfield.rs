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
//! SQL binding and complete local compilation for array struct field access.
use arrow::datatypes::{DataType, Field};
use novarocks_expression_types::ExprKind;
use novarocks_physical_plan::FunctionArgumentType;
use novarocks_physical_plan::StaticFunctionArgument;

fn sources() -> [novarocks_sql::compiler::SqlAuthoredPhysicalPlan; 2] {
    use std::sync::Arc;

    let item = DataType::Struct(
        vec![
            Field::new("item", DataType::Int32, true),
            Field::new("count", DataType::Int64, false),
        ]
        .into(),
    );
    let fields = [
        Field::new("grp", DataType::Int32, true),
        Field::new(
            "entries",
            DataType::List(Arc::new(Field::new("item", item, true))),
            true,
        ),
    ];
    [
        "SELECT __array_struct_subfield(entries, 'item') FROM fixture.source",
        "SELECT grp, __array_struct_subfield(entries, 'item') FROM fixture.source ORDER BY grp",
    ]
    .map(|sql| {
        novarocks_sql_testkit::sql_source_with_declared_fields_in(
            crate::fixtures::product_functions(),
            sql,
            &fields,
        )
    })
}
#[test]
fn array_struct_subfield_actual_required_sql_full_binding_source() {
    let catalog = novarocks_builtin_functions::builtin_engine_function_catalog();
    let definition = catalog
        .definition(
            "__array_struct_subfield",
            novarocks_functions::FunctionKind::Scalar,
        )
        .unwrap();
    let declaration = definition.binding_declaration().unwrap();
    assert_eq!(declaration.overloads().len(), 1);
    for source in sources() {
        let mut seen = 0;
        for fragment in source.plan().fragments().values() {
            for (_source_node, unit, id, node) in novarocks_sql_testkit::unit_definitions(fragment)
            {
                let ExprKind::FunctionCall { function, args } = &node.kind else {
                    continue;
                };
                if function.function_id.as_str() != "builtin.scalar/__array_struct_subfield/v1" {
                    continue;
                }
                assert_eq!(
                    function.overload.as_str(),
                    declaration.overloads()[0].identity.as_str()
                );
                let request = unit.requests().get(id).unwrap();
                assert_eq!(args.len(), 2);
                assert_eq!(request.logical_argument_count, 2);
                assert_eq!(request.arguments.len(), 2);
                assert_eq!(function.argument_types.len(), 2);
                for (actual, selected) in
                    request.arguments.iter().zip(function.argument_types.iter())
                {
                    let (
                        StaticFunctionArgument::Value {
                            value_type: actual, ..
                        },
                        FunctionArgumentType::Value(selected),
                    ) = (actual, selected)
                    else {
                        panic!("actual Value source");
                    };
                    assert_eq!(actual, selected);
                }
                let FunctionArgumentType::Value(input) = &function.argument_types[0] else {
                    panic!("actual input");
                };
                let DataType::List(item) = &input.data_type() else {
                    panic!("actual List");
                };
                let DataType::Struct(fields) = item.data_type() else {
                    panic!("actual Struct child");
                };
                let original = fields.iter().find(|field| field.name() == "item").unwrap();
                let DataType::List(output) = &node.ty.data_type() else {
                    panic!("actual projected List");
                };
                assert_eq!(output.data_type(), original.data_type());
                assert_eq!(
                    unit.definition(args[1]).unwrap().ty.data_type(),
                    &DataType::Utf8View
                );
                eprintln!(
                    "ARRAY_STRUCT_SUBFIELD actual definition={id:?} binding={function:?} request={request:?} fieldNameSource={:?} result={:?}",
                    unit.definition(args[1]),
                    node.ty
                );
                seen += 1;
            }
        }
        assert!(
            seen > 0,
            "SQL field projection must publish its array struct subfield call"
        );
    }
}
#[test]
fn array_struct_subfield_actual_required_sql_compiler_closure() {
    for source in sources() {
        let results = novarocks_test_compile_to_execute::compiler_results::compiler_results(
            &source,
            &novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue(),
        );
        assert!(!results.is_empty());
        for (fragment, program) in results {
            program.unwrap_or_else(|error| {
                panic!("array struct field projection fragment {fragment:?}: {error:?}")
            });
        }
    }
}

#[test]
fn unused_mark_has_a_definition_but_no_probe_or_argument_use() {
    use super::late_call::{Control, decoded_programs};
    use arrow::{
        array::{ArrayRef, BooleanArray, Int32Array, ListArray, StringArray, StringViewArray},
        record_batch::{RecordBatch, RecordBatchOptions},
    };
    use novarocks_expression::{
        CompiledExpressionInstance, EvaluationInput, ExprEvaluationFailure,
        testkit::{CountingAllocator, PassThroughCallHost},
    };
    use novarocks_functions::{ScalarInvocationActivation, ScalarInvocationScope, Selection};
    use novarocks_scalar_types::ControlShape;
    use novarocks_test_compile_to_execute::programs::compiled_roots;
    use std::sync::Arc;

    for (extra, text) in [
        (", flag", "bad"),
        (", json_parse(s) IN (SELECT JSON '1')", "1"),
        (", json_parse(s) IN (SELECT JSON '1')", "bad"),
        ("", "9"),
    ] {
        let valid = extra.is_empty();
        let input = if valid { "CAST(s AS INTEGER)" } else { "1" };
        let sql = format!(
            "SELECT __array_struct_subfield(ARRAY[CAST(ROW({input}) AS ROW(id INTEGER))], 'id'{extra}) AS result FROM t"
        );
        let source = novarocks_sql_testkit::sql_source_with_declared_fields_in(
            crate::fixtures::product_functions(),
            &sql,
            &[
                Field::new("s", DataType::Utf8, true),
                Field::new("flag", DataType::Boolean, true),
            ],
        );
        let target = "builtin.scalar/__array_struct_subfield/v1";
        let mut definitions = 0;
        for fragment in source.plan().fragments().values() {
            for (_, unit, id, node) in novarocks_sql_testkit::unit_definitions(fragment) {
                let ExprKind::FunctionCall { function, args } = &node.kind else {
                    continue;
                };
                assert_ne!(
                    function.function_id.as_str(),
                    "builtin.scalar/json_parse/v1"
                );
                if function.function_id.as_str() != target {
                    continue;
                }
                definitions += 1;
                let request = unit.requests().get(id).unwrap();
                assert_eq!(args.len(), if valid { 2 } else { 3 });
                assert_eq!(request.logical_argument_count, args.len());
                assert_eq!(request.arguments.len(), args.len());
                assert!(matches!(
                    unit.definition(args[0]).unwrap().ty.data_type(),
                    DataType::List(_)
                ));
                assert_eq!(
                    unit.definition(args[1]).unwrap().ty.data_type(),
                    &DataType::Utf8View
                );
                if !valid {
                    let StaticFunctionArgument::Value {
                        constant: None,
                        value_type,
                    } = &request.arguments[2]
                    else {
                        panic!("expected an uncaptured mark")
                    };
                    assert!(value_type.nullable());
                    assert_eq!(value_type.data_type(), &DataType::Boolean);
                    assert_eq!(
                        unit.definition(args[2]).unwrap().ty.data_type(),
                        &DataType::Boolean
                    );
                }
            }
        }
        assert_eq!(definitions, 1);
        let mut evaluated = 0;
        for program in decoded_programs(&source) {
            for (site, unit, root) in compiled_roots(&program) {
                let Some(call) = unit.calls().get(&root.use_id) else {
                    continue;
                };
                if call.call_contract().function_id().as_str() != target {
                    continue;
                }
                let shape = &unit.control_flow().uses()[&root.use_id];
                if valid {
                    assert_eq!(shape.arguments.len(), 2)
                } else {
                    assert_eq!(shape.control, ControlShape::NoArguments);
                    assert!(shape.arguments.is_empty());
                }
                let schema = unit.scopes()[0].schema().clone();
                let columns = schema
                    .fields()
                    .iter()
                    .map(|f| -> ArrayRef {
                        match f.data_type() {
                            DataType::Boolean => Arc::new(BooleanArray::from(vec![true])),
                            DataType::Utf8 => Arc::new(StringArray::from(vec![text])),
                            DataType::Utf8View => Arc::new(StringViewArray::from(vec![text])),
                            ty => panic!("unexpected input {ty:?}"),
                        }
                    })
                    .collect();
                let batch = RecordBatch::try_new_with_options(
                    schema,
                    columns,
                    &RecordBatchOptions::new().with_row_count(Some(1)),
                )
                .unwrap();
                let mut frame = CompiledExpressionInstance::try_new_with_allocator(
                    unit.clone(),
                    site.root,
                    &Control,
                    Some(Arc::new(CountingAllocator::new(usize::MAX))),
                )
                .unwrap();
                let selection = Selection::all(1);
                let result = frame.evaluate(
                    EvaluationInput::Batch {
                        batch: &batch,
                        source: None,
                    },
                    ScalarInvocationScope::new(selection, selection),
                    ScalarInvocationActivation::Activated,
                    &Control,
                    &mut PassThroughCallHost,
                );
                if valid {
                    let values = result.unwrap();
                    assert!(values.errors().is_empty());
                    let list = values
                        .values()
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .unwrap();
                    assert_eq!(
                        list.value(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .iter()
                            .collect::<Vec<_>>(),
                        [Some(9)]
                    );
                } else {
                    let Err(ExprEvaluationFailure::Data(data)) = result else {
                        panic!("expected original arity error")
                    };
                    assert_eq!(
                        data.message(),
                        "array_struct_subfield expects 2 to 2 arguments, got 3"
                    );
                }
                evaluated += 1;
            }
        }
        assert_eq!(evaluated, 1);
    }
}
