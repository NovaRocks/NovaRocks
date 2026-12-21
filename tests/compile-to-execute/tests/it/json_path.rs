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

use crate::{
    compiler_results::{compile_options, compiler_results, validate_package},
    programs::compiled_roots,
};
use arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, LargeBinaryArray, StringArray, StringViewArray,
};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_expression::testkit::{CountingAllocator, PassThroughCallHost};
use novarocks_expression::{CompiledExpressionInstance, EvaluationInput};
use novarocks_functions::KernelEvaluationControl;
use novarocks_functions::KernelFailure;
use novarocks_functions::ScalarInvocationActivation;
use novarocks_functions::ScalarInvocationScope;
use novarocks_functions::Selection;
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_sql_testkit::packages::source_packages;
use novarocks_sql_testkit::sql_source_with_declared_fields_in;
use std::sync::Arc;

struct Control;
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
        panic!("SQL/JSON path may not wait outside its actual host")
    }
}

#[test]
fn json_path_package_qualifies_dispatch_and_effects_after_decode() {
    use novarocks_plan_codec::{
        physical_package_v2::{
            decode_fragment_package, encode_fragment_package, testkit::decode_limits,
        },
        resource_preflight_v2::FragmentDecodeResourceModel,
    };
    use novarocks_proto::{
        call_request::{json_path_dispatch, json_path_node},
        physical_semantics_v2::{OwnRowError, SimpleArgumentControl, argument_control},
    };
    use prost::Message;

    let model = FragmentDecodeResourceModel::try_new(&Control).unwrap();
    let functions = installed_builtin_owner_catalogue();
    for (path, mutation) in [
        ("1 + 2", "static"),
        ("$.a + 2", "dynamic"),
        ("$.a", "effect"),
    ] {
        let sql =
            format!("SELECT JSON_VALUE(doc, 'lax {path}' RETURNING BIGINT ERROR ON ERROR) FROM t");
        let source = sql_source_with_declared_fields_in(
            crate::fixtures::product_functions(),
            &sql,
            &[Field::new("doc", DataType::Utf8, true)],
        );
        let mut changed = false;
        for package in source_packages(&source).into_values() {
            let mut wire = encode_fragment_package(&package, &Control).unwrap();
            let original = wire.encode_to_vec();
            let Some(unit) = wire
                .fragment
                .as_mut()
                .unwrap()
                .nodes
                .iter_mut()
                .filter_map(|node| node.expressions.as_mut())
                .find(|unit| {
                    unit.requests
                        .iter()
                        .any(|request| request.json_path.is_some())
                })
            else {
                continue;
            };
            changed = true;
            if mutation == "effect" {
                let claim = unit
                    .claims
                    .as_mut()
                    .unwrap()
                    .entries
                    .iter_mut()
                    .filter_map(|entry| entry.effects.as_mut())
                    .find(|effect| {
                        effect.argument_control.as_ref().unwrap().kind
                            == Some(argument_control::Kind::Simple(
                                SimpleArgumentControl::JsonPath as i32,
                            ))
                    })
                    .unwrap();
                assert_eq!(claim.own_row_error, OwnRowError::MayRaise as i32);
                claim.own_row_error = OwnRowError::NoRowError as i32;
            } else {
                let path = unit
                    .requests
                    .iter_mut()
                    .find_map(|request| request.json_path.as_mut())
                    .unwrap();
                let dispatch = path
                    .nodes
                    .iter_mut()
                    .find_map(|node| {
                        let json_path_node::Kind::Binary(binary) = node.kind.as_mut()? else {
                            return None;
                        };
                        binary.dispatch.as_mut()?.kind.as_mut()
                    })
                    .unwrap();
                match dispatch {
                    json_path_dispatch::Kind::StaticRecipe(recipe) if mutation == "static" => {
                        recipe.operation.as_mut().unwrap().overload_id =
                            "fixture/foreign-overload/v1".into();
                    }
                    json_path_dispatch::Kind::DynamicDispatch(recipe) if mutation == "dynamic" => {
                        use novarocks_proto::call_request::json_path_dynamic_dispatch::Domain;
                        assert_eq!(recipe.domain, Domain::Numeric as i32);
                        recipe.domain = Domain::Comparable as i32;
                    }
                    _ => panic!("{mutation} has unexpected authored dispatch {dispatch:?}"),
                }
            }

            let prepare = |bytes: &[u8]| {
                let decoded = Arc::new(
                    decode_fragment_package(bytes, &model, &decode_limits(), &Control).unwrap(),
                );
                novarocks_local_compiler::compile_fragment(
                    validate_package(decoded),
                    &functions,
                    compile_options(),
                    &Control,
                )
            };
            prepare(&original).unwrap();
            let error = prepare(&wire.encode_to_vec())
                .expect_err("BE preparation must reject forged path facts");
            assert!(!error.is_unsupported());
            assert!(
                matches!(
                    error,
                    novarocks_local_compiler::FragmentCompileError::Owner { .. }
                ),
                "{mutation}: {error:?}"
            );
        }
        assert!(changed, "missing {mutation} fixture in {sql}");
    }
}

#[test]
fn json_path_scalar_entries_install_and_evaluate_in_the_normal_frame() {
    let passing = (1..=4094)
        .map(|index| format!("{index} AS v{index}"))
        .collect::<Vec<_>>()
        .join(",");
    let wide = format!(
        "JSON_VALUE(doc, 'lax $.a' PASSING {passing} RETURNING BIGINT DEFAULT BIGINT '7' ON EMPTY DEFAULT BIGINT '9' ON ERROR)"
    );
    let cases = [
        (wide.as_str(), "value", false),
        ("JSON_EXISTS(doc, 'lax $.a')", "exists", false),
        (
            "JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT DEFAULT BIGINT '7' ON EMPTY)",
            "value",
            false,
        ),
        (
            "JSON_QUERY(doc, 'lax $.a' WITH UNCONDITIONAL ARRAY WRAPPER)",
            "query",
            false,
        ),
        (
            "JSON_QUERY(doc, 'lax $.a' RETURNING JSON WITH UNCONDITIONAL ARRAY WRAPPER)",
            "query",
            false,
        ),
        (
            "JSON_VALUE(doc, 'lax $.a' RETURNING BIGINT DEFAULT BIGINT '1' / BIGINT '0' ON EMPTY DEFAULT BIGINT '8' ON ERROR)",
            "value",
            true,
        ),
    ];
    for (expression, identity, error_default) in cases {
        let sql = format!("SELECT {expression} FROM t");
        let fields = [Field::new("doc", DataType::Utf8, true)];
        let source =
            sql_source_with_declared_fields_in(crate::fixtures::product_functions(), &sql, &fields);
        let programs = compiler_results(&source, &installed_builtin_owner_catalogue());
        let mut checked = false;
        for program in programs.into_values() {
            let program = program.unwrap_or_else(|cause| panic!("{sql}: {cause}"));
            for (site, unit, root) in compiled_roots(&program) {
                let Some(call) = unit.calls().get(&root.use_id) else {
                    continue;
                };
                if call.call_contract().function_id().as_str()
                    != format!("builtin.scalar/__json_path_{identity}/v1")
                {
                    continue;
                }
                if expression == wide {
                    let invocation = &unit.control_flow().uses()[&root.use_id];
                    let novarocks_scalar_types::ControlShape::JsonPath(control) =
                        invocation.control
                    else {
                        panic!("JSON path control")
                    };
                    assert_eq!(control.inputs(), 4095);
                    assert!(control.has_empty_default() && control.has_error_default());
                    assert_eq!(invocation.arguments.len(), 4097);
                }
                let schema = unit.scopes()[0].schema().clone();
                let documents = [Some(r#"{"a":12}"#), Some("{}"), None, Some("broken")];
                let inputs: Vec<ArrayRef> = schema
                    .fields()
                    .iter()
                    .map(|field| match field.data_type() {
                        DataType::Utf8 => {
                            Arc::new(StringArray::from(documents.to_vec())) as ArrayRef
                        }
                        DataType::Utf8View => {
                            Arc::new(StringViewArray::from(documents.to_vec())) as ArrayRef
                        }
                        other => panic!("unexpected input {other:?}"),
                    })
                    .collect();
                let batch = RecordBatch::try_new(schema, inputs).unwrap();
                let allocator = Arc::new(CountingAllocator::new(4 * 1024 * 1024));
                let mut frame = CompiledExpressionInstance::try_new_with_allocator(
                    program.unit(site.unit).unwrap().clone(),
                    site.root,
                    &Control,
                    Some(allocator.clone()),
                )
                .unwrap();
                let selected = Selection::all(batch.num_rows());
                let values = frame
                    .evaluate(
                        EvaluationInput::Batch {
                            batch: &batch,
                            source: None,
                        },
                        ScalarInvocationScope::new(selected, selected),
                        ScalarInvocationActivation::Activated,
                        &Control,
                        &mut PassThroughCallHost,
                    )
                    .unwrap_or_else(|cause| panic!("{sql}: {cause}"));
                assert!(values.errors().is_empty(), "{sql}: {:?}", values.errors());
                let output = values.values().as_any();
                match identity {
                    "exists" => assert_eq!(
                        output
                            .downcast_ref::<BooleanArray>()
                            .unwrap()
                            .iter()
                            .collect::<Vec<_>>(),
                        [Some(true), Some(false), None, Some(false)],
                    ),
                    "value" => assert_eq!(
                        output
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .iter()
                            .collect::<Vec<_>>(),
                        if expression == wide {
                            [Some(12), Some(7), None, Some(9)]
                        } else if error_default {
                            [Some(12), Some(8), None, Some(8)]
                        } else {
                            [Some(12), Some(7), None, None]
                        },
                    ),
                    "query" => match values.values().data_type() {
                        DataType::Utf8View => assert_eq!(
                            output
                                .downcast_ref::<StringViewArray>()
                                .unwrap()
                                .iter()
                                .collect::<Vec<_>>(),
                            [Some("[12]"), None, None, None],
                        ),
                        DataType::Utf8 => assert_eq!(
                            output
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .iter()
                                .collect::<Vec<_>>(),
                            [Some("[12]"), None, None, None],
                        ),
                        DataType::LargeBinary => {
                            use novarocks_functions::json_value::{Kind, Node, Scalar};
                            let output = output.downcast_ref::<LargeBinaryArray>().unwrap();
                            assert_eq!(output.null_count(), 3);
                            let node = Node::from_root(output.value(0)).unwrap();
                            let Kind::Array(array) = node.kind().unwrap() else {
                                panic!("SQL/JSON result must carry its array wrapper");
                            };
                            assert_eq!(array.len(), 1);
                            assert!(matches!(
                                array.get(0).unwrap().unwrap().value.kind().unwrap(),
                                Kind::Scalar(Scalar::Integer(12)),
                            ));
                        }
                        other => panic!("unexpected JSON_QUERY result {other:?}"),
                    },
                    _ => unreachable!(),
                }
                drop(values);
                drop(frame);
                assert_eq!(
                    allocator.outstanding(),
                    0,
                    "{sql} retained memory after its last result"
                );
                checked = true;
            }
        }
        assert!(checked, "missing actual path expression for {sql}");
    }
}
