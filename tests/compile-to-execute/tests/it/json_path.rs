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
                let dispatch = path.paths[0]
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

#[test]
fn json_table_items_and_columns_evaluate_after_the_package_round_trip() {
    use arrow::array::{AsArray, ListArray};
    use novarocks_functions::json_value;

    let fields = [Field::new("doc", DataType::Utf8, true)];
    let documents = [
        Some(r#"[{"a":7,"b":[1,2]},{"a":"x"},{}]"#),
        Some("[]"),
        None,
        Some("broken"),
        Some("null"),
    ];
    for (on_error, failing_rows) in [("", 0), (" ERROR ON ERROR", 1)] {
        let sql = format!(
            "SELECT j.n, j.a, j.b, j.i, j.k FROM t LEFT JOIN JSON_TABLE(doc, 'lax $[*]' COLUMNS (\
             n FOR ORDINALITY, \
             a INTEGER PATH 'lax $.a' DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR, \
             b VARCHAR FORMAT JSON PATH 'lax $.b' NULL ON ERROR, \
             NESTED PATH 'lax $.b[*] ? (@ > 1)' COLUMNS (i FOR ORDINALITY), \
             NESTED PATH 'lax $.a' COLUMNS (k FOR ORDINALITY)){on_error}) j ON TRUE"
        );
        let source =
            sql_source_with_declared_fields_in(crate::fixtures::product_functions(), &sql, &fields);
        let programs = crate::fixtures::compile_sql_package_roundtrip(&source, &fields, |_| {});
        let evaluate = |identity: &str, input: ArrayRef| {
            let (program, site, unit) = programs
                .values()
                .find_map(|program| {
                    compiled_roots(program).find_map(|(site, unit, root)| {
                        (unit
                            .calls()
                            .get(&root.use_id)?
                            .call_contract()
                            .function_id()
                            .as_str()
                            == format!("builtin.scalar/__json_path_{identity}/v1"))
                        .then_some((program, site, unit))
                    })
                })
                .unwrap_or_else(|| panic!("missing {identity} in {sql}"));
            let schema = unit.scopes()[0].schema().clone();
            let columns = schema
                .fields()
                .iter()
                .map(|field| {
                    if field.data_type() == input.data_type() {
                        input.clone()
                    } else if input.data_type() == &DataType::Utf8
                        && field.data_type() == &DataType::Utf8View
                    {
                        Arc::new(input.as_string::<i32>().iter().collect::<StringViewArray>())
                            as ArrayRef
                    } else {
                        arrow::array::new_null_array(field.data_type(), input.len())
                    }
                })
                .collect();
            let batch = RecordBatch::try_new(schema, columns).unwrap();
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
            let output = (values.values().clone(), values.errors().len());
            drop(values);
            drop(frame);
            (output, allocator)
        };

        let ((items, errors), allocator) = evaluate(
            "items",
            Arc::new(StringArray::from(documents.to_vec())) as ArrayRef,
        );
        assert_eq!(errors, failing_rows, "{sql}");
        let list = items.as_any().downcast_ref::<ListArray>().unwrap();
        let lengths: Vec<_> = (0..list.len())
            .map(|row| list.is_valid(row).then(|| list.value_length(row)))
            .collect();
        assert_eq!(lengths[..3], [Some(3), Some(0), None], "{sql}");
        assert_eq!(lengths[4], Some(1), "{sql}");
        if failing_rows == 0 {
            assert_eq!(lengths[3], Some(0), "{sql}");
        }

        // The padded row of an outer join carries no item: its columns are
        // NULL and do not take their ON EMPTY default.
        let first_rows = list.value(0).as_struct().clone();
        let first = first_rows.column(0).as_binary::<i64>().clone();
        let int64 = |array: &ArrayRef| -> Vec<_> {
            let values = array.as_primitive::<arrow::datatypes::Int64Type>();
            values.iter().collect()
        };
        assert_eq!(int64(first_rows.column(1)), [Some(1), Some(2), Some(3)]);
        // Siblings append to one array; each row holds only its own path.
        let lists = first_rows.column(2).as_list::<i32>();
        let nested: Vec<_> = (0..lists.len())
            .map(|row| {
                let rows = lists.value(row);
                let rows = rows.as_struct();
                assert_eq!(rows.num_columns(), 4, "{sql}");
                let own = |item: usize| {
                    let items = rows.column(item).as_binary::<i64>();
                    (0..items.len()).map(|row| items.is_valid(row)).collect()
                };
                let present: [Vec<bool>; 2] = [own(0), own(2)];
                (int64(rows.column(1)), int64(rows.column(3)), present)
            })
            .collect();
        assert_eq!(
            nested,
            [
                (
                    vec![Some(1), None],
                    vec![None, Some(1)],
                    [vec![true, false], vec![false, true]]
                ),
                (vec![None], vec![Some(1)], [vec![false], vec![true]]),
                (vec![], vec![], [vec![], vec![]]),
            ],
            "{sql}"
        );
        let item: LargeBinaryArray = first.iter().chain([None]).collect();
        let ((values, errors), _) = evaluate("value", Arc::new(item.clone()));
        assert_eq!(errors, 0, "{sql}");
        assert_eq!(
            values
                .as_primitive::<arrow::datatypes::Int32Type>()
                .iter()
                .collect::<Vec<_>>(),
            [Some(7), Some(-2), Some(-1), None],
            "{sql}"
        );
        let ((values, errors), _) = evaluate("query", Arc::new(item));
        assert_eq!(errors, 0, "{sql}");
        assert_eq!(
            values.as_string_view().iter().collect::<Vec<_>>(),
            [Some("[1,2]"), None, None, None],
            "{sql}"
        );
        assert!(matches!(
            json_value::Node::from_root(first.value(2))
                .unwrap()
                .kind()
                .unwrap(),
            json_value::Kind::Object(_)
        ));
        drop((first, first_rows));
        drop(items);
        assert_eq!(allocator.outstanding(), 0, "{sql}");
    }
}

#[test]
fn json_table_plans_survive_the_package_round_trip() {
    use arrow::array::{AsArray, ListArray};

    let fields = [Field::new("doc", DataType::Utf8, true)];
    let sql = "SELECT j.a, j.b, j.c FROM t, JSON_TABLE(doc, 'lax $[*]' AS r COLUMNS (\
         NESTED PATH 'lax $.a[*]' AS pa COLUMNS (a FOR ORDINALITY), \
         NESTED PATH 'lax $.b[*]' AS pb COLUMNS (b FOR ORDINALITY), \
         NESTED PATH 'lax $.c[*]' AS pc COLUMNS (c FOR ORDINALITY)) \
         PLAN (r INNER (pc CROSS (pb UNION pa)))) j";
    let source =
        sql_source_with_declared_fields_in(crate::fixtures::product_functions(), sql, &fields);
    let programs = crate::fixtures::compile_sql_package_roundtrip(&source, &fields, |_| {});
    let (program, site, unit) = programs
        .values()
        .find_map(|program| {
            compiled_roots(program).find_map(|(site, unit, root)| {
                let call = unit.calls().get(&root.use_id)?.call_contract();
                (call.function_id().as_str() == "builtin.scalar/__json_path_items/v1")
                    .then_some((program, site, unit))
            })
        })
        .expect("the path call");
    let documents = [
        r#"[{"a":[1],"b":[2,3]},{"a":[4],"b":[5],"c":[6,7]},{"c":[8]}]"#,
        "[]",
    ];
    let schema = unit.scopes()[0].schema().clone();
    let columns = schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            DataType::Utf8 => Arc::new(StringArray::from(documents.to_vec())) as ArrayRef,
            DataType::Utf8View => Arc::new(StringViewArray::from(documents.to_vec())),
            other => panic!("unexpected input {other}"),
        })
        .collect();
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    let mut frame = CompiledExpressionInstance::try_new_with_allocator(
        program.unit(site.unit).unwrap().clone(),
        site.root,
        &Control,
        Some(Arc::new(CountingAllocator::new(4 * 1024 * 1024))),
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
        .unwrap();
    let list = values
        .values()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let positions = |rows: &ArrayRef, column: usize| -> Vec<Option<i64>> {
        let column = rows.as_struct().column(column);
        column
            .as_primitive::<arrow::datatypes::Int64Type>()
            .iter()
            .collect()
    };
    // INNER keeps only the second object, at its original position.
    assert_eq!((list.value_length(0), list.value_length(1)), (1, 0));
    let items = list.value(0);
    assert_eq!(positions(&items, 1), [Some(2)]);
    let row = items.as_struct();
    assert_eq!(row.num_columns(), 4);
    assert_eq!(
        positions(&row.column(2).as_list::<i32>().value(0), 1),
        [Some(1), Some(2)]
    );
    // The second factor appends its branches in plan order.
    let union = row.column(3).as_list::<i32>().value(0);
    assert_eq!(positions(&union, 1), [Some(1), None]);
    assert_eq!(positions(&union, 3), [None, Some(1)]);
}
