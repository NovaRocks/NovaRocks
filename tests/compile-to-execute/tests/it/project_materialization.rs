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
//! Actual SQL -> LocalCompiler -> Project -> RootResult materialization.

use crate::compiler_results::compiler_results_with_declared_read_fields;
use arrow::array::{Array, ArrayRef, Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use novarocks_execution::exec::chunk::{
    Chunk, ChunkSchema, RootArrayStorageError, validate_root_chunk,
};
use novarocks_execution::exec::operators::prepare_project_factory_for_test;
use novarocks_execution::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
use novarocks_execution::exec::pipeline::operator_factory::OperatorFactory;
use novarocks_execution::exec::pipeline::pipeline::representation_construction_profile;
use novarocks_execution::exec::pipeline::test_driver::TestDriver;
use novarocks_execution::runtime::scalar_memory::test_support::{
    query_memory_for_test, runtime_state_for_test,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind, StaticSinkProgram};
use std::sync::Arc;

// Preserve each SQL source declaration through the real package extraction and
// LocalCompiler author. The numeric-unary fixture intentionally admits only a
// single nonnull column and is not an author for these multi/nullable sources.
fn programs(
    functions: &novarocks_functions::PureEngineFunctionCatalog,
    source: novarocks_sql::compiler::SqlAuthoredPhysicalPlan,
    fields: &[Field],
) -> std::collections::BTreeMap<novarocks_physical_plan::FragmentId, Arc<LocalProgram>> {
    // Freeze the real application's root purpose from this same SQL result
    // declaration before the compiler publishes aliases to the source plan.
    let render = novarocks_sql::compiler::client_render_schema_from_port(
        source.plan().result_port(),
        novarocks_sql::compiler::RenderFamilyRequest::TrinoJson(
            &novarocks_result_types::TrinoJsonFacts {
                parametric_datetime: true,
                parametric_interval: false,
                variant: true,
                variant_binary: true,
                number: false,
            },
        ),
    )
    .expect("the original SQL result declares its client render schema");
    let source = source
        .with_root_output(novarocks_result_types::RootOutputContract::new(
            novarocks_result_types::RootProfileId::V1,
            novarocks_result_types::FrozenRootOutput::ClientRows(render),
        ))
        .expect("the same SQL source freezes its actual RootResult purpose");
    compiler_results_with_declared_read_fields(&source, fields, functions)
        .into_iter()
        .map(|(fragment, result)| {
            (
                fragment,
                Arc::new(result.expect(
                    "the original SQL Project must compile with its exact input declaration",
                )),
            )
        })
        .collect()
}

pub(super) fn run_project(
    program: Arc<LocalProgram>,
    node: Option<ProgramNodeId>,
    input: Chunk,
) -> Chunk {
    let execution =
        QueryExecutionId::new(QueryId::new(37, 307), AttemptId::new(1).unwrap()).unwrap();
    let state = runtime_state_for_test(query_memory_for_test(execution));

    let tracker =
        novarocks_execution::runtime::layout_probe::LayoutProbe::new("compiled numeric project");
    let errors = state.error_state();
    let factory = prepare_project_factory_for_test(program, node, errors.clone()).unwrap();
    let mut operator = factory.create(1, 0);

    operator.set_construction_factory(
        try_runtime_input_construction_factory(
            representation_construction_profile().unwrap(),
            tracker,
            errors,
        )
        .unwrap(),
    );
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    let mut output = TestDriver::new(operator.as_mut(), &state)
        .input_and_collect(input)
        .unwrap();
    assert_eq!(output.len(), 1);
    output.remove(0)
}

#[test]
fn numeric_arithmetic_project_preserves_concrete_carriers_through_the_root_boundary() {
    // The original count(*) - count(DISTINCT _row_id) corpus, including both
    // NULL sides, is unchanged. Signed division retains BIGINT and truncates
    // toward zero; the independent Float64 input keeps fractional division.
    let cases = [
        ("+", 12, 12, 12.0, 12.0),
        ("-", 0, 2, 0.0, 2.0),
        ("*", 36, 35, 36.0, 35.0),
        ("/", 1, 1, 1.0, 1.4),
        ("%", 0, 2, 0.0, 2.0),
    ];
    for mode in 0..2 {
        for (operation, first_int, last_int, first_float, last_float) in cases {
            let input_type = if mode == 1 {
                DataType::Float64
            } else {
                DataType::Int64
            };
            let output_type = if mode == 0 {
                DataType::Int64
            } else {
                DataType::Float64
            };
            let expression = format!("count_all {operation} count_distinct");
            let fields = [
                Field::new("count_all", input_type.clone(), true),
                Field::new("count_distinct", input_type, true),
            ];
            let functions = novarocks_functions::testkit::installed_bundles(&[
                &novarocks_numeric_functions::NumericFunctions,
                &novarocks_conversion_functions::ConversionFunctions,
            ]);
            let source = novarocks_sql_testkit::sql_source_with_declared_fields_in(
                functions.clone(),
                &format!("SELECT {expression} AS arithmetic_result FROM fixture"),
                &fields,
            );
            assert_eq!(
                source.plan().result_port().unwrap().fields[0]
                    .ty
                    .data_type(),
                &output_type
            );
            let programs = programs(&functions, source, &fields);
            // Select the actual computing Project by its frozen two-column
            // input port. A result alias/gather is not a second producer.
            let mut producers = Vec::new();
            for program in programs.values() {
                for node in program.graph().nodes() {
                    if let ProgramNodeKind::Project { input, exprs, .. } = node.kind() {
                        let parent = program.graph().nodes()[input.index()].output_layout();
                        if exprs.len() == 1
                            && matches!(
                                program.graph().nodes()[input.index()].kind(),
                                ProgramNodeKind::Scan { .. }
                            )
                            && parent.schema().fields().len() == 2
                            && node.output_layout().schema().fields().len() == 1
                        {
                            producers.push((program.clone(), node.local_id(), *input));
                        }
                    }
                }
            }
            assert_eq!(
                producers.len(),
                1,
                "one actual computing Project: {expression}"
            );
            let (program, node, input_node) = producers.pop().unwrap();
            let layout = program.graph().nodes()[input_node.index()].output_layout();
            let left: ArrayRef = if mode == 1 {
                Arc::new(Float64Array::from(vec![
                    Some(6.0),
                    None,
                    Some(7.0),
                    Some(6.0),
                ]))
            } else {
                Arc::new(Int64Array::from(vec![Some(6), None, Some(7), Some(6)]))
            };
            let right: ArrayRef = if mode == 1 {
                Arc::new(Float64Array::from(vec![
                    Some(6.0),
                    Some(2.0),
                    Some(5.0),
                    None,
                ]))
            } else {
                Arc::new(Int64Array::from(vec![Some(6), Some(2), Some(5), None]))
            };
            // The actual connector recipe keeps relation declaration order;
            // its frozen transport names are not the SQL column labels.
            // compiler_results_with_declared_read_fields checks each original
            // relation field against fields[ordinal] before freezing the scan.
            assert_eq!(layout.schema().fields().len(), fields.len());
            for (ordinal, declared) in fields.iter().enumerate() {
                assert_eq!(
                    layout.schema().field(ordinal).data_type(),
                    declared.data_type()
                );
                assert_eq!(
                    layout.schema().field(ordinal).is_nullable(),
                    declared.is_nullable()
                );
            }
            let columns = vec![left, right];
            let input = Chunk::try_new_with_chunk_schema(
                RecordBatch::try_new(layout.schema().clone(), columns).unwrap(),
                ChunkSchema::from_compiled_layout(layout).unwrap(),
            )
            .unwrap();
            let output = run_project(program, Some(node), input);
            if mode == 0 {
                assert_eq!(
                    output.columns()[0]
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                    &Int64Array::from(vec![Some(first_int), None, Some(last_int), None])
                );
            } else {
                assert_eq!(
                    output.columns()[0]
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap(),
                    &Float64Array::from(vec![Some(first_float), None, Some(last_float), None])
                );
            }
            validate_root_chunk(novarocks_result_types::RootOutputKind::ClientRows, &output)
                .expect("actual compiled arithmetic Project publishes a concrete standard carrier");
            let source_array = output.columns()[0].clone();
            let roots = programs
                .values()
                .filter(|program| {
                    matches!(
                        program.graph().sink(),
                        Some(StaticSinkProgram::RootResult(_))
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(roots.len(), 1);
            let root_program = roots[0];
            let layout =
                root_program.graph().nodes()[root_program.graph().root().index()].output_layout();
            assert_eq!(layout.schema().fields().len(), 1);
            assert_eq!(layout.schema().field(0).data_type(), &output_type);
            assert_eq!(
                layout.value_binding_at(0).unwrap(),
                output.chunk_schema().slots()[0].typed_binding()
            );
            // Supply the frozen RootResult port with the actual produced
            // array. No expression is evaluated again and no value is rebuilt.
            let input = Chunk::try_new_with_chunk_schema(
                RecordBatch::try_new(layout.schema().clone(), vec![source_array.clone()]).unwrap(),
                ChunkSchema::from_compiled_layout(layout).unwrap(),
            )
            .unwrap();
            let output = run_project(root_program.clone(), None, input);
            assert!(Arc::ptr_eq(&source_array, &output.columns()[0]));
            validate_root_chunk(novarocks_result_types::RootOutputKind::ClientRows, &output)
                .expect("actual compiled final boundary preserves the arithmetic array owner");
            let wrapped: ArrayRef = Arc::new(output.columns()[0].clone());
            assert_eq!(
                validate_root_chunk(
                    novarocks_result_types::RootOutputKind::ClientRows,
                    &Chunk::try_new_with_chunk_schema(
                        RecordBatch::try_new(output.record_batch().schema(), vec![wrapped])
                            .unwrap(),
                        output.chunk_schema_ref(),
                    )
                    .unwrap()
                ),
                Err(RootArrayStorageError::CarrierOuterOwnerMismatch),
                "producer correctness must not weaken root outer-owner rejection"
            );
        }
    }
}

#[test]
fn project_casts_final_output_to_declared_slot_type() {
    use arrow::array::Int32Array;
    let fields = [Field::new("k", DataType::Int64, false)];
    let functions = novarocks_functions::testkit::installed_bundles(&[
        &novarocks_numeric_functions::NumericFunctions,
        &novarocks_conversion_functions::ConversionFunctions,
    ]);
    let source = novarocks_sql_testkit::sql_source_with_declared_fields_in(
        functions.clone(),
        "SELECT CAST(k AS INT) AS out FROM fixture",
        &fields,
    );
    let programs = programs(&functions, source, &fields);
    let mut producers = Vec::new();
    for program in programs.values() {
        for node in program.graph().nodes() {
            if let ProgramNodeKind::Project { input, exprs, .. } = node.kind() {
                let parent = program.graph().nodes()[input.index()].output_layout();
                if exprs.len() == 1
                    && parent.schema().fields().len() == 1
                    && parent.schema().field(0).data_type() == &DataType::Int64
                    && node.output_layout().schema().field(0).data_type() == &DataType::Int32
                {
                    producers.push((program.clone(), node.local_id(), *input));
                }
            }
        }
    }
    assert_eq!(producers.len(), 1);
    let (program, node, input) = producers.pop().unwrap();
    let layout = program.graph().nodes()[input.index()].output_layout();
    let input = Chunk::try_new_with_chunk_schema(
        RecordBatch::try_new(
            layout.schema().clone(),
            vec![Arc::new(Int64Array::from(vec![1_i64, 2_i64]))],
        )
        .unwrap(),
        ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap();
    let output = run_project(program, Some(node), input);
    assert_eq!(
        output.record_batch().schema().field(0).data_type(),
        &DataType::Int32
    );
    let values = output
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("output column");
    assert_eq!(values.value(0), 1);
    assert_eq!(values.value(1), 2);
}
