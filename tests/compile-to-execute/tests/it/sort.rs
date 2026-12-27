// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! A SystemRelation keeps its List declaration through plan serialization,
//! Exchange, Project and both construction and execution of the final Sort.

use arrow::{
    array::{Array, ListArray, StringArray, UInt32Array},
    buffer::{NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::{DataType, Field},
};
use novarocks_aggregate_functions::AggregateFunctions;
use novarocks_execution::{
    exec::{
        chunk::{ArrayNormalizationStep, Chunk, ChunkSchemaRef},
        operators::{
            run_funded_program_for_test, run_sort_for_test,
            sort_test_support::{
                exchange_for_test, project_for_test, sort_publish_for_test, sort_slice_for_test,
            },
        },
        pipeline::{
            operator::{
                ConstructionFailure, InputConstructionFactory,
                input_construction::try_runtime_input_construction_factory,
            },
            pipeline::representation_construction_profile,
        },
    },
    runtime::{
        function_set::{ExecutionFunctionSetBuilder, SealedExecutionFunctionSet},
        layout_probe::LayoutProbe,
        runtime_state::RuntimeErrorState,
    },
};
use novarocks_failure_types::FailureProjection;
use novarocks_functions::FunctionBundleContributor;
use novarocks_local_program::{LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_local_program_testkit::system_relation::{compile_list, list_package};
use novarocks_plan_codec::{
    physical_package_v2::{PackageDecodeLimits, decode_fragment_package, encode_fragment_package},
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_value_arrays::{ValueError, ValueViolation};
use prost::Message;
use std::{error::Error, sync::Arc, time::Duration};

struct FixtureControl;
impl PureCompileControl for FixtureControl {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

impl novarocks_functions::KernelEvaluationControl for FixtureControl {
    fn checkpoint(&self, _: u32) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: Duration) -> Result<(), novarocks_functions::KernelFailure> {
        panic!("column metadata fixture never waits")
    }
}

fn execution_functions() -> Arc<SealedExecutionFunctionSet> {
    let mut builder = ExecutionFunctionSetBuilder::new();
    AggregateFunctions
        .contribute(builder.catalog_builder_mut())
        .unwrap();
    Arc::new(builder.seal().unwrap())
}

fn list_program(sort: bool, separate_batches: bool, nullable_row: bool) -> Arc<LocalProgram> {
    let package = list_package(sort, true, separate_batches, nullable_row);
    let wire = encode_fragment_package(&package, &FixtureControl)
        .unwrap()
        .encode_to_vec();
    let decoded = decode_fragment_package(
        &wire,
        &FragmentDecodeResourceModel::try_new(&FixtureControl).unwrap(),
        &PackageDecodeLimits::FROZEN,
        &FixtureControl,
    )
    .unwrap();
    compile_list(Arc::new(decoded))
}

fn exchanged_source(site: &str) -> (Chunk, Chunk, Arc<dyn InputConstructionFactory>) {
    let source =
        run_funded_program_for_test(list_program(false, false, false), execution_functions())
            .unwrap()
            .remove(0);
    let factory = try_runtime_input_construction_factory(
        representation_construction_profile().unwrap(),
        LayoutProbe::new(site),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap();
    let input = exchange_for_test(&source, factory.as_ref(), &FixtureControl)
        .unwrap()
        .remove(0);
    (source, input, factory)
}

// Sort the caller's actual input with the Sort node from a second decoded
// program. Running that program from its source would discard the Exchange.
fn run_name_sort(chunks: &[Chunk], construction: Arc<dyn InputConstructionFactory>) -> Vec<Chunk> {
    let program = list_program(true, false, false);
    let sort = program
        .graph()
        .nodes()
        .iter()
        .position(|node| matches!(node.kind(), ProgramNodeKind::Sort { .. }))
        .unwrap();

    run_sort_for_test(
        program,
        ProgramNodeId::new(sort),
        execution_functions(),
        construction,
        chunks,
    )
    .unwrap()
}

fn assert_sorted_rows(chunks: &[Chunk], nullable_row: bool) {
    let mut rows = Vec::new();
    for chunk in chunks {
        let columns = chunk.columns();
        let names = columns[0].as_any().downcast_ref::<StringArray>().unwrap();
        rows.extend(
            names
                .iter()
                .enumerate()
                .map(|(i, name)| (name, columns[1].is_null(i))),
        );
    }
    assert_eq!(
        rows,
        [
            (Some("state_interval"), nullable_row),
            (Some("state_manual"), false)
        ]
    );
}

#[test]
fn system_relation_list_payload_runs_through_filter_project_and_name_sort() {
    for separate_batches in [false, true] {
        for nullable_row in [false, true] {
            let program = list_program(true, separate_batches, nullable_row);
            let chunks = run_funded_program_for_test(program, execution_functions()).unwrap();
            assert_sorted_rows(&chunks, nullable_row);
            for chunk in chunks {
                assert_eq!(
                    chunk.record_batch().column(1).data_type(),
                    &DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)))
                );
            }
        }
    }
}

#[test]
fn system_relation_list_project_representation_keeps_declared_binding_through_sort() {
    let (source, input, factory) = exchanged_source("exchanged system relation sort");
    let declared = source.chunk_schema_ref();
    assert_eq!(
        input.chunk_schema().slots()[1].typed_binding(),
        declared.slots()[1].typed_binding()
    );
    assert_eq!(
        input.record_batch().column(1).data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
    );
    assert_eq!(
        declared.slots()[1].data_type(),
        &DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)))
    );
    let owner = factory.begin_typed_construction(&declared).unwrap();

    let projected = project_for_test(&input, declared.clone(), owner.as_ref()).unwrap();
    // The actual Exchange author permits nullable carrier children while the
    // complete declaration still forbids NULL values. Project preserves that
    // original representation and the same signed binding independently.
    assert_eq!(
        projected.chunk_schema().slots()[1].typed_binding(),
        declared.slots()[1].typed_binding()
    );
    assert_ne!(
        projected.record_batch().column(1).data_type(),
        declared.slots()[1].data_type()
    );

    let narrow = sort_slice_for_test(factory.as_ref(), &declared, &source, 0, 1).unwrap();
    let wide = sort_slice_for_test(factory.as_ref(), &declared, &projected, 1, 1).unwrap();
    let scenarios = [
        vec![projected.clone()],
        vec![narrow.clone(), wide.clone()],
        vec![wide, narrow],
    ];
    for (ordinal, chunks) in scenarios.into_iter().enumerate() {
        let owner = factory.begin_input_construction(&chunks[0]).unwrap();
        let indices = UInt32Array::from(if ordinal == 2 {
            vec![0_u32, 1]
        } else {
            vec![1_u32, 0]
        });

        let actual = sort_publish_for_test(
            factory.as_ref(),
            &declared,
            &chunks,
            Some(&indices),
            owner.as_ref(),
        )
        .unwrap();
        assert_sorted_list_output(std::slice::from_ref(&actual), &declared, false, true);
        // Exercise the production final author, not just the constructor probe.
        let actual = run_name_sort(&chunks, factory.clone());
        assert_sorted_list_output(&actual, &declared, false, false);
    }
}

fn assert_sorted_list_output(
    chunks: &[Chunk],
    declared: &ChunkSchemaRef,
    nullable_row: bool,
    wide: bool,
) {
    assert_sorted_rows(chunks, nullable_row);
    for actual in chunks {
        assert_eq!(
            actual.chunk_schema().slots()[1].typed_binding(),
            declared.slots()[1].typed_binding()
        );
        assert_eq!(
            actual.record_batch().column(1).data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Utf8, wide)))
        );
    }
}

#[test]
fn sort_preserves_masked_child_nulls_and_rejects_live_required_nulls() {
    let (source, exchanged, factory) = exchanged_source("sort hidden required child nulls");
    let declared = source.chunk_schema_ref();
    for masked in [true, false] {
        // Literal fixture data uses the actual permissive Exchange carrier.
        // Logical child requiredness still comes from the unchanged binding.
        let array = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 0, 1])),
            Arc::new(StringArray::from(vec![None::<&str>])),
            masked.then(|| NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let owner = factory.begin_typed_construction(&declared).unwrap();
        owner
            .observe(
                0,
                &[],
                ArrayNormalizationStep::CreateChunkColumns { channels: 2 },
            )
            .unwrap();
        let input = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            exchanged.chunk_schema_ref(),
            vec![exchanged.columns()[0].clone(), Arc::new(array)],
            2,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        );
        if masked {
            let input = input.expect("the parent NULL masks the required child NULL");

            let actual = sort_publish_for_test(
                factory.as_ref(),
                &declared,
                std::slice::from_ref(&input),
                None,
                owner.as_ref(),
            )
            .unwrap();
            assert_eq!(
                actual.chunk_schema().slots()[1].typed_binding(),
                declared.slots()[1].typed_binding()
            );
            assert_eq!(
                actual.record_batch().column(1).data_type(),
                exchanged.record_batch().column(1).data_type()
            );
            assert_eq!(actual.record_batch().column(1).null_count(), 1);
            let sorted = run_name_sort(std::slice::from_ref(&input), factory.clone());
            assert_sorted_list_output(&sorted, &declared, true, false);
            assert_eq!(
                sorted
                    .iter()
                    .map(|chunk| chunk.columns()[1].null_count())
                    .sum::<usize>(),
                1
            );
        } else {
            let error = input.expect_err("a live required child NULL remains forbidden");
            assert_eq!(
                error.failure_fact(),
                ValueError::Invariant(ValueViolation::RequiredNull).failure_fact()
            );
            let mut source: &dyn Error = &error;
            loop {
                if let Some(original) = source.downcast_ref::<ValueError>() {
                    assert!(matches!(
                        original,
                        ValueError::Invariant(ValueViolation::RequiredNull)
                    ));
                    break;
                }
                source = source
                    .source()
                    .expect("the original required child failure");
            }
        }
    }
}

#[test]
fn alternating_list_carriers_produce_one_declared_page() {
    let (source, exchanged, factory) = exchanged_source("interleaved list carriers");
    let declared = source.chunk_schema_ref();
    assert_ne!(
        source.columns()[1].data_type(),
        exchanged.columns()[1].data_type()
    );
    let output = run_name_sort(&[source, exchanged], factory);
    assert_eq!(output.len(), 1);
    let page = &output[0];
    assert_eq!(
        page.columns()[1].data_type(),
        declared.slots()[1].data_type()
    );
    assert_eq!(
        page.chunk_schema().slots()[1].typed_binding(),
        declared.slots()[1].typed_binding()
    );
    let names = page.columns()[0]
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        names.iter().collect::<Vec<_>>(),
        [
            Some("state_interval"),
            Some("state_interval"),
            Some("state_manual"),
            Some("state_manual")
        ]
    );
}
