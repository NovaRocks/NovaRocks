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
use novarocks_connector_api::PureConnectorProgramCatalog;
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
use novarocks_functions::{
    ConstantPolicy, ConstantValidation, FunctionBundleContributor, PureEngineFunctionCatalog,
    testkit::{bundle_metadata, scalar_subset},
};
use novarocks_local_compiler::{
    LocalCompileOptions, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{KernelAbiVersion, LocalProgram, ProgramNodeId, ProgramNodeKind};
use novarocks_numeric_functions::NumericFunctions;
use novarocks_physical_plan_testkit::system_relation::list_package;
use novarocks_plan_codec::{
    physical_package_v2::{PackageDecodeLimits, decode_fragment_package, encode_fragment_package},
    resource_preflight_v2::FragmentDecodeResourceModel,
};
use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
use novarocks_value_arrays::{ValueError, ValueViolation};
use novarocks_value_functions::ValueFunctions;
use prost::Message;
use std::{
    error::Error,
    num::NonZeroUsize,
    sync::{Arc, LazyLock},
    time::Duration,
};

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

// Use the same scalar declarations, DOP and constant policy as the direct
// compiled operator fixture. There are no connector sources in this program.
fn list_program(sort: bool, separate_batches: bool, nullable_row: bool) -> Arc<LocalProgram> {
    use novarocks_scalar_types::OperatorFunction::*;
    static FUNCTIONS: LazyLock<PureEngineFunctionCatalog> = LazyLock::new(|| {
        scalar_subset(
            &bundle_metadata(&[&NumericFunctions, &ValueFunctions]),
            &[Add, Multiply, Modulo, LessThan, GreaterThan].map(|op| op.catalog_name()),
        )
    });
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
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &FixtureControl)
            .unwrap();
    let validated =
        validate_fragment_connectors(Arc::new(decoded), &connectors, &FixtureControl).unwrap();
    let options = LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(4).unwrap(),
        root_sink_dop: Some(NonZeroUsize::MIN),
        kernel_abi: KernelAbiVersion::CURRENT,
        constants: ConstantValidation::bounded(ConstantPolicy {
            max_rows: 16,
            max_array_nodes: 128,
            max_logical_elements: 1024,
            max_retained_buffer_bytes: 1 << 20,
            max_type_depth: 64,
            max_type_nodes: 4096,
            max_dictionary_depth: 64,
            max_metadata_bytes: 1 << 20,
            max_library_validation_work: 1 << 20,
            max_library_validation_bytes: 1 << 20,
        }),
    };
    Arc::new(compile_fragment(validated, &FUNCTIONS, options, &FixtureControl).unwrap())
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

#[test]
fn system_relation_list_payload_runs_through_filter_project_and_name_sort() {
    for separate_batches in [false, true] {
        for nullable_row in [false, true] {
            let program = list_program(true, separate_batches, nullable_row);
            let chunks = run_funded_program_for_test(program, execution_functions()).unwrap();
            let names = chunks
                .iter()
                .flat_map(|chunk| {
                    chunk
                        .record_batch()
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .iter()
                })
                .collect::<Vec<_>>();
            assert_eq!(names, [Some("state_interval"), Some("state_manual")]);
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
        assert_sorted_list_output(std::slice::from_ref(&actual), &declared);
        // Exercise the production final author, not just the constructor probe.
        let actual = run_name_sort(&chunks, factory.clone());
        assert_sorted_list_output(&actual, &declared);
    }
}

fn assert_sorted_list_output(chunks: &[Chunk], declared: &ChunkSchemaRef) {
    let mut names = Vec::new();
    for actual in chunks {
        assert_eq!(
            actual.chunk_schema().slots()[1].typed_binding(),
            declared.slots()[1].typed_binding()
        );
        assert_eq!(
            actual.record_batch().column(1).data_type(),
            &DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
        );
        names.extend(
            actual
                .record_batch()
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter(),
        );
    }
    assert_eq!(names, [Some("state_interval"), Some("state_manual")]);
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
            assert_sorted_list_output(&sorted, &declared);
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
