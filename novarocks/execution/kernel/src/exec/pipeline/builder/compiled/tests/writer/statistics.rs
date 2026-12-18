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

//! Check the writer's partial and final statistics against the independent
//! DataSketches wire oracle and the connector's original relation metadata.

mod logical_finish;

use std::time::{Duration, Instant};

use arrow::array::{ArrayRef, Int32Array, ListArray, MapArray, StructArray};
use novarocks_connector_api::connector::write_stack::{
    ROOT_WRITE_RESULT_BLOB_TYPE_INDEX, ROOT_WRITE_RESULT_BODY_INDEX,
    ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX, ROOT_WRITE_RESULT_PROPERTIES_INDEX,
    WriterAuxiliaryChannel, WriterMultiplexSchema, WriterRowKind,
};
use novarocks_expression_types::{BoundFunction, PhysicalCallRequest};
use novarocks_functions::{
    AggregateStateFormatIdentity, EngineFunctionCatalogBuilder, FunctionBindingRequest, FunctionId,
    FunctionKind, FunctionOverloadId, FunctionResultType, InstalledPureKernel,
    PureEngineFunctionCatalog, PureImplementationDeclaration, PureImplementationId, PureKernelAbi,
};
use novarocks_functions::{ConstantValidation, FunctionBundleContributor};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_AGGREGATE_NAME, ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
    ICEBERG_THETA_STATE_FORMAT_IDENTITY, IcebergFunctionBundle, estimate_compact_theta,
};
use novarocks_local_program::KernelAbiVersion;
use novarocks_physical_plan::{
    AggregateBinding, AggregatePhase, AggregateSequenceId, ConstantPool, ConstantPoolId,
    ConstantReference, PhysicalCallSite, PlanLimits, StaticFunctionArgument, UnpivotConstant,
    WriterAggregateCall, WriterGroupedUnpivotMapping, WriterGroupedUnpivotSpec,
};
use novarocks_scalar_types::SemanticParameters;

use crate::exec::chunk::ChunkSchema;
use crate::exec::node::table_write_relation::WriterMultiplexRelationSchema;
use crate::exec::operators::compiled_writer::{
    compiled_table_finish_factory, compiled_table_writer_factory,
};
use crate::exec::operators::compiled_writer_statistics::CompiledFinishStatistics;
use crate::exec::operators::{TableFinishOperatorFactory, TableWriterOperatorFactory};
use crate::exec::pipeline::operator::Operator;
use crate::runtime::function_set::{ExecutionFunctionSetBuilder, SealedExecutionFunctionSet};
use crate::runtime::{ExecutionRuntime, ExecutionRuntimeConfig};

use crate::exec::pipeline::{
    input::RawInput,
    step::{AdmissionNext, InputResult, NextStep},
    test_driver::TestDriver,
};

use super::*;

pub(crate) fn compiled_statistics_writer_fixture()
-> (Arc<LocalProgram>, TableWriterRuntimeBinding, RuntimeState) {
    let program = compiled(0, &[], 1).writer;
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let binding = binding(&recorded);
    let state = statistics_state(theta_function_set());
    (program, binding, state)
}

pub(crate) fn compiled_statistics_finish_fixture()
-> (Arc<LocalProgram>, TableFinishRuntimeBinding, RuntimeState) {
    let program = compiled(0, &[], 1).finish;
    let binding = TableFinishRuntimeBinding::new(Arc::new(AcceptCarriers));
    let state = statistics_state(theta_function_set());
    (program, binding, state)
}

const THETA_OVERLOADS: [&str; 17] = [
    "boolean",
    "tinyint",
    "smallint",
    "int",
    "long",
    "float",
    "double",
    "decimal",
    "date",
    "time-micros",
    "timestamp-micros",
    "timestamp-nanos",
    "string",
    "large-string",
    "binary",
    "large-binary",
    "fixed",
];
const BLOB_TYPE: &str = "apache-datasketches-theta-v1";
const LIST_POOL: ConstantPoolId = ConstantPoolId::new(1);
const MAP_POOL: ConstantPoolId = ConstantPoolId::new(2);
// Independent SPI relation schema; slot numbering grants no call authority.
const EXPECTED_CHANNELS: [u32; 2] = [10_000, 10_001];

/// The compiled catalogue: the installed Iceberg bundle sealed with its
/// own pure owner.
fn theta_catalog() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    IcebergFunctionBundle.contribute(&mut builder).unwrap();
    builder
        .seal_pure(THETA_OVERLOADS.map(|suffix| InstalledPureKernel {
            function: FunctionId::try_new("parametric.aggregate/$iceberg_theta_stat/v1").unwrap(),
            kind: FunctionKind::Aggregate,
            implementation: PureImplementationDeclaration {
                overload:
                    FunctionOverloadId::try_new(format!("iceberg/theta-stat/{suffix}/v1")).unwrap(),
                implementation:
                    PureImplementationId::try_new(ICEBERG_THETA_IMPLEMENTATION_IDENTITY).unwrap(),
                abi: PureKernelAbi::AggregateV1,
            },
            aggregate_state_format: Some(
                AggregateStateFormatIdentity::try_new(ICEBERG_THETA_STATE_FORMAT_IDENTITY).unwrap(),
            ),
        }))
        .unwrap()
}

/// P14's metadata-only function-set owner seals the original definitions.
/// No erased aggregate implementation or legacy adapter is registered.
fn theta_function_set() -> Arc<SealedExecutionFunctionSet> {
    let mut builder = ExecutionFunctionSetBuilder::new();
    novarocks_functions::FunctionBundleContributor::contribute(
        &crate::test_catalogue::AggregateFunctions,
        builder.catalog_builder_mut(),
    )
    .unwrap();
    IcebergFunctionBundle
        .contribute(builder.catalog_builder_mut())
        .unwrap();
    Arc::new(builder.seal().unwrap())
}

fn statistics_state(function_set: Arc<SealedExecutionFunctionSet>) -> RuntimeState {
    let runtime = Arc::new(
        ExecutionRuntime::new(
            ExecutionRuntimeConfig {
                driver_threads: 1,
                driver_time_slice: crate::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
                exchange_send_buffer_bytes: 1024,
                partitioning_buffer_bytes:
                    crate::runtime::execution_runtime::DEFAULT_PARTITIONING_BUFFER_BYTES,
                operator_buffer_chunks: 1,
                local_exchange_buffer_mem_limit_per_driver: 1024,
                local_exchange_max_buffered_rows: 1024,
                runtime_filter_scan_wait_time_ms_override: None,
                runtime_filter_wait_timeout_ms_override: None,
                sink_io_worker_threads: 1,
                sink_io_max_blocking_threads: 1,
            },
            function_set,
            crate::runtime::execution_runtime::test_memory_manager(),
        )
        .unwrap(),
    );
    RuntimeState::for_local_execution(None, None, None, None, None, Some(runtime))
}

/// The connector field types the coordinator resolves each sketch over.
fn inputs() -> [FunctionValueType; 2] {
    [ty(DataType::Int64, false), ty(DataType::Utf8, true)]
}

fn theta_binding(
    catalog: &PureEngineFunctionCatalog,
    input: &FunctionValueType,
    phase: AggregatePhase,
) -> AggregateBinding {
    let arguments = [StaticFunctionArgument::Value {
        value_type: input.clone(),
        constant: None,
    }];
    let bound = catalog
        .metadata()
        .resolve_bound_trusted(
            ICEBERG_THETA_AGGREGATE_NAME,
            FunctionKind::Aggregate,
            FunctionBindingRequest {
                arguments: &arguments,
                logical_argument_count: 1,
                expected_result_type: None,
            },
            &FixtureControl,
        )
        .unwrap();
    let aggregate = bound.selected.aggregate.clone().unwrap();
    let FunctionResultType::Scalar(result_type) = bound.selected.result_type.clone() else {
        panic!("Theta returns one scalar")
    };
    AggregateBinding {
        function: BoundFunction {
            legacy_metadata: None,
            function_id: bound.function_id,
            overload: bound.selected.overload.clone(),
            kind: FunctionKind::Aggregate,
            argument_types: bound.selected.argument_types.clone(),
            result_type,
        },
        phase,
        logical_argument_count: 1,
        merge_state: Some(novarocks_physical_plan::AggregateMergeBinding {
            state_interpretation: None,
            state_argument_contract: aggregate.state_argument_contract,
            intermediate_type: aggregate.intermediate_type,
            state_format: aggregate.state_format,
        }),
    }
}

fn theta_request(binding: &AggregateBinding) -> PhysicalCallRequest {
    let [novarocks_scalar_types::FunctionArgumentType::Value(input)] =
        binding.function.argument_types.as_ref()
    else {
        panic!("Theta has one value argument")
    };
    PhysicalCallRequest {
        json_path: None,
        arguments: Box::from([StaticFunctionArgument::Value {
            value_type: input.clone(),
            constant: None,
        }]),
        logical_argument_count: 1,
        expected_result_type: None,
    }
}

fn constants() -> ConstantValidation {
    novarocks_functions::ConstantValidation::bounded(novarocks_functions::ConstantPolicy {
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
    })
}

/// The input-field ID lists `[1]` and `[2]` and one empty property map,
/// typed exactly as the Root relation's `input_fields` and `properties`.
fn pools() -> [(ConstantPoolId, ConstantPool); 2] {
    let root = root_write_result_schema();
    let list_type = ty(
        root.field(ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX)
            .data_type()
            .clone(),
        false,
    );
    let DataType::List(item) = &list_type.data_type() else {
        unreachable!()
    };
    let raw = ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>([
        Some(vec![Some(1)]),
        Some(vec![Some(2)]),
    ]);
    let lists = ListArray::try_new(
        Arc::clone(item),
        raw.offsets().clone(),
        raw.values().clone(),
        None,
    )
    .unwrap()
    .to_data();
    let list = ConstantPool::try_new(
        Arc::new(list_type.try_to_field("input_fields").unwrap()),
        list_type,
        lists,
        constants(),
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    let map_type = ty(
        root.field(ROOT_WRITE_RESULT_PROPERTIES_INDEX)
            .data_type()
            .clone(),
        false,
    );
    let DataType::Map(entries, sorted) = &map_type.data_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = entries.data_type() else {
        unreachable!()
    };
    let children = StructArray::try_new(
        fields.clone(),
        vec![
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ],
        None,
    )
    .unwrap();
    let empty = ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>([Some(Vec::<
        Option<i32>,
    >::new(
    ))]);
    let maps = MapArray::try_new(
        Arc::clone(entries),
        empty.offsets().clone(),
        children,
        None,
        *sorted,
    )
    .unwrap()
    .to_data();
    let map = ConstantPool::try_new(
        Arc::new(map_type.try_to_field("properties").unwrap()),
        map_type,
        maps,
        constants(),
        CompilePhase::Validate,
        &FixtureControl,
    )
    .unwrap();
    [(LIST_POOL, list), (MAP_POOL, map)]
}

fn with_requests<'a>(
    fragment: crate::exec::operators::family_fixture::constant_sources::Fragment,
    sites: impl Iterator<Item = (PhysicalCallSite, &'a AggregateBinding)>,
    catalog: &PureEngineFunctionCatalog,
    parameters: &SemanticParameters,
) -> crate::exec::operators::family_fixture::constant_sources::Fragment {
    let (fragment, constants) = fragment.into_parts();
    let mut entries = fragment
        .call_requests()
        .entries()
        .iter()
        .map(|(site, request)| (*site, request.clone()))
        .collect::<Vec<_>>();
    for (site, binding) in sites {
        entries.push((site, theta_request(binding)));
    }
    let fragment = fragment
        .with_call_requests_observed(entries, &FixtureControl)
        .unwrap();
    let frozen = family_fixture::freeze_materialized_writer_calls(
        &fragment,
        catalog,
        parameters,
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
        &FixtureControl,
    );
    let fragment = fragment
        .with_frozen_calls_observed(frozen, &FixtureControl)
        .unwrap();
    crate::exec::operators::family_fixture::constant_sources::Fragment::from_parts(
        fragment, constants,
    )
}

/// The two-fragment plan of `INSERT INTO t VALUES <rows>` into write
/// target `target`, collecting a Theta sketch of each column.
fn plan(target: u32, rows: &[(i64, Option<&str>)]) -> (PhysicalPlan, NodeId) {
    let fixture_sources = crate::exec::operators::family_fixture::constant_sources::Sources::new();

    let catalog = theta_catalog();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let ordinal = WriteTargetOrdinal::try_new(target).unwrap();
    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(1),
            &fixture_sources,
        );
    let source = builder.reserve_node_id().unwrap();
    // The source declaration comes from the same explicit connector-column
    // vocabulary used by the original Theta request, independently of
    // whether this particular fixture batch happens to contain NULL.
    let types = inputs();
    let values = types
        .iter()
        .enumerate()
        .map(|(ordinal, value_type)| {
            builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::NodeOutput {
                        node: source,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let cells = rows
        .iter()
        .map(|(int, text)| {
            let int = builder.constant(
                source,
                types[0].clone(),
                crate::exec::operators::family_fixture::constant_sources::i64(*int),
            );
            let text = builder.constant(
                source,
                types[1].clone(),
                match text {
                    Some(text) => crate::exec::operators::family_fixture::constant_sources::utf8(
                        (*text).into(),
                    ),
                    None => crate::exec::operators::family_fixture::constant_sources::null(),
                },
            );
            let unit = builder.unit(source).unwrap();
            let int = unit
                .root(int, EvaluationDemand::Value, RootScope::AllPorts)
                .unwrap();
            let text = unit
                .root(text, EvaluationDemand::Value, RootScope::AllPorts)
                .unwrap();
            Box::from([int, text])
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: source,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: source,
                columns: values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Values { rows: cells },
        })
        .unwrap();
    let writer = builder.reserve_node_id().unwrap();
    let mut fields = relation_fields(&mut builder, writer, false).into_vec();
    for channel in 0..2 {
        let value = builder
            .add_value(
                ty(DataType::Binary, true),
                ValueOrigin::WriterDerived {
                    writer_node: writer,
                    kind: WriterDerivedKind::RelationAuxiliary,
                },
            )
            .unwrap();
        fields.push(WriterRelationField {
            value,
            name: format!("auxiliary_channel_{channel}").into(),
            ty: ty(DataType::Binary, true),
            role: WriterRelationFieldRole::Auxiliary,
        });
    }
    let partial = AggregatePhase::Partial {
        sequence: AggregateSequenceId::new(1),
    };
    let partial_aggregates = (0..2)
        .map(|channel| WriterAggregateCall {
            input: values[channel],
            binding: theta_binding(&catalog, &inputs()[channel], partial),
            output: fields[4 + channel].value,
        })
        .collect::<Box<[_]>>();
    let draft = draft();
    let projected_target_fields_1: Box<[novarocks_physical_plan::WriterTargetField]> = draft
        .input()
        .fields_iter()
        .zip(&values)
        .map(|(binding, value)| WriterTargetField {
            storage_type: binding.storage_type().cloned(),
            projected: builder
                .add_value(
                    (ty(
                        binding.field().data_type().clone(),
                        binding.field().is_nullable(),
                    ))
                    .clone(),
                    novarocks_physical_plan::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: binding.field().name().clone().into(),
            token: binding.token(),
            input: *value,
            ty: ty(
                binding.field().data_type().clone(),
                binding.field().is_nullable(),
            ),
            hidden: false,
        })
        .collect();
    let partial_aggregates = partial_aggregates
        .iter()
        .cloned()
        .map(|mut call| {
            call.input = projected_target_fields_1
                .iter()
                .find(|field| field.input == call.input)
                .expect("fixture aggregate reads a projected field")
                .projected;
            call
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([source]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Unconstrained),
            output: OutputPort {
                node: writer,
                columns: fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: draft.payload().clone(),
                    write_target_ordinal: ordinal,
                    input: values.clone().into_boxed_slice(),
                    required_distribution: Distribution::Singleton,
                    target_fields: projected_target_fields_1,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: fields.clone().into_boxed_slice(),
                    },
                    partial_aggregates: partial_aggregates.clone(),
                },
            },
        })
        .unwrap();
    family_fixture::seal_no_call_units(&mut builder);
    let producer = with_requests(
        builder
            .finish_structure(
                writer,
                FragmentSink::Stream { edge: EDGE },
                dop(),
                PlanLimits::FROZEN,
                &FixtureControl,
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
        partial_aggregates.iter().enumerate().map(|(call, item)| {
            (
                PhysicalCallSite::WriterPartial {
                    node: writer,
                    call: call as u32,
                },
                &item.binding,
            )
        }),
        &catalog,
        &parameters,
    );

    let mut builder =
        crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
            FragmentId::new(2),
            &fixture_sources,
        );
    let exchange = builder.reserve_node_id().unwrap();
    let imported = fields
        .iter()
        .map(|field| {
            let value = builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge: EDGE,
                        source_value: field.value,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: field.name.clone(),
                ty: field.ty.clone(),
                role: field.role,
            }
        })
        .collect::<Box<[_]>>();
    let mapping = fields
        .iter()
        .zip(&imported)
        .map(|(a, b)| (a.value, b.value))
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: exchange,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: exchange,
                columns: imported.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::ExchangeSource {
                edge: EDGE,
                imports: mapping.clone(),
            },
        })
        .unwrap();
    let finish = builder.reserve_node_id().unwrap();
    let outputs = relation_fields(&mut builder, finish, true);
    let final_phase = AggregatePhase::Final {
        sequence: AggregateSequenceId::new(1),
    };
    let final_aggregates = (0..2)
        .map(|channel| {
            let binding = theta_binding(&catalog, &inputs()[channel], final_phase);
            let output = builder
                .add_value(
                    binding.function.result_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: finish,
                        kind: WriterDerivedKind::RelationAuxiliary,
                    },
                )
                .unwrap();
            WriterAggregateCall {
                input: imported[4 + channel].value,
                binding,
                output,
            }
        })
        .collect::<Box<[_]>>();
    let grouping_output = builder
        .add_value(
            ty(DataType::Int32, false),
            ValueOrigin::WriterDerived {
                writer_node: finish,
                kind: WriterDerivedKind::GroupingKey,
            },
        )
        .unwrap();
    let mappings = (0..2u32)
        .map(|channel| {
            let blob = builder.constant(
                finish,
                ty(DataType::Utf8, false),
                crate::exec::operators::family_fixture::constant_sources::utf8(BLOB_TYPE.into()),
            );
            let blob = builder
                .unit(finish)
                .unwrap()
                .root(blob, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap();
            WriterGroupedUnpivotMapping {
                write_target_ordinal: ordinal,
                input: final_aggregates[channel as usize].output,
                constants: Box::from([
                    UnpivotConstant::Int32List(ConstantReference {
                        pool: LIST_POOL,
                        ordinal: channel,
                    }),
                    UnpivotConstant::Scalar(blob),
                    UnpivotConstant::Utf8Map(ConstantReference {
                        pool: MAP_POOL,
                        ordinal: 0,
                    }),
                ]),
            }
        })
        .collect::<Box<[_]>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: finish,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([property(Distribution::Singleton)]),
            output_properties: property(Distribution::Singleton),
            output: OutputPort {
                node: finish,
                columns: outputs.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: novarocks_physical_plan::FinishCountMode::WriterReported,
                inputs: novarocks_physical_plan::FinishInputs {
                    writer_results: 0,
                    summaries: Default::default(),
                },
                summaries: Default::default(),
                expected_target_ordinals: Box::from([ordinal]),
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: imported.clone(),
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: outputs.clone(),
                },
                final_aggregates: final_aggregates.clone(),
                grouped_unpivot: Some(WriterGroupedUnpivotSpec {
                    statistics_target_ordinals: Box::from([ordinal]),
                    grouping_input: imported[1].value,
                    grouping_output,
                    passthrough_output: outputs[1].value,
                    value_output: outputs[ROOT_WRITE_RESULT_BODY_INDEX].value,
                    literal_outputs: Box::from([
                        outputs[ROOT_WRITE_RESULT_INPUT_FIELDS_INDEX].value,
                        outputs[ROOT_WRITE_RESULT_BLOB_TYPE_INDEX].value,
                        outputs[ROOT_WRITE_RESULT_PROPERTIES_INDEX].value,
                    ]),
                    mappings,
                    max_output_rows: 1024,
                    max_output_bytes: 1 << 20,
                }),
            }),
        })
        .unwrap();
    family_fixture::seal_no_call_units(&mut builder);
    let consumer = with_requests(
        builder
            .finish_structure(
                finish,
                FragmentSink::Result,
                dop(),
                PlanLimits::FROZEN,
                &FixtureControl,
                novarocks_physical_plan::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
        final_aggregates.iter().enumerate().map(|(call, item)| {
            (
                PhysicalCallSite::WriterFinal {
                    node: finish,
                    call: call as u32,
                },
                &item.binding,
            )
        }),
        &catalog,
        &parameters,
    );

    let mut plan = crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
        PlanVersionId::try_new([8; 16]).unwrap(),
        &fixture_sources,
    )
    .with_semantic_parameters(parameters);
    for (id, pool) in pools() {
        plan.insert_constant_pool(id, pool).unwrap();
    }
    plan.add_fragment(producer).unwrap();
    plan.add_fragment(consumer).unwrap();
    plan.add_edge(Edge {
        role: novarocks_physical_plan::OutputRole::WriterResults,
        delivery: novarocks_physical_plan::DeliveryRequirement::MustDrain,
        id: EDGE,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: FragmentId::new(1),
            projection: fields.iter().map(|field| field.value).collect(),
        },
        destination: EdgeDestination {
            fragment: FragmentId::new(2),
            node: exchange,
            receive_mapping: mapping,
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
    plan.set_result_port(ResultPort {
        fragment: FragmentId::new(2),
        output: OutputPort {
            node: finish,
            columns: outputs.iter().map(|field| field.value).collect(),
        },
        fields: outputs
            .iter()
            .map(|field| ResultField {
                domain: crate::test_result_domain::result_value_domain(&field.ty),
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .unwrap();
    (
        plan.finish_observed(&FixtureControl)
            .unwrap_or_else(|error| panic!("the statistics plan validates: {error:?}")),
        exchange,
    )
}

struct Compiled {
    writer: Arc<LocalProgram>,
    finish: Arc<LocalProgram>,
    receiver: NodeId,
}

fn compiled(target: u32, rows: &[(i64, Option<&str>)], writer_dop: usize) -> Compiled {
    compiled_with_finish_package(target, rows, writer_dop, 1, |package| package)
}

fn compiled_with_finish_package(
    target: u32,
    rows: &[(i64, Option<&str>)],
    writer_dop: usize,
    finish_dop: usize,
    finish_package: impl FnOnce(FragmentPackage) -> FragmentPackage,
) -> Compiled {
    let catalog = theta_catalog();
    let ordinal = WriteTargetOrdinal::try_new(target).unwrap();
    let (plan, receiver) = plan(target, rows);
    let mut pruning = BTreeMap::new();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        pruning.insert(
            id,
            FrozenFragmentPruning::try_new(id, vec![], &FixtureControl).unwrap(),
        );
        admissions.insert(id, admission());
    }
    let mut packages = extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::from([(ordinal, draft())]),
        &pruning,
        &admissions,
        &FixtureControl,
    )
    .unwrap();
    let finish = packages.remove(&FragmentId::new(2)).unwrap();
    packages.insert(FragmentId::new(2), finish_package(finish));
    let connector = adapter().binding().descriptor().connector_name.clone();
    let connectors = PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(
            connector.clone(),
            false,
            true,
        )],
        vec![PureConnectorProgramDefinition::new(
            connector,
            None,
            Some(Arc::new(KeepDraft)
                as Arc<
                    dyn ConnectorWriteRecipeCompiler<Error = ConnectorError>,
                >),
        )],
        &FixtureControl,
    )
    .unwrap();
    let mut compile = |fragment: FragmentId, dop: usize, root_sink: bool| {
        let validated = validate_fragment_connectors(
            Arc::new(packages.remove(&fragment).unwrap()),
            &connectors,
            &FixtureControl,
        )
        .unwrap();
        Arc::new(
            compile_fragment(
                validated,
                &catalog,
                LocalCompileOptions {
                    pipeline_dop: NonZeroUsize::new(dop).unwrap(),
                    root_sink_dop: root_sink.then(|| NonZeroUsize::new(1).unwrap()),
                    kernel_abi: KernelAbiVersion::CURRENT,
                    constants: constants(),
                },
                &FixtureControl,
            )
            .unwrap_or_else(|error| panic!("the statistics fragment compiles: {error}")),
        )
    };
    Compiled {
        writer: compile(FragmentId::new(1), writer_dop, false),
        finish: compile(FragmentId::new(2), finish_dop, true),
        receiver,
    }
}

fn binding(recorded: &Arc<Mutex<Recorded>>) -> TableWriterRuntimeBinding {
    TableWriterRuntimeBinding::try_new(
        writer_handle(),
        Arc::new(RecordingExecution {
            catalog_handle: catalog_handle(),
            recorded: Arc::clone(recorded),
            expected_fields: target_fields(),
        }),
        TableWriterPhysicalContextTemplate::new([1; 16], 1, [2; 16], 0),
        request_context(),
        Arc::new(TestFragmentEncoder),
    )
    .unwrap()
}

/// One input page per driver, over the compiled writer's actual input
/// port: the Values layout both writers read by slot.
fn page(program: &LocalProgram, rows: &[(i64, Option<&str>)]) -> Chunk {
    let root = program.graph().root();
    let ProgramNodeKind::TableWriter { input, .. } = program.graph().nodes()[root.index()].kind()
    else {
        panic!("a writer program")
    };
    let layout = program.graph().nodes()[input.index()].output_layout();
    let batch = RecordBatch::try_new(
        Arc::clone(layout.schema()),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|(int, _)| *int).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                rows.iter().map(|(_, text)| *text).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    Chunk::try_new_with_chunk_schema(
        batch,
        crate::exec::chunk::ChunkSchema::from_compiled_layout(layout).unwrap(),
    )
    .unwrap()
}

fn expected_multiplex() -> WriterMultiplexRelationSchema {
    WriterMultiplexRelationSchema::try_new(
        WriterMultiplexSchema::try_new(
            EXPECTED_CHANNELS
                .iter()
                .enumerate()
                .map(|(channel, slot)| {
                    WriterAuxiliaryChannel::try_new(
                        *slot,
                        format!("auxiliary_channel_{channel}"),
                        ty(DataType::Binary, true),
                    )
                    .unwrap()
                })
                .collect(),
        )
        .unwrap(),
    )
    .unwrap()
}

fn poll_typed(
    operator: &mut Box<dyn Operator>,
    state: &RuntimeState,
) -> crate::runtime::task::ExecutionResult<Vec<Chunk>> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut calls = TestDriver::new(operator.as_mut(), state);
    let mut output = Vec::new();
    loop {
        if let Some(error) = state.error() {
            return Err(error);
        }
        assert!(
            Instant::now() <= deadline,
            "timed out waiting for operator output"
        );
        let step = calls.drive()?;
        if let Some(chunk) = step.output {
            output.push(chunk);
        }
        match step.next {
            NextStep::Finished => return Ok(output),
            NextStep::Wait(_) => std::thread::sleep(Duration::from_millis(2)),
            NextStep::Runnable => {}
            NextStep::NeedInput => panic!("fixture signaled EOS before finalization"),
        }
    }
}

fn poll(operator: &mut Box<dyn Operator>, state: &RuntimeState) -> Result<Vec<Chunk>, String> {
    poll_typed(operator, state).map_err(|error| error.to_string())
}

/// One actual writer admission and accepted continuation, preserving raw
/// custody across asynchronous queue capacity and the original deadline.
fn deliver_writer_input(
    operator: &mut dyn Operator,
    state: &RuntimeState,
    chunk: Chunk,
) -> crate::runtime::task::ExecutionResult<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut calls = TestDriver::new(operator, state);
    let mut input = RawInput::for_test(chunk);
    let mut step = loop {
        assert!(Instant::now() < deadline, "the writer accepts its page");
        match calls.try_push(input) {
            InputResult::Accepted(result) => break result?,
            InputResult::Rejected { failure, .. } => return Err(failure),
            InputResult::Deferred {
                input: returned,
                next,
            } => {
                input = returned;
                match next {
                    AdmissionNext::Wait(_) => std::thread::sleep(Duration::from_millis(2)),
                    AdmissionNext::ResumeExisting => {
                        assert!(calls.drive()?.output.is_none(), "no prefix before EOS");
                    }
                }
            }
        }
    };
    loop {
        assert!(
            step.output.is_none(),
            "writer publishes only after input EOS"
        );
        if matches!(step.next, NextStep::NeedInput) {
            return Ok(());
        }
        assert!(
            !matches!(step.next, NextStep::Finished),
            "accepted writer input remains open"
        );
        assert!(Instant::now() < deadline, "the accepted writer page drains");
        if matches!(step.next, NextStep::Wait(_)) {
            std::thread::sleep(Duration::from_millis(2));
        }
        step = calls.drive()?;
    }
}

/// Direct-operator fixtures use the same original runtime tracker/control
/// factory as pipeline preparation. There is no pure or simulated creator.
fn install_statistics_construction(
    operator: &mut dyn Operator,
    state: &RuntimeState,
) -> Arc<crate::runtime::layout_probe::LayoutProbe> {
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    let tracker =
        crate::runtime::layout_probe::LayoutProbe::new("compiled-statistics-direct-operator");

    if operator.creates_typed_storage() {
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            Arc::clone(&tracker),
            state.error_state(),
        )
        .unwrap();
        operator.set_construction_factory(factory);
    }
    tracker
}

fn prepared_final_operator(
    statistics: &dyn crate::exec::operators::table_finish::FinishStatisticsFactory,
    state: &RuntimeState,
) -> (
    Box<dyn Operator>,
    Arc<crate::runtime::layout_probe::LayoutProbe>,
) {
    let tracker = crate::runtime::layout_probe::LayoutProbe::new("compiled-final-construction");
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(), tracker.clone(), state.error_state(),
    ).unwrap();
    let mut operator = statistics.final_aggregate(state, factory.as_ref()).unwrap();

    operator.set_construction_factory(factory);
    (operator, tracker)
}

/// Run one writer per driver over that driver's pages; each driver's
/// complete writer relation, in emission order.
fn run_writer(
    factory: &TableWriterOperatorFactory,
    pages: &[Vec<Chunk>],
    state: &RuntimeState,
) -> Vec<Vec<Chunk>> {
    let dop = pages.len() as i32;
    pages
        .iter()
        .enumerate()
        .map(|(driver, pages)| {
            let mut operator = factory.create(dop, driver as i32);
            install_statistics_construction(operator.as_mut(), state);
            operator.prepare().unwrap();
            operator.bind_runtime_state(state).unwrap();
            operator.activate(state).unwrap();
            for page in pages {
                deliver_writer_input(operator.as_mut(), state, page.clone()).unwrap();
            }
            operator.finish_for_test(state).unwrap();
            poll(&mut operator, state).unwrap()
        })
        .collect()
}

/// Run one finish over every writer relation chunk, each re-slotted to
/// the finish's own receiver port as the exchange delivers it.
fn run_finish_typed(
    factory: &TableFinishOperatorFactory,
    relation: &crate::exec::chunk::ChunkSchemaRef,
    chunks: &[Chunk],
    state: &RuntimeState,
) -> crate::runtime::task::ExecutionResult<Vec<Chunk>> {
    let mut operator = factory.create(1, 0);
    install_statistics_construction(operator.as_mut(), state);
    operator.prepare()?;
    operator.bind_runtime_state(state)?;
    operator.activate(state)?;
    for chunk in chunks {
        let delivered =
            Chunk::try_new_with_chunk_schema(chunk.record_batch().clone(), Arc::clone(relation))
                .unwrap();
        crate::exec::operators::table_finish::complete_table_finish_input(
            operator.as_mut(),
            state,
            delivered,
        )?;
    }
    operator.finish_for_test(state)?;
    poll_typed(&mut operator, state)
}

fn run_finish(
    factory: &TableFinishOperatorFactory,
    relation: &crate::exec::chunk::ChunkSchemaRef,
    chunks: &[Chunk],
    state: &RuntimeState,
) -> Result<Vec<Chunk>, String> {
    run_finish_typed(factory, relation, chunks, state).map_err(|error| error.to_string())
}

fn compiled_relation(program: &LocalProgram) -> crate::exec::chunk::ChunkSchemaRef {
    let root = program.graph().root();
    let ProgramNodeKind::TableFinish {
        writer_multiplex_layout,
        ..
    } = program.graph().nodes()[root.index()].kind()
    else {
        panic!("a finish program")
    };
    ChunkSchema::from_compiled_layout(writer_multiplex_layout).unwrap()
}

// Retain the old comparison fixture's explicit correspondence check on
// the real projection and genuine installed partial handles, without
// constructing an independent legacy occurrence or executable adapter.
fn assert_partial_correspondence(compiled: &Compiled) {
    let root = compiled.writer.graph().root();
    let ProgramNodeKind::TableWriter {
        projection,
        partial_aggregates,
        ..
    } = compiled.writer.graph().nodes()[root.index()].kind()
    else {
        panic!("actual compiled writer");
    };
    for (channel, _) in partial_aggregates.iter().enumerate() {
        let site = novarocks_local_program::ProgramCallSite::WriterPartial {
            node: root,
            call: u32::try_from(channel).unwrap(),
        };
        let Some(novarocks_local_program::ProgramStateTemplate::Aggregate { kernel, .. }) =
            compiled.writer.state_template(site)
        else {
            panic!("actual frozen partial handle");
        };
        let actual = FunctionValueType::try_from_typed_binding(
            projection.layout.value_binding_at(channel).unwrap().clone(),
        )
        .unwrap();
        let selected = kernel.contract().logical_argument_types().next().unwrap();
        assert!(
            actual
                .fits_value_type_observed(selected, || Ok::<
                    (),
                    novarocks_scalar_types::ValueTypeError,
                >(()))
                .unwrap(),
            "real compiled projection must fit its exact selected origin: actual={actual:?}, selected={selected:?}"
        );
    }
}

// Independent Apache DataSketches wire oracle. The declared fixture has
// BIGINT canonical bytes in little-endian order and raw UTF-8 strings.
// This calls neither the legacy adapter nor the installed NovaRocks kernel.
fn expected_theta(rows: &[(i64, Option<&str>)]) -> [Vec<u8>; 2] {
    use datasketches::hash::value::raw_bytes;
    use datasketches::theta::ThetaSketchBuilder;
    let mut numbers = ThetaSketchBuilder::default().lg_k(12).build().unwrap();
    let mut strings = ThetaSketchBuilder::default().lg_k(12).build().unwrap();
    for (number, text) in rows {
        numbers.update(raw_bytes::from_slice(&number.to_le_bytes()));
        if let Some(text) = text {
            strings.update(raw_bytes::from_slice(text.as_bytes()));
        }
    }
    let compact = |sketch: datasketches::theta::ThetaSketch| {
        let compact = sketch.compact(true);
        if compact.is_empty() {
            // Ordered compact-v3 empty preamble, no hash payload.
            vec![1, 3, 3, 0, 0, 0x1e, 0, 0]
        } else {
            compact.serialize()
        }
    };
    [compact(numbers), compact(strings)]
}

fn expected_writer_batches(target: u32, rows: &[(i64, Option<&str>)]) -> Vec<RecordBatch> {
    let sketches = expected_theta(rows);
    let relation = expected_multiplex();
    let schema = relation.chunk_schema().arrow_schema_ref();
    let batch =
        |kind: WriterRowKind, count: Option<i64>, fragment: Option<&[u8]>, partial: bool| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int8Array::from(vec![kind.to_wire()])) as ArrayRef,
                    Arc::new(Int32Array::from(vec![i32::try_from(target).unwrap()])),
                    Arc::new(Int64Array::from(vec![count])),
                    Arc::new(BinaryArray::from(vec![fragment])),
                    Arc::new(BinaryArray::from(vec![
                        partial.then_some(sketches[0].as_slice()),
                    ])),
                    Arc::new(BinaryArray::from(vec![
                        partial.then_some(sketches[1].as_slice()),
                    ])),
                ],
            )
            .unwrap()
        };
    // Two small compact bodies fit one packed partial row. It precedes
    // the separate row-count and the connector's one fixed staged fragment.
    vec![
        batch(WriterRowKind::AggregatePartial, None, None, true),
        batch(
            WriterRowKind::RowCount,
            Some(i64::try_from(rows.len()).unwrap()),
            None,
            false,
        ),
        batch(WriterRowKind::CommitFragment, None, Some(b"staged"), false),
    ]
}

// Fixed SPI root rows: kind, target, count, fragment, one input field id,
// artifact body. These are expected data, not output read back as an oracle.
type ExpectedRootRow = (
    i8,
    Option<i32>,
    Option<i64>,
    Option<Vec<u8>>,
    Option<i32>,
    Option<Vec<u8>>,
);
fn expected_root_batch(rows: &[ExpectedRootRow]) -> RecordBatch {
    let schema = root_write_result_schema();
    let DataType::List(item) = schema.field(4).data_type() else {
        unreachable!()
    };
    let lists = ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>(
        rows.iter().map(|row| row.4.map(|id| vec![Some(id)])),
    );
    let lists = ListArray::new(
        item.clone(),
        lists.offsets().clone(),
        lists.values().clone(),
        lists.nulls().cloned(),
    );
    let DataType::Map(entries, sorted) = schema.field(7).data_type() else {
        unreachable!()
    };
    let DataType::Struct(fields) = entries.data_type() else {
        unreachable!()
    };
    let children = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
            Arc::new(StringArray::from(Vec::<&str>::new())),
        ],
        None,
    );
    let maps = MapArray::try_new(
        entries.clone(),
        arrow::buffer::OffsetBuffer::new(arrow::buffer::ScalarBuffer::from(vec![
            0_i32;
            rows.len() + 1
        ])),
        children,
        Some(arrow::buffer::NullBuffer::from(
            rows.iter().map(|row| row.4.is_some()).collect::<Vec<_>>(),
        )),
        *sorted,
    )
    .unwrap();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int8Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int32Array::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(BinaryArray::from(
                rows.iter().map(|row| row.3.as_deref()).collect::<Vec<_>>(),
            )),
            Arc::new(lists),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| row.4.map(|_| BLOB_TYPE))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(BinaryArray::from(
                rows.iter().map(|row| row.5.as_deref()).collect::<Vec<_>>(),
            )),
            Arc::new(maps),
            arrow::array::new_null_array(&DataType::Int64, rows.len()),
            arrow::array::new_null_array(&DataType::Int64, rows.len()),
            arrow::array::new_null_array(&DataType::Int64, rows.len()),
            arrow::array::new_null_array(&DataType::FixedSizeBinary(16), rows.len()),
        ],
    )
    .unwrap()
}
fn expected_root_batches(
    target: u32,
    drivers: usize,
    rows: &[(i64, Option<&str>)],
) -> Vec<RecordBatch> {
    use novarocks_connector_api::connector::write_stack::RootRowKind;
    let target = i32::try_from(target).unwrap();
    let sketches = expected_theta(rows);
    vec![
        expected_root_batch(&[(
            RootRowKind::RowCount.to_wire(),
            None,
            Some(i64::try_from(rows.len()).unwrap()),
            None,
            None,
            None,
        )]),
        expected_root_batch(
            &(0..drivers)
                .map(|_| {
                    (
                        RootRowKind::PreparedFragment.to_wire(),
                        Some(target),
                        None,
                        Some(b"staged".to_vec()),
                        None,
                        None,
                    )
                })
                .collect::<Vec<_>>(),
        ),
        expected_root_batch(&[
            (
                RootRowKind::ArtifactDraft.to_wire(),
                Some(target),
                None,
                None,
                Some(1),
                Some(sketches[0].clone()),
            ),
            (
                RootRowKind::ArtifactDraft.to_wire(),
                Some(target),
                None,
                None,
                Some(2),
                Some(sketches[1].clone()),
            ),
        ]),
    ]
}

fn batches(chunks: &[Chunk]) -> Vec<RecordBatch> {
    chunks
        .iter()
        .map(|chunk| chunk.record_batch().clone())
        .collect()
}

/// Every column of `actual` equals `expected` and so do field names and
/// carriers; the two relations differ only in their slot numbering.
fn assert_same_rows(actual: &[Chunk], expected: &[RecordBatch]) {
    let actual = batches(actual);
    assert_eq!(actual.len(), expected.len(), "same batch count");
    for (actual, expected) in actual.iter().zip(expected) {
        assert_eq!(actual.schema().fields(), expected.schema().fields());
        assert_eq!(actual.columns(), expected.columns());
    }
}

struct StatisticsRun {
    compiled_writer: Vec<Vec<Chunk>>,
    expected_writer: Vec<Vec<RecordBatch>>,
    compiled_root: crate::runtime::task::ExecutionResult<Vec<Chunk>>,
    expected_root: Vec<RecordBatch>,
}

/// Run actual compiled writer/finish; expectations use only fixture rows,
/// independent SDK sketches and SPI metadata. `keep` filters delivered rows.
fn statistics_run(
    target: u32,
    driver_rows: &[Vec<(i64, Option<&str>)>],
    keep: impl Fn(i8) -> bool,
) -> StatisticsRun {
    let all = driver_rows.iter().flatten().copied().collect::<Vec<_>>();
    let compiled = compiled(target, &all, driver_rows.len());
    assert_partial_correspondence(&compiled);
    let function_set = theta_function_set();
    let state = statistics_state(Arc::clone(&function_set));
    let pages = driver_rows
        .iter()
        .map(|rows| {
            if rows.is_empty() {
                Vec::new()
            } else {
                vec![page(&compiled.writer, rows)]
            }
        })
        .collect::<Vec<_>>();
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let compiled_factory = compiled_table_writer_factory(
        &compiled.writer,
        compiled.writer.graph().root(),
        0,
        &binding(&recorded),
        &state.error_state(),
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .unwrap();
    let compiled_writer = run_writer(&compiled_factory, &pages, &state);
    let expected_writer = driver_rows
        .iter()
        .map(|rows| expected_writer_batches(target, rows))
        .collect();
    let expected_root = expected_root_batches(target, driver_rows.len(), &all);
    let kept = |chunks: &[Vec<Chunk>]| {
        chunks
            .iter()
            .flatten()
            .map(|chunk| {
                let kinds = chunk
                    .record_batch()
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap();
                let mask = arrow::array::BooleanArray::from(
                    (0..chunk.len())
                        .map(|row| keep(kinds.value(row)))
                        .collect::<Vec<_>>(),
                );
                let batch =
                    arrow::compute::filter_record_batch(chunk.record_batch(), &mask).unwrap();
                Chunk::try_new_with_chunk_schema(batch, chunk.chunk_schema_ref()).unwrap()
            })
            .filter(|chunk| !chunk.is_empty())
            .collect::<Vec<_>>()
    };
    let finish_binding = TableFinishRuntimeBinding::new(Arc::new(AcceptCarriers));
    let compiled_finish = compiled_table_finish_factory(
        &compiled.finish,
        compiled.finish.graph().root(),
        0,
        &finish_binding,
        &state.error_state(),
    )
    .unwrap();
    let compiled_root = run_finish_typed(
        &compiled_finish,
        &compiled_relation(&compiled.finish),
        &kept(&compiled_writer),
        &state,
    );
    StatisticsRun {
        compiled_writer,
        expected_writer,
        compiled_root,
        expected_root,
    }
}

/// The Theta body of each Root artifact row, in row order.
fn bodies(root: &[Chunk]) -> Vec<(i32, Vec<i32>, Vec<u8>)> {
    let mut bodies = Vec::new();
    for chunk in root {
        let kinds = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        let targets = chunk
            .record_batch()
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let fields = chunk
            .record_batch()
            .column(4)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let blob = chunk
            .record_batch()
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let body = chunk
            .record_batch()
            .column(6)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for row in 0..chunk.len() {
            if kinds.value(row)
                != novarocks_connector_api::connector::write_stack::RootRowKind::ArtifactDraft
                    .to_wire()
            {
                continue;
            }
            assert_eq!(blob.value(row), BLOB_TYPE);
            let ids = fields.value(row);
            let ids = ids.as_any().downcast_ref::<Int32Array>().unwrap();
            bodies.push((
                targets.value(row),
                ids.values().to_vec(),
                body.value(row).to_vec(),
            ));
        }
    }
    bodies
}

/// Compare every multiplex/Root field and compact Theta byte to an
/// independent SDK wire oracle over repeated values and a NULL string.
#[test]
fn compiled_statistics_match_the_plan_tree_writer_and_finish_byte_for_byte() {
    let rows = vec![
        (1, Some("a")),
        (2, Some("b")),
        (2, None),
        (3, Some("a")),
        (5, Some("c")),
    ];
    let run = statistics_run(0, &[rows], |_| true);
    assert_eq!(run.compiled_writer.len(), 1);
    for (compiled, expected) in run.compiled_writer.iter().zip(&run.expected_writer) {
        assert_same_rows(compiled, expected);
        let partials = compiled
            .iter()
            .map(|chunk| {
                let kinds = chunk
                    .record_batch()
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap();
                (0..chunk.len())
                    .filter(|row| kinds.value(*row) == WriterRowKind::AggregatePartial.to_wire())
                    .count()
            })
            .sum::<usize>();
        assert!(partials >= 1, "the driver packs its sketches");
    }
    let compiled_root = run.compiled_root.expect("the compiled finish publishes");
    assert_same_rows(&compiled_root, &run.expected_root);
    let bodies = bodies(&compiled_root);
    assert_eq!(bodies.len(), 2, "one artifact per mapping");
    assert_eq!((bodies[0].0, bodies[0].1.as_slice()), (0, [1].as_slice()));
    assert_eq!((bodies[1].0, bodies[1].1.as_slice()), (0, [2].as_slice()));
    // Four distinct BIGINTs and three distinct non-NULL strings.
    assert_eq!(estimate_compact_theta(&bodies[0].2).unwrap(), 4.0);
    assert_eq!(estimate_compact_theta(&bodies[1].2).unwrap(), 3.0);
}

/// A writer that receives no row still emits each call's initial sketch,
/// so the finish covers every channel and publishes empty sketches.
#[test]
fn an_empty_writer_emits_its_initial_sketches() {
    let run = statistics_run(0, &[Vec::new()], |_| true);
    for (compiled, expected) in run.compiled_writer.iter().zip(&run.expected_writer) {
        assert_same_rows(compiled, expected);
    }
    let compiled_root = run.compiled_root.expect("the compiled finish publishes");
    assert_same_rows(&compiled_root, &run.expected_root);
    let bodies = bodies(&compiled_root);
    assert_eq!(bodies.len(), 2);
    for (_, _, body) in bodies {
        assert_eq!(estimate_compact_theta(&body).unwrap(), 0.0);
    }
}

/// A target whose aggregate partials never arrive fails coverage at
/// finalize, with the fixed required-coverage diagnostic.
#[test]
fn a_missing_partial_fails_coverage_like_the_plan_tree_finish() {
    let run = statistics_run(0, &[vec![(1, Some("a"))]], |kind| {
        kind != WriterRowKind::AggregatePartial.to_wire()
    });
    let compiled = run.compiled_root.expect_err("coverage refuses");
    use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection};
    assert_eq!(
        compiled.detail(),
        "table finish target 0 has no non-null aggregate partial for channel 0"
    );
    assert_eq!(
        compiled.failure_fact(),
        FailureFact::new(
            FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::FinishCoverage.reason(),
        )
    );
}

/// Three drivers per writer and two write targets: every driver packs
/// its own independently checked sketches, and the compiled final aggregate
/// merges strictly by target in either arrival order into the SDK sketch
/// over that target's original inputs, emitting targets in ascending order.
#[test]
fn three_drivers_and_two_targets_merge_strictly_by_target() {
    let drivers = |offset: i64| {
        vec![
            vec![(offset + 1, Some("a")), (offset + 2, Some("b"))],
            vec![(offset + 2, None), (offset + 3, Some("a"))],
            vec![(offset + 4, Some("c"))],
        ]
    };
    let runs = [
        statistics_run(0, &drivers(0), |_| true),
        statistics_run(1, &drivers(100), |_| true),
    ];
    let mut expected = BTreeMap::new();
    for (target, run) in runs.iter().enumerate() {
        assert_eq!(run.compiled_writer.len(), 3);
        for (compiled, expected) in run.compiled_writer.iter().zip(&run.expected_writer) {
            assert_same_rows(compiled, expected);
        }
        let root = run
            .compiled_root
            .as_ref()
            .expect("the compiled finish publishes");
        assert_same_rows(root, &run.expected_root);
        // Interleaved merge is compared to an independent whole-input SDK
        // sketch, never to a preceding compiled finish's actual body.
        expected.insert(
            target as i32,
            expected_theta(&drivers(target as i64 * 100).concat()).to_vec(),
        );
    }
    // Both targets' aggregate partial rows, target 1's first, through
    // the compiled final aggregate of one finish program.
    let partials = |target: u32| {
        let all = drivers(i64::from(target) * 100).concat();
        let compiled = compiled(target, &all, 3);
        let state = statistics_state(theta_function_set());
        let recorded = Arc::new(Mutex::new(Recorded::default()));
        let factory = compiled_table_writer_factory(
            &compiled.writer,
            compiled.writer.graph().root(),
            0,
            &binding(&recorded),
            &state.error_state(),
            crate::exec::pipeline::driver_step::WorkPages::ENGINE,
        )
        .unwrap();
        let pages = drivers(i64::from(target) * 100)
            .iter()
            .map(|rows| vec![page(&compiled.writer, rows)])
            .collect::<Vec<_>>();
        run_writer(&factory, &pages, &state)
            .into_iter()
            .flatten()
            .filter_map(|chunk| {
                let kinds = chunk
                    .record_batch()
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap();
                let mask = arrow::array::BooleanArray::from(
                    (0..chunk.len())
                        .map(|row| kinds.value(row) == WriterRowKind::AggregatePartial.to_wire())
                        .collect::<Vec<_>>(),
                );
                let batch =
                    arrow::compute::filter_record_batch(chunk.record_batch(), &mask).unwrap();
                (batch.num_rows() > 0).then_some(batch)
            })
            .collect::<Vec<_>>()
    };
    let mut arriving = partials(1);
    let target_zero = partials(0);
    // Interleave: one target-1 row, then the target-0 rows, then the rest.
    let rest = arriving.split_off(1);
    arriving.extend(target_zero);
    arriving.extend(rest);
    let finish = compiled(0, &drivers(0).concat(), 3).finish;
    let state = statistics_state(theta_function_set());
    let (_, statistics) =
        CompiledFinishStatistics::try_new(&finish, finish.graph().root(), state.error_state())
            .unwrap()
            .expect("the finish carries statistics");
    let (mut aggregate, _tracker) = prepared_final_operator(statistics.as_ref(), &state);
    aggregate.prepare().unwrap();
    aggregate.bind_runtime_state(&state).unwrap();
    let relation = compiled_relation(&finish);
    for batch in arriving {
        TestDriver::new(aggregate.as_mut(), &state)
            .input_without_output(
                Chunk::try_new_with_chunk_schema(batch, Arc::clone(&relation)).unwrap(),
            )
            .unwrap();
    }
    aggregate.finish_for_test(&state).unwrap();
    let output = poll(&mut aggregate, &state).unwrap();
    let [output] = output.as_slice() else {
        panic!("one final batch")
    };
    let targets = output
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(targets.values().to_vec(), [0, 1], "targets ascend");
    for (row, target) in targets.values().iter().enumerate() {
        for (call, body) in expected[target].iter().enumerate() {
            let finals = output
                .record_batch()
                .column(1 + call)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            assert_eq!(
                finals.value(row),
                body.as_slice(),
                "target {target} call {call}"
            );
        }
    }
}

#[cfg(novarocks_dev_controls)]
struct Reject(crate::exec::node::table_write_relation::TableWriteAggregateBoundary);

#[cfg(novarocks_dev_controls)]
impl crate::exec::node::table_write_relation::TableWriteAggregateFaultHook for Reject {
    fn check(
        &self,
        boundary: crate::exec::node::table_write_relation::TableWriteAggregateBoundary,
    ) -> Result<(), ConnectorError> {
        if boundary == self.0 {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("injected {boundary:?}"),
            ));
        }
        Ok(())
    }
}

/// The Task's aggregate guard installed on a compiled writer and finish
/// is consulted by the compiled statistics at each aggregate boundary,
/// while retaining the exact installed boundary failure.
#[cfg(novarocks_dev_controls)]
#[test]
fn the_task_aggregate_guard_rejects_compiled_statistics_work() {
    use crate::exec::node::table_write_relation::TableWriteAggregateBoundary as Boundary;

    let rows = [(1, Some("a"))];
    let compiled = compiled(0, &rows, 1);
    let state = statistics_state(theta_function_set());
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let factory = compiled_table_writer_factory(
        &compiled.writer,
        compiled.writer.graph().root(),
        0,
        &binding(&recorded).with_aggregate_guard(Arc::new(Reject(Boundary::PartialUpdate))),
        &state.error_state(),
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .unwrap();
    let mut writer = factory.create(1, 0);
    install_statistics_construction(writer.as_mut(), &state);
    writer.prepare().unwrap();
    writer.bind_runtime_state(&state).unwrap();
    writer.activate(&state).unwrap();
    let error = deliver_writer_input(writer.as_mut(), &state, page(&compiled.writer, &rows))
        .expect_err("the guard rejects the partial update");
    assert!(error.to_string().contains("PartialUpdate"), "{error}");
    assert!(
        recorded.lock().unwrap().batches.is_empty(),
        "no page reaches the connector writer"
    );

    // Retire the failed Task's real writer before starting an independent
    // Task scope for the final-merge fault.
    writer.on_driver_failure();
    writer.begin_exit().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut pending = false;
        writer.visit_exits(&mut |exit| match exit.report_to(&state.error_state()) {
            crate::exec::pipeline::operator::ExitProgress::Pending(_)
            | crate::exec::pipeline::operator::ExitProgress::Unresolved(_) => pending = true,
            crate::exec::pipeline::operator::ExitProgress::Exited => {}
        });
        if !pending {
            break;
        }
        assert!(Instant::now() < deadline, "failed writer actually exits");
        std::thread::sleep(Duration::from_millis(2));
    }
    if let Err(failure) = writer.close() {
        state.error_state().report_cleanup(&failure);
    }
    assert!(state.error().unwrap().same_occurrence(&error));
    drop(writer);
    drop(factory);

    // A clean writer relation, then a finish whose guard rejects the merge.
    let state = statistics_state(theta_function_set());
    let factory = compiled_table_writer_factory(
        &compiled.writer,
        compiled.writer.graph().root(),
        0,
        &binding(&recorded),
        &state.error_state(),
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .unwrap();
    let relation = run_writer(&factory, &[vec![page(&compiled.writer, &rows)]], &state).concat();
    let finish = compiled_table_finish_factory(
        &compiled.finish,
        compiled.finish.graph().root(),
        0,
        &TableFinishRuntimeBinding::new(Arc::new(AcceptCarriers))
            .with_aggregate_guard(Arc::new(Reject(Boundary::FinalMerge))),
        &state.error_state(),
    )
    .unwrap();
    let error = run_finish(
        &finish,
        &compiled_relation(&compiled.finish),
        &relation,
        &state,
    )
    .expect_err("the guard rejects the final merge");
    assert!(error.contains("FinalMerge"), "{error}");
}

/// The statistics insert runs end to end through compiled pipelines:
/// the writer's auxiliary sketch channels cross the real exchange encoding
/// and the finish's Root relation carries one artifact per mapping beside
/// the summary and the prepared fragment.
#[test]
fn a_compiled_statistics_insert_runs_end_to_end_through_pipelines() {
    let rows = [(1, Some("a")), (2, None), (2, Some("b"))];
    let compiled = compiled(0, &rows, 1);
    let insert = Insert {
        writer: Arc::clone(&compiled.writer),
        finish: Arc::clone(&compiled.finish),
        receiver: compiled.receiver,
    };
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let chunks = run_insert(&insert, 1, &recorded).expect("the compiled insert runs");
    assert_eq!(
        recorded
            .lock()
            .unwrap()
            .batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        3
    );
    let mut kinds = Vec::new();
    for chunk in &chunks {
        assert_eq!(chunk.schema().as_ref(), root_write_result_schema().as_ref());
        let column = chunk
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int8Array>()
            .unwrap();
        kinds.extend(column.values().iter().copied());
    }
    kinds.sort_unstable();
    assert_eq!(kinds, [1, 2, 3, 3], "summary, fragment and two artifacts");
    let bodies = bodies(&chunks);
    assert_eq!(estimate_compact_theta(&bodies[0].2).unwrap(), 2.0);
    assert_eq!(estimate_compact_theta(&bodies[1].2).unwrap(), 2.0);
}
#[test]
fn compiled_partial_schema_creator_survives_operator_and_output_until_last_slot() {
    use crate::exec::operators::compiled_writer_statistics::WriterPartialOperatorFactory;
    let compiled = compiled(0, &[], 1);
    let state = statistics_state(theta_function_set());
    let partial = WriterPartialOperatorFactory::try_new(
        &compiled.writer,
        compiled.writer.graph().root(),
        state.error_state(),
    )
    .unwrap()
    .expect("writer partial declarations");
    let mut operator = partial.create(1, 0);
    let tracker = install_statistics_construction(operator.as_mut(), &state);
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    operator.finish_for_test(&state).unwrap();
    let mut chunks = poll(&mut operator, &state).unwrap();
    assert_eq!(chunks.len(), 1, "empty partial emits actual initial states");
    let output = chunks.pop().unwrap();
    let slot = output.chunk_schema().slots()[0].clone();
    drop(operator);
    drop(partial);
    drop(compiled);
    assert!(
        tracker.current() > 0,
        "returned real partial retains its creator"
    );
    drop(output);
    assert!(
        tracker.current() > 0,
        "independent typed slot retains schema creator"
    );
    drop(slot);
    assert_eq!(tracker.current(), 0, "last actual creator exits");
}

#[test]
fn compiled_final_schema_creator_survives_sources_until_last_slot() {
    let rows = [(1, Some("a"))];
    let compiled = compiled(0, &rows, 1);
    let state = statistics_state(theta_function_set());
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    let writer = compiled_table_writer_factory(
        &compiled.writer,
        compiled.writer.graph().root(),
        0,
        &binding(&recorded),
        &state.error_state(),
        crate::exec::pipeline::driver_step::WorkPages::ENGINE,
    )
    .unwrap();
    let source = run_writer(&writer, &[vec![page(&compiled.writer, &rows)]], &state);
    let (_, statistics) = CompiledFinishStatistics::try_new(
        &compiled.finish,
        compiled.finish.graph().root(),
        state.error_state(),
    )
    .unwrap()
    .expect("finish final declarations");
    let (mut operator, tracker) = prepared_final_operator(statistics.as_ref(), &state);
    operator.prepare().unwrap();
    operator.bind_runtime_state(&state).unwrap();
    let relation = compiled_relation(&compiled.finish);
    for chunk in source.iter().flatten() {
        // Explicit fixture delivery uses the finish's complete prepared
        // occurrence declaration, as the real exchange binds its slots.
        let input =
            Chunk::try_new_with_chunk_schema(chunk.record_batch().clone(), Arc::clone(&relation))
                .unwrap();
        TestDriver::new(operator.as_mut(), &state)
            .input_without_output(input)
            .unwrap();
    }
    operator.finish_for_test(&state).unwrap();
    let mut outputs = poll(&mut operator, &state).unwrap();
    assert_eq!(outputs.len(), 1);
    let output = outputs.pop().unwrap();
    assert_eq!(output.len(), 1);
    let slot = output.chunk_schema().slots()[1].clone();
    drop(operator);
    drop(statistics);
    drop(writer);
    drop(source);
    drop(relation);
    drop(compiled);
    assert!(
        tracker.current() > 0,
        "final output retains real creator responsibility"
    );
    drop(output);
    assert!(
        tracker.current() > 0,
        "independent final schema slot retains its creator"
    );
    drop(slot);
    assert_eq!(
        tracker.current(),
        0,
        "last final schema and buffer owner exits"
    );
}

#[test]
fn compiled_final_prepare_preserves_first_real_tracker_limit_refusal() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use crate::runtime::task::ExecutionFailureCause;
    let compiled = compiled(0, &[], 1);
    let state = statistics_state(theta_function_set());
    let (_, statistics) = CompiledFinishStatistics::try_new(
        &compiled.finish,
        compiled.finish.graph().root(),
        state.error_state(),
    )
    .unwrap()
    .expect("finish final declarations");
    let (mut operator, tracker) = prepared_final_operator(statistics.as_ref(), &state);
    let original = tracker.current();
    assert!(original > 0, "real installed factory backing is observed");
    tracker.reject_above(original);
    let failure = operator
        .prepare()
        .expect_err("next real creator allocation is refused");
    assert!(
        matches!(
            failure.cause(),
            ExecutionFailureCause::Construction(ConstructionFailure::Memory(_))
        ),
        "original tracker cause is retained: {failure:?}"
    );
    assert_eq!(
        tracker.current(),
        original,
        "failed scope releases its partial requests"
    );
    drop(operator);
    assert_eq!(tracker.current(), 0, "no refused schema escapes");
}

#[test]
fn root_positive_source_structural_compiled_statistics_canonical_owner() {
    for rows in [vec![], vec![(1, Some("a")), (2, None), (1, Some("a"))]] {
        let outcome = statistics_run(0, &[rows], |_| true);
        let compiled = outcome
            .compiled_root
            .expect("actual compiled finish publishes");
        assert_same_rows(&compiled, &outcome.expected_root);
        assert!(!compiled.is_empty());
        for chunk in compiled {
            // Actual preparation owns the canonical schema independently of
            // the retired metadata-origin receipts.
            assert!(chunk.chunk_schema().is_typed());
            assert!(chunk.schema().metadata().as_arc().is_none());
            for field in chunk.schema().fields() {
                assert!(field.metadata().as_arc().is_none());
            }
            assert!(chunk.chunk_schema().metadata_materializations().is_none());
            assert!(chunk.chunk_schema().field_metadata_origins().is_none());
            assert!(chunk.chunk_schema().schema_metadata_origin().is_none());
            let limits = crate::exec::chunk::RootArrayStorageLimits {
                bytes: 96 << 20,
                nodes: 8192,
                depth: 64,
            };
            let schema_bytes = crate::exec::chunk::borrowed_root_chunk_schema_storage(
                chunk.chunk_schema(),
                limits,
            )
            .expect("actual canonical schema creator");
            let input_bytes = crate::exec::chunk::borrowed_root_chunk_storage(&chunk, limits)
                .expect("canonical schema and actual batch backing");
            assert!(schema_bytes > 0);
            assert!(input_bytes > 0);
        }
    }
}
