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

use crate::units::input_ordinal as root_input_ordinal;
use arrow_schema::{DataType, Field};
use novarocks_connector_types::*;
use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_functions::{AggregateKernelPhase, PureEngineFunctionCatalog, PurePreparationSource};
use novarocks_iceberg_functions::{
    ICEBERG_THETA_AGGREGATE_NAME, ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
    ICEBERG_THETA_STATE_FORMAT_IDENTITY, IcebergFunctionBundle,
};
use novarocks_local_compiler::LocalCompileOptions;
use novarocks_local_compiler::testkit::writer::*;
use novarocks_local_compiler::{
    FragmentCompileError, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    BindingRequirement, LocalProgram, ProgramCallSite, ProgramChannelLayoutRole,
    ProgramChannelSite, ProgramNodeKind, ProgramRootRef, ProgramStateTemplate, StaticSinkProgram,
    UnpivotConstant as LocalConstant,
};
use novarocks_physical_plan::{FragmentPackage, NodeId, *};
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, EvaluationDemand, PureCompileControl,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use std::sync::Arc;

fn options(pipeline_dop: usize, root_sink_dop: Option<usize>) -> LocalCompileOptions {
    LocalCompileOptions {
        pipeline_dop: NonZeroUsize::new(pipeline_dop).unwrap(),
        root_sink_dop: root_sink_dop.map(|dop| NonZeroUsize::new(dop).unwrap()),
        ..novarocks_local_compiler::testkit::options()
    }
}

fn compile_with(
    package: &Arc<FragmentPackage>,
    catalog: &PureEngineFunctionCatalog,
    pipeline_dop: usize,
    root_sink_dop: Option<usize>,
) -> Result<LocalProgram, FragmentCompileError> {
    let validated =
        validate_fragment_connectors(Arc::clone(package), &connectors(), &FixtureControl).unwrap();
    compile_fragment(
        validated,
        catalog,
        options(pipeline_dop, root_sink_dop),
        &FixtureControl,
    )
}

fn root_input_slot(
    program: &LocalProgram,
    reference: ProgramRootRef,
    layout: &novarocks_local_program::StaticLayout,
) -> novarocks_local_program::SlotId {
    layout.slots()[root_input_ordinal(program, reference) as usize]
}

// A real RAND-only sealed subset; the fixtures call no function.
fn functions() -> PureEngineFunctionCatalog {
    crate::fragment_fixture::rng_subset()
}

fn compile(
    package: &Arc<FragmentPackage>,
    pipeline_dop: usize,
    root_sink_dop: Option<usize>,
) -> Result<LocalProgram, FragmentCompileError> {
    compile_with(package, &functions(), pipeline_dop, root_sink_dop)
}

fn names(layout: &novarocks_local_program::StaticLayout) -> Vec<String> {
    layout
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

const WRITER_RELATION: [&str; 4] = [
    "kind",
    "write_target_ordinal",
    "row_count",
    "commit_fragment",
];

#[test]
fn writer_fragment_compiles_a_positional_relation_over_synthetic_slot_reads() {
    let fixture = fixture();
    for dop in [1, 4] {
        let program = compile(&fixture.writer, dop, None).unwrap();
        let graph = program.graph();
        let root = graph.root();
        let ProgramNodeKind::TableWriter {
            input,
            target,
            projection,
            writer_multiplex_layout,
            partial_aggregates,
            partial_preparation,
        } = graph.nodes()[root.index()].kind()
        else {
            panic!("the writer fragment roots at its TableWriter");
        };
        assert!(partial_aggregates.is_empty());
        assert!(partial_preparation.is_none());
        assert_eq!(target.get(), 0);
        assert!(matches!(
            graph.nodes()[input.index()].kind(),
            ProgramNodeKind::Values { .. }
        ));
        // The successful projection declares the connector's complete W:
        // c1 is required and c2 remains optional even for this non-NULL source.
        // The synthetic reads below keep their original source declarations.
        let fields = projection.layout.schema().fields();
        assert_eq!(fields.len(), 2);
        assert_eq!(
            fields[0].as_ref(),
            &Field::new("c1", DataType::Int64, false)
        );
        assert!(projection.layout.is_typed());
        assert!(fields[0].metadata().is_empty());
        assert_eq!(
            program.write_recipes()[&root]
                .draft()
                .input()
                .fields_iter()
                .next()
                .unwrap()
                .field()
                .metadata()
                .get("provider.field-id")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(fields[1].as_ref(), &target_fields()[1]);
        // Each projected field is a synthetic slot read of its input
        // occurrence, never a slot the projection itself produces.
        let input_slots = graph.nodes()[input.index()].output_layout().slots();
        for (ordinal, expr) in projection.expressions.iter().enumerate() {
            assert_eq!(
                root_input_slot(
                    &program,
                    *expr,
                    graph.nodes()[input.index()].output_layout()
                ),
                input_slots[ordinal]
            );
            assert!(!projection.layout.slots().contains(&input_slots[ordinal]));
        }
        // The multiplex relation is named by its frozen fields with fresh slots.
        assert_eq!(names(writer_multiplex_layout), WRITER_RELATION);
        assert_eq!(
            graph.nodes()[root.index()].output_layout().slots(),
            writer_multiplex_layout.slots()
        );
        // The recipe moved into the writer, which is bound as a TableWriter.
        assert_eq!(program.write_recipes().len(), 1);
        assert_eq!(
            program.write_recipes()[&root].draft().input().field_count(),
            2
        );
        assert!(
            graph
                .requirements()
                .entries()
                .iter()
                .any(|requirement| matches!(
                    requirement,
                    BindingRequirement::TableWriter { node, .. } if *node == root
                ))
        );
        assert!(matches!(
            graph.sink(),
            Some(StaticSinkProgram::DataStream { .. })
        ));
        // Every projected read is bound to the writer input's occurrence.
        let channels = program.channels();
        for ordinal in 0..2u32 {
            let reference = projection.expressions[ordinal as usize];
            assert_eq!(root_input_ordinal(&program, reference), ordinal);
            assert!(
                channels
                    .channel_type(ProgramChannelSite::Layout {
                        node: root,
                        role: ProgramChannelLayoutRole::WriterProjection,
                        ordinal
                    })
                    .is_some()
            );
        }
        let bound = projection
            .expressions
            .iter()
            .map(|reference| {
                root_input_slot(
                    &program,
                    *reference,
                    graph.nodes()[input.index()].output_layout(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(bound, input_slots);
    }
}

#[test]
fn finish_fragment_reads_the_writer_relation_and_publishes_the_root_relation() {
    let fixture = fixture();
    let program = compile(&fixture.finish, 2, Some(1)).unwrap();
    let graph = program.graph();
    let root = graph.root();
    let ProgramNodeKind::TableFinish {
        count_mode: novarocks_local_program::FinishCountMode::WriterReported,
        input_roles:
            novarocks_local_program::FinishInputs {
                writer_results: 0,
                summaries:
                    novarocks_physical_plan::PerKind {
                        write_counts: None,
                        delete_verification: None,
                    },
            },
        summary_layouts:
            novarocks_local_program::PerKind {
                write_counts: None,
                delete_verification: None,
            },
        inputs,
        expected_targets,
        writer_multiplex_layout,
        root_result_layout,
        final_aggregates,
    } = graph.nodes()[root.index()].kind()
    else {
        panic!("the finish fragment roots at its TableFinish");
    };
    assert_eq!(expected_targets.len(), 1);
    assert!(final_aggregates.calls.is_empty() && final_aggregates.unpivot.is_none());
    let [input] = inputs.as_slice() else {
        panic!("one writer-result receiver");
    };
    let receiver = &graph.nodes()[input.index()];
    assert!(matches!(
        receiver.kind(),
        ProgramNodeKind::ExchangeSource { .. }
    ));
    // The receiver is the writer relation by name; the finish reads it as is.
    assert_eq!(names(receiver.output_layout()), WRITER_RELATION);
    assert_eq!(
        writer_multiplex_layout.slots(),
        receiver.output_layout().slots()
    );
    assert_eq!(
        writer_multiplex_layout.schema(),
        receiver.output_layout().schema()
    );
    // The Root relation keeps its exact nested child names.
    assert_eq!(
        names(root_result_layout),
        [
            "kind",
            "write_target_ordinal",
            "row_count",
            "commit_fragment",
            "input_fields",
            "blob_type",
            "body",
            "properties",
            "requested",
            "matched",
            "insufficient_keys",
            "insufficient_fingerprint"
        ]
    );
    let properties = root_result_layout.schema().field(7);
    let DataType::Map(entries, false) = properties.data_type() else {
        panic!("properties is a map");
    };
    assert_eq!(entries.name(), "entries");
    let DataType::List(item) = root_result_layout.schema().field(4).data_type() else {
        panic!("input_fields is a list");
    };
    assert_eq!(item.name(), "item");
    assert!(program.write_recipes().is_empty());
    assert!(
        graph
            .requirements()
            .entries()
            .iter()
            .any(|requirement| matches!(
                requirement,
                BindingRequirement::TableFinish { node, .. } if *node == root
            ))
    );
    assert!(matches!(graph.sink(), Some(StaticSinkProgram::Result)));
    assert_eq!(
        program.exchange_inputs()[input].receiver_node,
        fixture.finish.fragment().nodes()[&fixture.finish_node].inputs[0].get()
    );
}

/// Each partial call reads the projected field of its target input value and
/// writes its auxiliary multiplex channel; each is prepared at its writer
/// site in its Partial phase, under the frozen relational context.
#[test]
fn writer_partial_calls_read_the_projection_and_write_their_auxiliary_channels() {
    let fixture = statistics_fixture(
        &IcebergFunctionBundle,
        ICEBERG_THETA_AGGREGATE_NAME,
        ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
        ICEBERG_THETA_STATE_FORMAT_IDENTITY,
    );
    for dop in [1, 4] {
        let program = compile_with(&fixture.writer, &fixture.catalog, dop, None)
            .unwrap_or_else(|error| panic!("the statistics writer compiles: {error}"));
        let graph = program.graph();
        let root = graph.root();
        let ProgramNodeKind::TableWriter {
            projection,
            writer_multiplex_layout,
            partial_aggregates,
            ..
        } = graph.nodes()[root.index()].kind()
        else {
            panic!("the writer fragment roots at its TableWriter");
        };
        assert_eq!(
            names(writer_multiplex_layout),
            [
                "kind",
                "write_target_ordinal",
                "row_count",
                "commit_fragment",
                "auxiliary_channel_0",
                "auxiliary_channel_1"
            ]
        );
        assert_eq!(partial_aggregates.len(), 2);
        for (channel, call) in partial_aggregates.iter().enumerate() {
            assert_eq!(call.input_slot_id, projection.layout.slots()[channel]);
            assert_eq!(
                call.intermediate_slot_id,
                writer_multiplex_layout.slots()[4 + channel]
            );
            assert_eq!(
                call.resolved.state_format.as_str(),
                ICEBERG_THETA_STATE_FORMAT_IDENTITY
            );
            assert_eq!(call.resolved.intermediate_type, DataType::Binary);
            let site = ProgramCallSite::WriterPartial {
                node: root,
                call: channel as u32,
            };
            let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
            else {
                panic!("partial call {channel} has its prepared aggregate");
            };
            assert_eq!(kernel.contract().phase(), AggregateKernelPhase::Partial);
        }
    }
}

/// The actual source fixture authors its call and Value root domains once.
/// Compilation consumes that exact receipt instead of rebuilding a context.
#[test]
fn a_writer_call_input_is_its_own_materialized_occurrence_and_the_frozen_preparation_accepts_it() {
    let fixture = statistics_fixture(
        &IcebergFunctionBundle,
        ICEBERG_THETA_AGGREGATE_NAME,
        ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
        ICEBERG_THETA_STATE_FORMAT_IDENTITY,
    );
    for (package, phase) in [
        (&fixture.writer, AggregateKernelPhase::Partial),
        (&fixture.finish, AggregateKernelPhase::Final),
    ] {
        let root_sink = (phase == AggregateKernelPhase::Final).then_some(1);
        let program = compile_with(package, &fixture.catalog, 1, root_sink)
            .unwrap_or_else(|error| panic!("the statistics fragment compiles: {error}"));
        let frozen = package
            .calls()
            .entries()
            .values()
            .map(|call| call.context)
            .collect::<Vec<_>>();
        assert_eq!(frozen.len(), 2);
        let resolved = program.resolved_calls();
        let mut prepared = 0;
        for (site, call) in resolved.calls() {
            if !matches!(
                site,
                ProgramCallSite::WriterPartial { .. } | ProgramCallSite::WriterFinal { .. }
            ) {
                continue;
            }
            prepared += 1;
            let context = call.call_contract().context();
            assert!(
                frozen.iter().any(|original| context == (*original).into()),
                "{site:?} keeps its frozen context"
            );
            assert_eq!(
                call.specialization().source(),
                PurePreparationSource::Frozen
            );
            let original = package
                .calls()
                .entries()
                .values()
                .find(|source| context == source.context.into())
                .unwrap();
            let input = original
                .materialized_writer_input
                .expect("actual writer Value receipt");
            assert!(input.is_materialized_input_of(original.context));
            assert_eq!(input.identity.call, original.context.identity.call);
            assert_ne!(input.identity.role, original.context.identity.role);
            assert_eq!(input.demand, EvaluationDemand::Value);
            assert!(program.units().iter().all(|unit| unit.calls().is_empty()));
        }
        assert_eq!(prepared, 2);
    }
}

/// Each final call merges its auxiliary receiver channel into a fresh
/// internal final channel; the grouped Unpivot groups by the receiver's
/// target ordinal, passes it through to the Root's, and expands each target
/// mapping's final value with its list, blob-type root and map constants.
#[test]
fn finish_final_calls_and_the_grouped_unpivot_lower_onto_their_relations() {
    let fixture = statistics_fixture(
        &IcebergFunctionBundle,
        ICEBERG_THETA_AGGREGATE_NAME,
        ICEBERG_THETA_IMPLEMENTATION_IDENTITY,
        ICEBERG_THETA_STATE_FORMAT_IDENTITY,
    );
    let program = compile_with(&fixture.finish, &fixture.catalog, 1, Some(1))
        .unwrap_or_else(|error| panic!("the statistics finish compiles: {error}"));
    let graph = program.graph();
    let root = graph.root();
    let ProgramNodeKind::TableFinish {
        inputs,
        writer_multiplex_layout,
        root_result_layout,
        final_aggregates,
        ..
    } = graph.nodes()[root.index()].kind()
    else {
        panic!("the finish fragment roots at its TableFinish");
    };
    let receiver = graph.nodes()[inputs[0].index()].output_layout();
    assert_eq!(writer_multiplex_layout.slots(), receiver.slots());
    let unpivot = final_aggregates
        .unpivot
        .as_ref()
        .expect("a grouped Unpivot");
    let mut internal = Vec::new();
    for (channel, call) in final_aggregates.calls.iter().enumerate() {
        assert_eq!(
            call.intermediate_input_slot_id,
            receiver.slots()[4 + channel]
        );
        internal.push(call.final_output_slot_id);
        let site = ProgramCallSite::WriterFinal {
            node: root,
            call: channel as u32,
        };
        let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
        else {
            panic!("final call {channel} has its prepared aggregate");
        };
        assert_eq!(kernel.contract().phase(), AggregateKernelPhase::Final);
        // The final output is an internal typed channel of the call's result.
        let output = program
            .channels()
            .channel_type(ProgramChannelSite::WriterFinalOutput {
                node: root,
                call: channel as u32,
            })
            .expect("a typed final output channel");
        assert_eq!(output, &binary(false));
    }
    internal.push(unpivot.grouping_output_slot_id);
    // Every internal channel is fresh: no relation slot carries it.
    for slot in &internal {
        assert!(!receiver.slots().contains(slot));
        assert!(!root_result_layout.slots().contains(slot));
    }
    internal.sort();
    internal.dedup();
    assert_eq!(internal.len(), 3);
    let root_slots = root_result_layout.slots();
    assert_eq!(unpivot.grouping_input_slot_id, receiver.slots()[1]);
    assert_eq!(unpivot.passthrough_output_slot_id, root_slots[1]);
    assert_eq!(unpivot.value_output_slot_id, root_slots[6]);
    assert_eq!(
        unpivot.literal_output_slot_ids,
        [root_slots[4], root_slots[5], root_slots[7]]
    );
    assert_eq!(
        (unpivot.max_output_rows, unpivot.max_output_bytes),
        (1024, 1 << 20)
    );
    assert_eq!(unpivot.mappings.len(), 2);
    for (mapping, lowered) in unpivot.mappings.iter().enumerate() {
        assert_eq!(lowered.grouping_key, 0);
        assert_eq!(
            lowered.input_value_slot_id,
            final_aggregates.calls[mapping].final_output_slot_id
        );
        let [
            LocalConstant::Int32List(fields),
            LocalConstant::Scalar { expr_id, nullable },
            LocalConstant::Utf8Map(properties),
        ] = lowered.constants.as_slice()
        else {
            panic!("mapping {mapping} keeps its list, scalar and map constants");
        };
        assert_eq!(fields, &vec![mapping as i32 + 1]);
        assert!(properties.is_empty());
        assert!(!nullable);
        // The blob type is the actual node-unit constant root, preserving its CV source.
        let unit = program.unit(expr_id.unit).unwrap();
        let root = unit.root(expr_id.root).unwrap();
        assert!(unit.control_flow().root_use_ids().contains(&root.use_id));
        let novarocks_expression::StaticExprKind::Constant(value) =
            unit.definitions().node(root.definition).unwrap().kind()
        else {
            panic!("actual grouped Unpivot blob constant")
        };
        assert_eq!(value.try_utf8().unwrap(), Some(BLOB_TYPE));
    }
}

#[test]
fn actual_writer_compilation_keeps_source_types_and_checks_only_null_differences_at_output() {
    use novarocks_scalar_types::{
        ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
        ValueTypeStorageLifetime,
    };
    fn nested(json: bool, child_nullable: bool) -> FunctionValueType {
        let storage = ValueTypeStorageLifetime::pure();
        let child = ValueTypeRef::try_new(
            if json {
                ValueKind::Nominal(ValueLogicalType::Json)
            } else {
                ValueKind::Binary
            },
            child_nullable,
            storage.clone(),
        )
        .unwrap();
        let value = ValueTypeRef::try_new(
            ValueKind::Struct(Box::from([ValueField::new(
                "payload",
                child,
                storage.clone(),
            )])),
            true,
            storage.clone(),
        )
        .unwrap();
        let layout = ValueLayout::try_new(
            &DataType::Struct(
                vec![Field::new("payload", DataType::LargeBinary, child_nullable)].into(),
            ),
            storage,
        )
        .unwrap();
        FunctionValueType::try_from_value(value, layout).unwrap()
    }
    let source = [
        FunctionValueType::new(DataType::Int64, true),
        FunctionValueType::new(DataType::Utf8, false),
    ];
    let fixture = fixture_with_types(source, draft()).unwrap();
    let program = compile(&fixture.writer, 1, None).unwrap();
    let root = program.graph().root();
    let ProgramNodeKind::TableWriter { projection, .. } =
        program.graph().nodes()[root.index()].kind()
    else {
        panic!("actual writer")
    };
    assert!(!projection.layout.value_binding_at(0).unwrap().nullable());
    assert!(
        !program.write_recipes()[&root]
            .draft()
            .input()
            .fields_iter()
            .next()
            .unwrap()
            .execution_type()
            .unwrap()
            .nullable()
    );
    {
        let (actual, expected) = (nested(false, true), nested(true, true));
        let declared = draft_with_types([FunctionValueType::new(DataType::Int64, false), expected]);
        let actual_source = [FunctionValueType::new(DataType::Int64, false), actual];
        match fixture_with_types(actual_source, declared) {
            Err(cause) => assert!(
                cause.to_string().contains("type") || cause.to_string().contains("binding"),
                "{cause}"
            ),
            Ok(fixture) => assert!(
                compile(&fixture.writer, 1, None).is_err(),
                "writer must refuse nested domain drift"
            ),
        }
    }
    for (source_nullable, required_nullable) in [(true, false), (false, true)] {
        let source = nested(true, source_nullable);
        let required = nested(true, required_nullable);
        let declared = draft_with_types([
            FunctionValueType::new(DataType::Int64, false),
            required.clone(),
        ]);
        let fixture = fixture_with_types(
            [
                FunctionValueType::new(DataType::Int64, false),
                source.clone(),
            ],
            declared,
        )
        .unwrap();
        let program = compile(&fixture.writer, 1, None).unwrap();
        let root = program.graph().root();
        let ProgramNodeKind::TableWriter { projection, .. } =
            program.graph().nodes()[root.index()].kind()
        else {
            panic!("actual writer")
        };
        assert!(
            projection
                .layout
                .value_binding_at(1)
                .unwrap()
                .borrowed()
                .exactly_equals_observed(required.typed_binding().borrowed(), || Ok::<_, ()>(()))
                .unwrap(),
            "the published projection must satisfy the original target requirement",
        );
        let reference = projection.expressions[1];
        let unit = program.unit(reference.unit).unwrap();
        let definition = unit.root(reference.root).unwrap().definition;
        let Some(novarocks_scalar_types::FunctionArgumentType::Value(original)) =
            unit.types().get(definition.index())
        else {
            panic!("the original projection expression remains typed")
        };
        assert_eq!(
            original, &source,
            "the source must not be restated as required"
        );
    }
}

mod change_stream;

#[test]
fn writer_statistics_preserve_the_selected_signature_in_both_phases() {
    use novarocks_local_compiler::testkit::catalogue::{
        CountInput::*, ROW_COUNT, assert_count_binding, row_count_catalog,
    };
    let fixture = statistics_with_catalog(row_count_catalog(&[Integer, Text]), &ROW_COUNT);
    let writer = compile_with(&fixture.writer, &fixture.catalog, 1, None).unwrap();
    let finish = compile_with(&fixture.finish, &fixture.catalog, 1, Some(1)).unwrap();
    let writer_node = writer.graph().root();
    let finish_node = finish.graph().root();
    let ProgramNodeKind::TableWriter {
        projection,
        writer_multiplex_layout,
        partial_aggregates,
        ..
    } = writer.graph().nodes()[writer_node.index()].kind()
    else {
        panic!("writer")
    };
    let ProgramNodeKind::TableFinish {
        inputs,
        final_aggregates,
        ..
    } = finish.graph().nodes()[finish_node.index()].kind()
    else {
        panic!("finish")
    };
    let receiver = finish.graph().nodes()[inputs[0].index()].output_layout();
    assert_eq!(partial_aggregates.len(), 2);
    assert_eq!(final_aggregates.calls.len(), 2);
    for (ordinal, input_type) in [DataType::Int64, DataType::Utf8].into_iter().enumerate() {
        let partial = &partial_aggregates[ordinal];
        let final_call = &final_aggregates.calls[ordinal];
        assert_eq!(partial.input_slot_id, projection.layout.slots()[ordinal]);
        assert_eq!(
            partial.intermediate_slot_id,
            writer_multiplex_layout.slots()[4 + ordinal]
        );
        assert_eq!(
            final_call.intermediate_input_slot_id,
            receiver.slots()[4 + ordinal]
        );
        assert_eq!(partial.resolved, final_call.resolved);
        assert_eq!(partial.resolved.argument_types, [input_type]);
        assert_eq!(partial.resolved.intermediate_type, DataType::Binary);
        assert_eq!(partial.resolved.output_type, DataType::Binary);
        let call = ordinal as u32;
        for (program, site, frozen, phase) in [
            (
                &writer,
                ProgramCallSite::WriterPartial {
                    node: writer_node,
                    call,
                },
                partial.frozen.as_ref().unwrap(),
                AggregateKernelPhase::Partial,
            ),
            (
                &finish,
                ProgramCallSite::WriterFinal {
                    node: finish_node,
                    call,
                },
                final_call.frozen.as_ref().unwrap(),
                AggregateKernelPhase::Final,
            ),
        ] {
            let Some(ProgramStateTemplate::Aggregate { kernel, .. }) = program.state_template(site)
            else {
                panic!("missing statistics kernel")
            };
            assert_eq!(kernel.contract().phase(), phase);
            assert_count_binding(
                &fixture.catalog,
                frozen,
                &partial.resolved,
                kernel.contract(),
            );
        }
    }
    let missing_second = row_count_catalog(&[Integer]);
    for (package, dop) in [(&fixture.writer, None), (&fixture.finish, Some(1))] {
        let error = compile_with(package, &missing_second, 1, dop).unwrap_err();
        assert!(
            matches!(
                error,
                FragmentCompileError::Owner {
                    phase: "expressions",
                    ..
                }
            ),
            "{error:?}"
        );
    }
}
