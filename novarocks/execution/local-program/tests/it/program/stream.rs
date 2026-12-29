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

//! End-to-end pure graph boundaries for independent write stream roles.

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_connector_types::{ConnectorRowMutationEffect, WriteTargetOrdinal};
use novarocks_local_program::*;
use novarocks_scalar_types::{
    CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
    ValueTypeStorageLifetime,
};
use std::{num::NonZeroUsize, sync::Arc};

struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}
fn layout(fields: &[(&str, DataType, u32)]) -> StaticLayout {
    let schema = Arc::new(Schema::new(
        fields
            .iter()
            .map(|(name, ty, _)| Field::new(*name, ty.clone(), false))
            .collect::<Vec<_>>(),
    ));
    StaticLayout::try_new_typed_for_compile(
        schema,
        fields
            .iter()
            .map(|(_, _, slot)| SlotId::new(*slot))
            .collect(),
        fields
            .iter()
            .map(|(_, ty, _)| {
                (
                    FunctionValueType::new(ty.clone(), false)
                        .typed_binding()
                        .clone(),
                    None,
                )
            })
            .collect(),
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
        &Control,
    )
    .unwrap()
}
fn profile() -> CompileProfile {
    CompileProfile::new(
        NonZeroUsize::new(1).unwrap(),
        None,
        KernelAbiVersion::CURRENT,
    )
}
fn values(layout: &StaticLayout, arrays: Vec<ArrayRef>) -> StaticValues {
    StaticValues::try_new(
        RecordBatch::try_new(layout.schema().clone(), arrays).unwrap(),
        layout.clone(),
    )
    .unwrap()
}
fn exchange() -> ProgramNodeKind {
    ProgramNodeKind::ExchangeSource {
        runtime_filters: vec![].into(),
        hash_partition_exprs: vec![],
    }
}

#[derive(Clone, Copy)]
enum RouteProjection {
    Data,
    WrongCarrier,
    ExplicitEffect,
    ImplicitWholeRoot,
}
fn router_graph(projection: RouteProjection) -> Result<LocalProgramGraph, LocalProgramError> {
    let input_layout = layout(&[("value", DataType::Int64, 2)]);
    let root_layout = layout(&[("effect", DataType::Int8, 1), ("value", DataType::Int64, 2)]);
    let summary_layout = layout(&[
        ("inserted", DataType::Int64, 10),
        ("replaced", DataType::Int64, 11),
        ("deleted", DataType::Int64, 12),
    ]);
    let (columns, route_layout) = match projection {
        RouteProjection::Data => (vec![SlotId::new(2)], input_layout.clone()),
        RouteProjection::WrongCarrier => (
            vec![SlotId::new(2)],
            layout(&[("value", DataType::Int32, 2)]),
        ),
        RouteProjection::ExplicitEffect => (
            vec![SlotId::new(1)],
            layout(&[("effect", DataType::Int8, 1)]),
        ),
        RouteProjection::ImplicitWholeRoot => (vec![], root_layout.clone()),
    };
    let branch = |node, columns, role| {
        StaticStreamBranch::try_new(
            novarocks_execution_types::ExchangeEdgeId::new(1).unwrap(),
            node,
            DataStreamPartitionType::Unpartitioned,
            vec![],
            columns,
            StaticStreamContract {
                order: novarocks_local_program::ExchangeInputOrder::Unordered,
                role,
                delivery: ExchangeDeliveryRequirement::MustDrain,
                routing: StaticStreamRouting::Ordinary,
            },
        )
        .unwrap()
    };
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let sink = StaticSinkProgram::try_change_stream_router(
        vec![branch(
            20,
            columns,
            ProgramOutputRole::ConnectorRoute { target },
        )],
        &[],
        SlotId::new(1),
        vec![StaticRouterRoute {
            when_true: None,
            branch: 0,
            accepted_effects: Arc::from([ConnectorRowMutationEffect::Insert]),
        }],
    )
    .unwrap();
    let summary_output = novarocks_local_program::StaticSummaryBranch::try_new(
        novarocks_local_program::SummaryKind::WriteCounts,
        novarocks_local_program::StaticSummaryAuthor::RouterSink,
        branch(
            21,
            summary_layout.slots().to_vec(),
            ProgramOutputRole::Summary(novarocks_local_program::SummaryKind::WriteCounts),
        ),
        summary_layout.clone(),
    )
    .unwrap();
    let units = vec![crate::fixtures::read_unit(
        &input_layout,
        &[FunctionValueType::new(DataType::Int64, false)],
        &[(
            novarocks_expression_types::ValueId::new(2),
            FunctionValueType::new(DataType::Int64, false),
        )],
        &[(0, novarocks_scalar_types::EvaluationDemand::Value)],
    )];
    let nodes = vec![
        ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            ProgramNodeKind::Values {
                values: values(&input_layout, vec![Arc::new(Int64Array::from(vec![7]))]),
            },
            input_layout,
        ),
        ProgramNode::new_local(
            ProgramNodeId::new(1),
            vec![],
            ProgramNodeKind::ChangeEventExpand {
                input: ProgramNodeId::new(0),
                events: vec![ChangeEventSpec {
                    predicate: None,
                    effect: ConnectorRowMutationEffect::Insert,
                    assignments: vec![ChangeEventOutputExpr {
                        write_input: None,
                        output_slot_id: SlotId::new(2),
                        expr: Some(crate::fixtures::root(0, 0)),
                    }],
                }],
                output_slot_ids: vec![SlotId::new(1), SlotId::new(2)],
                effect_slot_id: SlotId::new(1),
            },
            root_layout.clone(),
        ),
    ];
    LocalProgramGraph::try_new_with_outputs(
        nodes,
        ProgramNodeId::new(1),
        &units,
        profile(),
        BindingRequirements::try_new(vec![
            BindingRequirement::ExchangeOutput {
                branch: 0,
                layout: route_layout,
                role: ProgramOutputRole::ConnectorRoute { target },
                delivery: ExchangeDeliveryRequirement::MustDrain,
            },
            BindingRequirement::ExchangeOutput {
                branch: 1,
                layout: summary_layout,
                role: ProgramOutputRole::Summary(novarocks_result_types::SummaryKind::WriteCounts),
                delivery: ExchangeDeliveryRequirement::MustDrain,
            },
        ])
        .unwrap(),
        Some(sink),
        vec![summary_output],
    )
}

#[test]
fn program_summary_table_rejects_duplicate_kinds_and_all_current_node_authors() {
    let graph = router_graph(RouteProjection::Data).unwrap();
    let rebuild = |summaries| {
        LocalProgramGraph::try_new_with_outputs(
            graph.nodes().to_vec(),
            graph.root(),
            &[crate::fixtures::read_unit(
                graph.nodes()[0].output_layout(),
                &[FunctionValueType::new(DataType::Int64, false)],
                &[(
                    novarocks_expression_types::ValueId::new(2),
                    FunctionValueType::new(DataType::Int64, false),
                )],
                &[(0, novarocks_scalar_types::EvaluationDemand::Value)],
            )],
            graph.profile(),
            graph.requirements().clone(),
            graph.sink().cloned(),
            summaries,
        )
    };
    let original = graph.summaries()[0].clone();
    assert!(rebuild(vec![original.clone(), original.clone()]).is_err());
    for node in [ProgramNodeId::new(0), ProgramNodeId::new(1)] {
        let output = novarocks_local_program::StaticSummaryBranch::try_new(
            novarocks_local_program::SummaryKind::WriteCounts,
            novarocks_local_program::StaticSummaryAuthor::Node(node),
            original.branch().clone(),
            original.layout().clone(),
        )
        .unwrap();
        assert!(rebuild(vec![output]).is_err());
    }
    let verification = layout(&[
        ("requested", DataType::Int64, 10),
        ("matched", DataType::Int64, 11),
        ("insufficient_keys", DataType::Int64, 12),
        (
            "insufficient_fingerprint",
            DataType::FixedSizeBinary(16),
            13,
        ),
    ]);
    let branch = StaticStreamBranch::try_new(
        novarocks_execution_types::ExchangeEdgeId::new(1).unwrap(),
        21,
        DataStreamPartitionType::Unpartitioned,
        vec![],
        verification.slots().to_vec(),
        StaticStreamContract {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            role: ProgramOutputRole::Summary(
                novarocks_local_program::SummaryKind::DeleteVerification,
            ),
            delivery: ExchangeDeliveryRequirement::MustDrain,
            routing: StaticStreamRouting::Ordinary,
        },
    )
    .unwrap();
    for author in [
        novarocks_local_program::StaticSummaryAuthor::RouterSink,
        novarocks_local_program::StaticSummaryAuthor::Node(ProgramNodeId::new(1)),
    ] {
        let output = novarocks_local_program::StaticSummaryBranch::try_new(
            novarocks_local_program::SummaryKind::DeleteVerification,
            author,
            branch.clone(),
            verification.clone(),
        )
        .unwrap();
        assert!(rebuild(vec![output]).is_err());
    }
}

#[test]
fn router_connector_projection_rejects_explicit_and_implicit_control_columns() {
    router_graph(RouteProjection::Data)
        .expect("an actual expansion routes data beside an independent summary");
    assert!(matches!(
        router_graph(RouteProjection::WrongCarrier),
        Err(LocalProgramError::InvalidSink)
    ));
    for projection in [
        RouteProjection::ExplicitEffect,
        RouteProjection::ImplicitWholeRoot,
    ] {
        assert!(
            matches!(
                router_graph(projection),
                Err(LocalProgramError::InvalidSink)
            ),
            "a control discriminator must never become connector data"
        );
    }
}

#[derive(Clone, Copy)]
enum SummaryInput {
    Valid,
    RelationalRole,
    WrongDelivery,
    ValuesCarrier,
    SharedByTwoFinishes,
}
fn finish_graph(shape: SummaryInput) -> Result<LocalProgramGraph, LocalProgramError> {
    let writer_layout = layout(&[("writer_row", DataType::Int64, 2)]);
    let summary_layout = layout(&[
        ("inserted", DataType::Int64, 10),
        ("replaced", DataType::Int64, 11),
        ("deleted", DataType::Int64, 12),
    ]);
    let root_layout = layout(&[("affected_rows", DataType::Int64, 20)]);
    let summary_kind = if matches!(shape, SummaryInput::ValuesCarrier) {
        ProgramNodeKind::Values {
            values: values(
                &summary_layout,
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(Int64Array::from(vec![0])),
                    Arc::new(Int64Array::from(vec![0])),
                ],
            ),
        }
    } else {
        exchange()
    };
    let make_finish = |writer| ProgramNodeKind::TableFinish {
        inputs: vec![ProgramNodeId::new(writer), ProgramNodeId::new(1)],
        count_mode: novarocks_result_types::FinishCountMode::LogicalChanges,
        input_roles: novarocks_result_types::FinishInputs {
            writer_results: 0,
            summaries: novarocks_result_types::PerKind {
                write_counts: Some(1),
                delete_verification: None,
            },
        },
        summary_layouts: novarocks_result_types::PerKind {
            write_counts: Some(Box::new(summary_layout.clone())),
            delete_verification: None,
        },
        expected_targets: vec![WriteTargetOrdinal::try_new(0).unwrap()],
        writer_multiplex_layout: writer_layout.clone(),
        root_result_layout: root_layout.clone(),
        final_aggregates: WriterFinalAggregatePlan {
            prepared: None,
            calls: vec![],
            statistics: None,
        },
    };
    let mut nodes = vec![
        ProgramNode::new_local(
            ProgramNodeId::new(0),
            vec![],
            exchange(),
            writer_layout.clone(),
        ),
        ProgramNode::new_local(
            ProgramNodeId::new(1),
            vec![],
            summary_kind,
            summary_layout.clone(),
        ),
        ProgramNode::new_local(
            ProgramNodeId::new(2),
            vec![],
            make_finish(0),
            root_layout.clone(),
        ),
    ];
    let mut requirements = vec![
        BindingRequirement::ExchangeInput {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            node: ProgramNodeId::new(0),
            layout: writer_layout.clone(),
            role: ProgramOutputRole::WriterResults,
            delivery: ExchangeDeliveryRequirement::MustDrain,
        },
        BindingRequirement::TableFinish {
            node: ProgramNodeId::new(2),
            layout: root_layout.clone(),
        },
    ];
    if !matches!(shape, SummaryInput::ValuesCarrier) {
        let (role, delivery) = if matches!(shape, SummaryInput::RelationalRole) {
            (
                ProgramOutputRole::Relational,
                ExchangeDeliveryRequirement::DemandDriven,
            )
        } else {
            (
                ProgramOutputRole::Summary(novarocks_result_types::SummaryKind::WriteCounts),
                if matches!(shape, SummaryInput::WrongDelivery) {
                    ExchangeDeliveryRequirement::DemandDriven
                } else {
                    ExchangeDeliveryRequirement::MustDrain
                },
            )
        };
        requirements.push(BindingRequirement::ExchangeInput {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            node: ProgramNodeId::new(1),
            layout: summary_layout.clone(),
            role,
            delivery,
        });
    }
    let root = if matches!(shape, SummaryInput::SharedByTwoFinishes) {
        nodes.push(ProgramNode::new_local(
            ProgramNodeId::new(3),
            vec![],
            exchange(),
            writer_layout.clone(),
        ));
        requirements.push(BindingRequirement::ExchangeInput {
            order: novarocks_local_program::ExchangeInputOrder::Unordered,
            node: ProgramNodeId::new(3),
            layout: writer_layout.clone(),
            role: ProgramOutputRole::WriterResults,
            delivery: ExchangeDeliveryRequirement::MustDrain,
        });
        nodes.push(ProgramNode::new_local(
            ProgramNodeId::new(4),
            vec![],
            make_finish(3),
            root_layout.clone(),
        ));
        requirements.push(BindingRequirement::TableFinish {
            node: ProgramNodeId::new(4),
            layout: root_layout.clone(),
        });
        nodes.push(ProgramNode::new_local(
            ProgramNodeId::new(5),
            vec![],
            ProgramNodeKind::UnionAll {
                inputs: vec![ProgramNodeId::new(2), ProgramNodeId::new(4)],
            },
            root_layout.clone(),
        ));
        ProgramNodeId::new(5)
    } else {
        ProgramNodeId::new(2)
    };
    LocalProgramGraph::try_new(
        nodes,
        root,
        &[],
        profile(),
        BindingRequirements::try_new(requirements).unwrap(),
    )
}

#[test]
fn logical_finish_requires_a_real_summary_role_with_one_consumer() {
    finish_graph(SummaryInput::Valid).expect("the exact independent summary exchange is valid");
    for shape in [
        SummaryInput::RelationalRole,
        SummaryInput::WrongDelivery,
        SummaryInput::ValuesCarrier,
        SummaryInput::SharedByTwoFinishes,
    ] {
        assert!(
            finish_graph(shape).is_err(),
            "same-shaped data cannot impersonate or multiply consume a summary"
        );
    }
}
