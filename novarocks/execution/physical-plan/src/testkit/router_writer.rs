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

//! Build the same router, destination writer and finish lineage for sink and package checks.

use crate::testkit::plan::{
    connector_binding, dop, encoded, singleton, ty, unconstrained, version, write_route_id,
    write_target_ordinal,
};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::{
    ConnectorCodecCategory, ConnectorRowMutationEffect, ConnectorWriteFieldToken,
};
use novarocks_expression_types::ExprKind;

/// These are fragment-owned sink counters, independent of the row root.
pub fn add_router_summary(builder: &mut FragmentBuilder, edge: EdgeId) -> crate::SummaryOutput {
    let mut add = |field| {
        builder
            .add_value(ty(DataType::Int64, false), ValueOrigin::Summary { field })
            .unwrap()
    };
    let summary = crate::SummaryOutput {
        edge,
        columns: crate::SummaryColumns::write_counts(
            add(crate::SummaryField::Inserted),
            add(crate::SummaryField::Replaced),
            add(crate::SummaryField::Deleted),
        ),
        author: crate::SummaryAuthor::RouterSink,
    };
    builder.set_summaries(Box::new([summary]));
    summary
}

pub fn literal_root(
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (FragmentBuilder, NodeId, ValueId, ValueId) {
    let mut builder = FragmentBuilder::new(FragmentId::new(721));
    let node = builder.reserve_node_id().unwrap();
    let effect_expression = builder
        .define(
            node,
            (ty(DataType::Int64, false)).clone(),
            fixture_constants.i64(1, &(ty(DataType::Int64, false))),
        )
        .unwrap();
    let input_expression = builder
        .define(
            node,
            (ty(DataType::Int64, false)).clone(),
            fixture_constants.i64(2, &(ty(DataType::Int64, false))),
        )
        .unwrap();
    let effect = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let input = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 1,
            },
        )
        .unwrap();
    let value_field_root_0 = builder.root_definition(
        node,
        effect_expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let value_field_root_1 = builder.root_definition(
        node,
        input_expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: Box::from([effect, input]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([value_field_root_0, value_field_root_1])]),
            },
        })
        .unwrap();
    (builder, node, effect, input)
}

pub fn change_event_root(
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (FragmentBuilder, NodeId, ValueId, ValueId) {
    change_event_root_with_assignment(AssignmentShape::Valid, fixture_constants)
}

#[derive(Clone, Copy)]
pub enum AssignmentShape {
    Valid,
    EffectTarget,
    OffPortTarget,
    DuplicateTarget,
}

pub fn change_event_root_with_assignment(
    shape: AssignmentShape,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (FragmentBuilder, NodeId, ValueId, ValueId) {
    let (mut builder, source, _, source_value) = literal_root(fixture_constants);
    let node = builder.reserve_node_id().unwrap();
    let assignment = builder
        .define(
            node,
            ty(DataType::Int64, false),
            ExprKind::input(source_value),
        )
        .unwrap();
    let effect = builder
        .add_value(
            ty(DataType::Int8, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let input = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 1,
            },
        )
        .unwrap();
    let assignments = match shape {
        AssignmentShape::Valid => vec![(input, Some(assignment))],
        AssignmentShape::EffectTarget => {
            vec![(effect, None), (input, Some(assignment))]
        }
        AssignmentShape::OffPortTarget => {
            vec![(source_value, Some(assignment)), (input, Some(assignment))]
        }
        AssignmentShape::DuplicateTarget => {
            vec![(input, Some(assignment)), (input, Some(assignment))]
        }
    };
    let assignments = assignments
        .into_iter()
        .map(|(output, definition)| {
            let expression = definition.map(|definition| {
                builder.root_definition(
                    node,
                    definition,
                    novarocks_scalar_types::EvaluationDemand::Value,
                    novarocks_expression_types::RootScope::Port(0),
                )
            });
            crate::ChangeAssignment::exact(output, expression)
        })
        .collect();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([source]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: unconstrained(),
            output: OutputPort {
                node,
                columns: Box::from([effect, input]),
            },
            kind: NodeKind::ChangeEventExpand {
                events: Box::from([ChangeEventSpec {
                    predicate: None,
                    effect: ConnectorRowMutationEffect::Insert,
                    assignments,
                }]),
                effect_output: effect,
            },
        })
        .unwrap();
    (builder, node, effect, input)
}

#[derive(Clone, Copy)]
pub enum RouterWriterShape {
    Valid,
    PartitionAffinity,
    OrdinalDrift,
    TokenDrift,
    PartitionDrift,
    UnionValid,
    UnionAuxiliarySwap,
}

pub fn finish_router_writer_plan(
    shape: RouterWriterShape,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> Result<PhysicalPlan, ValidationErrors> {
    finish_router_writer_fixture(shape, fixture_constants).1
}

pub fn finish_router_writer_fixture(
    shape: RouterWriterShape,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, Result<PhysicalPlan, ValidationErrors>) {
    let edge = EdgeId::new(901);
    let finish_edge = EdgeId::new(904);
    let summary_edge = EdgeId::new(906);
    let (mut source_builder, source_root, effect, source_value) =
        change_event_root(fixture_constants);
    let source_summary = add_router_summary(&mut source_builder, summary_edge);
    let route_token = ConnectorWriteFieldToken::from_bytes([3; 32]);
    let affinity = matches!(shape, RouterWriterShape::PartitionAffinity);
    let layout = affinity.then(|| {
        append_write_layout_key(
            &mut source_builder,
            source_root,
            [effect, source_value],
            source_value,
        )
    });
    let source_root = layout.map_or(source_root, |(node, _)| node);
    let edge_distribution = match shape {
        RouterWriterShape::PartitionAffinity => Distribution::Unconstrained,
        RouterWriterShape::PartitionDrift => Distribution::RoundRobin,
        _ => Distribution::Singleton,
    };
    let source = source_builder
        .finish_fixture_definition(
            source_root,
            FragmentSink::Router {
                effect,
                routes: Box::from([ChangeStreamRoute {
                    route_id: write_route_id(9),
                    write_target_ordinal: write_target_ordinal(0),
                    accepted_effects: Box::from([ConnectorRowMutationEffect::Insert]),
                    input_mapping: Box::from([(route_token, source_value)]),
                    requirements: crate::WriteRouteRequirements {
                        colocation: if affinity {
                            crate::WriteColocation::None
                        } else {
                            crate::WriteColocation::Singleton
                        },
                        layout: if affinity {
                            crate::WriteLayoutPreference::PartitionAffinity(Box::new([
                                source_value,
                            ]))
                        } else {
                            crate::WriteLayoutPreference::None
                        },
                    },
                    edge,
                }]),
            },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut destination_builder = FragmentBuilder::new(FragmentId::new(722));
    let exchange = destination_builder.reserve_node_id().unwrap();
    let imported = destination_builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport { edge, source_value },
        )
        .unwrap();
    let routing = layout.map(|(_, source_value)| {
        let destination = destination_builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::ExchangeImport { edge, source_value },
            )
            .unwrap();
        (source_value, destination)
    });
    destination_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: exchange,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: edge_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: exchange,
                columns: Box::from([imported]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_value, imported)]),
            },
        })
        .unwrap();
    let writer = destination_builder.reserve_node_id().unwrap();
    let writer_output_specs = [
        (
            "kind",
            DataType::Int8,
            false,
            WriterRelationFieldRole::Kind,
            WriterDerivedKind::RelationKind,
        ),
        (
            "write_target_ordinal",
            DataType::Int32,
            false,
            WriterRelationFieldRole::TargetOrdinal,
            WriterDerivedKind::WriteTargetOrdinal,
        ),
        (
            "row_count",
            DataType::Int64,
            true,
            WriterRelationFieldRole::RowCount,
            WriterDerivedKind::AffectedRows,
        ),
        (
            "commit_fragment",
            DataType::Binary,
            true,
            WriterRelationFieldRole::CommitFragment,
            WriterDerivedKind::CommitFragment,
        ),
        (
            "aux_a",
            DataType::Binary,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "aux_b",
            DataType::Binary,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
    ];
    let writer_output_fields = writer_output_specs
        .into_iter()
        .map(|(name, data_type, nullable, role, kind)| {
            let value_type = ty(data_type, nullable);
            let value = destination_builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role,
            }
        })
        .collect::<Vec<_>>();
    let writer_output_values = writer_output_fields
        .iter()
        .map(|field| field.value)
        .collect::<Vec<_>>();
    let writer_ordinal = if matches!(shape, RouterWriterShape::OrdinalDrift) {
        write_target_ordinal(1)
    } else {
        write_target_ordinal(0)
    };
    let binding = connector_binding();
    let writer_token = if matches!(shape, RouterWriterShape::TokenDrift) {
        ConnectorWriteFieldToken::from_bytes([4; 32])
    } else {
        route_token
    };
    let projected_target_fields_0: Box<[crate::WriterTargetField]> =
        Box::from([WriterTargetField {
            storage_type: None,
            projected: destination_builder
                .add_value(
                    (ty(DataType::Int64, false)).clone(),
                    crate::ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: crate::WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap(),
            provider_name: "v".into(),
            token: writer_token,
            input: imported,
            ty: ty(DataType::Int64, false),
            hidden: false,
        }]);
    destination_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: writer,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: edge_distribution.clone(),
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: unconstrained(),
            output: OutputPort {
                node: writer,
                columns: writer_output_fields
                    .iter()
                    .map(|field| field.value)
                    .collect(),
            },
            kind: NodeKind::TableWriter {
                target: WriterTarget {
                    handle: encoded(&binding, ConnectorCodecCategory::WriteHandle, 7),
                    write_target_ordinal: writer_ordinal,
                    input: Box::from([imported]),
                    required_distribution: edge_distribution.clone(),
                    target_fields: projected_target_fields_0,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: writer_output_fields.clone().into_boxed_slice(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
        })
        .unwrap();
    let destination = destination_builder
        .finish_fixture_definition(
            writer,
            FragmentSink::Stream { edge: finish_edge },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut finish_builder = FragmentBuilder::new(FragmentId::new(723));
    let finish_exchange = finish_builder.reserve_node_id().unwrap();
    let finish_input_fields = writer_output_fields
        .iter()
        .map(|field| {
            let value = finish_builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge: finish_edge,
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
        .collect::<Vec<_>>();
    finish_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: finish_exchange,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: finish_exchange,
                columns: finish_input_fields
                    .iter()
                    .map(|field| field.value)
                    .collect(),
            },
            kind: NodeKind::ExchangeSource {
                edge: finish_edge,
                imports: writer_output_fields
                    .iter()
                    .zip(&finish_input_fields)
                    .map(|(source, destination)| (source.value, destination.value))
                    .collect(),
            },
        })
        .unwrap();
    let exchange_input_fields = finish_input_fields.clone();
    let mut union_writer_fragment = None;
    let mut union_writer_edge = None;
    let (finish_input_node, finish_input_fields, expected_target_ordinals) = if matches!(
        shape,
        RouterWriterShape::UnionValid | RouterWriterShape::UnionAuxiliarySwap
    ) {
        let union_edge = EdgeId::new(905);
        let mut local_builder = FragmentBuilder::new(FragmentId::new(724));
        let local_input = local_builder.reserve_node_id().unwrap();
        let local_input_value = local_builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::NodeOutput {
                    node: local_input,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        local_builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: local_input,
                inputs: Box::default(),
                required_inputs: Box::default(),
                output_properties: PhysicalProperties {
                    distribution: Distribution::Singleton,
                    row_multiplicity: RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                },
                output: OutputPort {
                    node: local_input,
                    columns: Box::from([local_input_value]),
                },
                kind: NodeKind::Values {
                    rows: Box::default(),
                },
            })
            .unwrap();
        let local_writer = local_builder.reserve_node_id().unwrap();
        let local_fields = writer_output_fields
            .iter()
            .map(|field| {
                let value = local_builder
                    .add_value(
                        field.ty.clone(),
                        ValueOrigin::WriterDerived {
                            writer_node: local_writer,
                            kind: match field.role {
                                WriterRelationFieldRole::Kind => WriterDerivedKind::RelationKind,
                                WriterRelationFieldRole::TargetOrdinal => {
                                    WriterDerivedKind::WriteTargetOrdinal
                                }
                                WriterRelationFieldRole::RowCount => {
                                    WriterDerivedKind::AffectedRows
                                }
                                WriterRelationFieldRole::CommitFragment => {
                                    WriterDerivedKind::CommitFragment
                                }
                                WriterRelationFieldRole::Auxiliary => {
                                    WriterDerivedKind::RelationAuxiliary
                                }
                            },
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
            .collect::<Vec<_>>();
        let projected_target_fields_1: Box<[crate::WriterTargetField]> =
            Box::from([WriterTargetField {
                storage_type: None,
                projected: local_builder
                    .add_value(
                        (ty(DataType::Int64, false)).clone(),
                        crate::ValueOrigin::WriterDerived {
                            writer_node: local_writer,
                            kind: crate::WriterDerivedKind::ProjectedInput,
                        },
                    )
                    .unwrap(),
                provider_name: "v".into(),
                token: ConnectorWriteFieldToken::from_bytes([8; 32]),
                input: local_input_value,
                ty: ty(DataType::Int64, false),
                hidden: false,
            }]);
        local_builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: local_writer,
                inputs: Box::from([local_input]),
                required_inputs: Box::from([PhysicalProperties {
                    distribution: Distribution::Singleton,
                    row_multiplicity: RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                }]),
                output_properties: unconstrained(),
                output: OutputPort {
                    node: local_writer,
                    columns: local_fields.iter().map(|field| field.value).collect(),
                },
                kind: NodeKind::TableWriter {
                    target: WriterTarget {
                        handle: encoded(&binding, ConnectorCodecCategory::WriteHandle, 8),
                        write_target_ordinal: write_target_ordinal(1),
                        input: Box::from([local_input_value]),
                        required_distribution: Distribution::Singleton,
                        target_fields: projected_target_fields_1,
                        output_schema: WriterRelationSchema {
                            revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                            fields: local_fields.clone().into_boxed_slice(),
                        },
                        partial_aggregates: Box::default(),
                    },
                },
            })
            .unwrap();
        let local_writer_values = local_fields
            .iter()
            .map(|field| field.value)
            .collect::<Box<[_]>>();
        let local_fragment = local_builder
            .finish_fixture_definition(
                local_writer,
                FragmentSink::Stream { edge: union_edge },
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap();
        let local_exchange = finish_builder.reserve_node_id().unwrap();
        let local_import_fields = local_fields
            .iter()
            .map(|field| {
                let value = finish_builder
                    .add_value(
                        field.ty.clone(),
                        ValueOrigin::ExchangeImport {
                            edge: union_edge,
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
            .collect::<Vec<_>>();
        finish_builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: local_exchange,
                inputs: Box::default(),
                required_inputs: Box::default(),
                output_properties: PhysicalProperties {
                    distribution: Distribution::Singleton,
                    row_multiplicity: RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                },
                output: OutputPort {
                    node: local_exchange,
                    columns: local_import_fields
                        .iter()
                        .map(|field| field.value)
                        .collect(),
                },
                kind: NodeKind::ExchangeSource {
                    edge: union_edge,
                    imports: local_fields
                        .iter()
                        .zip(&local_import_fields)
                        .map(|(source, destination)| (source.value, destination.value))
                        .collect(),
                },
            })
            .unwrap();
        let union = finish_builder.reserve_node_id().unwrap();
        let union_fields = finish_input_fields
            .iter()
            .enumerate()
            .map(|(ordinal, field)| {
                let value = finish_builder
                    .add_value(
                        field.ty.clone(),
                        ValueOrigin::NodeOutput {
                            node: union,
                            output_ordinal: u32::try_from(ordinal).unwrap(),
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
            .collect::<Vec<_>>();
        let mut local_mapping = local_import_fields
            .iter()
            .map(|field| field.value)
            .collect::<Vec<_>>();
        if matches!(shape, RouterWriterShape::UnionAuxiliarySwap) {
            local_mapping.swap(4, 5);
        }
        finish_builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: union,
                inputs: Box::from([finish_exchange, local_exchange]),
                required_inputs: Box::from([
                    PhysicalProperties {
                        distribution: Distribution::Singleton,
                        row_multiplicity: RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    },
                    PhysicalProperties {
                        distribution: Distribution::Singleton,
                        row_multiplicity: RowMultiplicity::SingleCopy,
                        ordering: Box::default(),
                    },
                ]),
                output_properties: PhysicalProperties {
                    distribution: Distribution::Singleton,
                    row_multiplicity: RowMultiplicity::SingleCopy,
                    ordering: Box::default(),
                },
                output: OutputPort {
                    node: union,
                    columns: union_fields.iter().map(|field| field.value).collect(),
                },
                kind: NodeKind::SetOp {
                    kind: SetOperationKind::UnionAll,
                    input_mappings: Box::from([
                        finish_input_fields
                            .iter()
                            .map(|field| field.value)
                            .collect(),
                        local_mapping.into_boxed_slice(),
                    ]),
                },
            })
            .unwrap();
        union_writer_fragment = Some(local_fragment);
        union_writer_edge = Some(Edge {
            role: crate::OutputRole::WriterResults,
            delivery: crate::DeliveryRequirement::MustDrain,
            id: union_edge,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: crate::FragmentOutputPort::Root,
                fragment: FragmentId::new(724),
                projection: local_writer_values,
            },
            destination: EdgeDestination {
                fragment: FragmentId::new(723),
                node: local_exchange,
                receive_mapping: local_fields
                    .iter()
                    .zip(&local_import_fields)
                    .map(|(source, destination)| (source.value, destination.value))
                    .collect(),
            },
            partitioning: EdgePartitioning {
                source: Distribution::Singleton,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: Distribution::Singleton,
                destination_multiplicity: RowMultiplicity::SingleCopy,
                routing_only: Box::default(),
            },
        });
        (
            union,
            union_fields,
            Box::from([writer_ordinal, write_target_ordinal(1)]),
        )
    } else {
        (
            finish_exchange,
            finish_input_fields,
            Box::from([writer_ordinal]),
        )
    };
    let summary_exchange = finish_builder.reserve_node_id().unwrap();
    let mut import_summary = |source_value| {
        finish_builder
            .add_value(
                ty(DataType::Int64, false),
                ValueOrigin::ExchangeImport {
                    edge: summary_edge,
                    source_value,
                },
            )
            .unwrap()
    };
    let finish_summary = crate::SummaryColumns::write_counts(
        import_summary(source_summary.columns.values()[0]),
        import_summary(source_summary.columns.values()[1]),
        import_summary(source_summary.columns.values()[2]),
    );
    finish_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: summary_exchange,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node: summary_exchange,
                columns: Box::from(finish_summary.values()),
            },
            kind: NodeKind::ExchangeSource {
                edge: summary_edge,
                imports: source_summary
                    .columns
                    .values()
                    .iter()
                    .copied()
                    .zip(finish_summary.values().iter().copied())
                    .collect(),
            },
        })
        .unwrap();
    let finish = finish_builder.reserve_node_id().unwrap();
    let list_type = DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
        "item",
        DataType::Int32,
        false,
    )));
    let map_type = DataType::Map(
        std::sync::Arc::new(arrow_schema::Field::new(
            "entries",
            DataType::Struct(arrow_schema::Fields::from(vec![
                arrow_schema::Field::new("key", DataType::Utf8, false),
                arrow_schema::Field::new("value", DataType::Utf8, false),
            ])),
            false,
        )),
        false,
    );
    let root_specs = [
        (
            "kind",
            DataType::Int8,
            false,
            WriterRelationFieldRole::Kind,
            WriterDerivedKind::RelationKind,
        ),
        (
            "write_target_ordinal",
            DataType::Int32,
            true,
            WriterRelationFieldRole::TargetOrdinal,
            WriterDerivedKind::WriteTargetOrdinal,
        ),
        (
            "row_count",
            DataType::Int64,
            true,
            WriterRelationFieldRole::RowCount,
            WriterDerivedKind::AffectedRows,
        ),
        (
            "commit_fragment",
            DataType::Binary,
            true,
            WriterRelationFieldRole::CommitFragment,
            WriterDerivedKind::CommitFragment,
        ),
        (
            "input_fields",
            list_type,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "blob_type",
            DataType::Utf8,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "body",
            DataType::Binary,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "properties",
            map_type,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "requested",
            DataType::Int64,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "matched",
            DataType::Int64,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "insufficient_keys",
            DataType::Int64,
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
        (
            "insufficient_fingerprint",
            DataType::FixedSizeBinary(16),
            true,
            WriterRelationFieldRole::Auxiliary,
            WriterDerivedKind::RelationAuxiliary,
        ),
    ];
    let root_fields = root_specs
        .into_iter()
        .map(|(name, data_type, nullable, role, kind)| {
            let value_type = ty(data_type, nullable);
            let value = finish_builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: finish,
                        kind,
                    },
                )
                .unwrap();
            WriterRelationField {
                value,
                name: name.into(),
                ty: value_type,
                role,
            }
        })
        .collect::<Vec<_>>();
    finish_builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: finish,
            inputs: Box::from([finish_input_node, summary_exchange]),
            required_inputs: Box::from([singleton(), singleton()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: finish,
                columns: root_fields.iter().map(|field| field.value).collect(),
            },
            kind: NodeKind::TableFinish(WriterFinishSpec {
                count_mode: crate::FinishCountMode::LogicalChanges,
                inputs: crate::FinishInputs {
                    writer_results: 0,
                    summaries: crate::PerKind {
                        write_counts: Some(1),
                        delete_verification: None,
                    },
                },
                summaries: PerKind {
                    write_counts: Some(finish_summary),
                    delete_verification: None,
                },
                expected_target_ordinals,
                input_schema: WriterRelationSchema {
                    revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields: finish_input_fields.clone().into_boxed_slice(),
                },
                output_schema: WriterRelationSchema {
                    revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                    fields: root_fields.into_boxed_slice(),
                },
                final_aggregates: Box::default(),
                grouped_unpivot: None,
            }),
        })
        .unwrap();
    let finish_fragment = finish_builder
        .finish_fixture_definition(
            finish,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut plan = PlanBuilder::new(version());
    if let Some((node, _)) = layout {
        let draft = novarocks_connector_types::ConnectorWriteLayoutRecipeDraft::try_new(
            novarocks_connector_types::ConnectorWriteBinding::new(
                binding.catalog_handle().clone(),
                binding.connector_name().clone(),
            ),
            encoded(&binding, ConnectorCodecCategory::WriteLayout, 7),
            vec![route_token],
        )
        .unwrap();
        plan.add_write_layout(source.id(), node, draft).unwrap();
    }
    plan.add_fragment(source).unwrap();
    plan.add_fragment(destination).unwrap();
    plan.add_fragment(finish_fragment.clone()).unwrap();
    if let Some(fragment) = union_writer_fragment {
        plan.add_fragment(fragment).unwrap();
    }
    let partitioning = if let Some((source, destination)) = routing {
        affinity_partitioning(source, destination)
    } else {
        EdgePartitioning {
            source: edge_distribution.clone(),
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: edge_distribution,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        }
    };
    plan.add_edge(Edge {
        role: crate::OutputRole::ConnectorRoute {
            target: write_target_ordinal(0),
        },
        delivery: crate::DeliveryRequirement::MustDrain,
        id: edge,
        kind: EdgeKind::ChangeStreamRouter,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: FragmentId::new(721),
            projection: Box::from([source_value]),
        },
        destination: EdgeDestination {
            fragment: FragmentId::new(722),
            node: exchange,
            receive_mapping: Box::from([(source_value, imported)]),
        },
        partitioning,
    })
    .unwrap();
    plan.add_edge(Edge {
        role: crate::OutputRole::WriterResults,
        delivery: crate::DeliveryRequirement::MustDrain,
        id: finish_edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: FragmentId::new(722),
            projection: writer_output_values.into_boxed_slice(),
        },
        destination: EdgeDestination {
            fragment: FragmentId::new(723),
            node: finish_exchange,
            receive_mapping: writer_output_fields
                .iter()
                .zip(&exchange_input_fields)
                .map(|(source, destination)| (source.value, destination.value))
                .collect(),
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
    plan.add_edge(Edge {
        id: summary_edge,
        role: crate::OutputRole::Summary(crate::SummaryKind::WriteCounts),
        delivery: crate::DeliveryRequirement::MustDrain,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            fragment: FragmentId::new(721),
            port: crate::FragmentOutputPort::Summary(crate::SummaryKind::WriteCounts),
            projection: Box::from(source_summary.columns.values()),
        },
        destination: EdgeDestination {
            fragment: FragmentId::new(723),
            node: summary_exchange,
            receive_mapping: source_summary
                .columns
                .values()
                .iter()
                .copied()
                .zip(finish_summary.values().iter().copied())
                .collect(),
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
    if let Some(edge) = union_writer_edge {
        plan.add_edge(edge).unwrap();
    }
    (
        finish_fragment,
        crate::testkit::constant_fixture::publish_plan(plan, fixture_constants),
    )
}

fn append_write_layout_key(
    builder: &mut FragmentBuilder,
    child: NodeId,
    columns: [ValueId; 2],
    input: ValueId,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let key = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 2,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::new([child]),
            required_inputs: Box::new([unconstrained()]),
            output: OutputPort {
                node,
                columns: Box::new([columns[0], columns[1], key]),
            },
            output_properties: unconstrained(),
            kind: NodeKind::WriteLayoutKey {
                key_inputs: Box::new([input]),
                output_key: key,
            },
        })
        .unwrap();
    (node, key)
}

fn affinity_partitioning(source: ValueId, destination: ValueId) -> EdgePartitioning {
    let scheme = crate::HashPartitionScheme {
        space: crate::PartitionSpaceId::try_new([1; 32]).unwrap(),
        count: crate::PartitionCountParameter {
            id: crate::PartitionCountParameterId::try_new([2; 32]).unwrap(),
            admissible: crate::PartitionCountDomain {
                min: 1,
                max: 3,
                requires_power_of_two: false,
            },
        },
        definition: crate::HashDefinition {
            algorithm: crate::PartitionHashAlgorithm::HierarchicalV1,
        },
    };
    EdgePartitioning {
        source: Distribution::Hash {
            keys: Box::new([source]),
            scheme: scheme.clone(),
        },
        source_multiplicity: RowMultiplicity::SingleCopy,
        destination: Distribution::Hash {
            keys: Box::new([destination]),
            scheme,
        },
        destination_multiplicity: RowMultiplicity::SingleCopy,
        routing_only: Box::new([(source, destination)]),
    }
}
