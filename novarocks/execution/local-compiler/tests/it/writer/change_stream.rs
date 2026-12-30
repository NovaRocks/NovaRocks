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

//! An independently frozen Router -> two writers -> UnionAll -> finish graph.
use super::*;
use novarocks_local_program::{
    DataStreamPartitionType, ExchangeDeliveryRequirement, ExchangeInputOrder, ProgramOutputRole,
    StaticStreamRouting,
};
use novarocks_scalar_types::{PartitionCountParameterId, PartitionHashAlgorithm, PartitionSpaceId};

const ROUTER: FragmentId = FragmentId::new(31);
const WRITERS: [FragmentId; 2] = [FragmentId::new(32), FragmentId::new(33)];
const FINISH: FragmentId = FragmentId::new(34);
const ROUTES: [EdgeId; 2] = [EdgeId::new(41), EdgeId::new(42)];
const RESULTS: [EdgeId; 2] = [EdgeId::new(43), EdgeId::new(44)];
const SUMMARY: EdgeId = EdgeId::new(45);
const VERIFICATION: EdgeId = EdgeId::new(46);

#[derive(Clone, Copy)]
enum Colocation {
    None,
    Singleton,
    ByKey,
}
fn distribution(mode: Colocation, key: ValueId) -> Distribution {
    match mode {
        Colocation::None => Distribution::RoundRobin,
        Colocation::Singleton => Distribution::Singleton,
        Colocation::ByKey => Distribution::Hash {
            keys: Box::from([key]),
            scheme: HashPartitionScheme {
                space: PartitionSpaceId::try_new([11; 32]).unwrap(),
                count: PartitionCountParameter {
                    id: PartitionCountParameterId::try_new([12; 32]).unwrap(),
                    admissible: PartitionCountDomain {
                        min: 1,
                        max: 64,
                        requires_power_of_two: false,
                    },
                },
                definition: HashDefinition {
                    algorithm: PartitionHashAlgorithm::HierarchicalV1,
                },
            },
        },
    }
}
fn insert(
    builder: &mut FragmentBuilder,
    id: NodeId,
    inputs: Vec<NodeId>,
    values: Vec<ValueId>,
    kind: NodeKind,
    provided: Distribution,
    required: Vec<Distribution>,
) {
    builder
        .insert_node_unchecked(PhysicalNode {
            id,
            expressions: None,
            inputs: inputs.into_boxed_slice(),
            required_inputs: required.into_iter().map(property).collect(),
            output_properties: {
                let mut output = property(provided);
                if matches!(
                    kind,
                    NodeKind::SetOp {
                        kind: SetOperationKind::UnionAll,
                        ..
                    }
                ) {
                    output.local = novarocks_physical_plan::LocalLayout::Single;
                }
                output
            },
            output: OutputPort {
                node: id,
                columns: values.into_boxed_slice(),
            },
            kind,
        })
        .unwrap();
}
fn receive(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    sources: &[(ValueId, ValueType)],
    provided: impl FnOnce(&[ValueId]) -> Distribution,
) -> (NodeId, Vec<ValueId>) {
    let node = builder.reserve_node_id().unwrap();
    let imports = sources
        .iter()
        .map(|(source_value, ty)| {
            builder
                .add_value(
                    ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge,
                        source_value: *source_value,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    insert(
        builder,
        node,
        vec![],
        imports.clone(),
        NodeKind::ExchangeSource {
            edge,
            imports: sources
                .iter()
                .zip(&imports)
                .map(|((source, _), destination)| (*source, *destination))
                .collect(),
        },
        provided(&imports),
        vec![],
    );
    (node, imports)
}
fn edge(
    id: EdgeId,
    role: OutputRole,
    from: FragmentId,
    port: FragmentOutputPort,
    source: &[ValueId],
    to: FragmentId,
    node: NodeId,
    destination: &[ValueId],
    source_distribution: Distribution,
    destination_distribution: Distribution,
) -> Edge {
    Edge {
        merge_keys: None,
        id,
        role,
        delivery: DeliveryRequirement::MustDrain,
        kind: if matches!(role, OutputRole::ConnectorRoute { .. }) {
            EdgeKind::ChangeStreamRouter
        } else {
            EdgeKind::Stream
        },
        source: EdgeSource {
            fragment: from,
            port,
            projection: source.into(),
        },
        destination: EdgeDestination {
            fragment: to,
            node,
            receive_mapping: source
                .iter()
                .copied()
                .zip(destination.iter().copied())
                .collect(),
        },
        partitioning: EdgePartitioning {
            source: source_distribution,
            destination: destination_distribution,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    }
}

fn content_distribution(key: ValueId) -> Distribution {
    Distribution::Hash {
        keys: Box::from([key]),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([51; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([52; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 4,
                    requires_power_of_two: false,
                },
            },
            definition: HashDefinition::exchange(),
        },
    }
}

fn content_input(
    receiver: &mut FragmentBuilder,
    source_fragments: &mut Vec<novarocks_physical_plan::Fragment>,
    edges: &mut Vec<Edge>,
    source: FragmentId,
    edge_id: EdgeId,
    types: &[ValueType],
) -> (NodeId, Vec<ValueId>) {
    let mut sender = FragmentBuilder::new(source);
    let root = sender.reserve_node_id().unwrap();
    let output = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            sender
                .add_value(
                    ty.clone(),
                    ValueOrigin::NodeOutput {
                        node: root,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    insert(
        &mut sender,
        root,
        vec![],
        output.clone(),
        NodeKind::Values {
            rows: Box::default(),
        },
        Distribution::Singleton,
        vec![],
    );
    source_fragments.push(
        sender
            .finish_fixture_definition(
                root,
                FragmentSink::Stream { edge: edge_id },
                dop_domain(),
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );
    let sources = output
        .iter()
        .copied()
        .zip(types.iter().cloned())
        .collect::<Vec<_>>();
    let (input, values) = receive(receiver, edge_id, &sources, |values| {
        content_distribution(values[0])
    });
    edges.push(edge(
        edge_id,
        OutputRole::Relational,
        source,
        FragmentOutputPort::Root,
        &output,
        ROUTER,
        input,
        &values,
        content_distribution(output[0]),
        content_distribution(values[0]),
    ));
    (input, values)
}

fn summary_carrier(field: SummaryField) -> DataType {
    match field.wire_type() {
        novarocks_physical_plan::SummaryWireType::Int64 => DataType::Int64,
        novarocks_physical_plan::SummaryWireType::FixedSizeBinary(width) => {
            DataType::FixedSizeBinary(i32::from(width))
        }
    }
}

fn packages(mode: Colocation, summary_first: bool) -> BTreeMap<FragmentId, FragmentPackage> {
    packages_with_content(mode, summary_first, false)
}

fn packages_with_content(
    mode: Colocation,
    summary_first: bool,
    with_content_apply: bool,
) -> BTreeMap<FragmentId, FragmentPackage> {
    let mut constants = novarocks_physical_plan::ConstantPools::empty();
    let mut builder = FragmentBuilder::new(ROUTER);
    let source_type = ty(DataType::Int64, false);
    let mut edges = Vec::new();
    let mut source_fragments = Vec::new();
    let (source, source_value, verification) = if with_content_apply {
        let (weighted, weighted_values) = content_input(
            &mut builder,
            &mut source_fragments,
            &mut edges,
            FragmentId::new(35),
            EdgeId::new(47),
            &[source_type.clone(), ty(DataType::Int8, false)],
        );
        let metadata = [
            DataType::Utf8,
            DataType::Int64,
            DataType::Int32,
            DataType::Struct(Default::default()),
        ];
        let target_types = std::iter::once(source_type.clone())
            .chain(metadata.iter().cloned().map(|carrier| ty(carrier, false)))
            .collect::<Vec<_>>();
        let (target, target_values) = content_input(
            &mut builder,
            &mut source_fragments,
            &mut edges,
            FragmentId::new(36),
            EdgeId::new(48),
            &target_types,
        );
        let apply = builder.reserve_node_id().unwrap();
        let mut data_columns = Vec::new();
        for (ordinal, ty) in std::iter::once(source_type.clone())
            .chain(metadata.into_iter().map(|carrier| ty(carrier, true)))
            .chain(std::iter::once(ty(DataType::Int8, false)))
            .enumerate()
        {
            data_columns.push(
                builder
                    .add_value(
                        ty,
                        ValueOrigin::NodeOutput {
                            node: apply,
                            output_ordinal: ordinal as u32,
                        },
                    )
                    .unwrap(),
            );
        }
        let mut verification_values = Vec::new();
        for &field in novarocks_physical_plan::SummaryKind::DeleteVerification.fields() {
            verification_values.push(
                builder
                    .add_value(
                        ty(summary_carrier(field), false),
                        ValueOrigin::Summary { field },
                    )
                    .unwrap(),
            );
        }
        let [requested, matched, insufficient, fingerprint] = verification_values[..] else {
            unreachable!("DeleteVerification declares four fields");
        };
        let verification = SummaryOutput {
            edge: VERIFICATION,
            columns: SummaryColumns::delete_verification(
                requested,
                matched,
                insufficient,
                fingerprint,
            ),
            author: SummaryAuthor::Node(apply),
        };
        let [target_value, file, position, spec_id, partition] = target_values[..] else {
            unreachable!("target fixture has one content and four identity fields");
        };
        let data = data_columns[0];
        data_columns.extend(verification_values);
        insert(
            &mut builder,
            apply,
            vec![weighted, target],
            data_columns,
            NodeKind::ContentApply(novarocks_physical_plan::ContentApplySpec {
                verify_only: false,
                weighted_content: Box::from([weighted_values[0]]),
                target_content: Box::from([target_value]),
                route_keys: Box::from([0]),
                weight: weighted_values[1],
                target: novarocks_physical_plan::ContentApplyTarget {
                    file,
                    position,
                    spec_id,
                    partition,
                },
            }),
            Distribution::Unconstrained,
            vec![
                content_distribution(weighted_values[0]),
                content_distribution(target_value),
            ],
        );
        (apply, data, Some(verification))
    } else {
        let source = builder.reserve_node_id().unwrap();
        let source_value = builder
            .add_value(
                source_type.clone(),
                ValueOrigin::NodeOutput {
                    node: source,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        let source_expression = builder
            .add_root(
                source,
                source_type.clone(),
                novarocks_local_compiler::testkit::constants::i64(
                    &mut constants,
                    &source_type,
                    17,
                    options(1, None).constants,
                ),
                RootScope::AllPorts,
            )
            .unwrap();
        insert(
            &mut builder,
            source,
            vec![],
            vec![source_value],
            NodeKind::Values {
                rows: Box::from([Box::from([source_expression])]),
            },
            Distribution::Singleton,
            vec![],
        );
        (source, source_value, None)
    };
    let root = builder.reserve_node_id().unwrap();
    let effect = builder
        .add_value(
            ty(DataType::Int8, false),
            ValueOrigin::NodeOutput {
                node: root,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let data = builder
        .add_value(
            source_type.clone(),
            ValueOrigin::NodeOutput {
                node: root,
                output_ordinal: 1,
            },
        )
        .unwrap();
    let expression = builder
        .add_root(
            root,
            source_type,
            ExprKind::input(source_value),
            RootScope::Port(0),
        )
        .unwrap();
    let definition =
        builder.construction_unit(root).unwrap().roots()[expression.get() as usize].definition;
    let events = [
        ConnectorRowMutationEffect::Insert,
        ConnectorRowMutationEffect::Replace,
        ConnectorRowMutationEffect::Delete,
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, effect)| {
        let occurrence = if ordinal == 0 {
            expression
        } else {
            builder
                .unit(root)
                .unwrap()
                .root(definition, EvaluationDemand::Value, RootScope::Port(0))
                .unwrap()
        };
        ChangeEventSpec {
            predicate: None,
            effect,
            assignments: Box::from([ChangeAssignment::exact(data, Some(occurrence))]),
        }
    })
    .collect::<Box<[_]>>();
    insert(
        &mut builder,
        root,
        vec![source],
        vec![effect, data],
        NodeKind::ChangeEventExpand {
            effect_output: effect,
            events,
        },
        Distribution::Unconstrained,
        vec![Distribution::Unconstrained],
    );
    let mut counter = |field| {
        builder
            .add_value(ty(DataType::Int64, false), ValueOrigin::Summary { field })
            .unwrap()
    };
    let summary = SummaryOutput {
        edge: SUMMARY,
        columns: SummaryColumns::write_counts(
            counter(SummaryField::Inserted),
            counter(SummaryField::Replaced),
            counter(SummaryField::Deleted),
        ),
        author: SummaryAuthor::RouterSink,
    };
    let drafts = [
        draft_with_types([ty(DataType::Int64, false), ty(DataType::Int64, true)]),
        draft_with_types([ty(DataType::Int64, false), ty(DataType::Int64, true)]),
    ];
    let ordinals = [
        WriteTargetOrdinal::try_new(0).unwrap(),
        WriteTargetOrdinal::try_new(1).unwrap(),
    ];
    let routes = ordinals
        .iter()
        .enumerate()
        .map(|(index, ordinal)| ChangeStreamRoute {
            when_true: None,
            route_id: ConnectorWriteRouteId::from_bytes([index as u8 + 1; 32]),
            write_target_ordinal: *ordinal,
            accepted_effects: if index == 0 {
                Box::from([
                    ConnectorRowMutationEffect::Insert,
                    ConnectorRowMutationEffect::Replace,
                ])
            } else {
                Box::from([
                    ConnectorRowMutationEffect::Replace,
                    ConnectorRowMutationEffect::Delete,
                ])
            },
            // Two distinct connector targets intentionally read one root value.
            input_mapping: drafts[index]
                .input()
                .fields_iter()
                .map(|binding| (binding.token(), data))
                .collect(),
            requirements: WriteRouteRequirements {
                colocation: match mode {
                    Colocation::None => WriteColocation::None,
                    Colocation::Singleton => WriteColocation::Singleton,
                    Colocation::ByKey => WriteColocation::ByKey(Box::from([data])),
                },
                // Two provider fields both select the same source column.
                layout: WriteLayoutPreference::ClusterBy(Box::from([data, data])),
            },
            edge: ROUTES[index],
        })
        .collect();
    builder.set_summaries(std::iter::once(summary).chain(verification).collect());
    let router = builder
        .finish_fixture_definition(
            root,
            FragmentSink::Router { effect, routes },
            dop_domain(),
            if with_content_apply {
                StagePlacementPolicy::Spread {
                    max_instances: None,
                }
            } else {
                StagePlacementPolicy::Singleton
            },
        )
        .unwrap();
    let mut plan = PlanBuilder::new(PlanVersionId::try_new([31; 16]).unwrap());
    for (&id, pool) in constants.entries() {
        plan.insert_constant_pool(id, pool.clone()).unwrap();
    }
    plan.add_fragment(router).unwrap();
    for source in source_fragments {
        plan.add_fragment(source).unwrap();
    }
    let mut writer_fields = Vec::new();
    for index in 0..2 {
        let mut builder = FragmentBuilder::new(WRITERS[index]);
        // Equal source values still mint independent destination occurrences.
        let (receiver, inputs) = receive(
            &mut builder,
            ROUTES[index],
            &[
                (data, ty(DataType::Int64, false)),
                (data, ty(DataType::Int64, false)),
            ],
            |inputs| distribution(mode, inputs[0]),
        );
        let receiver_distribution = distribution(mode, inputs[0]);
        let writer = builder.reserve_node_id().unwrap();
        let fields = relation_fields(&mut builder, writer, false);
        let projected_target_fields_0: Box<[novarocks_physical_plan::WriterTargetField]> = drafts
            [index]
            .input()
            .fields_iter()
            .zip(&inputs)
            .map(|(binding, value)| WriterTargetField {
                storage_type: None,
                projected: builder
                    .add_value(
                        binding.execution_type().unwrap().clone(),
                        novarocks_physical_plan::ValueOrigin::WriterDerived {
                            writer_node: writer,
                            kind: novarocks_physical_plan::WriterDerivedKind::ProjectedInput,
                        },
                    )
                    .unwrap(),
                provider_name: binding.field().name().clone().into(),
                token: binding.token(),
                input: *value,
                ty: binding.execution_type().unwrap().clone(),
                hidden: false,
            })
            .collect();
        insert(
            &mut builder,
            writer,
            vec![receiver],
            fields.iter().map(|field| field.value).collect(),
            NodeKind::TableWriter {
                target: WriterTarget {
                    handle: drafts[index].payload().clone(),
                    write_target_ordinal: ordinals[index],
                    input: inputs.clone().into(),
                    required_distribution: receiver_distribution.clone(),
                    target_fields: projected_target_fields_0,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: fields.clone(),
                    },
                    partial_aggregates: Box::default(),
                },
            },
            Distribution::Unconstrained,
            vec![receiver_distribution.clone()],
        );
        let fragment = builder
            .finish_fixture_definition(
                writer,
                FragmentSink::Stream {
                    edge: RESULTS[index],
                },
                dop_domain(),
                if matches!(mode, Colocation::Singleton) {
                    StagePlacementPolicy::Singleton
                } else {
                    StagePlacementPolicy::Spread {
                        max_instances: None,
                    }
                },
            )
            .unwrap();
        plan.add_fragment(fragment).unwrap();
        edges.push(edge(
            ROUTES[index],
            OutputRole::ConnectorRoute {
                target: ordinals[index],
            },
            ROUTER,
            FragmentOutputPort::Root,
            &[data, data],
            WRITERS[index],
            receiver,
            &inputs,
            distribution(mode, data),
            receiver_distribution,
        ));
        writer_fields.push(fields);
    }
    let mut builder = FragmentBuilder::new(FINISH);
    let mut receivers = Vec::new();
    let mut received_fields = Vec::new();
    for index in 0..2 {
        let sources = writer_fields[index]
            .iter()
            .map(|field| (field.value, field.ty.clone()))
            .collect::<Vec<_>>();
        let (receiver, inputs) = receive(&mut builder, RESULTS[index], &sources, |_| {
            Distribution::Singleton
        });
        let fields = writer_fields[index]
            .iter()
            .zip(&inputs)
            .map(|(field, value)| WriterRelationField {
                value: *value,
                ..field.clone()
            })
            .collect::<Box<[_]>>();
        edges.push(edge(
            RESULTS[index],
            OutputRole::WriterResults,
            WRITERS[index],
            FragmentOutputPort::Root,
            &sources.iter().map(|(value, _)| *value).collect::<Vec<_>>(),
            FINISH,
            receiver,
            &inputs,
            Distribution::Singleton,
            Distribution::Singleton,
        ));
        receivers.push(receiver);
        received_fields.push(fields);
    }
    let union = builder.reserve_node_id().unwrap();
    let multiplex = received_fields[0]
        .iter()
        .enumerate()
        .map(|(ordinal, field)| WriterRelationField {
            value: builder
                .add_value(
                    field.ty.clone(),
                    ValueOrigin::NodeOutput {
                        node: union,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap(),
            ..field.clone()
        })
        .collect::<Box<[_]>>();
    insert(
        &mut builder,
        union,
        receivers,
        multiplex.iter().map(|field| field.value).collect(),
        NodeKind::SetOp {
            kind: SetOperationKind::UnionAll,
            input_mappings: received_fields
                .iter()
                .map(|fields| fields.iter().map(|field| field.value).collect())
                .collect(),
        },
        Distribution::Singleton,
        vec![Distribution::Singleton, Distribution::Singleton],
    );
    let summary_sources = summary
        .columns
        .values()
        .iter()
        .copied()
        .map(|value| (value, ty(DataType::Int64, false)))
        .collect::<Vec<_>>();
    let (summary_receiver, summary_values) =
        receive(&mut builder, SUMMARY, &summary_sources, |_| {
            Distribution::Singleton
        });
    edges.push(edge(
        SUMMARY,
        OutputRole::Summary(novarocks_physical_plan::SummaryKind::WriteCounts),
        ROUTER,
        FragmentOutputPort::Summary(novarocks_physical_plan::SummaryKind::WriteCounts),
        summary.columns.values(),
        FINISH,
        summary_receiver,
        &summary_values,
        Distribution::Singleton,
        Distribution::Singleton,
    ));
    let finish = builder.reserve_node_id().unwrap();
    let output = relation_fields(&mut builder, finish, true);
    let (mut inputs, mut roles) = if summary_first {
        (
            vec![summary_receiver, union],
            FinishInputs {
                writer_results: 1,
                summaries: novarocks_physical_plan::PerKind {
                    write_counts: Some(0),
                    delete_verification: None,
                },
            },
        )
    } else {
        (
            vec![union, summary_receiver],
            FinishInputs {
                writer_results: 0,
                summaries: novarocks_physical_plan::PerKind {
                    write_counts: Some(1),
                    delete_verification: None,
                },
            },
        )
    };
    let delete_verification = verification.map(|verification| {
        let kind = verification.kind();
        let sources = verification
            .columns
            .fields()
            .map(|(field, value)| (value, ty(summary_carrier(field), false)))
            .collect::<Vec<_>>();
        let (receiver, values) = receive(&mut builder, VERIFICATION, &sources, |_| {
            Distribution::Singleton
        });
        edges.push(edge(
            VERIFICATION,
            OutputRole::Summary(kind),
            ROUTER,
            FragmentOutputPort::Summary(kind),
            verification.columns.values(),
            FINISH,
            receiver,
            &values,
            Distribution::Singleton,
            Distribution::Singleton,
        ));
        roles.summaries.delete_verification = Some(inputs.len() as u32);
        inputs.push(receiver);
        SummaryColumns::delete_verification(values[0], values[1], values[2], values[3])
    });
    let required = vec![Distribution::Singleton; inputs.len()];
    insert(
        &mut builder,
        finish,
        inputs,
        output.iter().map(|field| field.value).collect(),
        NodeKind::TableFinish(WriterFinishSpec {
            count_mode: FinishCountMode::LogicalChanges,
            inputs: roles,
            summaries: PerKind {
                write_counts: Some(SummaryColumns::write_counts(
                    summary_values[0],
                    summary_values[1],
                    summary_values[2],
                )),
                delete_verification,
            },
            expected_target_ordinals: Box::from(ordinals),
            input_schema: WriterRelationSchema {
                revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                fields: multiplex,
            },
            output_schema: WriterRelationSchema {
                revision: ROOT_WRITE_RESULT_SCHEMA_REVISION,
                fields: output.clone(),
            },
            final_aggregates: Box::default(),
            statistics_targets: Box::default(),
        }),
        Distribution::Singleton,
        required,
    );
    plan.add_fragment(
        builder
            .finish_fixture_definition(
                finish,
                FragmentSink::Result,
                dop_domain(),
                StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    )
    .unwrap();
    for edge in edges {
        plan.add_edge(edge).unwrap();
    }
    plan.set_result_port(ResultPort {
        fragment: FINISH,
        output: OutputPort {
            node: finish,
            columns: output.iter().map(|field| field.value).collect(),
        },
        fields: output
            .iter()
            .map(|field| ResultField {
                domain: ResultValueDomain::Plain,
                name: field.name.clone(),
                alias: None,
                value: field.value,
                ty: field.ty.clone(),
            })
            .collect(),
    })
    .unwrap();
    let plan = plan.finish_observed(&FixtureControl).unwrap();
    let mut admissions = BTreeMap::new();
    for &id in plan.fragments().keys() {
        admissions.insert(id, novarocks_local_compiler::testkit::ADMISSION);
    }
    extract_fragment_packages(
        &plan,
        &BTreeMap::new(),
        &BTreeMap::from([
            (ordinals[0], drafts[0].clone()),
            (ordinals[1], drafts[1].clone()),
        ]),
        &admissions,
        &FixtureControl,
    )
    .unwrap()
}

#[test]
fn router_has_independent_summary_and_occurrence_preserving_connector_branches() {
    for mode in [Colocation::None, Colocation::Singleton, Colocation::ByKey] {
        let mut packages = packages(mode, false);
        let program = compile(&Arc::new(packages.remove(&ROUTER).unwrap()), 4, None).unwrap();
        let graph = program.graph();
        let root = &graph.nodes()[graph.root().index()];
        let ProgramNodeKind::Project { input, exprs, .. } = root.kind() else {
            panic!("connector occurrences have an actual subordinate Project")
        };
        let input_slots = graph.nodes()[input.index()].output_layout().slots();
        let projection_slots = root.output_layout().slots();
        assert_eq!(projection_slots.len(), input_slots.len() + 4);
        assert!(
            projection_slots
                .iter()
                .all(|slot| !input_slots.contains(slot)),
            "every subordinate prefix and connector alias has a fresh identity"
        );
        for (ordinal, expected) in input_slots.iter().enumerate() {
            assert!(
                root_input_slot(
                    &program,
                    exprs[ordinal],
                    graph.nodes()[input.index()].output_layout()
                ) == *expected
            );
        }
        let Some(StaticSinkProgram::ChangeStreamRouter {
            branches,
            routes,
            effect_slot,
        }) = graph.sink()
        else {
            panic!("router")
        };
        assert_eq!(branches.len(), 2);
        let [summary] = graph.summaries() else {
            panic!("one independent output")
        };
        assert_eq!(
            summary.kind(),
            novarocks_local_program::SummaryKind::WriteCounts
        );
        let summary_layout = summary.layout();
        assert_eq!(routes.len(), 2);
        assert_eq!(graph.stream_branches().count(), 3);
        assert_eq!(summary_layout.schema().fields().len(), 3);
        assert!(
            summary_layout
                .slots()
                .iter()
                .all(|slot| !root.output_layout().slots().contains(slot))
        );
        assert!(
            summary_layout
                .schema()
                .fields()
                .iter()
                .all(|field| field.data_type() == &DataType::Int64 && !field.is_nullable())
        );
        for (index, route) in routes.iter().enumerate() {
            let branch = &branches[route.branch as usize];
            let columns = branch.output_columns();
            assert_eq!(columns.len(), 2);
            assert_ne!(columns[0], columns[1]);
            assert!(!columns.contains(effect_slot));
            assert_eq!(
                branch.contract().role,
                ProgramOutputRole::ConnectorRoute {
                    target: WriteTargetOrdinal::try_new(index as u32).unwrap()
                }
            );
            assert_eq!(
                branch.contract().delivery,
                ExchangeDeliveryRequirement::MustDrain
            );
            let expected_effects = if index == 0 {
                [
                    ConnectorRowMutationEffect::Insert,
                    ConnectorRowMutationEffect::Replace,
                ]
            } else {
                [
                    ConnectorRowMutationEffect::Replace,
                    ConnectorRowMutationEffect::Delete,
                ]
            };
            assert_eq!(route.accepted_effects.as_ref(), expected_effects);
            assert_eq!(route.branch as usize, index);
            assert_eq!(*effect_slot, projection_slots[0]);
            assert_eq!(
                columns,
                &projection_slots[input_slots.len() + index * 2..][..2]
            );
            let mut read_slots = Vec::new();
            for slot in columns {
                let ordinal = root
                    .output_layout()
                    .slots()
                    .iter()
                    .position(|candidate| candidate == slot)
                    .unwrap();
                read_slots.push(root_input_slot(
                    &program,
                    exprs[ordinal],
                    graph.nodes()[input.index()].output_layout(),
                ));
            }
            assert_eq!(
                read_slots,
                vec![graph.nodes()[input.index()].output_layout().slots()[1]; 2]
            );
            match mode {
                Colocation::None => {
                    assert_eq!(branch.partition_type(), DataStreamPartitionType::Random);
                    assert!(branch.partition_exprs().is_empty());
                }
                Colocation::Singleton => {
                    assert_eq!(
                        branch.partition_type(),
                        DataStreamPartitionType::Unpartitioned
                    );
                    assert!(branch.partition_exprs().is_empty());
                }
                Colocation::ByKey => {
                    assert_eq!(
                        branch.contract().routing,
                        StaticStreamRouting::HierarchicalHashV1
                    );
                    assert_eq!(branch.partition_exprs().len(), 1);
                    assert!(
                        root_input_slot(
                            &program,
                            branch.partition_exprs()[0],
                            root.output_layout()
                        ) == root.output_layout().slots()[1]
                    );
                }
            }
        }
        assert_eq!(
            graph
                .requirements()
                .entries()
                .iter()
                .filter(|entry| matches!(
                    entry,
                    BindingRequirement::ExchangeOutput {
                        delivery: ExchangeDeliveryRequirement::MustDrain,
                        ..
                    }
                ))
                .count(),
            3
        );
        for (route, fragment) in routes.iter().zip(WRITERS) {
            let writer = compile(
                &Arc::new(packages.remove(&fragment).unwrap()),
                if matches!(mode, Colocation::Singleton) {
                    1
                } else {
                    4
                },
                None,
            )
            .unwrap();
            let (node, facts) = writer.exchange_inputs().iter().next().unwrap();
            assert!(matches!(
                facts.role,
                ProgramOutputRole::ConnectorRoute { .. }
            ));
            let branch = &branches[route.branch as usize];
            assert_eq!(facts.role, branch.contract().role);
            assert_eq!(facts.order, ExchangeInputOrder::Unordered);
            assert_eq!(facts.order, branch.contract().order);
            assert_eq!(facts.delivery, ExchangeDeliveryRequirement::MustDrain);
            let receiver = writer.graph().nodes()[node.index()].output_layout();
            assert_eq!(receiver.schema().field(0).name(), "c1");
            assert_eq!(receiver.schema().field(1).name(), "c2");
            assert_ne!(receiver.slots()[0], receiver.slots()[1]);
        }
    }
}

#[test]
fn logical_finish_preserves_both_input_orders_and_all_writer_targets() {
    for summary_first in [false, true] {
        let mut packages = packages(Colocation::None, summary_first);
        let program = compile(&Arc::new(packages.remove(&FINISH).unwrap()), 1, Some(1)).unwrap();
        let graph = program.graph();
        let ProgramNodeKind::TableFinish {
            count_mode,
            input_roles,
            inputs,
            expected_targets,
            summary_layouts,
            writer_multiplex_layout,
            ..
        } = graph.nodes()[graph.root().index()].kind()
        else {
            panic!("finish")
        };
        assert_eq!(
            *count_mode,
            novarocks_local_program::FinishCountMode::LogicalChanges
        );
        assert_eq!(expected_targets.len(), 2);
        assert_eq!(inputs.len(), 2);
        let summary_index = input_roles.summaries.write_counts.unwrap() as usize;
        let writer_index = input_roles.writer_results as usize;
        assert_eq!(summary_index, if summary_first { 0 } else { 1 });
        assert_ne!(summary_index, writer_index);
        let summary = &graph.nodes()[inputs[summary_index].index()];
        assert!(matches!(
            summary.kind(),
            ProgramNodeKind::ExchangeSource { .. }
        ));
        let facts = &program.exchange_inputs()[&inputs[summary_index]];
        assert_eq!(
            facts.role,
            ProgramOutputRole::Summary(novarocks_local_program::SummaryKind::WriteCounts)
        );
        assert_eq!(facts.delivery, ExchangeDeliveryRequirement::MustDrain);
        assert_eq!(
            summary_layouts.write_counts.as_ref().unwrap().slots(),
            summary.output_layout().slots()
        );
        let multiplex = &graph.nodes()[inputs[writer_index].index()];
        assert!(matches!(multiplex.kind(), ProgramNodeKind::UnionAll { .. }));
        assert_eq!(names(multiplex.output_layout()), WRITER_RELATION);
        assert_eq!(names(writer_multiplex_layout), WRITER_RELATION);
        assert_eq!(
            writer_multiplex_layout.slots(),
            multiplex.output_layout().slots()
        );
        assert_eq!(
            program
                .exchange_inputs()
                .values()
                .filter(|fact| fact.role == ProgramOutputRole::WriterResults)
                .count(),
            2
        );
    }
}

#[test]
fn content_apply_lowers_independent_data_and_both_summary_ports() {
    use novarocks_local_program::{StaticSummaryAuthor, SummaryKind};

    let mut packages = packages_with_content(Colocation::None, true, true);
    let router = compile(&Arc::new(packages.remove(&ROUTER).unwrap()), 4, None).unwrap();
    let graph = router.graph();
    let (apply, spec) = graph
        .nodes()
        .iter()
        .find_map(|node| match node.kind() {
            ProgramNodeKind::ContentApply(spec) => Some((node, spec)),
            _ => None,
        })
        .expect("content application was lowered");
    assert_eq!(apply.output_layout().slots().len(), 6);
    assert_eq!(graph.summaries().len(), 2);
    assert!(
        graph
            .summaries()
            .iter()
            .any(|summary| summary.kind() == SummaryKind::WriteCounts
                && summary.author() == StaticSummaryAuthor::RouterSink)
    );
    let verification = graph
        .summaries()
        .iter()
        .find(|summary| summary.kind() == SummaryKind::DeleteVerification)
        .unwrap();
    assert_eq!(
        verification.author(),
        StaticSummaryAuthor::Node(apply.local_id())
    );
    assert_eq!(verification.layout().slots(), &spec.summary_slots);
    assert!(
        spec.summary_slots
            .iter()
            .all(|slot| !apply.output_layout().slots().contains(slot))
    );

    let finish = compile(&Arc::new(packages.remove(&FINISH).unwrap()), 1, Some(1)).unwrap();
    let graph = finish.graph();
    let ProgramNodeKind::TableFinish {
        inputs,
        input_roles,
        summary_layouts,
        ..
    } = graph.nodes()[graph.root().index()].kind()
    else {
        panic!("logical finish was not lowered");
    };
    assert_eq!(inputs.len(), 3);
    for kind in SummaryKind::ALL {
        let input = inputs[*input_roles.summaries.get(kind).unwrap() as usize];
        let role = finish.exchange_inputs()[&input].role;
        assert_eq!(role, ProgramOutputRole::Summary(kind));
        assert_eq!(
            summary_layouts.get(kind).unwrap().slots(),
            graph.nodes()[input.index()].output_layout().slots()
        );
    }
}

#[test]
fn connector_route_checks_field_identity_and_recipe_order_even_for_shared_values() {
    use novarocks_connector_api::connector::{
        ConnectorMutationRouteInput,
        write_stack::{
            ConnectorWriteColocation, ConnectorWriteLayoutPreference, ConnectorWriteRouteFacts,
            ConnectorWriteRouteRequirements,
        },
    };

    let [a, b, missing] = [1, 2, 3].map(|n| ConnectorWriteFieldToken::from_bytes([n; 32]));
    let route = |layout| {
        ConnectorWriteRouteFacts::try_new(
            ConnectorWriteRouteId::from_bytes([4; 32]),
            vec![ConnectorRowMutationEffect::Insert],
            vec![
                ConnectorMutationRouteInput::new(a, 0),
                ConnectorMutationRouteInput::new(b, 0),
            ],
            ConnectorWriteRouteRequirements {
                colocation: ConnectorWriteColocation::None,
                layout,
            },
        )
    };
    for fields in [vec![], vec![a, a], vec![a, missing]] {
        assert!(route(ConnectorWriteLayoutPreference::ClusterBy(fields)).is_err());
    }
    let binding = binding();
    let recipe = ConnectorWriteLayoutRecipeDraft::try_new(
        binding.clone(),
        ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                binding.connector_name().clone(),
                binding.catalog_handle().clone(),
                ConnectorCodecCategory::WriteLayout,
            ),
            vec![7].into(),
        ),
        vec![a, b],
    )
    .unwrap();
    let affinity = |inputs| ConnectorWriteLayoutPreference::PartitionAffinity {
        inputs,
        recipe: recipe.clone(),
    };
    let accepted = route(affinity(vec![a, b])).unwrap();
    assert_eq!(
        accepted
            .input_ordinals()
            .iter()
            .map(|i| (i.token(), i.input_ordinal()))
            .collect::<Vec<_>>(),
        [(a, 0), (b, 0)]
    );
    assert!(route(affinity(vec![b, a])).is_err());
}

#[test]
fn physical_router_requires_unique_tokens_real_mappings_and_data_values() {
    use novarocks_physical_plan::testkit::{
        constant_fixture::ConstantFixture,
        router_writer::{add_router_summary, change_event_root},
    };
    enum Fault {
        DuplicateToken,
        EffectAsData,
        MissingInput,
    }
    let build = |fault| {
        let (mut builder, root, effect, data) = change_event_root(&mut ConstantFixture::new());
        add_router_summary(&mut builder, SUMMARY);
        let a = ConnectorWriteFieldToken::from_bytes([1; 32]);
        let b = ConnectorWriteFieldToken::from_bytes([2; 32]);
        let mut route = ChangeStreamRoute {
            when_true: None,
            route_id: ConnectorWriteRouteId::from_bytes([3; 32]),
            write_target_ordinal: WriteTargetOrdinal::try_new(0).unwrap(),
            accepted_effects: Box::from([ConnectorRowMutationEffect::Insert]),
            input_mapping: Box::from([(a, data), (b, data)]),
            requirements: WriteRouteRequirements {
                colocation: WriteColocation::None,
                layout: WriteLayoutPreference::ClusterBy(Box::from([data, data])),
            },
            edge: ROUTES[0],
        };
        match fault {
            Some(Fault::DuplicateToken) => route.input_mapping[1].0 = a,
            Some(Fault::EffectAsData) => route.input_mapping[1].1 = effect,
            Some(Fault::MissingInput) => {
                route.requirements.layout =
                    WriteLayoutPreference::ClusterBy(Box::from([data, ValueId::new(99)]))
            }
            None => (),
        }
        builder.finish_fixture_definition(
            root,
            FragmentSink::Router {
                effect,
                routes: Box::from([route]),
            },
            dop_domain(),
            StagePlacementPolicy::Singleton,
        )
    };
    build(None).unwrap();
    for (fault, diagnostic) in [
        (
            Fault::DuplicateToken,
            "router route requires unique input tokens and root-output values",
        ),
        (
            Fault::EffectAsData,
            "router data input cannot contain its generated effect value",
        ),
        (
            Fault::MissingInput,
            "router requirements must name nonempty exact route inputs",
        ),
    ] {
        let errors = build(Some(fault)).unwrap_err();
        assert!(
            errors
                .errors()
                .iter()
                .any(|error| error.message() == diagnostic),
            "{errors}"
        );
    }
}

#[test]
fn router_partition_affinity_sends_actual_layout_key_after_connector_occurrences() {
    use novarocks_connector_api::{
        ConnectorWriteLayoutRecipeCompiler, PureConnectorManifestEntry,
        PureConnectorProgramCatalog, PureConnectorProgramDefinition,
    };
    use novarocks_physical_plan::testkit::{
        constant_fixture::ConstantFixture,
        router_writer::{RouterWriterShape, finish_router_writer_plan},
    };

    struct LayoutPort;
    impl ConnectorWriteLayoutRecipeCompiler for LayoutPort {
        type Error = ConnectorError;
        fn compile_private(
            &self,
            draft: &ConnectorWriteLayoutRecipeDraft,
            _: &dyn PureCompileControl,
        ) -> Result<ConnectorWriteLayoutRecipeDraft, PureConnectorCompileError<ConnectorError>>
        {
            Ok(draft.clone())
        }
    }

    let mut constants = ConstantFixture::new();
    let plan =
        finish_router_writer_plan(RouterWriterShape::PartitionAffinity, &mut constants).unwrap();
    let (&(id, node), recipe) = plan.write_layouts().first_key_value().unwrap();
    let fragment = plan.fragments()[&id].clone();
    let input = FragmentPackageInput {
        version: plan.version(),
        constants: constants.for_fragment(&fragment),
        cuts: fragment_cuts(&plan, id).unwrap(),
        fragment,
        result: None,
        parameters: Default::default(),
        scans: BTreeMap::new(),
        writes: BTreeMap::new(),
        layouts: BTreeMap::from([(node, recipe.clone())]),
    };
    let package = |input| {
        FragmentPackage::try_new(
            input,
            novarocks_local_compiler::testkit::ADMISSION,
            &FixtureControl,
        )
    };
    let valid = package(input.clone()).unwrap();
    let mut wrong_recipe = input.clone();
    wrong_recipe.layouts.insert(
        node,
        ConnectorWriteLayoutRecipeDraft::try_new(
            recipe.binding().clone(),
            recipe.payload().clone(),
            vec![ConnectorWriteFieldToken::from_bytes([99; 32])],
        )
        .unwrap(),
    );
    assert!(package(wrong_recipe).is_err());
    let mut missing = input;
    let route = missing
        .cuts
        .outbound
        .iter_mut()
        .find(|cut| !cut.partitioning.routing_only.is_empty())
        .unwrap();
    route.partitioning.routing_only[0].0 = ValueId::new(u32::MAX);
    assert!(package(missing).is_err());

    let connector = recipe.binding().connector_name().clone();
    let catalog = PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(connector.clone(), false, false).with_write_layout()],
        vec![
            PureConnectorProgramDefinition::new(connector, None, None)
                .with_write_layout(Arc::new(LayoutPort)),
        ],
        &FixtureControl,
    )
    .unwrap();
    let validated =
        validate_fragment_connectors(Arc::new(valid), &catalog, &FixtureControl).unwrap();
    let program =
        compile_fragment(validated, &functions(), options(1, None), &FixtureControl).unwrap();
    let graph = program.graph();
    let root = &graph.nodes()[graph.root().index()];
    let ProgramNodeKind::Project { input, exprs, .. } = root.kind() else {
        panic!("expected connector occurrence projection")
    };
    let producer = &graph.nodes()[input.index()];
    let ProgramNodeKind::WriteLayoutKey {
        key_inputs,
        output_key,
        recipe: installed,
        effects: Some(effects),
        branch,
        ..
    } = producer.kind()
    else {
        panic!("expected routed key")
    };
    let source = producer.output_layout();
    assert_eq!(installed.draft(), recipe);
    assert_eq!(*branch, 0);
    assert_eq!(key_inputs.as_ref(), &source.slots()[1..2]);
    assert_eq!(*output_key, source.slots()[2]);
    assert_eq!(effects.slot, source.slots()[0]);
    assert_eq!(
        effects.accepted.as_ref(),
        [ConnectorRowMutationEffect::Insert]
    );
    let slots = root.output_layout().slots();
    assert_eq!(slots.len(), 4);
    assert_eq!(
        root_input_slot(&program, exprs[3], source),
        source.slots()[1]
    );
    assert_eq!(root_input_slot(&program, exprs[2], source), *output_key);
    let Some(StaticSinkProgram::ChangeStreamRouter {
        branches,
        effect_slot,
        ..
    }) = graph.sink()
    else {
        panic!("expected router")
    };
    assert_eq!(*effect_slot, slots[0]);
    assert_eq!(branches[0].output_columns(), [slots[3], slots[2]]);
    assert_eq!(
        root_input_slot(
            &program,
            branches[0].partition_exprs()[0],
            root.output_layout()
        ),
        slots[2]
    );
}

#[test]
fn incomplete_router_cuts_and_role_or_hierarchy_drift_are_rejected_before_compilation() {
    let complete = packages(Colocation::ByKey, false).remove(&ROUTER).unwrap();
    compile(&Arc::new(complete.clone()), 4, None)
        .expect("the complete graph compiles before fault injection");
    for fault in 0..4 {
        let mut input = complete.clone().into_input();
        let cuts = &mut input.cuts.outbound;
        match fault {
            0 => {
                let summary = cuts.iter_mut().find(|cut| cut.edge == SUMMARY).unwrap();
                summary.delivery = DeliveryRequirement::DemandDriven;
            }
            1 => {
                let route = cuts.iter_mut().find(|cut| cut.edge == ROUTES[0]).unwrap();
                let Distribution::Hash { scheme, .. } = &mut route.partitioning.source else {
                    panic!("hash")
                };
                scheme.definition.algorithm = PartitionHashAlgorithm::ExchangeV1;
            }
            2 => {
                let summary = cuts.iter_mut().find(|cut| cut.edge == SUMMARY).unwrap();
                summary.payload = ExchangePayloadContract::Relational;
            }
            3 => {
                input.cuts.outbound = cuts
                    .iter()
                    .filter(|cut| cut.edge != ROUTES[1])
                    .cloned()
                    .collect();
            }
            _ => unreachable!(),
        }
        assert!(
            FragmentPackage::try_new(
                input,
                novarocks_local_compiler::testkit::ADMISSION,
                &FixtureControl
            )
            .is_err(),
            "fault {fault} must not obtain a valid package"
        );
    }
}

#[test]
fn router_and_logical_finish_keep_every_original_control_refusal_prefix() {
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    };
    struct Trace {
        refuse_at: Option<usize>,
        cause: CompileControlError,
        refused: AtomicBool,
        events: Mutex<Vec<(CompilePhase, u32)>>,
    }
    impl PureCompileControl for Trace {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert!(
                !self.refused.load(Ordering::SeqCst),
                "no callback after the original refusal"
            );
            let mut events = self.events.lock().unwrap();
            let index = events.len();
            events.push((phase, units));
            if self.refuse_at == Some(index) {
                self.refused.store(true, Ordering::SeqCst);
                Err(self.cause.clone())
            } else {
                Ok(())
            }
        }
    }
    let packages = packages(Colocation::ByKey, true);
    let functions = functions();
    for fragment in [ROUTER, FINISH] {
        let source = Arc::new(packages[&fragment].clone());
        let connectors = connectors();
        let invoke = |control: &dyn PureCompileControl| {
            let checked =
                validate_fragment_connectors(source.clone(), &connectors, &FixtureControl).unwrap();
            compile_fragment(
                checked,
                &functions,
                options(
                    if fragment == ROUTER { 4 } else { 1 },
                    (fragment == FINISH).then_some(1),
                ),
                control,
            )
        };
        let baseline = Trace {
            refuse_at: None,
            cause: CompileControlError::Cancelled,
            refused: AtomicBool::new(false),
            events: Mutex::new(vec![]),
        };
        invoke(&baseline).expect("the independently frozen graph compiles before control faults");
        let expected = baseline.events.into_inner().unwrap();
        for cause in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
        ] {
            for index in 0..expected.len() {
                let trace = Trace {
                    refuse_at: Some(index),
                    cause: cause.clone(),
                    refused: AtomicBool::new(false),
                    events: Mutex::new(vec![]),
                };
                assert!(
                    matches!(invoke(&trace), Err(FragmentCompileError::Control(actual)) if actual == cause)
                );
                assert_eq!(*trace.events.lock().unwrap(), expected[..=index]);
            }
        }
    }
}
