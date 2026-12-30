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

use std::{collections::BTreeMap, sync::Arc};

use arrow_schema::{DataType, Field};
use bytes::Bytes;
use novarocks_connector_api::{
    ConnectorWriteRecipeCompiler, PureConnectorManifestEntry, PureConnectorProgramCatalog,
    PureConnectorProgramDefinition,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, ConnectorCodecCategory, ConnectorEncodedPayload,
    ConnectorEnvelopeHeader, ConnectorMutationContributionGroupId, ConnectorName,
    ConnectorWriteBinding, ConnectorWriteFieldBinding, ConnectorWriteFieldToken,
    ConnectorWriteInputShape, ConnectorWriteRecipeDraft, PureConnectorCompileError,
};
use novarocks_expression::testkit::HarnessControl;
use novarocks_local_compiler::{
    FragmentCompileError, compile_fragment, validate_fragment_connectors,
};
use novarocks_local_program::{
    BindingRequirement, ExchangeInputOrder, LocalProgram, ProgramOutputRole, StreamBatching,
};
use novarocks_physical_plan::{
    ChangeStreamWriterCut, ChangeStreamWriterCutField, ConnectorWriteRouteId, CutImport, CutValue,
    DeliveryRequirement, Distribution, EdgeId, EdgeKind, EdgePartitioning,
    ExchangeInputOrder as PhysicalOrder, ExchangePayloadContract, Fragment, FragmentBuilder,
    FragmentCuts, FragmentId, FragmentOutputPort, FragmentPackage, FragmentPackageInput,
    FragmentSink, HashDefinition, HashPartitionScheme, InboundFragmentCut, NodeId, NodeKind,
    OutboundFragmentCut, PartitionCountDomain, PartitionCountParameter, PlanVersionId,
    PositionShardAggregation, PositionShardInput, PositionShardOutput, RequiredInputs, ResultField,
    ResultPort, ResultValueDomain, RowMultiplicity, StagePlacementPolicy, ValueId, ValueOrigin,
    ValueType, WRITER_MULTIPLEX_SCHEMA_REVISION, WriteTargetOrdinal, WriterDerivedKind,
    WriterRelationField, WriterRelationFieldRole, WriterRelationSchema, WriterResultCut,
    WriterResultCutField, WriterTarget, WriterTargetField,
};
use novarocks_scalar_types::{
    PartitionCountParameterId, PartitionHashAlgorithm, PartitionSpaceId, PureCompileControl,
};

use super::fragment_fixture::{
    ADMISSION, DOP, empty_values, numeric_catalogue, options, output_value,
};

const PRODUCER: FragmentId = FragmentId::new(1);
const CONSUMER: FragmentId = FragmentId::new(2);
const STREAM: EdgeId = EdgeId::new(1);

fn package(
    fragment: Fragment,
    cuts: FragmentCuts,
    result: Option<ResultPort>,
    writes: BTreeMap<NodeId, ConnectorWriteRecipeDraft>,
) -> Arc<FragmentPackage> {
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                version: PlanVersionId::try_new([1; 16]).unwrap(),
                constants: novarocks_constant_types::ConstantPools::empty(),
                fragment,

                cuts,
                result,
                parameters: Default::default(),
                scans: BTreeMap::new(),
                writes,
                layouts: Default::default(),
            },
            ADMISSION,
            &HarnessControl,
        )
        .unwrap(),
    )
}

fn finish(builder: FragmentBuilder, root: NodeId, sink: FragmentSink) -> Fragment {
    builder
        .finish_definition(root, sink, DOP, StagePlacementPolicy::Singleton)
        .unwrap()
}

fn receive(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    sources: &[CutValue],
    distribution: impl FnOnce(&[ValueId]) -> Distribution,
) -> (NodeId, Vec<ValueId>, Box<[CutImport]>) {
    let node = builder.reserve_node_id().unwrap();
    let imported = sources
        .iter()
        .map(|source| {
            builder
                .add_value(
                    source.ty.clone(),
                    ValueOrigin::ExchangeImport {
                        edge,
                        source_value: source.value,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let imports = sources
        .iter()
        .cloned()
        .zip(imported.iter().copied())
        .map(|(source, destination)| CutImport {
            source,
            destination,
        })
        .collect();
    builder
        .add_exchange_source(
            node,
            edge,
            sources
                .iter()
                .zip(&imported)
                .map(|(source, destination)| (source.value, *destination))
                .collect(),
            imported.clone().into_boxed_slice(),
            distribution(&imported),
            RowMultiplicity::SingleCopy,
        )
        .unwrap();
    (node, imported, imports)
}

fn singleton() -> EdgePartitioning {
    EdgePartitioning {
        source: Distribution::Singleton,
        destination: Distribution::Singleton,
        source_multiplicity: RowMultiplicity::SingleCopy,
        destination_multiplicity: RowMultiplicity::SingleCopy,
        routing_only: Box::default(),
    }
}

fn inbound(cut: &OutboundFragmentCut, order: PhysicalOrder) -> InboundFragmentCut {
    InboundFragmentCut {
        merge_keys: Box::default(),
        edge: cut.edge,
        kind: cut.kind,
        source_fragment: PRODUCER,
        destination_node: cut.destination_node,
        imports: cut.destination_imports.clone(),
        partitioning: cut.partitioning.clone(),
        source_port: cut.source_port,
        payload: cut.payload.clone(),
        delivery: cut.delivery,
        order,
    }
}

fn assert_order(
    producer: &LocalProgram,
    consumer: &LocalProgram,
    role: ProgramOutputRole,
    expected: ExchangeInputOrder,
    batching: StreamBatching,
) {
    let branches = producer.graph().stream_branches().collect::<Vec<_>>();
    let [branch] = branches.as_slice() else {
        panic!("expected a single output");
    };
    let mut inputs = consumer.exchange_inputs().values();
    let input = inputs.next().expect("expected the peer exchange source");
    assert!(inputs.next().is_none());
    assert_eq!(branch.edge().get(), 2);
    assert_eq!(branch.contract().role, role);
    assert_eq!(input.role, role);
    assert_eq!(input.order, expected);
    assert_eq!(branch.contract().order, input.order);
    assert_eq!(branch.batching(), batching);
}

#[test]
fn relational_stream_has_symmetric_unordered_contracts() {
    let mut producer = FragmentBuilder::new(PRODUCER);
    let ty = ValueType::new(DataType::Int64, false);
    let (root, values) = empty_values(&mut producer, std::slice::from_ref(&ty));
    let projection = Box::from([CutValue {
        value: values[0],
        ty: ty.clone(),
    }]);
    let mut consumer = FragmentBuilder::new(CONSUMER);
    let (receiver, values, imports) = receive(&mut consumer, STREAM, &projection, |_| {
        Distribution::Singleton
    });
    let result = ResultPort {
        fragment: CONSUMER,
        output: consumer.construction_node(receiver).unwrap().output.clone(),
        fields: Box::from([ResultField {
            domain: ResultValueDomain::Plain,
            name: "value".into(),
            alias: None,
            value: values[0],
            ty,
        }]),
    };
    let cut = OutboundFragmentCut {
        merge_keys: Box::default(),
        order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
        edge: STREAM,
        kind: EdgeKind::Stream,
        destination_fragment: CONSUMER,
        destination_node: receiver,
        projection,
        destination_imports: imports,
        partitioning: singleton(),
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::Relational,
        delivery: DeliveryRequirement::DemandDriven,
    };
    let received = finish(consumer, receiver, FragmentSink::Result);
    assert!(
        received.nodes()[&receiver]
            .output_properties
            .ordering
            .is_empty()
    );
    let consumer = package(
        received,
        FragmentCuts {
            inbound: Box::from([inbound(&cut, PhysicalOrder::Unordered)]),
            ..FragmentCuts::default()
        },
        Some(result),
        BTreeMap::new(),
    );
    let producer = package(
        finish(producer, root, FragmentSink::Stream { edge: STREAM }),
        FragmentCuts {
            outbound: Box::from([cut]),
            ..FragmentCuts::default()
        },
        None,
        BTreeMap::new(),
    );
    let functions = numeric_catalogue();
    let producer = super::fragment_fixture::compile(&functions, producer, &HarnessControl).unwrap();
    let consumer = super::fragment_fixture::compile(&functions, consumer, &HarnessControl).unwrap();
    assert_order(
        &producer,
        &consumer,
        ProgramOutputRole::Relational,
        ExchangeInputOrder::Unordered,
        StreamBatching::PromptGather,
    );
}

fn ordinary_projection(width: usize, positions: &[usize]) -> Arc<FragmentPackage> {
    let mut producer = FragmentBuilder::new(PRODUCER);
    let ty = ValueType::new(DataType::Int64, false);
    let (root, values) = empty_values(&mut producer, &vec![ty.clone(); width]);
    let projection: Box<[_]> = positions
        .iter()
        .map(|&position| CutValue {
            value: values[position],
            ty: ty.clone(),
        })
        .collect();
    let destination_imports = projection
        .iter()
        .enumerate()
        .map(|(index, source)| CutImport {
            source: source.clone(),
            destination: ValueId::new(10 + index as u32),
        })
        .collect();
    let cut = OutboundFragmentCut {
        merge_keys: Box::default(),
        order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
        edge: STREAM,
        kind: EdgeKind::Stream,
        destination_fragment: CONSUMER,
        destination_node: NodeId::new(1),
        projection,
        destination_imports,
        partitioning: singleton(),
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::Relational,
        delivery: DeliveryRequirement::DemandDriven,
    };
    package(
        finish(producer, root, FragmentSink::Stream { edge: STREAM }),
        FragmentCuts {
            outbound: Box::from([cut]),
            ..FragmentCuts::default()
        },
        None,
        BTreeMap::new(),
    )
}

#[test]
fn ordinary_stream_sends_each_distinct_column_in_declared_order() {
    const WIDTH: usize = 601;
    let functions = numeric_catalogue();
    let mut positions: Vec<_> = (0..WIDTH).collect();
    for reverse in [false, true] {
        if reverse {
            positions.reverse();
        }
        let package = ordinary_projection(WIDTH, &positions);
        let program =
            super::fragment_fixture::compile(&functions, package, &HarnessControl).unwrap();
        let graph = program.graph();
        let slots = graph.nodes()[graph.root().index()].output_layout().slots();
        let branch = graph.stream_branches().next().unwrap();
        let expected = (0..WIDTH)
            .map(|i| slots[if reverse { WIDTH - 1 - i } else { i }])
            .collect::<Vec<_>>();
        assert_eq!(branch.edge().get(), 2);
        assert_eq!(branch.output_columns(), expected);
        assert!(graph.requirements().entries().iter().any(|entry| matches!(entry,
            BindingRequirement::ExchangeOutput { branch: 0, layout, .. } if layout.slots() == expected
        )));
    }
}

#[test]
fn ordinary_stream_rejects_repeated_slots_and_dropping_the_whole_nonempty_root() {
    let functions = numeric_catalogue();
    for (positions, expected) in [
        (
            &[1usize, 2, 1][..],
            "ordinary stream duplicate projection without aliases",
        ),
        (&[][..], "empty stream projection of a non-empty root"),
    ] {
        assert!(matches!(
            super::fragment_fixture::compile(&functions, ordinary_projection(3, positions), &HarnessControl),
            Err(FragmentCompileError::Unsupported {node: None, feature}) if feature == expected
        ));
    }
}

fn position_shard(
    builder: &mut FragmentBuilder,
    group: ConnectorMutationContributionGroupId,
    target: WriteTargetOrdinal,
) -> (NodeId, Box<[CutValue]>, InboundFragmentCut) {
    let edge = EdgeId::new(2);
    let partition_type = ValueType::new(
        DataType::Struct(vec![Field::new("partition_key", DataType::Int32, false)].into()),
        true,
    );
    let contributions = [
        ValueType::new(DataType::Utf8, true),
        ValueType::new(DataType::Int64, true),
        ValueType::new(DataType::Int32, true),
        partition_type.clone(),
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, ty)| CutValue {
        value: ValueId::new(100 + ordinal as u32),
        ty,
    })
    .collect::<Vec<_>>();
    let file_hash = |file| Distribution::Hash {
        keys: Box::from([file]),
        scheme: HashPartitionScheme {
            space: PartitionSpaceId::try_new([8; 32]).unwrap(),
            count: PartitionCountParameter {
                id: PartitionCountParameterId::try_new([9; 32]).unwrap(),
                admissible: PartitionCountDomain {
                    min: 1,
                    max: 4,
                    requires_power_of_two: false,
                },
            },
            definition: HashDefinition {
                algorithm: PartitionHashAlgorithm::HierarchicalV1,
            },
        },
    };
    let (source, inputs, imports) =
        receive(builder, edge, &contributions, |inputs| file_hash(inputs[0]));
    let [file, position, spec_id, partition] = inputs[..] else {
        panic!("expected four contribution fields");
    };
    let route_id = ConnectorWriteRouteId::from_bytes([1; 32]);
    let node = builder.reserve_node_id().unwrap();
    let projection = [
        ValueType::new(DataType::Utf8, false),
        ValueType::new(DataType::Int32, false),
        partition_type,
        ValueType::new(DataType::Int64, false),
        ValueType::new(DataType::Int32, false),
        ValueType::new(DataType::Int32, false),
        ValueType::new(DataType::Int64, false),
        ValueType::new(DataType::Int64, false),
        ValueType::new(DataType::Binary, false),
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, ty)| CutValue {
        value: output_value(builder, node, ordinal as u32, ty.clone()),
        ty,
    })
    .collect::<Box<[_]>>();
    let values = projection
        .iter()
        .map(|field| field.value)
        .collect::<Vec<_>>();
    let [
        shard_file,
        shard_spec_id,
        shard_partition,
        driver_ordinal,
        high32,
        container_key,
        index,
        count,
        bitmap,
    ] = values[..]
    else {
        panic!("expected nine shard fields");
    };
    builder
        .add_row_consuming(
            node,
            Box::from([source]),
            RequiredInputs::AsProduced,
            file_hash(shard_file),
            values.into_boxed_slice(),
            NodeKind::PositionShard(PositionShardAggregation {
                group,
                target,
                inputs: Box::from([PositionShardInput {
                    route: route_id,
                    file,
                    position,
                    spec_id,
                    partition,
                }]),
                output: PositionShardOutput {
                    file: shard_file,
                    spec_id: shard_spec_id,
                    partition: shard_partition,
                    driver_ordinal,
                    high32,
                    container_key,
                    index,
                    count,
                    bitmap,
                },
            }),
        )
        .unwrap();
    let route = ChangeStreamWriterCut {
        route_id,
        write_target_ordinal: target,
        fields: imports
            .iter()
            .enumerate()
            .map(|(ordinal, import)| ChangeStreamWriterCutField {
                token: ConnectorWriteFieldToken::from_bytes([ordinal as u8 + 1; 32]),
                source: import.source.value,
                destination: import.destination,
            })
            .collect(),
    };
    let cut = InboundFragmentCut {
        merge_keys: Box::default(),
        edge,
        kind: EdgeKind::ChangeStreamRouter,
        source_fragment: FragmentId::new(3),
        destination_node: source,
        imports,
        partitioning: EdgePartitioning {
            source: file_hash(contributions[0].value),
            destination: file_hash(file),
            ..singleton()
        },
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::PositionContribution { group, route },
        delivery: DeliveryRequirement::MustDrain,
        order: PhysicalOrder::Unordered,
    };
    (node, projection, cut)
}

struct IdentityWriteCompiler;

impl ConnectorWriteRecipeCompiler for IdentityWriteCompiler {
    type Error = novarocks_connector_types::ConnectorError;

    fn compile_private(
        &self,
        draft: &ConnectorWriteRecipeDraft,
        _: &dyn PureCompileControl,
    ) -> Result<ConnectorWriteRecipeDraft, PureConnectorCompileError<Self::Error>> {
        Ok(draft.clone())
    }
}

fn compiled_shard_writer(
    mut consumer: FragmentBuilder,
    cut: &OutboundFragmentCut,
    inputs: Box<[ValueId]>,
    ordinal: WriteTargetOrdinal,
) -> LocalProgram {
    let writer = consumer.reserve_node_id().unwrap();
    let connector = ConnectorName::parse("fixture").unwrap();
    let selected_catalog_name = CatalogName::parse("lake").unwrap();
    let catalog = CatalogHandle::new(
        selected_catalog_name.clone(),
        CatalogVersion::from_bytes([2; 32]),
    );
    let binding = ConnectorWriteBinding::new(catalog.clone(), connector.clone());
    let handle = ConnectorEncodedPayload::new(
        ConnectorEnvelopeHeader::new(
            connector.clone(),
            catalog,
            ConnectorCodecCategory::WriteHandle,
        ),
        Bytes::from_static(b"shard-writer"),
    );
    let target_fields = cut
        .destination_imports
        .iter()
        .enumerate()
        .map(|(ordinal, import)| {
            let ty = import.source.ty.clone();
            let projected = consumer
                .add_value(
                    ty.clone(),
                    ValueOrigin::WriterDerived {
                        writer_node: writer,
                        kind: WriterDerivedKind::ProjectedInput,
                    },
                )
                .unwrap();
            WriterTargetField {
                storage_type: None,
                projected,
                provider_name: format!("shard_{ordinal}").into_boxed_str(),
                token: ConnectorWriteFieldToken::from_bytes([ordinal as u8 + 1; 32]),
                input: import.destination,
                ty,
                hidden: false,
            }
        })
        .collect::<Box<[_]>>();
    let draft = ConnectorWriteRecipeDraft::try_new(
        binding,
        handle.clone(),
        ConnectorWriteInputShape::Data {
            fields: target_fields
                .iter()
                .map(|field| {
                    ConnectorWriteFieldBinding::try_new_typed(
                        field.token,
                        Field::new(
                            field.provider_name.as_ref(),
                            field.ty.data_type().clone(),
                            field.ty.nullable(),
                        ),
                        field.ty.clone(),
                    )
                    .unwrap()
                })
                .collect(),
        },
    )
    .unwrap();

    use WriterDerivedKind as K;
    use WriterRelationFieldRole as R;
    let relation = [
        ("kind", DataType::Int8, false, R::Kind, K::RelationKind),
        (
            "write_target_ordinal",
            DataType::Int32,
            false,
            R::TargetOrdinal,
            K::WriteTargetOrdinal,
        ),
        (
            "row_count",
            DataType::Int64,
            true,
            R::RowCount,
            K::AffectedRows,
        ),
        (
            "commit_fragment",
            DataType::Binary,
            true,
            R::CommitFragment,
            K::CommitFragment,
        ),
    ]
    .into_iter()
    .map(|(name, data_type, nullable, role, kind)| {
        let ty = ValueType::new(data_type, nullable);
        let value = consumer
            .add_value(
                ty.clone(),
                ValueOrigin::WriterDerived {
                    writer_node: writer,
                    kind,
                },
            )
            .unwrap();
        WriterRelationField {
            value,
            name: name.into(),
            ty,
            role,
        }
    })
    .collect::<Box<[_]>>();
    let results = EdgeId::new(3);
    let fields = relation
        .iter()
        .enumerate()
        .map(|(index, field)| WriterResultCutField {
            source: field.value,
            destination: ValueId::new(100 + index as u32),
            name: field.name.clone(),
            ty: field.ty.clone(),
            role: field.role,
        })
        .collect::<Box<[_]>>();
    let destination_imports = fields
        .iter()
        .map(|field| CutImport {
            source: CutValue {
                value: field.source,
                ty: field.ty.clone(),
            },
            destination: field.destination,
        })
        .collect::<Box<[_]>>();
    consumer
        .add_row_consuming(
            writer,
            Box::from([cut.destination_node]),
            RequiredInputs::AsProduced,
            Distribution::Unconstrained,
            relation.iter().map(|field| field.value).collect(),
            NodeKind::TableWriter {
                target: WriterTarget {
                    handle: handle.into(),
                    write_target_ordinal: ordinal,
                    input: inputs,
                    required_distribution: Distribution::Singleton,
                    target_fields,
                    output_schema: WriterRelationSchema {
                        revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                        fields: relation,
                    },
                    partial_aggregates: Box::default(),
                },
            },
        )
        .unwrap();
    let writer = package(
        finish(consumer, writer, FragmentSink::Stream { edge: results }),
        FragmentCuts {
            inbound: Box::from([inbound(cut, PhysicalOrder::OrderedPerStream)]),
            outbound: Box::from([OutboundFragmentCut {
                merge_keys: Box::default(),
                order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
                edge: results,
                kind: EdgeKind::Stream,
                destination_fragment: FragmentId::new(4),
                destination_node: NodeId::new(0),
                projection: destination_imports
                    .iter()
                    .map(|import| import.source.clone())
                    .collect(),
                destination_imports,
                partitioning: singleton(),
                source_port: FragmentOutputPort::Root,
                payload: ExchangePayloadContract::WriterResults(WriterResultCut {
                    write_target_ordinal: ordinal,
                    schema_revision: WRITER_MULTIPLEX_SCHEMA_REVISION,
                    fields,
                }),
                delivery: DeliveryRequirement::MustDrain,
            }]),
            ..FragmentCuts::default()
        },
        None,
        BTreeMap::from([(writer, draft)]),
    );
    let connectors = PureConnectorProgramCatalog::try_new(
        &[PureConnectorManifestEntry::new(
            connector.clone(),
            false,
            true,
        )],
        vec![PureConnectorProgramDefinition::new(
            connector,
            None,
            Some(Arc::new(IdentityWriteCompiler)),
        )],
        &HarnessControl,
    )
    .unwrap();
    let validated = validate_fragment_connectors(writer, &connectors, &HarnessControl).unwrap();
    compile_fragment(validated, &numeric_catalogue(), options(), &HarnessControl).unwrap()
}

#[test]
fn position_shards_stream_has_symmetric_ordered_contracts() {
    let group = ConnectorMutationContributionGroupId::from_bytes([3; 32]);
    let target = WriteTargetOrdinal::try_new(0).unwrap();
    let mut producer = FragmentBuilder::new(PRODUCER);
    let (root, projection, contribution) = position_shard(&mut producer, group, target);
    let mut consumer = FragmentBuilder::new(CONSUMER);
    let (receiver, inputs, imports) = receive(&mut consumer, STREAM, &projection, |_| {
        Distribution::Singleton
    });
    let cut = OutboundFragmentCut {
        merge_keys: Box::default(),
        order: novarocks_physical_plan::ExchangeInputOrder::OrderedPerStream,
        edge: STREAM,
        kind: EdgeKind::Stream,
        destination_fragment: CONSUMER,
        destination_node: receiver,
        projection,
        destination_imports: imports,
        partitioning: singleton(),
        source_port: FragmentOutputPort::Root,
        payload: ExchangePayloadContract::PositionShards { group, target },
        delivery: DeliveryRequirement::MustDrain,
    };
    let consumer = compiled_shard_writer(consumer, &cut, inputs.into_boxed_slice(), target);
    let results = consumer.graph().stream_branches().next().unwrap();
    assert_eq!(results.contract().role, ProgramOutputRole::WriterResults);
    assert_eq!(results.contract().order, ExchangeInputOrder::Unordered);
    assert_eq!(results.batching(), StreamBatching::Coalesce);
    let producer = package(
        finish(producer, root, FragmentSink::Stream { edge: STREAM }),
        FragmentCuts {
            inbound: Box::from([contribution]),
            outbound: Box::from([cut]),
            ..FragmentCuts::default()
        },
        None,
        BTreeMap::new(),
    );
    let producer =
        super::fragment_fixture::compile(&numeric_catalogue(), producer, &HarnessControl).unwrap();
    assert_order(
        &producer,
        &consumer,
        ProgramOutputRole::PositionShards { group, target },
        ExchangeInputOrder::OrderedPerStream,
        StreamBatching::Coalesce,
    );
}
