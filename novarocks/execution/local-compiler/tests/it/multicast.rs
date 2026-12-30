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

use std::sync::Arc;

use arrow_schema::{DataType, Field};
use novarocks_expression::testkit::HarnessControl;
use novarocks_local_compiler::FragmentCompileError;
use novarocks_local_program::{
    BindingRequirement, CompiledExchangeRouting, DataStreamPartitionType, ProgramNodeKind,
    StaticMulticastInput, StaticSinkProgram, StaticStreamRouting,
};
use novarocks_physical_plan::{
    CteDeliveryMode, CutImport, CutValue, DeliveryRequirement, Distribution, EdgeId, EdgeKind,
    EdgePartitioning, ExchangePayloadContract, Fragment, FragmentBuilder, FragmentCuts, FragmentId,
    FragmentOutputPort, FragmentPackage, FragmentPackageError, FragmentPackageInput, FragmentSink,
    HashDefinition, HashPartitionScheme, InboundFragmentCut, NodeId, OutboundFragmentCut,
    PartitionCountDomain, PartitionCountParameter, PlanVersionId, ResultField, ResultPort,
    ResultValueDomain, RowMultiplicity, StagePlacementPolicy, ValueDef, ValueId, ValueOrigin,
    ValueType, WriterResultCut,
};
use novarocks_scalar_types::{PartitionCountParameterId, PartitionHashAlgorithm, PartitionSpaceId};

use super::fragment_fixture::{ADMISSION, DOP, compile, empty_values, numeric_catalogue};

const PRODUCER: FragmentId = FragmentId::new(1);
const RECEIVER: NodeId = NodeId::new(7);

fn package_input(
    fragment: Fragment,
    cuts: FragmentCuts,
    result: Option<ResultPort>,
) -> FragmentPackageInput {
    FragmentPackageInput {
        version: PlanVersionId::try_new([1; 16]).unwrap(),
        constants: novarocks_constant_types::ConstantPools::empty(),

        fragment,
        cuts,
        result,
        parameters: Default::default(),
        scans: Default::default(),
        writes: Default::default(),
        layouts: Default::default(),
    }
}

fn hash(keys: Box<[ValueId]>, algorithm: PartitionHashAlgorithm) -> Distribution {
    Distribution::Hash {
        keys,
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
            definition: HashDefinition { algorithm },
        },
    }
}

fn producer_input() -> FragmentPackageInput {
    producer_input_with_hash(
        ValueType::new(DataType::Int64, false),
        PartitionHashAlgorithm::ExchangeV1,
    )
}

fn producer_input_with_hash(
    a_type: ValueType,
    algorithm: PartitionHashAlgorithm,
) -> FragmentPackageInput {
    let mut builder = FragmentBuilder::new(PRODUCER);
    let b_type = ValueType::new(DataType::Boolean, false);
    let (root, values) = empty_values(&mut builder, &[a_type.clone(), b_type.clone()]);
    let [a, b] = values[..] else {
        panic!("fixture root width")
    };
    let a = CutValue {
        value: a,
        ty: a_type,
    };
    let b = CutValue {
        value: b,
        ty: b_type,
    };

    // Each cut has a different consumer and the same fragment-local node
    // number. Its edge ID alone identifies the declared branch ordinal.
    let branch = |edge, consumer, projection: &[&CutValue], source, destination, multiplicity| {
        let projection: Box<[_]> = projection.iter().copied().cloned().collect();
        let destination_imports = projection
            .iter()
            .enumerate()
            .map(|(ordinal, source)| CutImport {
                source: source.clone(),
                destination: ValueId::new(10 + ordinal as u32),
            })
            .collect();
        OutboundFragmentCut {
            merge_keys: Box::default(),
            order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
            edge: EdgeId::new(edge),
            kind: EdgeKind::CteMulticast(CteDeliveryMode::Coupled),
            destination_fragment: FragmentId::new(consumer),
            destination_node: RECEIVER,
            projection,
            destination_imports,
            partitioning: EdgePartitioning {
                source,
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination,
                destination_multiplicity: multiplicity,
                routing_only: Box::default(),
            },
            source_port: FragmentOutputPort::Root,
            payload: ExchangePayloadContract::Relational,
            delivery: DeliveryRequirement::DemandDriven,
        }
    };
    let cuts = Box::from([
        branch(
            2,
            2,
            &[&b, &a],
            hash(Box::from([a.value]), algorithm),
            hash(Box::from([ValueId::new(11)]), algorithm),
            RowMultiplicity::SingleCopy,
        ),
        branch(
            5,
            3,
            &[],
            Distribution::Broadcast,
            Distribution::Broadcast,
            RowMultiplicity::Replicated,
        ),
        branch(
            7,
            4,
            &[&b, &b, &b],
            Distribution::RoundRobin,
            Distribution::RoundRobin,
            RowMultiplicity::SingleCopy,
        ),
        branch(
            9,
            5,
            &[&b, &a, &b],
            Distribution::Singleton,
            Distribution::Singleton,
            RowMultiplicity::SingleCopy,
        ),
    ]);
    let fragment = builder
        .finish_definition(
            root,
            FragmentSink::Multicast {
                edges: Box::from([
                    EdgeId::new(9),
                    EdgeId::new(2),
                    EdgeId::new(7),
                    EdgeId::new(5),
                ]),
            },
            DOP,
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    package_input(
        fragment,
        FragmentCuts {
            outbound: cuts,
            ..FragmentCuts::default()
        },
        None,
    )
}

fn consumer_input(cut: &OutboundFragmentCut) -> FragmentPackageInput {
    let mut builder = FragmentBuilder::new(cut.destination_fragment);
    let mut fields = Vec::new();
    let mut import_mapping = Vec::new();
    let mut imports = Vec::new();
    let mut output_values = Vec::new();
    for (ordinal, import) in cut.destination_imports.iter().enumerate() {
        let value = import.destination;
        builder
            .insert_value(ValueDef {
                id: value,
                ty: import.source.ty.clone(),
                origin: ValueOrigin::CteImport {
                    edge: cut.edge,
                    producer_fragment: PRODUCER,
                    producer_value: import.source.value,
                },
            })
            .unwrap();
        output_values.push(value);
        import_mapping.push((import.source.value, value));
        imports.push(CutImport {
            source: import.source.clone(),
            destination: value,
        });
        fields.push(ResultField {
            domain: ResultValueDomain::Plain,
            name: format!("column_{ordinal}").into(),
            alias: None,
            value,
            ty: import.source.ty.clone(),
        });
    }
    let partitioning = cut.partitioning.clone();
    builder
        .add_exchange_source(
            RECEIVER,
            cut.edge,
            import_mapping.into(),
            output_values.into(),
            partitioning.destination.clone(),
            partitioning.destination_multiplicity,
        )
        .unwrap();
    let result = ResultPort {
        fragment: cut.destination_fragment,
        output: builder.construction_node(RECEIVER).unwrap().output.clone(),
        fields: fields.into(),
    };
    let fragment = builder
        .finish_definition(
            RECEIVER,
            FragmentSink::Result,
            DOP,
            StagePlacementPolicy::Singleton,
        )
        .unwrap();
    package_input(
        fragment,
        FragmentCuts {
            inbound: Box::from([InboundFragmentCut {
                merge_keys: Box::default(),
                order: novarocks_physical_plan::ExchangeInputOrder::Unordered,
                edge: cut.edge,
                kind: cut.kind,
                source_fragment: PRODUCER,
                destination_node: RECEIVER,
                imports: imports.into(),
                partitioning,
                source_port: cut.source_port,
                payload: cut.payload.clone(),
                delivery: cut.delivery,
            }]),
            ..FragmentCuts::default()
        },
        Some(result),
    )
}

#[test]
fn multicast_lowers_exact_branch_order_shared_aliases_and_hash_key_sources() {
    let mut input = producer_input();
    // The last declared branch must remain the empty broadcast, regardless of cut order.
    input.cuts.outbound.rotate_left(1);
    let package = Arc::new(FragmentPackage::try_new(input, ADMISSION, &HarnessControl).unwrap());
    assert!(package.result().is_none());
    let functions = numeric_catalogue();
    let program = compile(&functions, package, &HarnessControl).unwrap();
    let graph = program.graph();
    let root = &graph.nodes()[graph.root().index()];
    let ProgramNodeKind::Project { exprs, .. } = root.kind() else {
        panic!("missing occurrence aliases");
    };
    let slots = root.output_layout().slots();
    // Both repeated branches share the aliases for b; the more demanding
    // branch needs two new occurrences beyond the one already in the root.
    assert_eq!(slots.len(), 4);
    assert_eq!(exprs.len(), 4);
    for (root, ordinal) in exprs.iter().zip([0, 1, 1, 1]) {
        let unit = program.unit(root.unit).unwrap();
        assert_eq!(
            unit.input(unit.root(root.root).unwrap().use_id)
                .unwrap()
                .ordinal,
            ordinal
        );
    }
    let Some(StaticSinkProgram::MultiCastDataStream { branches, .. }) = graph.sink() else {
        panic!("expected multicast sink");
    };
    let expected = [
        (
            DataStreamPartitionType::Unpartitioned,
            vec![slots[1], slots[0], slots[2]],
        ),
        (
            DataStreamPartitionType::HashPartitioned,
            vec![slots[1], slots[0]],
        ),
        (
            DataStreamPartitionType::Random,
            vec![slots[1], slots[2], slots[3]],
        ),
        (DataStreamPartitionType::Unpartitioned, vec![]),
    ];
    assert_eq!(branches.len(), expected.len());
    for (ordinal, (branch, (partitioning, projection))) in branches.iter().zip(expected).enumerate()
    {
        let multicast = branch.multicast().unwrap();
        assert_eq!(branch.edge().get(), [10, 3, 8, 6][ordinal]);
        assert!(matches!(multicast, StaticMulticastInput::Coupled));
        assert_eq!(branch.dest_node_id(), RECEIVER.get() as i32);
        assert_eq!(branch.partition_type(), partitioning);
        assert_eq!(branch.output_columns(), projection.as_slice());
        assert!(
            graph
                .requirements()
                .entries()
                .iter()
                .any(|requirement| matches!(requirement,
                    BindingRequirement::ExchangeOutput { branch, layout, .. }
                        if *branch == ordinal && layout.slots() == projection.as_slice()
                ))
        );
    }
    let key = branches[1].partition_exprs()[0];
    let unit = program.unit(key.unit).unwrap();
    assert_eq!(
        unit.input(unit.root(key.root).unwrap().use_id)
            .unwrap()
            .ordinal,
        0
    );
}

#[test]
fn multicast_retained_aliases_use_a_narrow_union_and_keep_explicit_empty_projection() {
    let mut input = producer_input();
    for ordinal in [1, 2] {
        input.cuts.outbound[ordinal].kind = EdgeKind::CteMulticast(CteDeliveryMode::Retained);
    }
    let package = Arc::new(FragmentPackage::try_new(input, ADMISSION, &HarnessControl).unwrap());
    let program = compile(&numeric_catalogue(), package, &HarnessControl).unwrap();
    let graph = program.graph();
    let slots = graph.nodes()[graph.root().index()].output_layout().slots();
    let Some(StaticSinkProgram::MultiCastDataStream {
        branches,
        retained: Some(retained),
    }) = graph.sink()
    else {
        panic!("expected retained multicast input");
    };
    assert_eq!(retained.root_ordinals(), &[1]);
    assert_eq!(retained.layout().slots(), &[slots[1]]);
    assert_eq!(
        branches
            .iter()
            .map(|branch| branch.edge().get())
            .collect::<Vec<_>>(),
        [10, 3, 8, 6],
    );
    assert!(matches!(
        branches[1].multicast().unwrap(),
        StaticMulticastInput::Coupled
    ));
    let StaticMulticastInput::Retained { output_sources } = branches[2].multicast().unwrap() else {
        panic!("retained repeated projection");
    };
    assert_eq!(output_sources.as_ref(), &[slots[1]; 3]);
    assert_eq!(
        branches[2].output_columns(),
        &[slots[1], slots[2], slots[3]]
    );
    assert!(matches!(branches[3].multicast().unwrap(),
            StaticMulticastInput::Retained { output_sources } if output_sources.is_empty()));
    assert!(branches[3].output_columns().is_empty());
}

#[test]
fn multicast_compiles_retained_partition_keys_against_actual_compact_ordinals() {
    let mut input = producer_input();
    let cut = &mut input.cuts.outbound[0];
    let algorithm = PartitionHashAlgorithm::ExchangeV1;
    let b = cut.projection[0].clone();
    let import = cut.destination_imports[0].clone();
    cut.kind = EdgeKind::CteMulticast(CteDeliveryMode::Retained);
    cut.partitioning.source = hash(Box::from([b.value]), algorithm);
    cut.partitioning.destination = hash(Box::from([import.destination]), algorithm);
    cut.projection = Box::from([b]);
    cut.destination_imports = Box::from([import]);

    let consumer = Arc::new(
        FragmentPackage::try_new(consumer_input(cut), ADMISSION, &HarnessControl).unwrap(),
    );
    let producer = Arc::new(FragmentPackage::try_new(input, ADMISSION, &HarnessControl).unwrap());
    let functions = numeric_catalogue();
    let program = compile(&functions, producer, &HarnessControl).unwrap();
    let graph = program.graph();
    let Some(StaticSinkProgram::MultiCastDataStream {
        branches,
        retained: Some(retained),
    }) = graph.sink()
    else {
        panic!("expected retained multicast input");
    };
    assert_eq!(retained.root_ordinals(), &[1]);
    let key = branches[1].partition_exprs()[0];
    let unit = program.unit(key.unit).unwrap();
    assert_eq!(
        unit.input(unit.root(key.root).unwrap().use_id)
            .unwrap()
            .ordinal,
        0
    );
    assert_eq!(branches[1].output_columns(), retained.layout().slots());

    let program = compile(&functions, consumer, &HarnessControl).unwrap();
    let receiver = &program.exchange_inputs()[&program.graph().root()];
    assert_eq!(
        receiver.hash_partition_slots.as_ref(),
        receiver.wire_layout.slots()
    );
}

#[test]
fn multicast_retained_union_distinguishes_empty_input_from_full_root() {
    for (retained_edges, expected, removes_aliases) in [
        (&[1][..], &[][..], false),
        (&[0, 2][..], &[0, 1][..], false),
        (&[0, 2][..], &[0, 1][..], true),
    ] {
        let mut input = producer_input();
        for &edge in retained_edges {
            input.cuts.outbound[edge].kind = EdgeKind::CteMulticast(CteDeliveryMode::Retained);
        }
        if removes_aliases {
            for (edge, width) in [(2, 1), (3, 2)] {
                let cut = &mut input.cuts.outbound[edge];
                cut.projection = cut.projection[..width].into();
                cut.destination_imports = cut.destination_imports[..width].into();
            }
        }
        let package =
            Arc::new(FragmentPackage::try_new(input, ADMISSION, &HarnessControl).unwrap());
        let program = compile(&numeric_catalogue(), package, &HarnessControl).unwrap();
        let graph = program.graph();
        let Some(StaticSinkProgram::MultiCastDataStream {
            retained: Some(retained),
            ..
        }) = graph.sink()
        else {
            panic!("expected retained multicast input");
        };
        assert_eq!(retained.root_ordinals(), expected);
        assert_eq!(retained.layout().slots().len(), expected.len());
        assert!(retained.layout().is_typed());
        if removes_aliases {
            let root = graph.nodes()[graph.root().index()].output_layout();
            assert!(Arc::ptr_eq(retained.layout().schema(), root.schema()));
        }
    }
}

#[test]
fn multicast_receivers_lower_to_exact_exchange_channels() {
    let functions = numeric_catalogue();
    let input = producer_input();
    for (index, expected) in [
        (
            0,
            CompiledExchangeRouting::Hash {
                algorithm: PartitionHashAlgorithm::ExchangeV1,
            },
        ),
        (2, CompiledExchangeRouting::RoundRobin),
        (3, CompiledExchangeRouting::Unpartitioned),
    ] {
        let cut = &input.cuts.outbound[index];
        let package = Arc::new(
            FragmentPackage::try_new(consumer_input(cut), ADMISSION, &HarnessControl).unwrap(),
        );
        let program = compile(&functions, package, &HarnessControl).unwrap();
        let root = program.graph().root();
        let receiver = &program.exchange_inputs()[&root];
        let layout = program.graph().nodes()[root.index()].output_layout();
        assert_eq!(receiver.routing, expected);
        assert_eq!(
            receiver.order,
            novarocks_local_program::ExchangeInputOrder::Unordered
        );
        assert_eq!(receiver.wire_layout.slots(), layout.slots());
        for (ordinal, (field, import)) in layout
            .schema()
            .fields()
            .iter()
            .zip(cut.destination_imports.iter())
            .enumerate()
        {
            assert_eq!(field.name(), &format!("column_{ordinal}"));
            assert_eq!(field.data_type(), import.source.ty.data_type());
        }
        if index == 0 {
            assert_eq!(receiver.hash_partition_slots.as_ref(), &[layout.slots()[1]]);
        } else {
            assert!(receiver.hash_partition_slots.is_empty());
        }
        if index == 3 {
            assert_ne!(layout.slots()[0], layout.slots()[2]);
        }
    }
}

#[test]
fn multicast_preserves_the_frozen_map_hash_on_both_ends() {
    let map = DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Int64, false),
                    Field::new("value", DataType::Int64, false),
                ]
                .into(),
            ),
            false,
        )),
        false,
    );
    let algorithm = PartitionHashAlgorithm::ExchangeV2;
    let input = producer_input_with_hash(ValueType::new(map.clone(), false), algorithm);
    let consumer = consumer_input(&input.cuts.outbound[0]);
    let functions = numeric_catalogue();
    let producer_package = FragmentPackage::try_new(input, ADMISSION, &HarnessControl).unwrap();
    let producer = compile(&functions, Arc::new(producer_package), &HarnessControl).unwrap();
    let Some(StaticSinkProgram::MultiCastDataStream { branches, .. }) = producer.graph().sink()
    else {
        panic!("expected multicast sink");
    };
    assert_eq!(
        branches[1].contract().routing,
        StaticStreamRouting::OrdinaryHash { algorithm }
    );
    assert_eq!(branches[1].partition_exprs().len(), 1);

    let consumer_package = FragmentPackage::try_new(consumer, ADMISSION, &HarnessControl).unwrap();
    let consumer = compile(&functions, Arc::new(consumer_package), &HarnessControl).unwrap();
    let root = consumer.graph().root();
    let receiver = &consumer.exchange_inputs()[&root];
    assert_eq!(
        receiver.routing,
        CompiledExchangeRouting::Hash { algorithm }
    );
    assert_eq!(
        receiver.hash_partition_slots.as_ref(),
        &[receiver.wire_layout.slots()[1]]
    );
    assert_eq!(receiver.wire_layout.schema().field(1).data_type(), &map);
}

#[test]
fn multicast_rejects_wrong_kind_role_delivery_or_distribution() {
    let functions = numeric_catalogue();
    let cases: [fn(&mut OutboundFragmentCut); 4] = [
        |cut: &mut OutboundFragmentCut| cut.kind = EdgeKind::Stream,
        |cut: &mut OutboundFragmentCut| cut.delivery = DeliveryRequirement::MustDrain,
        |cut: &mut OutboundFragmentCut| {
            cut.payload = ExchangePayloadContract::WriterResults(WriterResultCut {
                write_target_ordinal: novarocks_physical_plan::WriteTargetOrdinal::try_new(1)
                    .unwrap(),
                schema_revision: 1,
                fields: Box::default(),
            })
        },
        |cut: &mut OutboundFragmentCut| {
            cut.partitioning.source = Distribution::Unconstrained;
            cut.partitioning.destination = Distribution::Unconstrained;
        },
    ];
    for make_invalid in cases {
        let mut input = producer_input();
        make_invalid(&mut input.cuts.outbound[0]);
        match FragmentPackage::try_new(input, ADMISSION, &HarnessControl) {
            Ok(package) => assert!(matches!(
                compile(&functions, Arc::new(package), &HarnessControl),
                Err(FragmentCompileError::Invalid(_))
            )),
            Err(FragmentPackageError::Structure(_)) => {}
            Err(error) => panic!("unexpected package rejection: {error}"),
        }
    }
}
