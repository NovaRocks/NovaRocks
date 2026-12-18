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

//! Provide exact wait dependencies for public plans and private replacement checks.

use crate::testkit::plan::{dop, ty, version};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::ExprKind;

pub struct AcyclicFixture {
    pub plan: PhysicalPlan,
    pub target_fragment: FragmentId,
    pub recursive_build_edge: EdgeId,
    pub recursive_source_fragment: FragmentId,
}

pub fn broadcast() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Broadcast,
        row_multiplicity: RowMultiplicity::Replicated,
        ordering: Box::default(),
    }
}

pub fn single_copy() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn any_of(witnesses: &[RuntimeFilterWitnessId]) -> RuntimeFilterCoverage {
    let mut nodes = witnesses
        .iter()
        .copied()
        .map(RuntimeFilterCoverageNode::Witness)
        .collect::<Vec<_>>();
    nodes.push(RuntimeFilterCoverageNode::AnyOf {
        children: (0..u32::try_from(witnesses.len()).unwrap())
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    });
    RuntimeFilterCoverage {
        root: u32::try_from(nodes.len() - 1).unwrap(),
        nodes: nodes.into_boxed_slice(),
    }
}

pub fn append_single_copy_literal(
    builder: &mut FragmentBuilder,
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let expression = builder
        .define(
            node,
            (value_type.clone()).clone(),
            fixture_constants.i64(11, &(value_type.clone())),
        )
        .unwrap();
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .unwrap();
    let value_field_root_0 = builder.root_definition(
        node,
        expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: single_copy(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([value_field_root_0])]),
            },
        })
        .unwrap();
    (node, value)
}

pub fn append_exchange(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    source_value: ValueId,
    properties: PhysicalProperties,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport { edge, source_value },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_value, value)]),
            },
        })
        .unwrap();
    (node, value)
}

pub fn append_cte_exchange(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    producer_fragment: FragmentId,
    source_value: ValueId,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::CteImport {
                edge,
                producer_fragment,
                producer_value: source_value,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: single_copy(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_value, value)]),
            },
        })
        .unwrap();
    (node, value)
}

pub fn append_broadcast_join(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let left_key = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(left.1))
        .unwrap();
    let right_key = builder
        .define(node, ty(DataType::Int64, false), ExprKind::input(right.1))
        .unwrap();
    let left_key = builder.root_definition(
        node,
        left_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let right_key = builder.root_definition(
        node,
        right_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([left.0, right.0]),
            required_inputs: Box::from([single_copy(), broadcast()]),
            output_properties: single_copy(),
            output: OutputPort {
                node,
                columns: Box::from([left.1, right.1]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: crate::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    node
}

pub fn equality(id: u32, fragment: FragmentId, join: NodeId) -> RuntimeFilterEqualityWitness {
    RuntimeFilterEqualityWitness {
        id: RuntimeFilterEqualityWitnessId::new(id),
        fragment,
        join,
        key_ordinal: 0,
        domain_side: JoinSide::Right,
    }
}

pub fn producer(
    witness: u32,
    equality: u32,
    fragment: FragmentId,
    join: NodeId,
    build_value: ValueId,
    build_edges: Box<[EdgeId]>,
) -> RuntimeFilterProducer {
    RuntimeFilterProducer {
        witness: RuntimeFilterWitnessId::new(witness),
        endpoint: RuntimeFilterEndpoint {
            fragment,
            node: join,
            values: Box::from([build_value]),
        },
        apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
        contribution_kinds: Box::from([
            RuntimeFilterContributionKind::ValueDomainDelta,
            RuntimeFilterContributionKind::ProducerClosed,
        ]),
        completion: RuntimeFilterCompletion::ProducerClosed,
        progress: RuntimeFilterProducerProgress {
            build_edges,
            non_build_edges: Box::default(),
        },
        target: RuntimeFilterProducerTarget::JoinBuildKey {
            equality: RuntimeFilterEqualityWitnessId::new(equality),
        },
    }
}

pub fn blocking_consumer(
    equality: u32,
    fragment: FragmentId,
    join: NodeId,
    probe_value: ValueId,
) -> RuntimeFilterConsumer {
    RuntimeFilterConsumer {
        endpoint: RuntimeFilterEndpoint {
            fragment,
            node: join,
            values: Box::from([probe_value]),
        },
        apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
        capabilities: Box::from([
            RuntimeFilterArtifactCapability::Membership,
            RuntimeFilterArtifactCapability::EmptyDomain,
        ]),
        activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
        target: RuntimeFilterConsumerTarget::JoinProbeKey {
            equality: RuntimeFilterEqualityWitnessId::new(equality),
        },
    }
}

pub fn filter(
    id: RuntimeFilterId,
    equalities: Box<[RuntimeFilterEqualityWitness]>,
    producers: Box<[RuntimeFilterProducer]>,
    consumers: Box<[RuntimeFilterConsumer]>,
) -> RuntimeFilter {
    let witnesses = producers
        .iter()
        .map(|producer| producer.witness)
        .collect::<Vec<_>>();
    let coverage = any_of(&witnesses);
    RuntimeFilter {
        id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: ty(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage.clone(),
        terminal_coverage: coverage,
        equality_witnesses: equalities,
        producers,
        consumers,
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    }
}

pub struct EdgeEndpoints {
    pub source_fragment: FragmentId,
    pub source_value: ValueId,
    pub destination_fragment: FragmentId,
    pub destination_node: NodeId,
    pub destination_value: ValueId,
}

pub fn add_edge(
    plan: &mut PlanBuilder,
    id: EdgeId,
    endpoints: EdgeEndpoints,
    broadcast_edge: bool,
) {
    add_edge_with_kind(plan, id, endpoints, broadcast_edge, EdgeKind::Stream);
}

pub fn add_edge_with_kind(
    plan: &mut PlanBuilder,
    id: EdgeId,
    endpoints: EdgeEndpoints,
    broadcast_edge: bool,
    kind: EdgeKind,
) {
    plan.add_edge(Edge {
        role: crate::OutputRole::Relational,
        delivery: crate::DeliveryRequirement::DemandDriven,
        id,
        kind,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: endpoints.source_fragment,
            projection: Box::from([endpoints.source_value]),
        },
        destination: EdgeDestination {
            fragment: endpoints.destination_fragment,
            node: endpoints.destination_node,
            receive_mapping: Box::from([(endpoints.source_value, endpoints.destination_value)]),
        },
        partitioning: EdgePartitioning {
            source: if broadcast_edge {
                Distribution::Broadcast
            } else {
                Distribution::Singleton
            },
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: if broadcast_edge {
                Distribution::Broadcast
            } else {
                Distribution::Singleton
            },
            destination_multiplicity: if broadcast_edge {
                RowMultiplicity::Replicated
            } else {
                RowMultiplicity::SingleCopy
            },
            routing_only: Box::default(),
        },
    })
    .unwrap();
}

pub fn acyclic_cross_fragment_fixture(
    fixture_constants: &mut crate::testkit::constant_fixture::ConstantFixture,
) -> AcyclicFixture {
    let source_fragment = FragmentId::new(410);
    let relay_fragment = FragmentId::new(411);
    let target_fragment = FragmentId::new(412);
    let recursive_build_edge = EdgeId::new(410);
    let direct_build_edge = EdgeId::new(411);
    let filter_id = RuntimeFilterId::new(410);

    let mut source_builder = FragmentBuilder::new(source_fragment);
    let (source_root, source_value) =
        append_single_copy_literal(&mut source_builder, fixture_constants);
    let source = source_builder
        .finish_fixture_definition(
            source_root,
            FragmentSink::Stream {
                edge: recursive_build_edge,
            },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut relay_builder = FragmentBuilder::new(relay_fragment);
    let (relay_root, relay_value) = append_exchange(
        &mut relay_builder,
        recursive_build_edge,
        source_value,
        single_copy(),
    );
    let relay = relay_builder
        .finish_fixture_definition(
            relay_root,
            FragmentSink::Stream {
                edge: direct_build_edge,
            },
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let mut target_builder = FragmentBuilder::new(target_fragment);
    let probe = append_single_copy_literal(&mut target_builder, fixture_constants);
    let build = append_exchange(
        &mut target_builder,
        direct_build_edge,
        relay_value,
        broadcast(),
    );
    let join = append_broadcast_join(&mut target_builder, probe, build);
    target_builder.attach_runtime_filter(filter_id).unwrap();
    let target = target_builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let filter = filter(
        filter_id,
        Box::from([equality(410, target_fragment, join)]),
        Box::from([producer(
            410,
            410,
            target_fragment,
            join,
            build.1,
            Box::from([direct_build_edge]),
        )]),
        Box::from([blocking_consumer(410, target_fragment, join, probe.1)]),
    );

    let mut plan = PlanBuilder::new(version());
    for fragment in [source, relay, target] {
        plan.add_fragment(fragment).unwrap();
    }
    add_edge(
        &mut plan,
        recursive_build_edge,
        EdgeEndpoints {
            source_fragment,
            source_value,
            destination_fragment: relay_fragment,
            destination_node: relay_root,
            destination_value: relay_value,
        },
        false,
    );
    add_edge(
        &mut plan,
        direct_build_edge,
        EdgeEndpoints {
            source_fragment: relay_fragment,
            source_value: relay_value,
            destination_fragment: target_fragment,
            destination_node: build.0,
            destination_value: build.1,
        },
        true,
    );
    plan.add_runtime_filter(filter).unwrap();

    AcyclicFixture {
        plan: crate::testkit::constant_fixture::publish_plan(plan, fixture_constants).unwrap(),
        target_fragment,
        recursive_build_edge,
        recursive_source_fragment: source_fragment,
    }
}
