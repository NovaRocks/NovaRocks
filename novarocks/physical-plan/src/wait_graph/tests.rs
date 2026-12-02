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

//! Small physical definitions isolate input-order invariants from SQL costs,
//! placement and runtime scheduling. Each expected cycle is derived from the
//! stated producer/input order, not from the graph implementation's output.

use super::*;
#[cfg(test)]
use crate::tests::unit_fixture::DefinitionFixture;
use crate::{
    AggregateGrouping, DeliveryRequirement, Distribution, EdgeDestination, EdgeKind,
    EdgePartitioning, EdgeSource, FragmentBuilder, FragmentOutputPort, FragmentSink,
    HashJoinCondition, JoinDistribution, JoinKey, JoinKind, JoinSide, NestLoopJoinDistribution,
    OutputRole, PhysicalProperties, PipelineDopDomain, RequiredInputs, RowMultiplicity,
    RuntimeFilterArtifactCapability, RuntimeFilterCompletion, RuntimeFilterConsumer,
    RuntimeFilterContributionKind, RuntimeFilterCoverage, RuntimeFilterCoverageNode,
    RuntimeFilterDomain, RuntimeFilterEndpoint, RuntimeFilterEqualityWitnessId, RuntimeFilterKind,
    RuntimeFilterLifecycle, RuntimeFilterNullSemantics, RuntimeFilterPolicy, RuntimeFilterProducer,
    RuntimeFilterProducerProgress, RuntimeFilterReduction, RuntimeFilterWitnessId,
    StagePlacementPolicy, ValueType,
};
use arrow_schema::DataType;

#[test]
fn content_apply_target_input_waits_for_weighted_input_completion() {
    let fragment = crate::tests::content_apply_contract::content_apply_wait_fixture();
    let id = fragment.id();
    let apply = fragment.nodes()[&fragment.root()].inputs[0];
    let inputs = &fragment.nodes()[&apply].inputs;
    let operator = |node| OperatorRef { fragment: id, node };
    let gate = WaitNode::Input {
        operator: operator(apply),
        ordinal: 1,
    };
    let target = WaitNode::Backpressure(operator(inputs[1]));
    let weighted = WaitNode::Completion(operator(inputs[0]));
    let graph = WaitGraph::build(
        &BTreeMap::from([(id, fragment.clone())]),
        &BTreeMap::new(),
        &[],
    )
    .unwrap();
    assert!(graph.dependencies[&target][&gate].contains(&WaitEdgeKind::Backpressure));
    assert!(graph.dependencies[&gate][&weighted].contains(&WaitEdgeKind::DataWait));
}

fn properties() -> PhysicalProperties {
    PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

#[derive(Default)]
struct Fixture {
    constants: crate::tests::constant_fixture::ConstantFixture,
    builders: BTreeMap<FragmentId, FragmentBuilder>,
    roots: BTreeMap<FragmentId, NodeId>,
    edges: BTreeMap<EdgeId, Edge>,
}

impl Fixture {
    fn builder(&mut self, fragment: u32, root: u32) -> &mut FragmentBuilder {
        let fragment = FragmentId::new(fragment);
        self.roots.insert(fragment, NodeId::new(root));
        self.builders
            .entry(fragment)
            .or_insert_with(|| FragmentBuilder::new(fragment))
    }

    fn values(&mut self, fragment: u32, node: u32) {
        self.builder(fragment, node)
            .add_values(
                NodeId::new(node),
                Box::from([Box::default()]),
                Box::default(),
            )
            .unwrap();
    }

    fn exchange(&mut self, fragment: u32, node: u32, source: u32) {
        let edge = EdgeId::new(u32::try_from(self.edges.len()).unwrap());
        self.builder(fragment, node)
            .add_exchange_source(
                NodeId::new(node),
                edge,
                Box::default(),
                Box::default(),
                Distribution::Singleton,
                RowMultiplicity::SingleCopy,
            )
            .unwrap();
        self.edges.insert(
            edge,
            Edge {
                id: edge,
                role: OutputRole::Relational,
                delivery: DeliveryRequirement::DemandDriven,
                kind: EdgeKind::CteMulticast(CteDeliveryMode::Coupled),
                source: EdgeSource {
                    fragment: FragmentId::new(source),
                    port: FragmentOutputPort::Root,
                    projection: Box::default(),
                },
                destination: EdgeDestination {
                    fragment: FragmentId::new(fragment),
                    node: NodeId::new(node),
                    receive_mapping: Box::default(),
                },
                partitioning: EdgePartitioning {
                    source: Distribution::Singleton,
                    source_multiplicity: RowMultiplicity::SingleCopy,
                    destination: Distribution::Singleton,
                    destination_multiplicity: RowMultiplicity::SingleCopy,
                    routing_only: Box::default(),
                },
            },
        );
    }

    fn hash_join(&mut self, fragment: u32, node: u32, left: u32, right: u32, build_side: JoinSide) {
        let key_kind = self
            .constants
            .i64(1, &ValueType::new(DataType::Int64, false));
        let builder = self.builder(fragment, node);
        let key = builder
            .define(
                NodeId::new(node),
                ValueType::new(DataType::Int64, false),
                key_kind,
            )
            .unwrap();
        let left_key = builder.root_definition(
            NodeId::new(node),
            key,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(0),
        );
        let right_key = builder.root_definition(
            NodeId::new(node),
            key,
            novarocks_type_contract::EvaluationDemand::Value,
            crate::RootScope::Port(1),
        );
        builder
            .add_join(
                NodeId::new(node),
                [NodeId::new(left), NodeId::new(right)],
                Box::from([properties(), properties()]),
                Box::default(),
                Distribution::Singleton,
                NodeKind::HashJoin {
                    kind: JoinKind::Inner,
                    condition: HashJoinCondition::Ordinary {
                        keys: Box::from([JoinKey {
                            left: left_key,
                            right: right_key,
                            null_safe: false,
                            match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
                        }]),
                        residual: None,
                    },
                    build_side,
                    distribution: JoinDistribution::Singleton,
                    null_extended: Box::default(),
                },
            )
            .unwrap();
    }

    fn nested_loop_join(&mut self, fragment: u32, node: u32, left: u32, right: u32) {
        self.builder(fragment, node)
            .add_join(
                NodeId::new(node),
                [NodeId::new(left), NodeId::new(right)],
                Box::from([properties(), properties()]),
                Box::default(),
                Distribution::Singleton,
                NodeKind::NestLoopJoin {
                    kind: JoinKind::Cross,
                    distribution: NestLoopJoinDistribution::Singleton,
                    predicate: None,
                    null_extended: Box::default(),
                },
            )
            .unwrap();
    }

    fn aggregate(&mut self, fragment: u32, node: u32, input: u32) {
        self.builder(fragment, node)
            .add_row_consuming(
                NodeId::new(node),
                Box::from([NodeId::new(input)]),
                RequiredInputs::Singleton,
                Distribution::Singleton,
                Box::default(),
                NodeKind::Aggregate {
                    group_by: Box::default(),
                    calls: Box::default(),
                    grouping: AggregateGrouping::Complete,
                },
            )
            .unwrap();
    }

    fn project(&mut self, fragment: u32, node: u32, input: u32) {
        self.builder(fragment, node)
            .add_project(
                NodeId::new(node),
                NodeId::new(input),
                Box::default(),
                Box::default(),
            )
            .unwrap();
    }

    fn set_op(&mut self, fragment: u32, node: u32, inputs: &[u32], kind: SetOperationKind) {
        self.builder(fragment, node)
            .add_row_consuming(
                NodeId::new(node),
                inputs
                    .iter()
                    .copied()
                    .map(NodeId::new)
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
                RequiredInputs::Singleton,
                Distribution::Singleton,
                Box::default(),
                NodeKind::SetOp {
                    kind,
                    input_mappings: inputs
                        .iter()
                        .map(|_| Box::default())
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                },
            )
            .unwrap();
    }

    fn finish(self, filters: &[RuntimeFilter]) -> WaitGraph {
        let (fragments, edges) = self.into_plan_parts();
        WaitGraph::build(&fragments, &edges, filters).unwrap()
    }

    fn into_plan_parts(self) -> (BTreeMap<FragmentId, Fragment>, BTreeMap<EdgeId, Edge>) {
        let mut fragments = BTreeMap::new();
        for (id, builder) in self.builders {
            let outgoing = self
                .edges
                .values()
                .filter(|edge| edge.source.fragment == id)
                .map(|edge| edge.id)
                .collect::<Vec<_>>();
            let sink = match outgoing.as_slice() {
                [] => FragmentSink::Noop,
                [edge] => FragmentSink::Stream { edge: *edge },
                _ => FragmentSink::Multicast {
                    edges: outgoing.into_boxed_slice(),
                },
            };
            let fragment = builder
                .finish_fixture_definition(
                    self.roots[&id],
                    sink,
                    PipelineDopDomain {
                        min: 1,
                        max: 1,
                        requires_power_of_two: false,
                    },
                    StagePlacementPolicy::Singleton,
                )
                .unwrap();
            fragments.insert(id, fragment);
        }
        (fragments, self.edges)
    }
}

fn operator(fragment: u32, node: u32) -> OperatorRef {
    OperatorRef {
        fragment: FragmentId::new(fragment),
        node: NodeId::new(node),
    }
}

fn membership_filter(id: u32, producer: OperatorRef, consumer: OperatorRef) -> RuntimeFilter {
    let equality = RuntimeFilterEqualityWitnessId::new(id);
    let witness = RuntimeFilterWitnessId::new(id);
    let coverage = RuntimeFilterCoverage {
        nodes: Box::from([RuntimeFilterCoverageNode::Witness(witness)]),
        root: 0,
    };
    RuntimeFilter {
        id: RuntimeFilterId::new(id),
        kind: RuntimeFilterKind::Bloom,
        domain: RuntimeFilterDomain::Membership {
            ty: ValueType::new(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage.clone(),
        terminal_coverage: coverage,
        equality_witnesses: Box::default(),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: producer.fragment,
                node: producer.node,
                values: Box::default(),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([RuntimeFilterContributionKind::ProducerClosed]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: consumer.fragment,
                node: consumer.node,
                values: Box::default(),
            },
            apply_point: RuntimeFilterApplyPoint::NodeOutput,
            capabilities: Box::from([RuntimeFilterArtifactCapability::Membership]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::ScanField {
                equality,
                lineage: Box::default(),
            },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 4096,
            max_artifact_bytes: 4096,
            deadline_ms: 1000,
            max_retries: 0,
        },
    }
}

fn assert_real_cycles(graph: &WaitGraph, resolution: &WaitResolution) {
    assert!(!resolution.data_cycles.is_empty());
    for witness in &resolution.data_cycles {
        assert_eq!(witness.nodes.first(), witness.nodes.last());
        assert_eq!(witness.nodes.len(), witness.edges.len() + 1);
        for (pair, kinds) in witness.nodes.windows(2).zip(witness.edges.iter()) {
            assert_eq!(&graph.dependencies[&pair[0]][&pair[1]], kinds);
            assert!(!kinds.is_empty());
        }
    }
}

#[test]
fn shared_producer_cannot_feed_both_ordered_hash_join_inputs() {
    for build_side in [JoinSide::Left, JoinSide::Right] {
        let mut fixture = Fixture::default();
        fixture.values(0, 0);
        fixture.exchange(1, 0, 0);
        fixture.exchange(1, 1, 0);
        fixture.hash_join(1, 2, 0, 1, build_side);
        let mut graph = fixture.finish(&[]);
        let result = graph.resolve().unwrap();
        assert!(result.filter_downgrades.is_empty());
        assert_real_cycles(&graph, &result);
    }
}

#[test]
fn opposite_priorities_across_two_shared_producers_form_a_global_cycle() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0); // A
    fixture.values(1, 0); // B
    fixture.exchange(2, 0, 1); // probe B
    fixture.exchange(2, 1, 0); // build A
    fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
    fixture.exchange(3, 0, 0); // probe A
    fixture.exchange(3, 1, 1); // build B
    fixture.hash_join(3, 2, 0, 1, JoinSide::Right);
    let mut graph = fixture.finish(&[]);
    let result = graph.resolve().unwrap();
    assert_real_cycles(&graph, &result);
    let nodes = &result.data_cycles[0].nodes;
    assert!(nodes.contains(&WaitNode::Completion(operator(0, 0))));
    assert!(nodes.contains(&WaitNode::Completion(operator(1, 0))));
}

#[test]
fn complete_aggregate_on_low_priority_branch_absorbs_the_shared_output() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.aggregate(1, 1, 0);
    fixture.exchange(2, 0, 1); // probe receives complete aggregate output
    fixture.exchange(2, 1, 0); // build receives shared output directly
    fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
    let mut graph = fixture.finish(&[]);
    let result = resolve_retained(&mut graph, |_, _| {
        panic!("complete aggregate separates the gated output from the CTE")
    });
    assert!(result.remaining_cycle.is_none());
    assert!(result.retained.is_empty());
}

#[test]
fn split_feedback_group_rolls_back_without_changing_a_safe_frozen_activation() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.aggregate(1, 1, 0);
    fixture.exchange(2, 0, 1);
    fixture.exchange(2, 1, 0);
    fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
    let filter = membership_filter(1, operator(2, 2), operator(2, 0));
    let id = filter.id;
    let mut graph = fixture.finish(&[filter]);
    let control = TestCompileControl;
    let mut work =
        CompileCheckpoints::try_new(&control, novarocks_type_contract::CompilePhase::Validate)
            .unwrap();
    assert_eq!(
        graph.active_cycles_observed(&mut work).unwrap(),
        ActiveWaitCycles::default()
    );
    let original = graph.dependencies.clone();
    let witness = graph
        .try_add_split_feedback_waits_observed(id, [operator(2, 0), operator(1, 0)], &mut work)
        .unwrap()
        .expect("withholding the common producer's aggregate input blocks the filter");
    assert!(
        witness
            .edges
            .iter()
            .any(|kinds| kinds.contains(&WaitEdgeKind::SplitFeedbackWait))
    );
    assert_eq!(graph.dependencies, original);

    assert_eq!(
        graph
            .try_add_split_feedback_waits_observed(id, [operator(2, 0)], &mut work)
            .unwrap(),
        None
    );
    assert_ne!(graph.dependencies, original);
    assert_eq!(
        graph.active_cycles_observed(&mut work).unwrap(),
        ActiveWaitCycles::default()
    );
    assert!(
        graph.dependencies[&WaitNode::FilterConsumer(FilterConsumerRef {
            filter: id,
            ordinal: 0
        })][&WaitNode::Filter(id)]
            .contains(&WaitEdgeKind::FilterWait(FilterConsumerRef {
                filter: id,
                ordinal: 0
            }))
    );
    work.finish().unwrap();
}

#[test]
fn complete_aggregate_on_high_priority_branch_does_not_break_the_cycle() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.aggregate(1, 1, 0);
    fixture.exchange(2, 0, 0); // probe blocks shared output
    fixture.exchange(2, 1, 1); // aggregate build still needs all shared rows
    fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
    let mut graph = fixture.finish(&[]);
    let result = graph.resolve().unwrap();
    assert_real_cycles(&graph, &result);
}

#[test]
fn set_op_probe_admission_gates_point_to_the_shared_build_completion() {
    for kind in [SetOperationKind::Intersect, SetOperationKind::Except] {
        let mut fixture = Fixture::default();
        fixture.values(0, 0);
        for input in 0..3 {
            fixture.exchange(1, input, 0);
        }
        fixture.set_op(1, 3, &[0, 1, 2], kind);
        let mut graph = fixture.finish(&[]);
        let result = graph.resolve().unwrap();
        assert_real_cycles(&graph, &result);
        for ordinal in 1..3 {
            let gate = WaitNode::Input {
                operator: operator(1, 3),
                ordinal,
            };
            assert_eq!(
                graph.dependencies[&gate],
                BTreeMap::from([(
                    WaitNode::Completion(operator(1, 0)),
                    BTreeSet::from([WaitEdgeKind::DataWait]),
                )])
            );
        }
        let retained = resolve_retained(&mut graph, |_, candidates| {
            assert_eq!(candidates.len(), 1);
            assert_ne!(candidates[0].edge, EdgeId::new(0));
            assert_eq!(candidates[0].priority, CteWaitPriority::GatedInput);
            candidates[0].edge
        });
        assert_eq!(
            retained.retained.keys().copied().collect::<Vec<_>>(),
            [EdgeId::new(1), EdgeId::new(2)]
        );
        assert!(retained.remaining_cycle.is_none());
    }
}

#[test]
fn pipeline_backpressure_crosses_fragment_boundaries() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.project(1, 1, 0);
    fixture.exchange(2, 0, 1);
    fixture.exchange(2, 1, 0);
    fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
    let mut graph = fixture.finish(&[]);
    let result = graph.resolve().unwrap();
    assert_real_cycles(&graph, &result);
}

#[test]
fn rf_downgrade_removes_an_optional_edge_from_a_mixed_wait_cycle() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0); // shared A
    fixture.values(1, 0);
    fixture.exchange(2, 0, 1); // B is blocked by its RF gate
    fixture.exchange(3, 0, 0); // join probe A
    fixture.exchange(3, 1, 2); // join build B
    fixture.hash_join(3, 2, 0, 1, JoinSide::Right);
    fixture.values(4, 0);
    fixture.exchange(4, 1, 0); // independent producer builds filter from A
    fixture.hash_join(4, 2, 0, 1, JoinSide::Right);
    let filters = [membership_filter(1, operator(4, 2), operator(2, 0))];
    let mut graph = fixture.finish(&filters);
    let result = graph.resolve().unwrap();
    assert_eq!(
        result.filter_downgrades.as_ref(),
        &[FilterConsumerRef {
            filter: RuntimeFilterId::new(1),
            ordinal: 0
        }]
    );
    assert!(result.is_acyclic());
    assert!(graph.resolve().unwrap().filter_downgrades.is_empty());
}

#[test]
fn independent_filter_builds_do_not_require_the_old_multicast_over_downgrade() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    for fragment in [1, 2] {
        fixture.exchange(fragment, 0, 0);
        fixture.values(fragment, 1); // build can finish without the shared output
        fixture.hash_join(fragment, 2, 0, 1, JoinSide::Right);
    }
    let filters = [
        membership_filter(1, operator(1, 2), operator(2, 0)),
        membership_filter(2, operator(2, 2), operator(1, 0)),
    ];
    let mut graph = fixture.finish(&filters);
    let result = graph.resolve().unwrap();
    assert!(result.filter_downgrades.is_empty());
    assert!(result.is_acyclic());
}

#[test]
fn rf_can_be_downgraded_without_erasing_a_required_data_cycle() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.exchange(1, 1, 0);
    fixture.hash_join(1, 2, 0, 1, JoinSide::Right);
    let filters = [membership_filter(1, operator(1, 2), operator(1, 0))];
    let mut graph = fixture.finish(&filters);
    let result = graph.resolve().unwrap();
    assert_eq!(result.filter_downgrades.len(), 1);
    assert_real_cycles(&graph, &result);
}

#[test]
fn union_all_reads_shared_branches_without_an_input_order_dependency() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.exchange(1, 1, 0);
    fixture.set_op(1, 2, &[0, 1], SetOperationKind::UnionAll);
    let mut graph = fixture.finish(&[]);
    assert!(graph.resolve().unwrap().is_acyclic());
}

#[test]
fn shared_local_input_and_nested_loop_build_keep_the_same_wait_identity() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.nested_loop_join(0, 1, 0, 0);
    let mut graph = fixture.finish(&[]);
    let result = graph.resolve().unwrap();
    assert_real_cycles(&graph, &result);
}

#[test]
fn nested_nonshared_rf_wait_downgrades_only_its_cyclic_consumer() {
    // Same dependency shape as the pre-existing RF-cycle test: an outer
    // build is an inner join whose probe waits for that outer filter.
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.values(0, 1);
    fixture.hash_join(0, 2, 0, 1, JoinSide::Right);
    fixture.values(0, 3);
    fixture.hash_join(0, 4, 2, 3, JoinSide::Left);
    let mut filter = membership_filter(44, operator(0, 4), operator(0, 2));
    filter.producers[0].apply_point = RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 };
    filter.consumers[0].apply_point = RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 };
    let mut independent_consumer = filter.consumers[0].clone();
    independent_consumer.endpoint.node = NodeId::new(4);
    independent_consumer.apply_point = RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 };
    filter.consumers = Box::from([filter.consumers[0].clone(), independent_consumer]);
    let mut graph = fixture.finish(&[filter]);
    let result = graph.resolve().unwrap();
    assert_eq!(
        result.filter_downgrades.as_ref(),
        &[FilterConsumerRef {
            filter: RuntimeFilterId::new(44),
            ordinal: 0
        }]
    );
    assert!(result.is_acyclic());
}

#[test]
fn ordered_join_chain_graph_size_follows_input_edges_not_ancestor_pairs() {
    for joins in [1_u32, 8, 64] {
        let mut fixture = Fixture::default();
        fixture.values(0, 0);
        for join in 1..=joins {
            fixture.values(0, 2 * join - 1);
            fixture.hash_join(0, 2 * join, 2 * join - 2, 2 * join - 1, JoinSide::Left);
        }
        let mut graph = fixture.finish(&[]);
        // The physical fixture has 2j+1 operators, 2j input references,
        // j pipelined probe inputs and j build-before-probe gates.
        let operators = (2 * joins + 1) as usize;
        let inputs = (2 * joins) as usize;
        let gates = joins as usize;
        let expected_vertices = 2 * operators + gates;
        let expected_edges = operators + inputs + gates + 2 * gates;
        assert_eq!(graph.dependencies.len(), expected_vertices);
        assert_eq!(
            graph
                .dependencies
                .values()
                .map(BTreeMap::len)
                .sum::<usize>(),
            expected_edges
        );
        assert!(graph.resolve().unwrap().is_acyclic());
    }
}

#[test]
fn wide_set_op_graph_has_one_gate_per_probe() {
    for inputs in [2_u32, 8, 64] {
        let mut fixture = Fixture::default();
        for input in 0..inputs {
            fixture.values(0, input);
        }
        fixture.set_op(
            0,
            inputs,
            &(0..inputs).collect::<Vec<_>>(),
            SetOperationKind::Intersect,
        );
        let mut graph = fixture.finish(&[]);
        // The root waits on every input. Each probe adds one gate and
        // two edges because only its build is an admission prerequisite.
        let input_count = inputs as usize;
        let operators = input_count + 1;
        let gates = input_count - 1;
        let expected_vertices = 2 * operators + gates;
        let expected_edges = operators + input_count + 2 * gates;
        assert_eq!(graph.dependencies.len(), expected_vertices);
        assert_eq!(
            graph
                .dependencies
                .values()
                .map(BTreeMap::len)
                .sum::<usize>(),
            expected_edges
        );
        assert!(graph.resolve().unwrap().is_acyclic());
    }
}

#[test]
fn optional_rf_wait_is_removed_before_judging_required_rf_cycles() {
    let required = FilterConsumerRef {
        filter: RuntimeFilterId::new(1),
        ordinal: 0,
    };
    let optional = FilterConsumerRef {
        filter: RuntimeFilterId::new(2),
        ordinal: 0,
    };
    let required_gate = WaitNode::FilterConsumer(required);
    let optional_gate = WaitNode::FilterConsumer(optional);
    let required_build = WaitNode::Filter(required.filter);
    let optional_build = WaitNode::Filter(optional.filter);
    // Required TopN build -> ordinary blocking consumer -> ordinary build ->
    // TopN consumer -> TopN build. Only the ordinary wait may be removed.
    let mut graph = WaitGraph::default();
    graph.non_downgradable.insert(required);
    graph.add_edge(
        required_gate,
        required_build,
        WaitEdgeKind::FilterWait(required),
    );
    graph.add_edge(required_build, optional_gate, WaitEdgeKind::DataWait);
    graph.add_edge(
        optional_gate,
        optional_build,
        WaitEdgeKind::FilterWait(optional),
    );
    graph.add_edge(optional_build, required_gate, WaitEdgeKind::DataWait);
    let resolved = resolve_retained(&mut graph, |_, _| {
        panic!("optional RF must be fixed before CTE selection")
    });
    assert_eq!(resolved.filter_downgrades.as_ref(), &[optional]);
    assert!(resolved.remaining_cycle.is_none());
    assert!(resolved.retained.is_empty());
    assert!(
        graph.dependencies[&required_gate][&required_build]
            .contains(&WaitEdgeKind::FilterWait(required))
    );
}

#[test]
fn required_rf_wait_is_rejected_when_its_own_cycle_remains() {
    let required = FilterConsumerRef {
        filter: RuntimeFilterId::new(1),
        ordinal: 0,
    };
    let gate = WaitNode::FilterConsumer(required);
    let build = WaitNode::Filter(required.filter);
    let mut graph = WaitGraph::default();
    graph.non_downgradable.insert(required);
    graph.add_edge(gate, build, WaitEdgeKind::FilterWait(required));
    graph.add_edge(build, gate, WaitEdgeKind::DataWait);
    assert_eq!(
        graph.resolve(),
        Err(WaitGraphError::UnresolvableFilterConsumer(required))
    );
}

#[test]
fn summary_backpressure_does_not_stop_the_computing_root() {
    // The provider route drains the computing root. The independent summary
    // is read only afterwards. Blocking its delivery must not block that drain.
    let root = operator(0, 0);
    let writer = operator(1, 0);
    let summary_receiver = operator(2, 0);
    let consumer = operator(2, 1);
    let mut graph = WaitGraph::default();
    for operator in [root, writer, summary_receiver, consumer] {
        graph.add_edge(
            WaitNode::Completion(operator),
            WaitNode::Backpressure(operator),
            WaitEdgeKind::DataWait,
        );
    }
    graph.add_operator_input(writer, root, true);
    graph.add_operator_input(consumer, writer, false);
    graph.add_operator_input(consumer, summary_receiver, true);
    graph.add_summary_output(root, crate::SummaryKind::WriteCounts);
    graph.add_summary_input(
        summary_receiver,
        root.fragment,
        crate::SummaryKind::WriteCounts,
        EdgeId::new(0),
    );
    graph.add_edge(
        WaitNode::Backpressure(summary_receiver),
        WaitNode::Completion(writer),
        WaitEdgeKind::DataWait,
    );
    assert!(graph.resolve().unwrap().is_acyclic());
    // If summary were aliased to the relational root, as it was before the
    // separate B1b output port existed, this same gate would falsely cycle.
    graph.add_edge(
        WaitNode::Backpressure(root),
        WaitNode::SummaryBackpressure(root.fragment, crate::SummaryKind::WriteCounts),
        WaitEdgeKind::Backpressure,
    );
    let resolution = graph.resolve().unwrap();
    assert_real_cycles(&graph, &resolution);
}

#[test]
fn graph_resolution_observes_the_original_control_and_latches_its_first_refusal() {
    struct StopOnWork {
        cause: CompileControlError,
        calls: std::sync::atomic::AtomicUsize,
    }
    impl novarocks_type_contract::PureCompileControl for StopOnWork {
        fn checkpoint(
            &self,
            _phase: novarocks_type_contract::CompilePhase,
            units: u32,
        ) -> Result<(), CompileControlError> {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if units == 0 {
                Ok(())
            } else {
                Err(self.cause.clone())
            }
        }
    }
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let mut fixture = Fixture::default();
        fixture.values(0, 0);
        for node in 1..1024 {
            fixture.project(0, node, node - 1);
        }
        let mut graph = fixture.finish(&[]);
        let control = StopOnWork {
            cause: cause.clone(),
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let mut work =
            CompileCheckpoints::try_new(&control, novarocks_type_contract::CompilePhase::Validate)
                .unwrap();
        let result = graph.resolve_observed(&mut work);
        assert_eq!(result, Err(WaitGraphError::Control(cause.clone())));
        let calls = control.calls.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            work.finish_result(result, WaitGraphError::Control),
            Err(WaitGraphError::Control(cause))
        );
        assert_eq!(
            control.calls.load(std::sync::atomic::Ordering::Relaxed),
            calls,
            "an originating refusal must not call the caller control again"
        );
    }
}

#[test]
fn wait_components_observe_original_control_before_finish_order_backing() {
    use novarocks_type_contract::{
        CompilePhase, PureCompileControl, owned_resources::layout::LayoutResourceError,
    };
    use std::sync::Mutex;

    #[derive(Default)]
    struct Trace {
        units: Mutex<Vec<u32>>,
        refuse: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Trace {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            let mut trace = self.units.lock().unwrap();
            let ordinal = trace.len();
            trace.push(units);
            if let Some((stop, cause)) = &self.refuse
                && ordinal == *stop
            {
                return Err(cause.clone());
            }
            Ok(())
        }
    }

    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.project(0, 1, 0);
    let graph = fixture.finish(&[]);
    let vertices = graph.dependencies.len();
    let pairs = graph
        .dependencies
        .values()
        .map(BTreeMap::len)
        .sum::<usize>();
    let control = Trace::default();
    let mut index_work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    // Active inspection flushes before using the index. Finish observes the
    // index tail at the same point the actual finish-order reserve must.
    index_work.flush().unwrap();
    SccIndex::new(&graph.dependencies, &mut index_work).unwrap();
    index_work.finish().unwrap();
    let index_trace = control.units.into_inner().unwrap();
    let finish_order_reserve = index_trace.len() - 1;
    assert_eq!(
        index_trace[finish_order_reserve],
        u32::try_from(vertices + 2 * pairs).unwrap()
    );

    let inspect = |control: &Trace| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
        let result = graph.active_cycles_observed(&mut work);
        work.finish_result(result, WaitGraphError::Control)
    };

    let control = Trace::default();
    let result = inspect(&control).unwrap();
    assert!(!result.filter && !result.data);
    let trace = control.units.into_inner().unwrap();
    assert_eq!(trace[..=finish_order_reserve], index_trace);
    assert_eq!(trace[finish_order_reserve + 1], 0);
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::from_domain(LayoutResourceError::Arithmetic),
    ] {
        let control = Trace {
            refuse: Some((finish_order_reserve, cause.clone())),
            ..Trace::default()
        };
        assert!(matches!(
            inspect(&control),
            Err(WaitGraphError::Control(actual)) if actual == cause
        ));
        assert_eq!(
            control.units.into_inner().unwrap(),
            trace[..=finish_order_reserve]
        );
    }
    let control = Trace::default();
    let result = inspect(&control).unwrap();
    assert!(!result.filter && !result.data);
    assert_eq!(control.units.into_inner().unwrap(), trace);
}

#[test]
fn wait_components_keep_order_and_all_reasons_for_each_pair() {
    let [a, b, c, d, e, f] = [0, 1, 2, 3, 4, 5].map(|node| WaitNode::Completion(operator(0, node)));
    let mut graph = WaitGraph::default();
    for (from, to) in [
        (a, b),
        (a, c),
        (b, c),
        (c, a),
        (c, d),
        (d, e),
        (e, d),
        (f, f),
    ] {
        graph.add_edge(from, to, WaitEdgeKind::DataWait);
    }
    graph.add_edge(a, b, WaitEdgeKind::Backpressure);
    let mut work = CompileCheckpoints::try_new(
        &TestCompileControl,
        novarocks_type_contract::CompilePhase::Validate,
    )
    .unwrap();

    let index = SccIndex::new(&graph.dependencies, &mut work).unwrap();
    assert_eq!(index.predecessors.len(), 8);
    assert_eq!(
        index.predecessors(index.position(&c)),
        [index.position(&b), index.position(&a)]
    );
    let actual = components(&graph.dependencies, &mut work).unwrap();
    assert_eq!(
        actual,
        [
            BTreeSet::from([f]),
            BTreeSet::from([a, b, c]),
            BTreeSet::from([d, e])
        ]
    );
    let witness = cycle_witness(&graph.dependencies, &actual[1], &mut work)
        .unwrap()
        .unwrap();
    assert_eq!(*witness.nodes, [a, b, c, a]);
    assert_eq!(
        witness.edges[0],
        BTreeSet::from([WaitEdgeKind::DataWait, WaitEdgeKind::Backpressure])
    );
    work.finish().unwrap();
}

#[test]
fn cycle_witness_observes_original_reason_copy_tail() {
    use novarocks_type_contract::{
        CompilePhase, MAX_UNOBSERVED_COMPILE_WORK, PureCompileControl,
        owned_resources::layout::LayoutResourceError,
    };
    use std::sync::Mutex;

    #[derive(Default)]
    struct Trace {
        units: Mutex<Vec<u32>>,
        refuse: Option<(usize, CompileControlError)>,
    }
    impl PureCompileControl for Trace {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            let mut trace = self.units.lock().unwrap();
            let ordinal = trace.len();
            trace.push(units);
            if let Some((stop, cause)) = &self.refuse
                && ordinal == *stop
            {
                return Err(cause.clone());
            }
            Ok(())
        }
    }

    let [start, next, last] = [0, 1, 2].map(|node| WaitNode::Completion(operator(0, node)));
    let mut graph = WaitGraph::default();
    graph.add_edge(start, next, WaitEdgeKind::DataWait);
    graph.add_edge(next, last, WaitEdgeKind::DataWait);
    let reason_count = 600;
    for ordinal in 0..reason_count {
        graph.add_edge(
            last,
            start,
            WaitEdgeKind::ExchangeData(EdgeId::new(ordinal)),
        );
    }
    let run = |control: &Trace| {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
        let result = cycle_starting_with(&graph.dependencies, None, start, next, &mut work);
        work.finish_result(result, WaitGraphError::Control)
    };
    let control = Trace::default();
    let expected = run(&control).unwrap().unwrap();
    assert_eq!(*expected.nodes, [start, next, last, start]);
    assert_eq!(expected.edges[2], graph.dependencies[&last][&start]);
    let trace = control.units.into_inner().unwrap();
    let reason_copy_tail = trace.len() - 2;
    // Three directed pairs and all their original reasons are visited after
    // reserving the edge array. Its last pending work is observed on handoff.
    assert_eq!(
        trace[reason_copy_tail],
        (5 + reason_count) % MAX_UNOBSERVED_COMPILE_WORK
    );
    assert_eq!(trace[reason_copy_tail + 1], 0);

    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::from_domain(LayoutResourceError::Arithmetic),
    ] {
        let control = Trace {
            refuse: Some((reason_copy_tail, cause.clone())),
            ..Trace::default()
        };
        assert_eq!(run(&control), Err(WaitGraphError::Control(cause)));
        assert_eq!(
            control.units.into_inner().unwrap(),
            trace[..=reason_copy_tail]
        );
    }
    let control = Trace::default();
    assert_eq!(run(&control), Ok(Some(expected)));
    assert_eq!(control.units.into_inner().unwrap(), trace);
}

#[test]
fn frozen_wait_inspection_keeps_every_optional_rf_edge_until_planning_resolves_it() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.values(0, 1);
    fixture.hash_join(0, 2, 0, 1, JoinSide::Right);
    fixture.values(0, 3);
    fixture.hash_join(0, 4, 2, 3, JoinSide::Left);
    let mut filter = membership_filter(44, operator(0, 4), operator(0, 2));
    filter.producers[0].apply_point = RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 };
    filter.consumers[0].apply_point = RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 };
    let mut graph = fixture.finish(&[filter]);
    let before = graph.dependencies.clone();
    let mut work = CompileCheckpoints::try_new(
        &TestCompileControl,
        novarocks_type_contract::CompilePhase::Validate,
    )
    .unwrap();
    let cycles = graph.active_cycles_observed(&mut work).unwrap();
    work.finish().unwrap();
    assert!(cycles.filter);
    assert_eq!(graph.dependencies, before);
    let resolution = graph.resolve().unwrap();
    assert_eq!(
        resolution.filter_downgrades.as_ref(),
        &[FilterConsumerRef {
            filter: RuntimeFilterId::new(44),
            ordinal: 0,
        }]
    );
    assert!(resolution.is_acyclic());
}

#[test]
fn a_second_required_scan_can_close_a_cross_scope_wait_cycle() {
    let left = RuntimeFilterId::new(16);
    let right = RuntimeFilterId::new(17);
    let left_build = WaitNode::Completion(operator(0, 1));
    let right_build = WaitNode::Completion(operator(1, 1));
    let left_scans = [operator(2, 0), operator(3, 0)];
    let right_scans = [operator(4, 0), operator(5, 0)];

    for active in [vec![left], vec![right], vec![left, right]] {
        let mut graph = WaitGraph::default();
        // It is only the second covered input that crosses into the other
        // original build. Neither required gate alone closes the cycle.
        graph.add_edge(
            left_build,
            WaitNode::Backpressure(right_scans[1]),
            WaitEdgeKind::DataWait,
        );
        graph.add_edge(
            right_build,
            WaitNode::Backpressure(left_scans[1]),
            WaitEdgeKind::DataWait,
        );
        for (filter, build, scans) in [
            (left, left_build, left_scans),
            (right, right_build, right_scans),
        ] {
            graph.add_edge(WaitNode::Filter(filter), build, WaitEdgeKind::DataWait);
            if !active.contains(&filter) {
                continue;
            }
            for (ordinal, scan) in scans.into_iter().enumerate() {
                let consumer = FilterConsumerRef { filter, ordinal };
                let gate = WaitNode::FilterConsumer(consumer);
                graph.non_downgradable.insert(consumer);
                graph.add_edge(
                    WaitNode::Backpressure(scan),
                    gate,
                    WaitEdgeKind::Backpressure,
                );
                graph.add_edge(
                    gate,
                    WaitNode::Filter(filter),
                    WaitEdgeKind::FilterWait(consumer),
                );
            }
        }
        if active.len() == 2 {
            assert!(matches!(
                graph.resolve(),
                Err(WaitGraphError::UnresolvableFilterConsumer(consumer)) if consumer.ordinal == 1
            ));
        } else {
            assert!(graph.resolve().unwrap().is_acyclic());
        }
    }
}

fn resolve_retained(
    graph: &mut WaitGraph,
    mut select: impl FnMut(&CycleWitness, &[CteWaitCandidate]) -> EdgeId,
) -> CteWaitResolution {
    let mut work = CompileCheckpoints::try_new(
        &TestCompileControl,
        novarocks_type_contract::CompilePhase::Validate,
    )
    .unwrap();
    let resolution = graph
        .resolve_cte_waits_observed(&mut work, |witness, candidates, _| {
            Ok(select(witness, candidates))
        })
        .unwrap();
    work.finish().unwrap();
    resolution
}

fn assert_frozen_cte_wait(
    fragments: &BTreeMap<FragmentId, Fragment>,
    edges: &BTreeMap<EdgeId, Edge>,
    data_cycle: bool,
) {
    let graph = WaitGraph::build(fragments, edges, &[]).unwrap();
    let mut work = CompileCheckpoints::try_new(
        &TestCompileControl,
        novarocks_type_contract::CompilePhase::Validate,
    )
    .unwrap();
    let before = graph.dependencies.clone();
    assert_eq!(
        graph.active_cycles_observed(&mut work).unwrap(),
        ActiveWaitCycles {
            data: data_cycle,
            filter: false,
        },
    );
    assert_eq!(graph.dependencies, before);
    work.finish().unwrap();
}

#[test]
fn retained_cte_wait_cuts_only_the_actual_hash_join_probe() {
    for build_side in [JoinSide::Left, JoinSide::Right] {
        let mut fixture = Fixture::default();
        fixture.values(0, 0);
        fixture.exchange(1, 0, 0);
        fixture.exchange(1, 1, 0);
        fixture.hash_join(1, 2, 0, 1, build_side);
        let (fragments, mut edges) = fixture.into_plan_parts();
        let mut graph = WaitGraph::build(&fragments, &edges, &[]).unwrap();
        let probe = build_side.opposite().input_ordinal();
        let probe_edge = EdgeId::new(probe);
        let build_edge = EdgeId::new(build_side.input_ordinal());
        let resolved = resolve_retained(&mut graph, |witness, candidates| {
            assert_eq!(witness.nodes.first(), witness.nodes.last());
            assert_eq!(
                candidates,
                &[CteWaitCandidate {
                    edge: probe_edge,
                    producer: operator(0, 0),
                    receiver: operator(1, probe),
                    priority: CteWaitPriority::GatedInput,
                }],
            );
            candidates[0].edge
        });
        assert!(resolved.remaining_cycle.is_none());
        assert_eq!(
            resolved.retained.keys().copied().collect::<Vec<_>>(),
            [probe_edge]
        );
        assert!(graph.resolve().unwrap().is_acyclic());

        let retained = EdgeKind::CteMulticast(CteDeliveryMode::Retained);
        let coupled = EdgeKind::CteMulticast(CteDeliveryMode::Coupled);
        edges.get_mut(&build_edge).unwrap().kind = retained;
        assert_frozen_cte_wait(&fragments, &edges, true);
        edges.get_mut(&build_edge).unwrap().kind = coupled;
        edges.get_mut(&probe_edge).unwrap().kind = retained;
        assert_frozen_cte_wait(&fragments, &edges, false);
        assert_eq!(
            WaitGraph::build(&fragments, &edges, &[])
                .unwrap()
                .dependencies,
            graph.dependencies,
            "applying a cut produces the same dependencies as the frozen graph",
        );
    }
}

#[test]
fn opposite_cte_wait_priorities_expose_both_exact_gated_candidates() {
    let make = || {
        let mut fixture = Fixture::default();
        fixture.values(0, 0);
        fixture.values(1, 0);
        fixture.exchange(2, 0, 1);
        fixture.exchange(2, 1, 0);
        fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
        fixture.exchange(3, 0, 0);
        fixture.exchange(3, 1, 1);
        fixture.hash_join(3, 2, 0, 1, JoinSide::Right);
        fixture.finish(&[])
    };
    let either = [EdgeId::new(0), EdgeId::new(2)];
    for edge in either {
        let mut graph = make();
        let resolved = resolve_retained(&mut graph, |_, candidates| {
            assert_eq!(
                candidates
                    .iter()
                    .map(|candidate| candidate.edge)
                    .collect::<Vec<_>>(),
                either,
            );
            assert!(
                candidates
                    .iter()
                    .all(|candidate| candidate.priority == CteWaitPriority::GatedInput)
            );
            edge
        });
        assert!(resolved.remaining_cycle.is_none());
        assert_eq!(
            resolved.retained.keys().copied().collect::<Vec<_>>(),
            [edge]
        );
        assert!(graph.resolve().unwrap().is_acyclic());
    }
}

#[test]
fn retained_cte_wait_requires_the_exact_multicast_root_and_routing_contract() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.exchange(1, 1, 0);
    fixture.hash_join(1, 2, 0, 1, JoinSide::Right);
    let (fragments, mut edges) = fixture.into_plan_parts();
    let probe = edges.get_mut(&EdgeId::new(0)).unwrap();
    probe.delivery = DeliveryRequirement::MustDrain;
    let mut graph = WaitGraph::build(&fragments, &edges, &[]).unwrap();
    let original = graph.resolve().unwrap().data_cycles[0].clone();
    let result = resolve_retained(&mut graph, |_, _| panic!("must-drain CTE is not eligible"));
    assert_eq!(result.remaining_cycle, Some(original));
    assert!(result.retained.is_empty());
}

#[test]
fn retained_cte_wait_prefers_the_branch_directly_feeding_the_gate() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.exchange(2, 0, 1);
    fixture.exchange(2, 1, 0);
    fixture.hash_join(2, 2, 0, 1, JoinSide::Right);
    // Give fragment 1 a real second CTE branch so its direct gate feed is
    // eligible independently of the earlier branch from fragment 0.
    fixture.exchange(3, 0, 1);
    let mut graph = fixture.finish(&[]);
    let result = resolve_retained(&mut graph, |witness, candidates| {
        assert!(witness.edges.iter().any(|reasons| {
            reasons.contains(&WaitEdgeKind::CteProducerBackpressure(EdgeId::new(0)))
        }));
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].edge, EdgeId::new(1));
        assert_eq!(candidates[0].priority, CteWaitPriority::GatedInput);
        candidates[0].edge
    });
    assert_eq!(
        result.retained.keys().copied().collect::<Vec<_>>(),
        [EdgeId::new(1)]
    );
    assert!(graph.resolve().unwrap().is_acyclic());
}

#[test]
fn retained_cte_wait_removes_only_its_own_dependency_reason() {
    let mut fixture = Fixture::default();
    fixture.values(0, 0);
    fixture.exchange(1, 0, 0);
    fixture.exchange(1, 1, 0);
    fixture.hash_join(1, 2, 0, 1, JoinSide::Right);
    let mut graph = fixture.finish(&[]);
    let edge = EdgeId::new(0);
    let (from, to, kind) = graph.coupled_cte_branches[&edge].coupling(edge);
    graph.add_edge(from, to, WaitEdgeKind::Backpressure);
    let result = resolve_retained(&mut graph, |_, candidates| candidates[0].edge);
    let witness = result
        .remaining_cycle
        .expect("independent backpressure still cycles");
    assert!(
        witness
            .edges
            .iter()
            .any(|kinds| kinds.contains(&WaitEdgeKind::Backpressure))
    );
    assert!(witness.edges.iter().all(|kinds| !kinds.contains(&kind)));
    assert!(result.retained.is_empty());
}

fn overlapping_waits(unrelated_nodes: u32) -> WaitGraph {
    let mut graph = WaitGraph::default();
    for (id, receiver) in [(0, 1), (1, 0), (2, 1), (3, 3), (4, 4)] {
        let edge = EdgeId::new(id);
        let branch = CteWaitBranch {
            producer: operator(id, 0),
            receiver: operator(receiver, 0),
        };
        let (from, to, kind) = branch.coupling(edge);
        graph.coupled_cte_branches.insert(edge, branch);
        graph.add_edge(from, to, kind);
        graph.add_edge(
            to,
            WaitNode::Backpressure(branch.receiver),
            WaitEdgeKind::ExchangeBackpressure(edge),
        );
    }
    graph.add_edge(
        WaitNode::CteSenderBackpressure(EdgeId::new(1)),
        WaitNode::Backpressure(operator(2, 0)),
        WaitEdgeKind::Backpressure,
    );
    graph.add_edge(
        WaitNode::Backpressure(operator(2, 0)),
        WaitNode::Backpressure(operator(3, 0)),
        WaitEdgeKind::Backpressure,
    );
    for n in 0..unrelated_nodes {
        graph.add_edge(
            WaitNode::Backpressure(operator(4 + n, 0)),
            WaitNode::Backpressure(operator(5 + n, 0)),
            WaitEdgeKind::Backpressure,
        );
    }
    graph
}

fn globally_resolve_overlapping_waits(mut graph: WaitGraph) -> BTreeSet<EdgeId> {
    let mut work = CompileCheckpoints::try_new(
        &TestCompileControl,
        novarocks_type_contract::CompilePhase::Validate,
    )
    .unwrap();
    let mut selected = Vec::new();
    loop {
        let cycles = graph.resolve().unwrap().data_cycles;
        let Some(cycle) = cycles.iter().min_by_key(|cycle| cycle.nodes[0]) else {
            break;
        };
        let edge = graph.cte_wait_candidates(cycle, &mut work).unwrap()[0].edge;
        let (from, to, kind) = graph.coupled_cte_branches[&edge].coupling(edge);
        remove_dependency(&mut graph.dependencies, from, to, kind);
        selected.push(edge);
    }
    let mut retained = BTreeSet::new();
    for edge in selected.into_iter().rev() {
        let (from, to, kind) = graph.coupled_cte_branches[&edge].coupling(edge);
        graph.add_edge(from, to, kind);
        if !graph.resolve().unwrap().is_acyclic() {
            remove_dependency(&mut graph.dependencies, from, to, kind);
            retained.insert(edge);
        }
    }
    work.finish().unwrap();
    retained
}

#[test]
fn retained_cte_wait_reconsiders_the_initial_component_after_it_splits() {
    use std::sync::atomic::{AtomicU64, Ordering};
    #[derive(Default)]
    struct CountWork(AtomicU64);
    impl novarocks_type_contract::PureCompileControl for CountWork {
        fn checkpoint(
            &self,
            _: novarocks_type_contract::CompilePhase,
            units: u32,
        ) -> Result<(), CompileControlError> {
            self.0.fetch_add(u64::from(units), Ordering::Relaxed);
            Ok(())
        }
    }
    let run = |unrelated_nodes| {
        let original = overlapping_waits(unrelated_nodes);
        let mut graph = original.clone();
        let control = CountWork::default();
        let mut work =
            CompileCheckpoints::try_new(&control, novarocks_type_contract::CompilePhase::Validate)
                .unwrap();
        let mut examined = Vec::new();
        let mut samples = Vec::new();
        let resolution = graph
            .resolve_cte_waits_observed(&mut work, |_, candidates, work| {
                work.flush()?;
                samples.push(control.0.load(Ordering::Relaxed));
                let edge = candidates[0].edge;
                examined.push(edge.get());
                Ok(edge)
            })
            .unwrap();
        work.finish().unwrap();
        samples.push(control.0.load(Ordering::Relaxed));
        assert_eq!(examined, [0, 1, 3, 4]);
        let retained = resolution.retained.keys().copied().collect::<BTreeSet<_>>();
        assert_eq!(retained, BTreeSet::from([1, 3, 4].map(EdgeId::new)));
        assert_eq!(
            retained,
            globally_resolve_overlapping_waits(original.clone())
        );
        assert!(graph.resolve().unwrap().is_acyclic());
        for edge in retained {
            let mut restored = graph.clone();
            let (from, to, kind) = original.coupled_cte_branches[&edge].coupling(edge);
            restored.add_edge(from, to, kind);
            assert!(!restored.resolve().unwrap().is_acyclic());
        }
        let scoped_work = samples
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .collect::<Vec<_>>();
        (samples[0], scoped_work)
    };
    let (small_init, small_scoped) = run(1);
    let (large_init, large_scoped) = run(256);
    assert!(large_init > small_init);
    assert_eq!(small_scoped, large_scoped);
}
