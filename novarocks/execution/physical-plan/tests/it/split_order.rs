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
//! Which scans wait for the build side of a join before they take splits.

use novarocks_expression_types::{ExprKind, RootScope};
use novarocks_physical_plan::{
    testkit::{
        plan::{dop, singleton},
        runtime_filter_wait::append_key_scan,
        unit_fixture::DefinitionFixture,
    },
    wait_graph::{OperatorRef, WaitGraph, WaitGraphError},
    *,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::{AtomicBool, Ordering},
};

const MAIN: FragmentId = FragmentId::new(0);

#[derive(Default)]
struct Control {
    cancelled: AtomicBool,
}

impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(CompileControlError::Cancelled);
        }
        Ok(())
    }
}

/// One fragment whose operators read each other, and fragments that hold one
/// scan with several readers there.
struct Draft {
    main: FragmentBuilder,
    scans: u32,
    fragments: BTreeMap<FragmentId, Fragment>,
    edges: BTreeMap<EdgeId, Edge>,
}

impl Draft {
    fn new() -> Self {
        Self {
            main: FragmentBuilder::new(MAIN),
            scans: 0,
            fragments: BTreeMap::new(),
            edges: BTreeMap::new(),
        }
    }

    fn scan(&mut self) -> NodeId {
        self.keyed_scan().0
    }

    fn keyed_scan(&mut self) -> (NodeId, ValueId) {
        self.scans += 1;
        append_key_scan(&mut self.main, self.scans)
    }

    /// A scan in its own fragment, and its two readers in the main one.
    fn shared_scan(&mut self) -> (OperatorRef, [NodeId; 2]) {
        self.scans += 1;
        let source = FragmentId::new(self.fragments.len() as u32 + 1);
        let mut producer = FragmentBuilder::new(source);
        let (scan, _) = append_key_scan(&mut producer, self.scans);
        let mut outgoing = Vec::new();
        let readers = std::array::from_fn(|_| {
            let id = EdgeId::new(self.edges.len() as u32);
            let node = self.main.reserve_node_id().unwrap();
            self.main
                .add_exchange_source(
                    node,
                    id,
                    Box::default(),
                    Box::default(),
                    Distribution::Singleton,
                    RowMultiplicity::SingleCopy,
                )
                .unwrap();
            self.edges.insert(id, multicast_edge(id, source, node));
            outgoing.push(id);
            node
        });
        let sink = FragmentSink::Multicast {
            edges: outgoing.into(),
        };
        let producer = producer
            .finish_fixture_definition(scan, sink, dop(), StagePlacementPolicy::Singleton)
            .unwrap();
        self.fragments.insert(source, producer);
        let scan = OperatorRef {
            fragment: source,
            node: scan,
        };
        (scan, readers)
    }

    /// The right input builds.
    fn cross_join(&mut self, probe: NodeId, build: NodeId) -> NodeId {
        let node = self.main.reserve_node_id().unwrap();
        self.main
            .add_join(
                node,
                [probe, build],
                Box::from([singleton(), singleton()]),
                Box::default(),
                Distribution::Singleton,
                NodeKind::NestLoopJoin {
                    member: None,
                    kind: JoinKind::Cross,
                    distribution: NestLoopJoinDistribution::Singleton,
                    predicate: None,
                    null_extended: Box::default(),
                },
            )
            .unwrap();
        node
    }

    fn hash_join(
        &mut self,
        [left, right]: [(NodeId, ValueId); 2],
        kind: JoinKind,
        build_side: JoinSide,
    ) -> NodeId {
        let node = self.main.reserve_node_id().unwrap();
        let [left_key, right_key] = [left.1, right.1].map(|value| {
            let ty = ValueType::new(arrow_schema::DataType::Int64, false);
            let key = ExprKind::input(value);
            self.main.define(node, ty, key).unwrap()
        });
        let [left_key, right_key] = [(left_key, 0), (right_key, 1)].map(|(key, port)| {
            self.main.root_definition(
                node,
                key,
                novarocks_scalar_types::EvaluationDemand::Value,
                RootScope::Port(port),
            )
        });
        self.main
            .add_join(
                node,
                [left.0, right.0],
                Box::from([singleton(), singleton()]),
                Box::default(),
                Distribution::Singleton,
                NodeKind::HashJoin {
                    kind,
                    condition: HashJoinCondition::Ordinary {
                        keys: Box::from([JoinKey {
                            left: left_key,
                            right: right_key,
                            null_safe: false,
                            match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                        }]),
                        residual: None,
                    },
                    build_side,
                    distribution: JoinDistribution::Singleton,
                    null_extended: Box::default(),
                },
            )
            .unwrap();
        node
    }

    fn row_consuming(&mut self, inputs: &[NodeId], kind: NodeKind) -> NodeId {
        let node = self.main.reserve_node_id().unwrap();
        self.main
            .add_row_consuming(
                node,
                inputs.into(),
                RequiredInputs::Singleton,
                Distribution::Singleton,
                Box::default(),
                kind,
            )
            .unwrap();
        node
    }

    fn aggregate(&mut self, input: NodeId, grouping: AggregateGrouping) -> NodeId {
        self.row_consuming(
            &[input],
            NodeKind::Aggregate {
                group_by: Box::default(),
                calls: Box::default(),
                grouping,
                empty_groups: Box::default(),
            },
        )
    }

    fn set_operation(&mut self, inputs: [NodeId; 2], kind: SetOperationKind) -> NodeId {
        let input_mappings = Box::new([Box::default(), Box::default()]);
        self.row_consuming(
            &inputs,
            NodeKind::SetOp {
                kind,
                input_mappings,
            },
        )
    }

    fn values(&mut self) -> NodeId {
        let node = self.main.reserve_node_id().unwrap();
        self.main
            .add_values(node, Box::default(), Box::default())
            .unwrap();
        node
    }

    fn finish(mut self, root: NodeId) -> (BTreeMap<FragmentId, Fragment>, BTreeMap<EdgeId, Edge>) {
        let main = self
            .main
            .finish_fixture_definition(
                root,
                FragmentSink::Noop,
                dop(),
                StagePlacementPolicy::Singleton,
            )
            .unwrap();
        self.fragments.insert(MAIN, main);
        (self.fragments, self.edges)
    }

    fn predecessors(self, root: NodeId) -> BTreeMap<OperatorRef, BTreeSet<OperatorRef>> {
        let (fragments, edges) = self.finish(root);
        let control = Control::default();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let mut graph = WaitGraph::build_observed(&fragments, &edges, [], &mut work).unwrap();
        assert!(graph.resolve_observed(&mut work).unwrap().is_acyclic());
        let kept = graph
            .add_split_order_waits_observed(&fragments, &edges, &mut work)
            .unwrap();
        assert!(graph.resolve_observed(&mut work).unwrap().is_acyclic());
        work.finish().unwrap();
        kept
    }
}

fn multicast_edge(id: EdgeId, source: FragmentId, node: NodeId) -> Edge {
    Edge {
        merge_keys: None,
        id,
        role: OutputRole::Relational,
        delivery: DeliveryRequirement::DemandDriven,
        kind: EdgeKind::CteMulticast(CteDeliveryMode::Coupled),
        source: EdgeSource {
            fragment: source,
            port: FragmentOutputPort::Root,
            projection: Box::default(),
        },
        destination: EdgeDestination {
            fragment: MAIN,
            node,
            receive_mapping: Box::default(),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Singleton,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Singleton,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    }
}

fn main_node(node: NodeId) -> OperatorRef {
    OperatorRef {
        fragment: MAIN,
        node,
    }
}

fn expected<const N: usize>(
    waits: [(NodeId, &[OperatorRef]); N],
) -> BTreeMap<OperatorRef, BTreeSet<OperatorRef>> {
    waits
        .into_iter()
        .map(|(scan, builds)| (main_node(scan), builds.iter().copied().collect()))
        .collect()
}

#[test]
fn the_side_that_builds_the_table_goes_first() {
    // A join that keeps unmatched probe rows cannot filter them, yet it still
    // needs its table first.
    for kind in [
        JoinKind::Inner,
        JoinKind::LeftOuter,
        JoinKind::RightOuter,
        JoinKind::FullOuter,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
        JoinKind::RightAnti,
    ] {
        for build_side in [JoinSide::Left, JoinSide::Right] {
            let mut draft = Draft::new();
            let sides = [draft.keyed_scan(), draft.keyed_scan()];
            let root = draft.hash_join(sides, kind, build_side);
            let (probe, build) = match build_side {
                JoinSide::Left => (sides[1].0, sides[0].0),
                JoinSide::Right => (sides[0].0, sides[1].0),
            };
            assert_eq!(
                draft.predecessors(root),
                expected([(probe, &[main_node(build)])]),
                "{kind:?} {build_side:?}"
            );
        }
    }
}

#[test]
fn a_probe_waits_for_every_scan_that_its_joins_build_from() {
    let mut draft = Draft::new();
    let [fact, first, second, third] = std::array::from_fn(|_| draft.scan());
    let lower = draft.cross_join(fact, first);
    let dimension = draft.cross_join(second, third);
    let root = draft.cross_join(lower, dimension);
    // The scans of a build side do not wait for the joins above it.
    assert_eq!(
        draft.predecessors(root),
        expected([
            (fact, &[first, second, third].map(main_node)),
            (second, &[main_node(third)]),
        ])
    );
}

#[test]
fn a_build_without_scans_holds_nothing_back() {
    let mut draft = Draft::new();
    let probe = draft.scan();
    let build = draft.values();
    let root = draft.cross_join(probe, build);
    assert_eq!(draft.predecessors(root), expected([]));
}

#[test]
fn only_complete_groups_hide_a_scan_from_the_joins_above() {
    for (grouping, waits) in [
        (AggregateGrouping::Complete, false),
        (AggregateGrouping::Partial, true),
    ] {
        let mut draft = Draft::new();
        let [inner_probe, inner_build, build] = std::array::from_fn(|_| draft.scan());
        let inner = draft.cross_join(inner_probe, inner_build);
        let groups = draft.aggregate(inner, grouping);
        let root = draft.cross_join(groups, build);
        // The join below the aggregate keeps its own order either way.
        let mut builds = vec![main_node(inner_build)];
        builds.extend(waits.then_some(main_node(build)));
        assert_eq!(
            draft.predecessors(root),
            expected([(inner_probe, &builds)]),
            "{grouping:?}"
        );
    }
}

#[test]
fn a_shared_scan_waits_only_for_joins_above_all_its_readers() {
    for both_below in [true, false] {
        let mut draft = Draft::new();
        let (shared, [left, right]) = draft.shared_scan();
        let build = draft.scan();
        let root = if both_below {
            let probe = draft.set_operation([left, right], SetOperationKind::UnionAll);
            draft.cross_join(probe, build)
        } else {
            let joined = draft.cross_join(left, build);
            draft.set_operation([joined, right], SetOperationKind::UnionAll)
        };
        let waits = both_below
            .then(|| (shared, BTreeSet::from([main_node(build)])))
            .into_iter()
            .collect();
        assert_eq!(draft.predecessors(root), waits, "{both_below}");
    }
}

/// The second input of the intersection stays unread until the first one ends,
/// and the shared scan cannot end while one of its readers holds rows back.
#[test]
fn a_wait_that_closes_a_cycle_is_dropped_with_the_rest_of_its_join() {
    let mut draft = Draft::new();
    let (_, [below_probe, below_build]) = draft.shared_scan();
    let [probe, other_build, outer_build] = std::array::from_fn(|_| draft.scan());
    let intersection = draft.set_operation([probe, below_probe], SetOperationKind::Intersect);
    let build = draft.set_operation([below_build, other_build], SetOperationKind::UnionAll);
    let inner = draft.cross_join(intersection, build);
    let root = draft.cross_join(inner, outer_build);
    assert_eq!(
        draft.predecessors(root),
        expected([(probe, &[main_node(outer_build)])])
    );
}

#[test]
fn a_cancelled_compilation_stops_the_search() {
    let mut draft = Draft::new();
    let [probe, build] = std::array::from_fn(|_| draft.scan());
    let root = draft.cross_join(probe, build);
    let (fragments, edges) = draft.finish(root);
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let mut graph = WaitGraph::build_observed(&fragments, &edges, [], &mut work).unwrap();
    control.cancelled.store(true, Ordering::Relaxed);
    assert_eq!(
        graph.add_split_order_waits_observed(&fragments, &edges, &mut work),
        Err(WaitGraphError::Control(CompileControlError::Cancelled))
    );
}
