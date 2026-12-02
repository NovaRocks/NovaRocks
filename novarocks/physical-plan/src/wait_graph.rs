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

//! Input-order liveness analysis over the final, carrier-neutral physical graph.
//!
//! Every operator has separate completion (C) and output-backpressure (B)
//! vertices. C follows all upstream inputs, while B propagates only across
//! pipelined inputs in the opposite direction. The sole ordinary bridge is
//! C(op) -> B(op): an operator cannot finish while its output remains blocked.
//! A gate adds B(input) -> gate -> C(prerequisite). This represents the same
//! intersection of completion ancestry and backpressure ancestry without
//! materializing their transitive closures for every gate.
//!
//! Set-op gates use a chain of prefix-completion vertices, so waiting for all
//! preceding inputs also needs only linear graph space. Absorption boundaries
//! do not erase an input's own admission gate. Shared fragment roots and local
//! node identities remain shared on every branch.

// Design: ADR-0209 (docs/adr/ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md)

use std::collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry};
use std::fmt;

use novarocks_failure_contract::BoundedDetail;
use novarocks_type_contract::owned_resources::copy::reserve_exit;
use novarocks_type_contract::{CompileCheckpoints, CompileControlError};

use crate::{
    CteDeliveryMode, DeliveryRequirement, Edge, EdgeId, EdgeKind, Fragment, FragmentId,
    FragmentOutputPort, FragmentSink, NodeId, NodeKind, OutputRole, PhysicalNode, RuntimeFilter,
    RuntimeFilterApplyPoint, RuntimeFilterConsumerActivation, RuntimeFilterConsumerTarget,
    RuntimeFilterId, RuntimeFilterProducerTarget, SetOperationKind,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct OperatorRef {
    pub fragment: FragmentId,
    pub node: NodeId,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct FilterConsumerRef {
    pub filter: RuntimeFilterId,
    pub ordinal: usize,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum WaitNode {
    Completion(OperatorRef),
    Backpressure(OperatorRef),
    SummaryCompletion(FragmentId, crate::SummaryKind),
    SummaryBackpressure(FragmentId, crate::SummaryKind),
    Input {
        operator: OperatorRef,
        ordinal: usize,
    },
    Filter(RuntimeFilterId),
    FilterConsumer(FilterConsumerRef),
    CteProducerSeal(OperatorRef),
    CteSenderEnd(EdgeId),
    CteSenderBackpressure(EdgeId),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum WaitEdgeKind {
    Backpressure,
    DataWait,
    FilterWait(FilterConsumerRef),
    SplitFeedbackWait,
    ExchangeData(EdgeId),
    ExchangeBackpressure(EdgeId),
    CteProducerBackpressure(EdgeId),
}

/// A closed directed path, including the repeated first vertex at the end.
/// The edge kinds retain the actual dependency which justified each step.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CycleWitness {
    pub nodes: Box<[WaitNode]>,
    pub edges: Box<[BTreeSet<WaitEdgeKind>]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WaitResolution {
    pub filter_downgrades: Box<[FilterConsumerRef]>,
    pub data_cycles: Box<[CycleWitness]>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum CteWaitPriority {
    /// Backpressure reaches the gate through additional pipelined inputs.
    Propagated,
    /// The receiver is the gated input on this dependence path.
    GatedInput,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CteWaitCandidate {
    pub edge: EdgeId,
    pub producer: OperatorRef,
    pub receiver: OperatorRef,
    pub priority: CteWaitPriority,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CteWaitResolution {
    pub filter_downgrades: Box<[FilterConsumerRef]>,
    /// For each retained branch, a bounded rendering of the cycle that
    /// recurs if only it is coupled again.
    pub retained: BTreeMap<EdgeId, BoundedDetail>,
    pub remaining_cycle: Option<CycleWitness>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct ActiveWaitCycles {
    pub filter: bool,
    pub data: bool,
}

impl WaitResolution {
    pub fn is_acyclic(&self) -> bool {
        self.data_cycles.is_empty()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InputConsumption {
    Pipelined,
    DrainedBeforeOutput,
}

/// Only actual absorption boundaries stop backpressure. New or uncertain
/// operator kinds conservatively propagate it until their input contract is
/// described here. This table does not grant an input admission permission.
pub(crate) fn input_consumption(kind: &NodeKind, ordinal: usize) -> InputConsumption {
    match kind {
        NodeKind::HashJoin { build_side, .. } if ordinal == build_side.input_ordinal() as usize => {
            InputConsumption::DrainedBeforeOutput
        }
        NodeKind::NestLoopJoin { .. } if ordinal == 1 => InputConsumption::DrainedBeforeOutput,
        NodeKind::ContentApply(_) if ordinal == 0 => InputConsumption::DrainedBeforeOutput,
        // The installed aggregate route has no streaming preaggregation
        // (local-compiler/src/aggregate.rs), including partial grouping.
        NodeKind::Aggregate { .. }
        | NodeKind::Sort { .. }
        | NodeKind::TopN { .. }
        | NodeKind::PositionShard(_) => InputConsumption::DrainedBeforeOutput,
        NodeKind::SetOp {
            kind: SetOperationKind::Intersect | SetOperationKind::Except,
            ..
        } => InputConsumption::DrainedBeforeOutput,
        _ => InputConsumption::Pipelined,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WaitGraphError {
    Control(CompileControlError),
    MissingNode(OperatorRef),
    MissingEdge(EdgeId),
    MissingFragment(FragmentId),
    MissingFilter(RuntimeFilterId),
    InvalidSummaryOutput(EdgeId),
    InvalidCteWaitSelection(EdgeId),
    InvalidInput {
        operator: OperatorRef,
        ordinal: usize,
    },
    InvalidFilterProducer {
        filter: RuntimeFilterId,
        operator: OperatorRef,
    },
    UnresolvableFilterConsumer(FilterConsumerRef),
}

impl fmt::Display for WaitGraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Control(cause) => cause.fmt(f),
            Self::MissingNode(node) => write!(f, "wait graph refers to missing operator {node:?}"),
            Self::MissingEdge(edge) => write!(f, "wait graph refers to missing edge {edge:?}"),
            Self::MissingFragment(fragment) => {
                write!(f, "wait graph refers to missing fragment {fragment:?}")
            }
            Self::MissingFilter(filter) => {
                write!(f, "wait graph refers to missing filter {filter:?}")
            }
            Self::InvalidSummaryOutput(edge) => {
                write!(
                    f,
                    "wait graph edge {edge:?} has no matching logical summary output"
                )
            }
            Self::InvalidCteWaitSelection(edge) => {
                write!(
                    f,
                    "CTE edge {edge:?} is outside the current wait-cycle candidates"
                )
            }
            Self::InvalidInput { operator, ordinal } => {
                write!(f, "wait graph operator {operator:?} has no input {ordinal}")
            }
            Self::InvalidFilterProducer { filter, operator } => {
                write!(
                    f,
                    "runtime filter {filter:?} has an invalid build endpoint {operator:?}"
                )
            }
            Self::UnresolvableFilterConsumer(consumer) => {
                write!(
                    f,
                    "runtime-filter wait cannot be downgraded for {consumer:?}"
                )
            }
        }
    }
}

impl std::error::Error for WaitGraphError {}

impl From<CompileControlError> for WaitGraphError {
    fn from(cause: CompileControlError) -> Self {
        Self::Control(cause)
    }
}

type Dependencies = BTreeMap<WaitNode, BTreeMap<WaitNode, BTreeSet<WaitEdgeKind>>>;

#[derive(Clone, Copy, Debug)]
struct CteWaitBranch {
    producer: OperatorRef,
    receiver: OperatorRef,
}

impl CteWaitBranch {
    fn coupling(self, edge: EdgeId) -> (WaitNode, WaitNode, WaitEdgeKind) {
        (
            WaitNode::Backpressure(self.producer),
            WaitNode::CteSenderBackpressure(edge),
            WaitEdgeKind::CteProducerBackpressure(edge),
        )
    }
}

#[derive(Clone, Debug, Default)]
pub struct WaitGraph {
    dependencies: Dependencies,
    non_downgradable: BTreeSet<FilterConsumerRef>,
    coupled_cte_branches: BTreeMap<EdgeId, CteWaitBranch>,
}

impl WaitGraph {
    #[cfg(test)]
    pub fn build(
        fragments: &BTreeMap<FragmentId, Fragment>,
        edges: &BTreeMap<EdgeId, Edge>,
        filters: &[RuntimeFilter],
    ) -> Result<Self, WaitGraphError> {
        let control = TestCompileControl;
        let mut work =
            CompileCheckpoints::try_new(&control, novarocks_type_contract::CompilePhase::Validate)?;
        let result = Self::build_observed(fragments, edges, filters, &mut work);
        work.finish_result(result, WaitGraphError::Control)
    }

    pub fn build_observed<'a>(
        fragments: &BTreeMap<FragmentId, Fragment>,
        edges: &BTreeMap<EdgeId, Edge>,
        filters: impl IntoIterator<Item = &'a RuntimeFilter>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, WaitGraphError> {
        work.flush()?;
        let plan = PlanView { fragments, edges };
        let mut multicast_outputs = BTreeSet::new();
        for fragment in fragments.values() {
            work.step()?;
            if let FragmentSink::Multicast { edges } = fragment.sink() {
                for &edge in edges {
                    work.step()?;
                    multicast_outputs.insert((fragment.id(), edge));
                }
            }
        }
        let mut graph = Self::default();
        for fragment in fragments.values() {
            work.step()?;
            for summary in fragment.summaries() {
                work.step()?;
                let node = match summary.author {
                    crate::SummaryAuthor::RouterSink => fragment.root(),
                    crate::SummaryAuthor::Node(node) => node,
                };
                let author = OperatorRef {
                    fragment: fragment.id(),
                    node,
                };
                plan.node(author)?;
                graph.add_summary_output(author, summary.kind());
            }
            for node in fragment.nodes().values() {
                work.step()?;
                let operator = OperatorRef {
                    fragment: fragment.id(),
                    node: node.id,
                };
                graph.add_edge(
                    WaitNode::Completion(operator),
                    WaitNode::Backpressure(operator),
                    WaitEdgeKind::DataWait,
                );
                for ordinal in 0..node.inputs.len() {
                    work.step()?;
                    let input = plan.input(operator, ordinal)?;
                    plan.node(input)?;
                    graph.add_operator_input(
                        operator,
                        input,
                        input_consumption(&node.kind, ordinal) == InputConsumption::Pipelined,
                    );
                }
                if let Some((source, edge)) = plan.exchange_input(node)? {
                    plan.node(source)?;
                    match edge.source.port {
                        FragmentOutputPort::Root => graph.add_exchange_input(
                            operator,
                            source,
                            edge,
                            multicast_outputs.contains(&(source.fragment, edge.id)),
                        ),
                        FragmentOutputPort::Summary(kind) => {
                            graph.add_summary_input(operator, source.fragment, kind, edge.id);
                        }
                    }
                }
                match &node.kind {
                    NodeKind::HashJoin { build_side, .. } => {
                        graph.add_input_gate(
                            &plan,
                            operator,
                            build_side.opposite().input_ordinal() as usize,
                            build_side.input_ordinal() as usize,
                        )?;
                    }
                    NodeKind::NestLoopJoin { .. } => graph.add_input_gate(&plan, operator, 0, 1)?,
                    NodeKind::ContentApply(_) => graph.add_input_gate(&plan, operator, 1, 0)?,
                    NodeKind::SetOp {
                        kind: SetOperationKind::Intersect | SetOperationKind::Except,
                        ..
                    } => {
                        for ordinal in 1..node.inputs.len() {
                            work.step()?;
                            graph.add_input_gate(&plan, operator, ordinal, 0)?;
                        }
                    }
                    _ => {}
                }
            }
        }
        for filter in filters {
            work.step()?;
            let filter_node = WaitNode::Filter(filter.id);
            graph.dependencies.entry(filter_node).or_default();
            for producer in &filter.producers {
                work.step()?;
                let operator = OperatorRef {
                    fragment: producer.endpoint.fragment,
                    node: producer.endpoint.node,
                };
                let node = plan.node(operator)?;
                let input = match (&producer.target, &node.kind) {
                    (
                        RuntimeFilterProducerTarget::JoinBuildKey { .. }
                        | RuntimeFilterProducerTarget::JoinBuildPresence,
                        NodeKind::HashJoin { build_side, .. },
                    ) => build_side.input_ordinal() as usize,
                    (
                        RuntimeFilterProducerTarget::AggregateTopNKey { .. },
                        NodeKind::Aggregate { .. },
                    ) => 0,
                    (
                        RuntimeFilterProducerTarget::ContentDemand { .. },
                        NodeKind::ContentApply(_),
                    ) => 0,
                    _ => {
                        return Err(WaitGraphError::InvalidFilterProducer {
                            filter: filter.id,
                            operator,
                        });
                    }
                };
                let root = plan.input(operator, input)?;
                graph.add_edge(
                    filter_node,
                    WaitNode::Completion(root),
                    WaitEdgeKind::DataWait,
                );
            }
            for (ordinal, consumer) in filter.consumers.iter().enumerate() {
                work.step()?;
                if consumer.activation != RuntimeFilterConsumerActivation::BlockingSnapshot {
                    continue;
                }
                let consumer_ref = FilterConsumerRef {
                    filter: filter.id,
                    ordinal,
                };
                let gate = WaitNode::FilterConsumer(consumer_ref);
                let operator = OperatorRef {
                    fragment: consumer.endpoint.fragment,
                    node: consumer.endpoint.node,
                };
                let root = match consumer.apply_point {
                    RuntimeFilterApplyPoint::NodeInput { input_ordinal } => {
                        plan.input(operator, input_ordinal as usize)?
                    }
                    RuntimeFilterApplyPoint::NodeOutput | RuntimeFilterApplyPoint::ScanSource => {
                        plan.node(operator)?;
                        operator
                    }
                };
                graph.add_edge(
                    WaitNode::Backpressure(root),
                    gate,
                    WaitEdgeKind::Backpressure,
                );
                graph.add_edge(gate, filter_node, WaitEdgeKind::FilterWait(consumer_ref));
                if matches!(
                    consumer.target,
                    RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
                        | RuntimeFilterConsumerTarget::RequiredScopeScan { .. }
                ) {
                    graph.non_downgradable.insert(consumer_ref);
                }
            }
        }
        work.flush()?;
        Ok(graph)
    }

    fn add_operator_input(&mut self, operator: OperatorRef, input: OperatorRef, pipelined: bool) {
        self.add_edge(
            WaitNode::Completion(operator),
            WaitNode::Completion(input),
            WaitEdgeKind::DataWait,
        );
        if pipelined {
            self.add_edge(
                WaitNode::Backpressure(input),
                WaitNode::Backpressure(operator),
                WaitEdgeKind::Backpressure,
            );
        }
    }

    fn add_exchange_input(
        &mut self,
        receiver: OperatorRef,
        producer: OperatorRef,
        edge: &Edge,
        multicast_output: bool,
    ) {
        let data = WaitEdgeKind::ExchangeData(edge.id);
        let backpressure = WaitEdgeKind::ExchangeBackpressure(edge.id);
        if let EdgeKind::CteMulticast(mode) = edge.kind {
            let branch = CteWaitBranch { producer, receiver };
            let seal = WaitNode::CteProducerSeal(producer);
            let end = WaitNode::CteSenderEnd(edge.id);
            let sender = WaitNode::CteSenderBackpressure(edge.id);
            // Append and seal are local to the producer. Publication can succeed or
            // fail without waiting for a reader. The branch End waits for that
            // seal and for its own sender to drain under the receiver's grants.
            // C(receiver) -> End -> seal -> C(producer) contracts to the original
            // completion edge; C(receiver) -> End -> sender -> B(receiver)
            // contracts to the existing bridge at the receiver. Coupling adds
            // B(producer) -> sender -> B(receiver), the original reverse edge.
            // The new vertices form a DAG, and retaining a branch only removes
            // its exact coupling. No old vertices can gain reachability.
            self.add_edge(WaitNode::Completion(receiver), end, data);
            self.add_edge(end, seal, data);
            self.add_edge(seal, WaitNode::Completion(producer), WaitEdgeKind::DataWait);
            self.add_edge(end, sender, data);
            self.add_edge(sender, WaitNode::Backpressure(receiver), backpressure);
            if mode == CteDeliveryMode::Coupled {
                let (from, to, kind) = branch.coupling(edge.id);
                self.add_edge(from, to, kind);
                if multicast_output
                    && edge.role == OutputRole::Relational
                    && edge.delivery == DeliveryRequirement::DemandDriven
                    && edge.partitioning.supports_cte_multicast()
                    && edge.destination.fragment == receiver.fragment
                    && edge.destination.node == receiver.node
                {
                    self.coupled_cte_branches.insert(edge.id, branch);
                }
            }
        } else {
            self.add_edge(
                WaitNode::Completion(receiver),
                WaitNode::Completion(producer),
                data,
            );
            self.add_edge(
                WaitNode::Backpressure(producer),
                WaitNode::Backpressure(receiver),
                backpressure,
            );
        }
    }

    fn add_summary_output(&mut self, root: OperatorRef, kind: crate::SummaryKind) {
        // Summary is emitted by a separate pipeline after all declared
        // author units finish. Its downstream backpressure never
        // stops those computing drivers or their provider routes.
        self.add_edge(
            WaitNode::SummaryCompletion(root.fragment, kind),
            WaitNode::Completion(root),
            WaitEdgeKind::DataWait,
        );
        self.add_edge(
            WaitNode::SummaryCompletion(root.fragment, kind),
            WaitNode::SummaryBackpressure(root.fragment, kind),
            WaitEdgeKind::DataWait,
        );
    }

    fn add_summary_input(
        &mut self,
        operator: OperatorRef,
        source: FragmentId,
        kind: crate::SummaryKind,
        edge: EdgeId,
    ) {
        self.add_edge(
            WaitNode::Completion(operator),
            WaitNode::SummaryCompletion(source, kind),
            WaitEdgeKind::ExchangeData(edge),
        );
        self.add_edge(
            WaitNode::SummaryBackpressure(source, kind),
            WaitNode::Backpressure(operator),
            WaitEdgeKind::ExchangeBackpressure(edge),
        );
    }

    fn add_input_gate(
        &mut self,
        plan: &PlanView<'_>,
        operator: OperatorRef,
        ordinal: usize,
        awaited: usize,
    ) -> Result<(), WaitGraphError> {
        let gate = WaitNode::Input { operator, ordinal };
        let input = plan.input(operator, ordinal)?;
        let prerequisite = plan.input(operator, awaited)?;
        self.add_edge(
            WaitNode::Backpressure(input),
            gate,
            WaitEdgeKind::Backpressure,
        );
        self.add_edge(
            gate,
            WaitNode::Completion(prerequisite),
            WaitEdgeKind::DataWait,
        );
        Ok(())
    }

    fn add_edge(&mut self, from: WaitNode, to: WaitNode, kind: WaitEdgeKind) {
        add_dependency(&mut self.dependencies, from, to, kind);
    }

    #[cfg(test)]
    pub fn resolve(&mut self) -> Result<WaitResolution, WaitGraphError> {
        let control = TestCompileControl;
        let mut work =
            CompileCheckpoints::try_new(&control, novarocks_type_contract::CompilePhase::Validate)?;
        let result = self.resolve_observed(&mut work);
        work.finish_result(result, WaitGraphError::Control)
    }

    /// Remove optional RF waits without changing any physical delivery mode.
    pub fn resolve_observed(
        &mut self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<WaitResolution, WaitGraphError> {
        let (filter_downgrades, components) = self.resolve_filter_waits(work)?;
        let mut data_cycles = Vec::new();
        for component in components {
            if let Some(witness) = cycle_witness(&self.dependencies, &component, work)? {
                data_cycles.push(witness);
            }
        }
        work.flush()?;
        Ok(WaitResolution {
            filter_downgrades,
            data_cycles: data_cycles.into_boxed_slice(),
        })
    }

    /// Resolve static RF waits first. Select among the highest-priority exact
    /// CTE couplings on each remaining data cycle with a caller-owned policy.
    pub fn resolve_cte_waits_observed(
        &mut self,
        work: &mut CompileCheckpoints<'_>,
        mut select: impl FnMut(
            &CycleWitness,
            &[CteWaitCandidate],
            &mut CompileCheckpoints<'_>,
        ) -> Result<EdgeId, WaitGraphError>,
    ) -> Result<CteWaitResolution, WaitGraphError> {
        let (filter_downgrades, initial_components) = self.resolve_filter_waits(work)?;
        let mut selection = Vec::new();
        let mut scopes = BTreeMap::new();
        for (first, component) in cyclic_components(&self.dependencies, initial_components, work)? {
            let mut witness = cycle_witness(&self.dependencies, &component, work)?;
            let mut scope = induced_dependencies(&self.dependencies, &component, work)?;
            while let Some(cycle) = witness {
                let candidates = self.cte_wait_candidates(&cycle, work)?;
                if candidates.is_empty() {
                    work.flush()?;
                    return Ok(CteWaitResolution {
                        filter_downgrades,
                        retained: BTreeMap::new(),
                        remaining_cycle: Some(cycle),
                    });
                }
                let edge = select(&cycle, &candidates, work)?;
                if candidates
                    .binary_search_by_key(&edge, |candidate| candidate.edge)
                    .is_err()
                {
                    return Err(WaitGraphError::InvalidCteWaitSelection(edge));
                }
                work.step()?;
                let (from, to, kind) = self.coupled_cte_branches[&edge].coupling(edge);
                remove_dependency(&mut scope, from, to, kind);
                selection.push((edge, first));
                let components = components(&scope, work)?;
                witness = match cyclic_components(&scope, components, work)?
                    .into_values()
                    .next()
                {
                    Some(component) => cycle_witness(&scope, &component, work)?,
                    None => None,
                };
            }
            scopes.insert(first, scope);
        }

        // Each scope is now acyclic. A restored coupling creates a cycle
        // precisely when its target already reaches its source. Searching the
        // entire original scope also covers paths across newly split SCCs.
        let mut retained = BTreeMap::new();
        for (edge, first) in selection.into_iter().rev() {
            work.step()?;
            let (from, to, kind) = self.coupled_cte_branches[&edge].coupling(edge);
            let scope = scopes.get_mut(&first).expect("selected initial component");
            add_dependency(scope, from, to, kind);
            if let Some(witness) = cycle_starting_with(scope, None, from, to, work)? {
                remove_dependency(scope, from, to, kind);
                retained.insert(
                    edge,
                    BoundedDetail::truncating_display(format_args!("{witness:?}")),
                );
            }
        }
        for &edge in retained.keys() {
            work.step()?;
            let branch = self
                .coupled_cte_branches
                .remove(&edge)
                .expect("selected CTE edge");
            let (from, to, kind) = branch.coupling(edge);
            remove_dependency(&mut self.dependencies, from, to, kind);
        }
        work.flush()?;
        Ok(CteWaitResolution {
            filter_downgrades,
            retained,
            remaining_cycle: None,
        })
    }

    fn cte_wait_candidates(
        &self,
        witness: &CycleWitness,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Vec<CteWaitCandidate>, WaitGraphError> {
        let nodes = &witness.nodes[..witness.edges.len()];
        let mut best = CteWaitPriority::Propagated;
        let mut candidates = BTreeMap::new();
        for (index, kinds) in witness.edges.iter().enumerate() {
            work.step()?;
            for kind in kinds {
                work.step()?;
                let WaitEdgeKind::CteProducerBackpressure(edge) = kind else {
                    continue;
                };
                let Some(&CteWaitBranch { producer, receiver }) =
                    self.coupled_cte_branches.get(edge)
                else {
                    continue;
                };
                let receiver_step = (index + 2) % nodes.len();
                let priority = if nodes[receiver_step] == WaitNode::Backpressure(receiver)
                    && witness.edges[(index + 1) % nodes.len()]
                        .contains(&WaitEdgeKind::ExchangeBackpressure(*edge))
                    && matches!(nodes[(index + 3) % nodes.len()], WaitNode::Input { .. })
                    && witness.edges[receiver_step].contains(&WaitEdgeKind::Backpressure)
                {
                    CteWaitPriority::GatedInput
                } else {
                    CteWaitPriority::Propagated
                };
                best = best.max(priority);
                candidates.insert(
                    *edge,
                    CteWaitCandidate {
                        edge: *edge,
                        producer,
                        receiver,
                        priority,
                    },
                );
            }
        }
        let mut highest = Vec::new();
        for candidate in candidates.into_values() {
            work.step()?;
            if candidate.priority == best {
                highest.push(candidate);
            }
        }
        Ok(highest)
    }

    fn resolve_filter_waits(
        &mut self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(Box<[FilterConsumerRef]>, Components), WaitGraphError> {
        work.flush()?;
        let mut remaining = components(&self.dependencies, work)?;
        let mut component_by_node = BTreeMap::new();
        for (ordinal, component) in remaining.iter().enumerate() {
            for node in component {
                work.step()?;
                component_by_node.insert(*node, ordinal);
            }
        }
        let mut downgrades = BTreeSet::new();
        for (from, destinations) in &self.dependencies {
            for (to, kinds) in destinations {
                work.step()?;
                if component_by_node[from] == component_by_node[to] {
                    for kind in kinds {
                        work.step()?;
                        if let WaitEdgeKind::FilterWait(consumer) = kind
                            && !self.non_downgradable.contains(consumer)
                        {
                            downgrades.insert(*consumer);
                        }
                    }
                }
            }
        }
        if !downgrades.is_empty() {
            for destinations in self.dependencies.values_mut() {
                for (target, mut kinds) in std::mem::take(destinations) {
                    work.step()?;
                    kinds.retain(|kind| {
                        !matches!(kind, WaitEdgeKind::FilterWait(consumer) if downgrades.contains(consumer))
                    });
                    if !kinds.is_empty() {
                        destinations.insert(target, kinds);
                    }
                }
            }
            remaining = components(&self.dependencies, work)?;
        }
        // Required waits can share a component with optional ones. Judge their
        // cycles only after fixing the optional activation decisions.
        for component in &remaining {
            for node in component {
                for (target, kinds) in &self.dependencies[node] {
                    work.step()?;
                    if component.contains(target) {
                        for kind in kinds {
                            work.step()?;
                            if let WaitEdgeKind::FilterWait(consumer) = kind {
                                return Err(WaitGraphError::UnresolvableFilterConsumer(*consumer));
                            }
                        }
                    }
                }
            }
        }
        Ok((
            downgrades
                .into_iter()
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            remaining,
        ))
    }

    /// Add one filter's optional split feedback waits to an already validated
    /// frozen graph. Every wait in the group is retained or rolled back together.
    pub fn try_add_split_feedback_waits_observed(
        &mut self,
        filter: RuntimeFilterId,
        scans: impl IntoIterator<Item = OperatorRef>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<CycleWitness>, WaitGraphError> {
        let target = WaitNode::Filter(filter);
        if !self.dependencies.contains_key(&target) {
            return Err(WaitGraphError::MissingFilter(filter));
        }
        let mut sources = BTreeSet::new();
        for scan in scans {
            work.step()?;
            let source = WaitNode::Backpressure(scan);
            if !self.dependencies.contains_key(&source) {
                return Err(WaitGraphError::MissingNode(scan));
            }
            if !self.dependencies[&source]
                .get(&target)
                .is_some_and(|kinds| kinds.contains(&WaitEdgeKind::SplitFeedbackWait))
            {
                sources.insert(source);
            }
        }
        if sources.is_empty() {
            return Ok(None);
        }
        for &source in &sources {
            self.add_edge(source, target, WaitEdgeKind::SplitFeedbackWait);
        }

        let result = (|| {
            for component in components(&self.dependencies, work)? {
                if component.contains(&target) {
                    let witness = cycle_witness(&self.dependencies, &component, work)?;
                    work.flush()?;
                    return Ok(witness);
                }
            }
            work.flush()?;
            Ok(None)
        })();
        if !matches!(&result, Ok(None)) {
            for source in sources {
                remove_dependency(
                    &mut self.dependencies,
                    source,
                    target,
                    WaitEdgeKind::SplitFeedbackWait,
                );
            }
        }
        result
    }

    /// Inspect the actual frozen waits without applying planning policy.
    /// This uses the same dependency and SCC author as planning without
    /// removing edges or changing any stored activation or delivery mode.
    pub(crate) fn active_cycles_observed(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<ActiveWaitCycles, WaitGraphError> {
        work.flush()?;
        let mut cycles = ActiveWaitCycles::default();
        for component in components(&self.dependencies, work)? {
            if !component_is_cyclic(&self.dependencies, &component) {
                continue;
            }
            let mut filter_wait = false;
            for from in &component {
                for (to, kinds) in &self.dependencies[from] {
                    work.step()?;
                    if component.contains(to)
                        && kinds
                            .iter()
                            .any(|kind| matches!(kind, WaitEdgeKind::FilterWait(_)))
                    {
                        filter_wait = true;
                    }
                }
            }
            if filter_wait {
                cycles.filter = true;
            } else {
                cycles.data = true;
            }
        }
        work.flush()?;
        Ok(cycles)
    }
}

fn add_dependency(
    dependencies: &mut Dependencies,
    from: WaitNode,
    to: WaitNode,
    kind: WaitEdgeKind,
) {
    dependencies.entry(to).or_default();
    dependencies
        .entry(from)
        .or_default()
        .entry(to)
        .or_default()
        .insert(kind);
}

fn remove_dependency(
    dependencies: &mut Dependencies,
    from: WaitNode,
    to: WaitNode,
    kind: WaitEdgeKind,
) {
    let destinations = dependencies
        .get_mut(&from)
        .expect("dependency source was installed");
    let kinds = destinations
        .get_mut(&to)
        .expect("dependency target was installed");
    assert!(kinds.remove(&kind), "exact dependency was installed");
    if kinds.is_empty() {
        destinations.remove(&to);
    }
}

type Components = Vec<BTreeSet<WaitNode>>;

fn component_is_cyclic(dependencies: &Dependencies, component: &BTreeSet<WaitNode>) -> bool {
    component.len() > 1
        || component
            .first()
            .is_some_and(|node| dependencies[node].contains_key(node))
}

fn cyclic_components(
    dependencies: &Dependencies,
    components: Components,
    work: &mut CompileCheckpoints<'_>,
) -> Result<BTreeMap<WaitNode, BTreeSet<WaitNode>>, WaitGraphError> {
    let mut ordered = BTreeMap::new();
    for component in components {
        work.step()?;
        if component_is_cyclic(dependencies, &component) {
            ordered.insert(
                *component.first().expect("cyclic component is nonempty"),
                component,
            );
        }
    }
    Ok(ordered)
}

fn induced_dependencies(
    dependencies: &Dependencies,
    members: &BTreeSet<WaitNode>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Dependencies, WaitGraphError> {
    let mut local = Dependencies::new();
    for from in members {
        work.step()?;
        let mut outgoing = BTreeMap::new();
        for (to, kinds) in &dependencies[from] {
            work.step()?;
            if members.contains(to) {
                outgoing.insert(*to, kinds.clone());
            }
        }
        local.insert(*from, outgoing);
    }
    // A path may leave an SCC, but it cannot return. Dropping boundary edges
    // keeps each intermediate and reverse pass inside this initial SCC.
    Ok(local)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SccVisit {
    Unvisited,
    Visited,
    Assigned,
}

struct SccVertex {
    node: WaitNode,
    predecessor_start: usize,
    visit: SccVisit,
}

struct SccIndex {
    vertices: Vec<SccVertex>,
    predecessors: Vec<usize>,
}

impl SccIndex {
    fn new(
        dependencies: &Dependencies,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, WaitGraphError> {
        let mut vertices = reserve_wait_buffer(dependencies.len(), work)?;
        for &node in dependencies.keys() {
            work.step()?;
            vertices.push(SccVertex {
                node,
                predecessor_start: 0,
                visit: SccVisit::Unvisited,
            });
        }
        let mut index = Self {
            vertices,
            predecessors: Vec::new(),
        };
        for outgoing in dependencies.values() {
            work.step()?;
            for target in outgoing.keys() {
                work.step()?;
                let position = index.position(target);
                index.vertices[position].predecessor_start += 1;
            }
        }
        let mut count = 0_usize;
        for vertex in &mut index.vertices {
            work.step()?;
            count = count
                .checked_add(vertex.predecessor_start)
                .ok_or(CompileControlError::ResourceExhausted)?;
            vertex.predecessor_start = count;
        }
        index.predecessors = reserve_wait_buffer(count, work)?;
        for _ in 0..count {
            work.step()?;
            index.predecessors.push(0);
        }
        for (from, outgoing) in dependencies.values().enumerate() {
            work.step()?;
            for target in outgoing.keys() {
                work.step()?;
                let position = index.position(target);
                let start = &mut index.vertices[position].predecessor_start;
                // Each source is visited in node order. Fill from the end
                // to recover the original descending predecessor push order.
                *start -= 1;
                index.predecessors[*start] = from;
            }
        }
        Ok(index)
    }

    fn position(&self, node: &WaitNode) -> usize {
        // Both dependency builders install a vertex for every target.
        self.vertices
            .binary_search_by_key(node, |vertex| vertex.node)
            .expect("dependency target has a vertex")
    }

    fn predecessors(&self, position: usize) -> &[usize] {
        let first = self.vertices[position].predecessor_start;
        let end = self
            .vertices
            .get(position + 1)
            .map_or(self.predecessors.len(), |next| next.predecessor_start);
        &self.predecessors[first..end]
    }
}

/// Iterative Kosaraju traversal keeps physical-plan depth off the Rust stack.
fn components(
    dependencies: &Dependencies,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Components, WaitGraphError> {
    let mut index = SccIndex::new(dependencies, work)?;
    let mut finish_order = reserve_wait_buffer(index.vertices.len(), work)?;
    let mut stack = Vec::new();
    for start in 0..index.vertices.len() {
        work.step()?;
        if index.vertices[start].visit != SccVisit::Unvisited {
            continue;
        }
        push_component_item(&mut stack, (start, false), work)?;
        while let Some((position, exiting)) = stack.pop() {
            work.step()?;
            if exiting {
                finish_order.push(position);
                continue;
            }
            let vertex = &mut index.vertices[position];
            if vertex.visit != SccVisit::Unvisited {
                continue;
            }
            vertex.visit = SccVisit::Visited;
            push_component_item(&mut stack, (position, true), work)?;
            for dependency in dependencies[&vertex.node].keys().rev() {
                work.step()?;
                push_component_item(&mut stack, (index.position(dependency), false), work)?;
            }
        }
    }
    drop(stack);
    let mut components = Vec::new();
    let mut stack = Vec::new();
    while let Some(start) = finish_order.pop() {
        work.step()?;
        if index.vertices[start].visit == SccVisit::Assigned {
            continue;
        }
        let mut component = BTreeSet::new();
        push_component_item(&mut stack, start, work)?;
        while let Some(position) = stack.pop() {
            work.step()?;
            let vertex = &mut index.vertices[position];
            if vertex.visit == SccVisit::Assigned {
                continue;
            }
            vertex.visit = SccVisit::Assigned;
            component.insert(vertex.node);
            for &dependency in index.predecessors(position) {
                work.step()?;
                push_component_item(&mut stack, dependency, work)?;
            }
        }
        push_component_item(&mut components, component, work)?;
    }
    Ok(components)
}

fn reserve_wait_buffer<T>(
    count: usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<T>, WaitGraphError> {
    let mut items = Vec::new();
    if count != 0 {
        work.flush()?;
        reserve_exit::<WaitGraphError>(items.try_reserve_exact(count), work)?;
    }
    Ok(items)
}

fn push_component_item<T>(
    items: &mut Vec<T>,
    item: T,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), WaitGraphError> {
    if items.len() == items.capacity() {
        work.flush()?;
        reserve_exit::<WaitGraphError>(items.try_reserve(1), work)?;
    }
    items.push(item);
    Ok(())
}

fn cycle_witness(
    dependencies: &Dependencies,
    component: &BTreeSet<WaitNode>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<CycleWitness>, WaitGraphError> {
    work.step()?;
    let Some(&start) = component.first() else {
        return Ok(None);
    };
    for &next in dependencies[&start].keys() {
        work.step()?;
        if component.contains(&next) {
            return cycle_starting_with(dependencies, Some(component), start, next, work);
        }
    }
    Ok(None)
}

fn cycle_starting_with(
    dependencies: &Dependencies,
    scope: Option<&BTreeSet<WaitNode>>,
    start: WaitNode,
    next: WaitNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<CycleWitness>, WaitGraphError> {
    // A predecessor entry is also the original BFS discovery mark. The
    // initial node points to itself and terminates path reconstruction.
    let mut previous = BTreeMap::from([(next, next)]);
    let mut pending = VecDeque::new();
    push_witness_node(&mut pending, next, work)?;
    while let Some(node) = pending.pop_front() {
        work.step()?;
        if node == start {
            return witness_from_predecessors(dependencies, &previous, start, next, work).map(Some);
        }
        for destination in dependencies[&node].keys() {
            work.step()?;
            if scope.is_none_or(|members| members.contains(destination))
                && let Entry::Vacant(predecessor) = previous.entry(*destination)
            {
                predecessor.insert(node);
                push_witness_node(&mut pending, *destination, work)?;
            }
        }
    }
    Ok(None)
}

fn push_witness_node(
    pending: &mut VecDeque<WaitNode>,
    node: WaitNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), WaitGraphError> {
    if pending.len() == pending.capacity() {
        work.flush()?;
        reserve_exit::<WaitGraphError>(pending.try_reserve(1), work)?;
    }
    pending.push_back(node);
    Ok(())
}

fn witness_from_predecessors(
    dependencies: &Dependencies,
    previous: &BTreeMap<WaitNode, WaitNode>,
    start: WaitNode,
    next: WaitNode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<CycleWitness, WaitGraphError> {
    let mut length = 2_usize; // initial edge and repeated start vertex
    let mut current = start;
    while current != next {
        work.step()?;
        current = previous[&current];
        length = length
            .checked_add(1)
            .ok_or(CompileControlError::ResourceExhausted)?;
    }

    let mut nodes = reserve_wait_buffer(length, work)?;
    nodes.push(start);
    current = start;
    while current != next {
        work.step()?;
        current = previous[&current];
        nodes.push(current);
    }
    nodes.push(start);
    for first in 0..length / 2 {
        work.step()?;
        nodes.swap(first, length - first - 1);
    }

    let mut edges = reserve_wait_buffer(length - 1, work)?;
    for pair in nodes.windows(2) {
        work.step()?;
        let mut reasons = BTreeSet::new();
        for &reason in &dependencies[&pair[0]][&pair[1]] {
            work.step()?;
            reasons.insert(reason);
        }
        edges.push(reasons);
    }
    work.flush()?;
    Ok(CycleWitness {
        nodes: nodes.into_boxed_slice(),
        edges: edges.into_boxed_slice(),
    })
}

struct PlanView<'a> {
    fragments: &'a BTreeMap<FragmentId, Fragment>,
    edges: &'a BTreeMap<EdgeId, Edge>,
}

impl PlanView<'_> {
    fn node(&self, operator: OperatorRef) -> Result<&PhysicalNode, WaitGraphError> {
        self.fragments
            .get(&operator.fragment)
            .and_then(|fragment| fragment.nodes().get(&operator.node))
            .ok_or(WaitGraphError::MissingNode(operator))
    }

    fn input(&self, operator: OperatorRef, ordinal: usize) -> Result<OperatorRef, WaitGraphError> {
        let node = self.node(operator)?;
        let input = node
            .inputs
            .get(ordinal)
            .ok_or(WaitGraphError::InvalidInput { operator, ordinal })?;
        Ok(OperatorRef {
            fragment: operator.fragment,
            node: *input,
        })
    }

    fn exchange_input(
        &self,
        node: &PhysicalNode,
    ) -> Result<Option<(OperatorRef, &Edge)>, WaitGraphError> {
        let NodeKind::ExchangeSource { edge, .. } = &node.kind else {
            return Ok(None);
        };
        let edge = self
            .edges
            .get(edge)
            .ok_or(WaitGraphError::MissingEdge(*edge))?;
        let source = self
            .fragments
            .get(&edge.source.fragment)
            .ok_or(WaitGraphError::MissingFragment(edge.source.fragment))?;
        if let FragmentOutputPort::Summary(kind) = edge.source.port
            && !source
                .summaries()
                .iter()
                .any(|summary| summary.edge == edge.id && summary.kind() == kind)
        {
            return Err(WaitGraphError::InvalidSummaryOutput(edge.id));
        }
        Ok(Some((
            OperatorRef {
                fragment: source.id(),
                node: source.root(),
            },
            edge,
        )))
    }
}

#[cfg(test)]
struct TestCompileControl;
#[cfg(test)]
impl novarocks_type_contract::PureCompileControl for TestCompileControl {
    fn checkpoint(
        &self,
        _phase: novarocks_type_contract::CompilePhase,
        _work: u32,
    ) -> Result<(), CompileControlError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
