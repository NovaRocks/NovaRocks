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

//! Task protocol projection of the exact application-bound attempt manifest.
//!
//! Identities, placements, endpoints and sender ordinals come from the original
//! QA schedule and manifest binding. This projection creates only the Task
//! protocol values and creation seeds that retain those same frozen facts.

mod submissions;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
pub use submissions::SubmissionTaskPlans;

use crate::creation::{CreationServices, GraphError};
use crate::manifest::{BoundManifestPartitionKind, FragmentId, Manifest};
use novarocks_attempt::start::{FrozenExchangeEdge, FrozenTask, FrozenTaskGraph, PayloadRef};
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{
    DataStreamPartitionType, ExchangeEdgeId, FragmentNodeId, NodeExecutionRef, PlanNodeId,
    TaskIdentity,
};
use novarocks_execution_types::{QueryExecutionId, StageId, TaskId};
use novarocks_physical_plan::EdgeId;

use super::creation::{
    AttemptTopology, EdgeDestination, EdgeProducer, PricedTaskCreation, SharedEdge,
    TaskCreationFacts, TaskCreationSeed, TaskTopologyView,
};
/// One static sink branch, in the order the static plan declares it.
///
/// The execution kernel binds its n-th sink branch to the n-th edge a task's
/// assignment names, so this order is part of the contract and is read, not
/// reconstructed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StaticSinkTarget {
    pub edge: EdgeId,
    pub role: novarocks_physical_plan::OutputRole,
    pub target_fragment_id: FragmentId,
    pub target_exchange_node_id: i32,
    pub delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
}

impl StaticSinkTarget {
    #[cfg(any(test, feature = "test-support"))]
    pub const fn for_test(
        edge: EdgeId,
        target_fragment_id: FragmentId,
        target_exchange_node_id: i32,
        delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    ) -> Self {
        Self {
            edge,
            role: novarocks_physical_plan::OutputRole::Relational,
            target_fragment_id,
            target_exchange_node_id,
            delivery,
        }
    }

    pub const fn edge(self) -> EdgeId {
        self.edge
    }

    pub const fn role(self) -> novarocks_physical_plan::OutputRole {
        self.role
    }

    pub const fn delivery(self) -> novarocks_execution_types::ExchangeDeliveryRequirement {
        self.delivery
    }

    pub const fn target_fragment_id(self) -> FragmentId {
        self.target_fragment_id
    }

    pub const fn target_exchange_node_id(self) -> i32 {
        self.target_exchange_node_id
    }
}

/// The plan owner exposes only immutable facts and the bytes it froze with them.
pub trait FrozenFragment: std::fmt::Debug + Send + Sync {
    fn fragment_id(&self) -> FragmentId;
    fn content(&self) -> &novarocks_execution_types::FrozenBytes;
    fn sink_targets(&self) -> &[StaticSinkTarget];
}

/// What one fragment instance is created from.
///
/// The frozen fragment is shared by every instance of its fragment; only the
/// assignment is this instance's own.
#[derive(Debug)]
pub struct TaskPlanFacts {
    pub fragment: Arc<dyn FrozenFragment>,
    pub width: novarocks_execution_types::descriptor::TaskWidth,
}

/// Binds each static sink branch of one producer fragment to the logical edge
/// the task graph minted for it.
///
/// The branches are read from the frozen fragment's typed facts in declared
/// order; the edges are the producer stage's own. Every task of the fragment
/// produces on the same logical edges, so one binding serves all of them.
fn bind_sink_edges(
    targets: &[StaticSinkTarget],
    outbound: &[&EdgeNode],
    stage_of_fragment: &BTreeMap<FragmentId, StageId>,
    shard_edges: &mut BTreeSet<ExchangeEdgeId>,
) -> Result<(), GraphError> {
    if targets.len() != outbound.len() {
        return Err(GraphError::Schedule(
            "static sink count differs from the task's outbound edge count".to_owned(),
        ));
    }
    let mut used = BTreeSet::new();
    for target in targets {
        let fragment_id = target.target_fragment_id();
        let node_id = target.target_exchange_node_id();
        let target_stage = stage_of_fragment.get(&fragment_id).ok_or_else(|| {
            GraphError::Schedule(format!("static sink targets absent fragment {fragment_id}"))
        })?;
        let physical_id = target.edge().get();
        let expected = ExchangeEdgeId::from_physical_ordinal(physical_id).ok_or_else(|| {
            GraphError::Schedule(format!(
                "physical edge {physical_id} does not fit the exchange edge space"
            ))
        })?;
        let edge = outbound
            .iter()
            .find(|edge| edge.edge_id() == expected)
            .ok_or_else(|| {
                GraphError::Schedule(format!(
                    "static sink physical edge {physical_id} expects missing task edge {expected}"
                ))
            })?;
        if edge.destination_node_id().get() != node_id || edge.consumer_stage() != *target_stage {
            return Err(GraphError::Schedule(format!(
                "static sink edge {expected} does not target fragment {fragment_id} node {node_id}"
            )));
        }
        if target.delivery() != edge.delivery() {
            return Err(GraphError::Schedule(
                "static sink delivery differs from its frozen task edge".to_owned(),
            ));
        }
        if !used.insert(edge.edge_id()) {
            return Err(GraphError::Schedule(format!(
                "task edge {} is bound to multiple static sinks",
                edge.edge_id()
            )));
        }
        if matches!(
            target.role(),
            novarocks_physical_plan::OutputRole::PositionShards { .. }
        ) {
            shard_edges.insert(edge.edge_id());
        }
    }
    Ok(())
}

/// Where a fragment instance's creation facts come from.
///
/// Keyed by instance, not merely by fragment. Every placement of a fragment
/// shares its frozen fragment, while its assignment carries that instance's
/// own ordinal, width and initial scan ranges. The graph binds sink branches
/// to edges only after it has minted the edges.
pub trait TaskPlanSource {
    /// Control-owner tests may supply neutral graph targets independently of
    /// an executable package. This hook never exists in production: real task
    /// creation always binds exactly the checked package's own sink facts.
    #[cfg(any(test, feature = "test-support"))]
    fn control_topology_targets(&self, _fragment_id: FragmentId) -> Option<Vec<StaticSinkTarget>> {
        None
    }

    /// Moves one instance's creation facts out of the source.
    ///
    /// Taken rather than borrowed: an instance's initial scan ranges are held
    /// by exactly one owner at a time, and after the graph binds them into a
    /// creation seed the source no longer has a copy.
    fn take_plan(
        &mut self,
        fragment_id: FragmentId,
        instance_index: usize,
    ) -> Result<TaskPlanFacts, GraphError>;
}

/// Immutable per-task facts, ids only.
///
/// The descriptor is deliberately absent: it is moved into the owning
/// `RemoteTask` exactly once, and everything that only needs an address reads
/// this instead of holding a second copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskNode {
    identity: TaskIdentity,
    node_execution: NodeExecutionRef,
    fragment_id: FragmentId,
    #[cfg(any(test, feature = "test-support"))]
    instance_index: usize,
    task_key: UniqueId,
    split_plan_nodes: Vec<PlanNodeId>,
    catalog_handles: Arc<[novarocks_connector_types::CatalogHandle]>,
}

impl TaskNode {
    pub fn split_plan_nodes(&self) -> &[PlanNodeId] {
        &self.split_plan_nodes
    }
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn task_id(&self) -> TaskId {
        self.identity.task_id()
    }

    pub const fn stage_id(&self) -> StageId {
        self.identity.stage_id()
    }

    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn instance_index(&self) -> usize {
        self.instance_index
    }

    /// The execution kernel's key for this task, taken from the frozen
    /// schedule rather than derived again.
    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }
}

/// One stage in the frozen fragment graph.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StageNode {
    stage: novarocks_execution_types::StageRef,
    #[cfg(any(test, feature = "test-support"))]
    fragment_id: FragmentId,
}

#[cfg(any(test, feature = "test-support"))]
impl StageNode {
    pub const fn stage_id(&self) -> StageId {
        self.stage.stage_id()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }
}

/// One frozen push exchange edge: the producers of one stage and the complete
/// destination set of one exchange node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgeNode {
    edge_id: ExchangeEdgeId,
    producer_stage: StageId,
    consumer_stage: StageId,
    destination_node_id: FragmentNodeId,
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    producers: Vec<TaskIdentity>,
    destinations: Vec<TaskIdentity>,
}

impl EdgeNode {
    pub const fn producer_stage(&self) -> StageId {
        self.producer_stage
    }
    pub const fn edge_id(&self) -> ExchangeEdgeId {
        self.edge_id
    }

    pub const fn consumer_stage(&self) -> StageId {
        self.consumer_stage
    }

    pub const fn destination_node_id(&self) -> FragmentNodeId {
        self.destination_node_id
    }

    pub const fn delivery(&self) -> novarocks_execution_types::ExchangeDeliveryRequirement {
        self.delivery
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn producers(&self) -> &[TaskIdentity] {
        &self.producers
    }

    /// Every destination whose creation must be acknowledged before this edge
    /// may be opened.
    #[cfg(any(test, feature = "test-support"))]
    pub fn destinations(&self) -> &[TaskIdentity] {
        &self.destinations
    }
}

pub type CreationPrices =
    BTreeMap<TaskId, (novarocks_attempt::start::OperationSize, PricedTaskCreation)>;

/// The complete stage and task graph of one query execution attempt.
#[derive(Debug)]
pub struct TaskGraph {
    execution_id: QueryExecutionId,
    root_task: TaskId,
    tasks: BTreeMap<TaskId, TaskNode>,
    stage_order: Box<[StageId]>,
    #[cfg(any(test, feature = "test-support"))]
    stages: BTreeMap<StageId, StageNode>,
    edges: BTreeMap<ExchangeEdgeId, EdgeNode>,
    node_executions: BTreeSet<NodeExecutionRef>,
    seeds: BTreeMap<TaskId, TaskCreationSeed>,
}

impl TaskGraph {
    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn root_task(&self) -> TaskId {
        self.root_task
    }

    pub fn root_identity(&self) -> TaskIdentity {
        self.tasks
            .get(&self.root_task)
            .expect("a validated graph contains its root task")
            .identity()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn task(&self, task_id: TaskId) -> Option<&TaskNode> {
        self.tasks.get(&task_id)
    }

    pub fn tasks(&self) -> impl ExactSizeIterator<Item = &TaskNode> + '_ {
        self.tasks.values()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn stages(&self) -> impl ExactSizeIterator<Item = &StageNode> + '_ {
        self.stages.values()
    }

    pub fn edges(&self) -> impl ExactSizeIterator<Item = &EdgeNode> + '_ {
        self.edges.values()
    }

    /// Read the exact frozen member and edge order for statement observation.
    pub fn stage_order(&self) -> &[StageId] {
        &self.stage_order
    }
    /// Every node execution this attempt establishes: exactly one per backend
    /// process carrying at least one task.
    pub fn node_executions(&self) -> impl ExactSizeIterator<Item = &NodeExecutionRef> + '_ {
        self.node_executions.iter()
    }

    /// Takes the creation seeds out so each one is owned by exactly one task
    /// from here on.
    #[cfg(any(test, feature = "test-support"))]
    pub fn into_seeds(mut self) -> (Self, BTreeMap<TaskId, TaskCreationSeed>) {
        let seeds = std::mem::take(&mut self.seeds);
        (self, seeds)
    }

    /// Traverse the shared exchange topology once per original seed on the
    /// dispatcher. The activation owner assigns payload ids only at installation.
    pub fn price_creations(
        &mut self,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<CreationPrices, GraphError> {
        std::mem::take(&mut self.seeds)
            .into_iter()
            .map(|(id, seed)| Ok((id, PricedTaskCreation::price(seed, wait)?)))
            .collect()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn into_attempt_graph(
        mut self,
        next_payload: &mut NonZeroU64,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<(FrozenTaskGraph, BTreeMap<PayloadRef, PricedTaskCreation>), GraphError> {
        let prices = self.price_creations(wait)?;
        self.bind_payloads(next_payload, prices)
    }

    pub fn bind_payloads(
        self,
        next_payload: &mut NonZeroU64,
        mut prices: CreationPrices,
    ) -> Result<(FrozenTaskGraph, BTreeMap<PayloadRef, PricedTaskCreation>), GraphError> {
        let root = self.root_identity();
        let mut next = *next_payload;
        let mut creations = BTreeMap::new();
        let mut tasks = BTreeMap::new();
        let mut stages = BTreeMap::<StageId, Vec<TaskIdentity>>::new();
        for (id, node) in self.tasks {
            let (size, original) = prices
                .remove(&id)
                .expect("original manifest creation price");
            let resource = PayloadRef(next);
            next = next.checked_add(1).ok_or_else(|| {
                GraphError::Schedule("attempt payload identity space exhausted".into())
            })?;
            let creation = novarocks_attempt::start::FrozenCreation { resource, size };
            creations.insert(resource, original);
            stages
                .entry(node.stage_id())
                .or_default()
                .push(node.identity);
            tasks.insert(
                id,
                FrozenTask {
                    identity: node.identity,
                    node_execution: node.node_execution,
                    fragment_id: node.fragment_id,
                    split_plan_nodes: node.split_plan_nodes.into_boxed_slice(),
                    creation,
                },
            );
        }
        let stages = stages
            .into_iter()
            .map(|(stage, tasks)| (stage, tasks.into_boxed_slice()))
            .collect();
        let edges = self
            .edges
            .into_iter()
            .map(|(id, edge)| {
                (
                    id,
                    FrozenExchangeEdge {
                        edge: edge.edge_id,
                        producer_stage: edge.producer_stage,
                        consumer_stage: edge.consumer_stage,
                        destination_node: edge.destination_node_id,
                        delivery: edge.delivery,
                        producers: edge.producers.into_boxed_slice(),
                        destinations: edge.destinations.into_boxed_slice(),
                    },
                )
            })
            .collect();
        *next_payload = next;
        Ok((
            FrozenTaskGraph {
                root,
                tasks,
                stages,
                edges,
            },
            creations,
        ))
    }

    /// The creation seed of one task, while the graph still owns it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn seed(&self, task_id: TaskId) -> Option<&TaskCreationSeed> {
        self.seeds.get(&task_id)
    }
}

/// Every task's place in the shared topology: the edges it produces on, in
/// edge order, and per consumed exchange node, every edge feeding it.
fn task_topology_views(
    tasks: &BTreeMap<TaskId, TaskNode>,
    edges: &BTreeMap<ExchangeEdgeId, EdgeNode>,
) -> BTreeMap<TaskId, TaskTopologyView> {
    let task_of_identity = tasks
        .iter()
        .map(|(&task_id, node)| (node.identity, task_id))
        .collect::<BTreeMap<_, _>>();
    let mut outbound = BTreeMap::<TaskId, Vec<ExchangeEdgeId>>::new();
    let mut inbound = BTreeMap::<TaskId, BTreeMap<FragmentNodeId, Vec<ExchangeEdgeId>>>::new();
    for edge in edges.values() {
        for producer in &edge.producers {
            outbound
                .entry(task_of_identity[producer])
                .or_default()
                .push(edge.edge_id);
        }
        for destination in &edge.destinations {
            inbound
                .entry(task_of_identity[destination])
                .or_default()
                .entry(edge.destination_node_id)
                .or_default()
                .push(edge.edge_id);
        }
    }
    tasks
        .keys()
        .map(|&task_id| {
            let outbound = outbound.remove(&task_id).unwrap_or_default();
            let inbound = inbound.remove(&task_id).unwrap_or_default();
            (task_id, TaskTopologyView::new(outbound, inbound))
        })
        .collect()
}

/// Binds one task's facts into its creation seed.
///
fn bind_creation_seed(
    topology: &Arc<AttemptTopology>,
    views: &BTreeMap<TaskId, TaskTopologyView>,
    node: &TaskNode,
    facts: TaskPlanFacts,
    creation: &'static CreationServices,
) -> Result<TaskCreationSeed, GraphError> {
    let TaskPlanFacts { fragment, width } = facts;
    if fragment.fragment_id() != node.fragment_id {
        return Err(GraphError::Schedule(format!(
            "task {} of fragment {} was handed the frozen plan of fragment {}",
            node.identity,
            node.fragment_id,
            fragment.fragment_id()
        )));
    }
    let view = views
        .get(&node.task_id())
        .cloned()
        .ok_or_else(|| GraphError::Schedule(format!("task {} has no view", node.identity)))?;
    Ok(TaskCreationSeed::new(
        Arc::clone(topology),
        view,
        fragment,
        TaskCreationFacts {
            identity: node.identity,
            node_execution: node.node_execution,
            width,
            split_plan_nodes: node.split_plan_nodes.clone(),
        },
        creation,
    ))
}

/// Builds the Task protocol graph from the exact application-bound manifest.
///
/// This path mints no identity and consults no
/// scheduling plan. Every Task, node execution, endpoint, edge id, and sender ordinal
/// is projected from the manifest that already joined the actor schedule to
/// its originating topology snapshot.
pub fn build_task_graph_from_manifest(
    manifest: Manifest<'_>,
    plans: &mut dyn TaskPlanSource,
    creation: &'static CreationServices,
) -> Result<TaskGraph, GraphError> {
    let coordinator_process_id = manifest
        .node_executions
        .first()
        .ok_or_else(|| GraphError::Schedule("attempt manifest has no node execution".to_owned()))?
        .node_execution()
        .coordinator_process_id();
    let mut endpoints_by_process = BTreeMap::new();
    let mut node_executions = BTreeSet::new();
    for node_execution in manifest.node_executions {
        if node_execution.node_execution().query_execution_id() != manifest.execution
            || node_execution.node_execution().coordinator_process_id() != coordinator_process_id
            || node_execution.node_execution().worker_process_id()
                != node_execution.backend().process_id()
        {
            return Err(GraphError::Schedule(format!(
                "attempt manifest node execution {} disagrees with its execution or backend binding",
                node_execution.node_execution()
            )));
        }
        if endpoints_by_process
            .insert(
                node_execution.backend().process_id(),
                node_execution.backend().endpoint().clone(),
            )
            .is_some()
        {
            return Err(GraphError::Schedule(format!(
                "attempt manifest repeats backend process {}",
                node_execution.backend().process_id()
            )));
        }
        node_executions.insert(node_execution.node_execution());
    }

    let mut tasks = BTreeMap::<TaskId, TaskNode>::new();
    let mut tasks_by_identity = BTreeMap::<TaskIdentity, TaskId>::new();
    let mut stage_fragments = BTreeMap::<StageId, FragmentId>::new();
    let mut stage_order = Vec::new();
    for task in manifest.tasks {
        let identity = task.identity();
        if identity.query_execution_id() != manifest.execution
            || identity.worker_process_id() != task.node_execution().worker_process_id()
            || !node_executions.contains(&task.node_execution())
        {
            return Err(GraphError::Schedule(format!(
                "attempt manifest task {identity} disagrees with its execution or node execution"
            )));
        }
        match stage_fragments.insert(identity.stage_id(), task.fragment_id()) {
            Some(fragment) if fragment != task.fragment_id() => {
                return Err(GraphError::Schedule(format!(
                    "attempt manifest stage {} names both fragments {fragment} and {}",
                    identity.stage_id(),
                    task.fragment_id()
                )));
            }
            None => stage_order.push(identity.stage_id()),
            Some(_) => {}
        }
        let split_plan_nodes = task
            .scans()
            .iter()
            .map(|work| {
                PlanNodeId::new(work.node_id())
                    .map_err(|error| GraphError::Schedule(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let node = TaskNode {
            identity,
            node_execution: task.node_execution(),
            fragment_id: task.fragment_id(),
            #[cfg(any(test, feature = "test-support"))]
            instance_index: task.instance_index(),
            task_key: task.task_key(),
            split_plan_nodes,
            catalog_handles: Arc::clone(task.catalog_handles()),
        };
        if tasks.insert(identity.task_id(), node).is_some()
            || tasks_by_identity
                .insert(identity, identity.task_id())
                .is_some()
        {
            return Err(GraphError::Schedule(format!(
                "attempt manifest repeats task identity {identity}"
            )));
        }
    }
    let root_task = tasks_by_identity
        .get(&manifest.root)
        .copied()
        .ok_or_else(|| GraphError::Schedule("attempt manifest root is absent".to_owned()))?;

    let mut edges = BTreeMap::<ExchangeEdgeId, EdgeNode>::new();
    let mut shared_edges = Vec::with_capacity(manifest.edges.len());
    for edge in manifest.edges {
        let producer_stage = edge
            .producers()
            .first()
            .ok_or_else(|| GraphError::Schedule("manifest edge has no producer".to_owned()))?
            .task()
            .stage_id();
        let consumer_stage = edge
            .destinations()
            .first()
            .ok_or_else(|| GraphError::Schedule("manifest edge has no destination".to_owned()))?
            .stage_id();
        let node_id = FragmentNodeId::new(edge.target_exchange_node_id());
        let mut producers = Vec::with_capacity(edge.producers().len());
        for producer in edge.producers() {
            tasks_by_identity.get(&producer.task()).ok_or_else(|| {
                GraphError::Schedule(format!(
                    "manifest edge {} names missing producer {}",
                    edge.edge_id(),
                    producer.task()
                ))
            })?;
            producers.push(EdgeProducer::new(
                producer.task(),
                producer.sender_ordinal(),
            ));
        }
        let mut destinations = Vec::with_capacity(edge.destinations().len());
        for destination in edge.destinations() {
            tasks_by_identity.get(destination).ok_or_else(|| {
                GraphError::Schedule(format!(
                    "manifest edge {} names missing destination {destination}",
                    edge.edge_id()
                ))
            })?;
            let endpoint = endpoints_by_process
                .get(&destination.worker_process_id())
                .ok_or_else(|| {
                    GraphError::Schedule(format!(
                        "manifest destination {destination} has no frozen endpoint"
                    ))
                })?;
            destinations.push(EdgeDestination::new(*destination, endpoint.clone()));
        }
        shared_edges.push(SharedEdge::new(
            edge.edge_id(),
            node_id,
            manifest_partition_type(edge.partition_kind()),
            edge.delivery(),
            edge.sender_count(),
            producers,
            destinations,
        )?);
        if edges
            .insert(
                edge.edge_id(),
                EdgeNode {
                    edge_id: edge.edge_id(),
                    producer_stage,
                    consumer_stage,
                    destination_node_id: node_id,
                    delivery: edge.delivery(),
                    producers: edge.producers().iter().map(|p| p.task()).collect(),
                    destinations: edge.destinations().to_vec(),
                },
            )
            .is_some()
        {
            return Err(GraphError::Schedule(format!(
                "attempt manifest repeats exchange edge {}",
                edge.edge_id()
            )));
        }
    }
    let views = task_topology_views(&tasks, &edges);
    let mut stage_of_fragment = BTreeMap::new();
    for (&stage_id, &fragment_id) in &stage_fragments {
        if stage_of_fragment.insert(fragment_id, stage_id).is_some() {
            return Err(GraphError::Schedule(format!(
                "attempt manifest repeats fragment {fragment_id} in multiple stages"
            )));
        }
    }
    let mut task_plans = BTreeMap::<TaskId, TaskPlanFacts>::new();
    let mut bound_stages = BTreeSet::new();
    let mut shard_edges = BTreeSet::new();
    for task in manifest.tasks {
        #[cfg(any(test, feature = "test-support"))]
        let control_topology_targets = plans.control_topology_targets(task.fragment_id());
        let facts = plans.take_plan(task.fragment_id(), task.instance_index())?;
        let task_id = task.identity().task_id();
        if bound_stages.insert(task.identity().stage_id()) {
            let outbound = views[&task_id]
                .outbound()
                .iter()
                .map(|edge_id| &edges[edge_id])
                .collect::<Vec<_>>();
            let targets = facts.fragment.sink_targets();
            #[cfg(any(test, feature = "test-support"))]
            let targets = control_topology_targets.as_deref().unwrap_or(targets);
            bind_sink_edges(targets, &outbound, &stage_of_fragment, &mut shard_edges)?;
        }
        task_plans.insert(task_id, facts);
    }
    for edge in &mut shared_edges {
        if shard_edges.contains(&edge.edge_id()) {
            edge.bind_position_shard_source_dops(|producer| {
                let task = tasks_by_identity
                    .get(&producer)
                    .and_then(|task_id| task_plans.get(task_id))
                    .ok_or_else(|| {
                        GraphError::Schedule(format!(
                            "position-shard producer {producer} has no backend placement",
                        ))
                    })?;
                let novarocks_execution_types::descriptor::TaskWidth::Bound(width) = task.width else {
                    return Err(GraphError::Schedule(format!(
                        "position-shard producer {producer} requires a bound width",
                    )));
                };
                u32::try_from(width.get())
                    .ok()
                    .and_then(std::num::NonZeroU32::new)
                    .ok_or_else(|| {
                        GraphError::Schedule(format!(
                            "position-shard producer {producer} DOP does not fit the backend roster",
                        ))
                    })
            })?;
        }
    }
    let topology = Arc::new(AttemptTopology::try_new(
        shared_edges,
        &views.values().collect::<Vec<_>>(),
    )?);

    let mut seeds = BTreeMap::new();
    for (task_id, facts) in task_plans {
        let task = &tasks[&task_id];
        let seed = bind_creation_seed(&topology, &views, task, facts, creation)?;
        seeds.insert(task_id, seed);
    }

    #[cfg(any(test, feature = "test-support"))]
    let stages = stage_fragments
        .keys()
        .map(|&stage_id| {
            (
                stage_id,
                StageNode {
                    stage: novarocks_execution_types::StageRef::new(manifest.execution, stage_id),
                    #[cfg(any(test, feature = "test-support"))]
                    fragment_id: stage_fragments[&stage_id],
                },
            )
        })
        .collect();
    Ok(TaskGraph {
        execution_id: manifest.execution,
        root_task,
        tasks,
        stage_order: stage_order.into_boxed_slice(),
        #[cfg(any(test, feature = "test-support"))]
        stages,
        edges,
        node_executions,
        seeds,
    })
}

const fn manifest_partition_type(kind: BoundManifestPartitionKind) -> DataStreamPartitionType {
    match kind {
        BoundManifestPartitionKind::Unpartitioned => DataStreamPartitionType::Unpartitioned,
        BoundManifestPartitionKind::Random => DataStreamPartitionType::Random,
        BoundManifestPartitionKind::Hash => DataStreamPartitionType::HashPartitioned,
    }
}
