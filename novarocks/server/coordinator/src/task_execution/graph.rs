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

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

use crate::query_execution::artifact::FragmentId;
use crate::query_execution::artifact::PlacementAssignment;
use crate::rpc::fragment_encoder::frozen::{FragmentArtifact, StaticSinkTarget};
use novarocks_attempt::start::{FrozenExchangeEdge, FrozenTask, FrozenTaskGraph, PayloadRef};
use novarocks_execution::exec::fragment::program::FragmentNodeId;
use novarocks_execution::exec::fragment::sink::DataStreamPartitionType;
use novarocks_execution::task_execution::{
    ExchangeEdgeId, ParticipationRef, PlanNodeId, TaskIdentity,
};
use novarocks_task_codec::TransportBudget;
use novarocks_types::UniqueId;
use novarocks_types::identity::{QueryExecutionId, StageId, TaskId};

use super::creation::{
    AttemptTopology, EdgeDestination, EdgeProducer, PricedTaskCreation, SharedEdge,
    TaskCreationFacts, TaskCreationSeed, TaskTopologyView,
};
use super::error::{CapacityBound, TaskExecutionError};
use crate::query_execution::artifact::{BoundManifestPartitionKind, TaskManifestBinding};

/// What one fragment instance is created from.
///
/// The frozen fragment is shared by every instance of its fragment; only the
/// assignment is this instance's own.
#[derive(Debug)]
pub struct TaskPlanFacts {
    pub(crate) fragment: Arc<FragmentArtifact>,
    pub(crate) assignment: PlacementAssignment,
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
) -> Result<Arc<[ExchangeEdgeId]>, TaskExecutionError> {
    if targets.len() != outbound.len() {
        return Err(TaskExecutionError::Schedule(
            "static sink count differs from the task's outbound edge count".to_owned(),
        ));
    }
    let mut used = BTreeSet::new();
    let mut sink_edges = Vec::with_capacity(targets.len());
    for target in targets {
        let fragment_id = target.target_fragment_id();
        let node_id = target.target_exchange_node_id();
        let target_stage = stage_of_fragment.get(&fragment_id).ok_or_else(|| {
            TaskExecutionError::Schedule(format!(
                "static sink targets absent fragment {fragment_id}"
            ))
        })?;
        let matching = outbound
            .iter()
            .filter(|edge| {
                edge.destination_node_id().get() == node_id
                    && edge.consumer_stage() == *target_stage
            })
            .collect::<Vec<_>>();
        let [edge] = matching.as_slice() else {
            return Err(TaskExecutionError::Schedule(format!(
                "static sink target fragment {fragment_id} node {node_id} does not identify exactly one task edge"
            )));
        };
        let physical_id = target.edge().get();
        let expected = ExchangeEdgeId::from_physical_ordinal(physical_id).ok_or_else(|| {
            TaskExecutionError::Schedule(format!(
                "physical edge {physical_id} does not fit the exchange edge space"
            ))
        })?;
        if edge.edge_id() != expected {
            return Err(TaskExecutionError::Schedule(format!(
                "static sink physical edge {physical_id} expects task edge {expected}, found {}",
                edge.edge_id()
            )));
        }
        if target.delivery() != edge.delivery() {
            return Err(TaskExecutionError::Schedule(
                "static sink delivery differs from its frozen task edge".to_owned(),
            ));
        }
        if !used.insert(edge.edge_id()) {
            return Err(TaskExecutionError::Schedule(format!(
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
        sink_edges.push(edge.edge_id());
    }
    Ok(sink_edges.into())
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
    #[cfg(test)]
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
    ) -> Result<TaskPlanFacts, TaskExecutionError>;
}

/// Immutable per-task facts, ids only.
///
/// The descriptor is deliberately absent: it is moved into the owning
/// `RemoteTask` exactly once, and everything that only needs an address reads
/// this instead of holding a second copy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskNode {
    identity: TaskIdentity,
    participation: ParticipationRef,
    fragment_id: FragmentId,
    #[cfg(test)]
    instance_index: usize,
    task_key: UniqueId,
    split_plan_nodes: Vec<PlanNodeId>,
    catalog_handles: Arc<[novarocks_spi::connector::CatalogHandle]>,
}

impl TaskNode {
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    #[cfg(test)]
    pub const fn participation(&self) -> ParticipationRef {
        self.participation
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

    #[cfg(test)]
    pub const fn instance_index(&self) -> usize {
        self.instance_index
    }

    /// The execution kernel's key for this task, taken from the frozen
    /// schedule rather than derived again.
    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }

    /// The plan nodes of this task that accept split assignments.
    #[cfg(test)]
    pub fn split_plan_nodes(&self) -> &[PlanNodeId] {
        &self.split_plan_nodes
    }
}

/// One stage: the complete, frozen task set of one fragment.
#[cfg(test)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StageNode {
    stage: novarocks_execution_contract::StageRef,
    #[cfg(test)]
    fragment_id: FragmentId,
    #[cfg(test)]
    tasks: Vec<TaskId>,
}

#[cfg(test)]
impl StageNode {
    pub const fn stage_id(&self) -> StageId {
        self.stage.stage_id()
    }

    #[cfg(test)]
    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    #[cfg(test)]
    pub fn tasks(&self) -> &[TaskId] {
        &self.tasks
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
    delivery: novarocks_execution_contract::ExchangeDeliveryRequirement,
    producers: Vec<TaskIdentity>,
    destinations: Vec<TaskIdentity>,
}

impl EdgeNode {
    pub const fn edge_id(&self) -> ExchangeEdgeId {
        self.edge_id
    }

    #[cfg(test)]
    pub const fn producer_stage(&self) -> StageId {
        self.producer_stage
    }

    pub const fn consumer_stage(&self) -> StageId {
        self.consumer_stage
    }

    pub const fn destination_node_id(&self) -> FragmentNodeId {
        self.destination_node_id
    }

    pub const fn delivery(&self) -> novarocks_execution_contract::ExchangeDeliveryRequirement {
        self.delivery
    }

    #[cfg(test)]
    pub fn producers(&self) -> &[TaskIdentity] {
        &self.producers
    }

    /// Every destination whose creation must be acknowledged before this edge
    /// may be opened.
    #[cfg(test)]
    pub fn destinations(&self) -> &[TaskIdentity] {
        &self.destinations
    }
}

/// The complete stage and task graph of one query execution attempt.
#[derive(Debug)]
pub struct TaskGraph {
    execution_id: QueryExecutionId,
    root_task: TaskId,
    tasks: BTreeMap<TaskId, TaskNode>,
    stage_order: Box<[StageId]>,
    #[cfg(test)]
    stages: BTreeMap<StageId, StageNode>,
    edges: BTreeMap<ExchangeEdgeId, EdgeNode>,
    participations: BTreeSet<ParticipationRef>,
    seeds: BTreeMap<TaskId, TaskCreationSeed>,
}

impl TaskGraph {
    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    #[cfg(test)]
    pub const fn root_task(&self) -> TaskId {
        self.root_task
    }

    pub fn root_identity(&self) -> TaskIdentity {
        self.tasks
            .get(&self.root_task)
            .expect("a validated graph contains its root task")
            .identity()
    }

    #[cfg(test)]
    pub fn task(&self, task_id: TaskId) -> Option<&TaskNode> {
        self.tasks.get(&task_id)
    }

    pub fn tasks(&self) -> impl ExactSizeIterator<Item = &TaskNode> + '_ {
        self.tasks.values()
    }

    #[cfg(test)]
    pub fn stages(&self) -> impl ExactSizeIterator<Item = &StageNode> + '_ {
        self.stages.values()
    }

    #[cfg(test)]
    pub fn edges(&self) -> impl ExactSizeIterator<Item = &EdgeNode> + '_ {
        self.edges.values()
    }

    /// Read the exact frozen member and edge order for statement observation.
    pub(crate) fn statement_stages(
        &self,
    ) -> Vec<novarocks_query::query_control::StatementStagePlan> {
        use novarocks_query::query_control::StatementStagePlan;

        let mut stages = BTreeMap::<StageId, (Vec<TaskIdentity>, Vec<StageId>, bool)>::new();
        for task in self.tasks.values() {
            let (members, _, table_scan) = stages.entry(task.stage_id()).or_default();
            members.push(task.identity());
            *table_scan |= !task.split_plan_nodes.is_empty();
        }
        for edge in self.edges.values() {
            stages
                .get_mut(&edge.consumer_stage)
                .expect("the frozen edge names an existing destination stage")
                .1
                .push(edge.producer_stage);
        }
        self.stage_order
            .iter()
            .map(|&stage| {
                let (tasks, upstream, table_scan) = stages
                    .remove(&stage)
                    .expect("original manifest stage has frozen tasks");
                StatementStagePlan {
                    stage,
                    tasks: tasks.into_boxed_slice(),
                    upstream: upstream.into_boxed_slice(),
                    table_scan,
                }
            })
            .collect()
    }

    pub(crate) fn statement_detail_plan(
        &self,
        nodes: &crate::query_execution::attempt_plan_facts::StatementDetailNodes,
    ) -> Option<novarocks_query::query_control::StatementDetailPlan> {
        use novarocks_query::query_control::{
            StatementDetailEdge, StatementDetailPlan, StatementDetailStagePlan,
        };

        // The manifest has already validated that each stage has one original fragment.
        let stages = self
            .tasks
            .values()
            .map(|task| (task.stage_id(), task.fragment_id()))
            .collect::<BTreeMap<_, _>>();
        let stages = stages
            .into_iter()
            .map(|(stage, fragment)| {
                Some(StatementDetailStagePlan {
                    stage,
                    nodes: nodes.get(&fragment)?.clone(),
                })
            })
            .collect::<Option<Box<[_]>>>()?;
        let edges = self
            .edges
            .values()
            .map(|edge| {
                Some(StatementDetailEdge {
                    id: edge.edge_id,
                    source: edge.producer_stage,
                    target: edge.consumer_stage,
                    target_node: PlanNodeId::new(edge.destination_node_id.get()).ok()?,
                })
            })
            .collect::<Option<Box<[_]>>>()?;
        Some(StatementDetailPlan { stages, edges })
    }

    /// Every participation this attempt establishes: exactly one per backend
    /// process carrying at least one task.
    pub fn participations(&self) -> impl ExactSizeIterator<Item = &ParticipationRef> + '_ {
        self.participations.iter()
    }

    /// Takes the creation seeds out so each one is owned by exactly one task
    /// from here on.
    #[cfg(test)]
    pub(crate) fn into_seeds(mut self) -> (Self, BTreeMap<TaskId, TaskCreationSeed>) {
        let seeds = std::mem::take(&mut self.seeds);
        (self, seeds)
    }

    /// Move the exact manifest-derived creation seeds to the host payload
    /// store. Core receives only the topology and allocation-free quotes.
    pub(crate) fn into_attempt_graph(
        mut self,
        next_payload: &mut NonZeroU64,
    ) -> Result<(FrozenTaskGraph, BTreeMap<PayloadRef, PricedTaskCreation>), TaskExecutionError>
    {
        let root = self.root_identity();
        let mut next = *next_payload;
        let mut creations = BTreeMap::new();
        let mut tasks = BTreeMap::new();
        let mut stages = BTreeMap::<StageId, Vec<TaskIdentity>>::new();
        for (id, node) in self.tasks {
            let seed = self
                .seeds
                .remove(&id)
                .expect("original manifest creation seed");
            let resource = PayloadRef(next);
            next = next.checked_add(1).ok_or_else(|| {
                TaskExecutionError::Schedule("attempt payload identity space exhausted".into())
            })?;
            let (creation, original) = PricedTaskCreation::quote(seed, resource)?;
            creations.insert(resource, original);
            stages
                .entry(node.stage_id())
                .or_default()
                .push(node.identity);
            tasks.insert(
                id,
                FrozenTask {
                    identity: node.identity,
                    participation: node.participation,
                    task_key: node.task_key,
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
    #[cfg(test)]
    pub(crate) fn seed(&self, task_id: TaskId) -> Option<&TaskCreationSeed> {
        self.seeds.get(&task_id)
    }
}

/// Every task's place in the shared topology: the edges it produces on, in
/// edge order, and per consumed exchange node, every edge feeding it.
fn task_topology_views(
    tasks: &BTreeMap<TaskId, TaskNode>,
    edges: &BTreeMap<ExchangeEdgeId, EdgeNode>,
) -> Result<BTreeMap<TaskId, TaskTopologyView>, TaskExecutionError> {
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
            TaskTopologyView::check_cardinality(outbound.len(), inbound.len())?;
            Ok((task_id, TaskTopologyView::new(outbound, inbound)))
        })
        .collect()
}

/// Binds one task's facts into its creation seed.
///
fn bind_creation_seed(
    topology: &Arc<AttemptTopology>,
    views: &BTreeMap<TaskId, TaskTopologyView>,
    sink_edges: Arc<[ExchangeEdgeId]>,
    node: &TaskNode,
    facts: TaskPlanFacts,
) -> Result<TaskCreationSeed, TaskExecutionError> {
    let TaskPlanFacts {
        fragment,
        assignment,
    } = facts;
    if fragment.facts().fragment_id() != node.fragment_id {
        return Err(TaskExecutionError::Schedule(format!(
            "task {} of fragment {} was handed the frozen plan of fragment {}",
            node.identity,
            node.fragment_id,
            fragment.facts().fragment_id()
        )));
    }
    let view = views.get(&node.task_id()).cloned().ok_or_else(|| {
        TaskExecutionError::Schedule(format!("task {} has no view", node.identity))
    })?;
    Ok(TaskCreationSeed::new(
        Arc::clone(topology),
        view,
        fragment,
        sink_edges,
        TaskCreationFacts {
            identity: node.identity,
            participation: node.participation,
            task_key: node.task_key,
            pipeline_dop: assignment.pipeline_dop(),
            split_plan_nodes: node.split_plan_nodes.clone(),
            instance_ordinal: assignment.instance_ordinal(),
            initial_scan_ranges: assignment.into_initial_scan_ranges(),
        },
    )
    .with_catalog_handles(Arc::clone(&node.catalog_handles)))
}

/// Builds the Task protocol graph from the exact application-bound manifest.
///
/// This path mints no identity and consults no
/// scheduling plan. Every Task, participation, endpoint, edge id, and sender ordinal
/// is projected from the manifest that already joined the actor schedule to
/// its originating topology snapshot.
pub(crate) fn build_task_graph_from_manifest(
    manifest: &TaskManifestBinding,
    plans: &mut dyn TaskPlanSource,
    transport_budget: TransportBudget,
) -> Result<TaskGraph, TaskExecutionError> {
    let coordinator_process_id = manifest
        .participations()
        .first()
        .ok_or_else(|| {
            TaskExecutionError::Schedule("attempt manifest has no participation".to_owned())
        })?
        .participation()
        .coordinator_process_id();
    let mut endpoints_by_process = BTreeMap::new();
    let mut participations = BTreeSet::new();
    for participation in manifest.participations() {
        if participation.participation().query_execution_id() != manifest.execution()
            || participation.participation().coordinator_process_id() != coordinator_process_id
            || participation.participation().worker_process_id()
                != participation.backend().process_id()
        {
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest participation {} disagrees with its execution or backend binding",
                participation.participation()
            )));
        }
        if endpoints_by_process
            .insert(
                participation.backend().process_id(),
                participation.backend().endpoint().clone(),
            )
            .is_some()
        {
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest repeats backend process {}",
                participation.backend().process_id()
            )));
        }
        participations.insert(participation.participation());
    }

    let mut tasks = BTreeMap::<TaskId, TaskNode>::new();
    let mut tasks_by_identity = BTreeMap::<TaskIdentity, TaskId>::new();
    let mut stage_fragments = BTreeMap::<StageId, FragmentId>::new();
    let mut stage_order = Vec::new();
    let mut kernel_keys = BTreeMap::<UniqueId, TaskId>::new();
    let mut participation_task_counts = BTreeMap::<ParticipationRef, usize>::new();
    for task in manifest.tasks() {
        let identity = task.identity();
        if identity.query_execution_id() != manifest.execution()
            || identity.worker_process_id() != task.participation().worker_process_id()
            || !participations.contains(&task.participation())
        {
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest task {identity} disagrees with its execution or participation"
            )));
        }
        match stage_fragments.insert(identity.stage_id(), task.fragment_id()) {
            Some(fragment) if fragment != task.fragment_id() => {
                return Err(TaskExecutionError::Schedule(format!(
                    "attempt manifest stage {} names both fragments {fragment} and {}",
                    identity.stage_id(),
                    task.fragment_id()
                )));
            }
            None => stage_order.push(identity.stage_id()),
            Some(_) => {}
        }
        let count = participation_task_counts
            .entry(task.participation())
            .or_default();
        *count += 1;
        if *count > transport_budget.max_tasks_per_participation() {
            return Err(CapacityBound::TasksPerParticipation {
                limit: transport_budget.max_tasks_per_participation(),
            }
            .into());
        }
        if kernel_keys
            .insert(task.task_key(), identity.task_id())
            .is_some()
        {
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest repeats fragment instance {}",
                task.task_key()
            )));
        }
        let split_plan_nodes = task
            .scan_work()
            .iter()
            .map(|work| {
                PlanNodeId::new(work.scan().node_id())
                    .map_err(|error| TaskExecutionError::Schedule(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let node = TaskNode {
            identity,
            participation: task.participation(),
            fragment_id: task.fragment_id(),
            #[cfg(test)]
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
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest repeats task identity {identity}"
            )));
        }
    }
    let root_task = tasks_by_identity
        .get(&manifest.root())
        .copied()
        .ok_or_else(|| {
            TaskExecutionError::Schedule("attempt manifest root is absent".to_owned())
        })?;

    let mut edges = BTreeMap::<ExchangeEdgeId, EdgeNode>::new();
    let mut shared_edges = Vec::with_capacity(manifest.edges().len());
    for edge in manifest.edges() {
        let producer_stage = edge
            .producers()
            .first()
            .ok_or_else(|| {
                TaskExecutionError::Schedule("manifest edge has no producer".to_owned())
            })?
            .task()
            .stage_id();
        let consumer_stage = edge
            .destinations()
            .first()
            .ok_or_else(|| {
                TaskExecutionError::Schedule("manifest edge has no destination".to_owned())
            })?
            .stage_id();
        let node_id = FragmentNodeId::new(edge.target_exchange_node_id());
        let mut producers = Vec::with_capacity(edge.producers().len());
        for producer in edge.producers() {
            let producer_task = *tasks_by_identity.get(&producer.task()).ok_or_else(|| {
                TaskExecutionError::Schedule(format!(
                    "manifest edge {} names missing producer {}",
                    edge.edge_id(),
                    producer.task()
                ))
            })?;
            producers.push(EdgeProducer::new(
                producer.task(),
                tasks[&producer_task].task_key,
                producer.sender_ordinal(),
            ));
        }
        let mut destinations = Vec::with_capacity(edge.destinations().len());
        for destination in edge.destinations() {
            let task_id = *tasks_by_identity.get(destination).ok_or_else(|| {
                TaskExecutionError::Schedule(format!(
                    "manifest edge {} names missing destination {destination}",
                    edge.edge_id()
                ))
            })?;
            let endpoint = endpoints_by_process
                .get(&destination.worker_process_id())
                .ok_or_else(|| {
                    TaskExecutionError::Schedule(format!(
                        "manifest destination {destination} has no frozen endpoint"
                    ))
                })?;
            destinations.push(EdgeDestination::new(
                *destination,
                tasks[&task_id].task_key,
                endpoint.clone(),
            ));
        }
        shared_edges.push(SharedEdge::new(
            edge.edge_id(),
            node_id,
            manifest_partition_type(edge.partition_kind()),
            edge.delivery(),
            edge.sender_count(),
            producers,
            destinations,
        ));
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
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest repeats exchange edge {}",
                edge.edge_id()
            )));
        }
    }
    let views = task_topology_views(&tasks, &edges)?;
    let mut stage_of_fragment = BTreeMap::new();
    for (&stage_id, &fragment_id) in &stage_fragments {
        if stage_of_fragment.insert(fragment_id, stage_id).is_some() {
            return Err(TaskExecutionError::Schedule(format!(
                "attempt manifest repeats fragment {fragment_id} in multiple stages"
            )));
        }
    }
    let mut task_plans = BTreeMap::<TaskId, TaskPlanFacts>::new();
    let mut sink_bindings = BTreeMap::<StageId, Arc<[ExchangeEdgeId]>>::new();
    let mut shard_edges = BTreeSet::new();
    for task in manifest.tasks() {
        #[cfg(test)]
        let control_topology_targets = plans.control_topology_targets(task.fragment_id());
        let facts = plans.take_plan(task.fragment_id(), task.instance_index())?;
        let task_id = task.identity().task_id();
        if let std::collections::btree_map::Entry::Vacant(binding) =
            sink_bindings.entry(task.identity().stage_id())
        {
            let outbound = views[&task_id]
                .outbound()
                .iter()
                .map(|edge_id| &edges[edge_id])
                .collect::<Vec<_>>();
            let targets = facts.fragment.facts().sink_targets();
            #[cfg(test)]
            let targets = control_topology_targets.as_deref().unwrap_or(targets);
            binding.insert(bind_sink_edges(
                targets,
                &outbound,
                &stage_of_fragment,
                &mut shard_edges,
            )?);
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
                        TaskExecutionError::Schedule(format!(
                            "position-shard producer {producer} has no backend placement",
                        ))
                    })?;
                u32::try_from(task.assignment.pipeline_dop().get())
                    .ok()
                    .and_then(std::num::NonZeroU32::new)
                    .ok_or_else(|| {
                        TaskExecutionError::Schedule(format!(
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
        let seed = bind_creation_seed(
            &topology,
            &views,
            Arc::clone(&sink_bindings[&task.stage_id()]),
            task,
            facts,
        )?;
        seeds.insert(task_id, seed);
    }

    #[cfg(test)]
    let stages = stage_fragments
        .keys()
        .map(|&stage_id| {
            (
                stage_id,
                StageNode {
                    stage: novarocks_execution_contract::StageRef::new(
                        manifest.execution(),
                        stage_id,
                    ),
                    #[cfg(test)]
                    fragment_id: stage_fragments[&stage_id],
                    #[cfg(test)]
                    tasks: tasks
                        .iter()
                        .filter_map(|(&task_id, task)| {
                            (task.stage_id() == stage_id).then_some(task_id)
                        })
                        .collect(),
                },
            )
        })
        .collect();
    Ok(TaskGraph {
        execution_id: manifest.execution(),
        root_task,
        tasks,
        stage_order: stage_order.into_boxed_slice(),
        #[cfg(test)]
        stages,
        edges,
        participations,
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
