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

//! One task's creation, from its move-only inputs to the two frozen carriers
//! its create request sends.
//!
//! The exchange membership of an attempt is held once, per logical edge, in
//! [`AttemptTopology`]; a task holds only the ids of the edges it produces on
//! and consumes from. A task's deployment -- the one place that
//! membership is spelled out per task -- does not exist until the task is
//! first admitted to a send queue. At that point its [`TaskCreationSeed`] is
//! consumed and encoded exactly once into [`FrozenCreationParts`], and every
//! later send of that create, including a resend after an unknown outcome,
//! clones the same two shared byte handles.
//!
//! The encoded length is learned earlier, once, because admission has to
//! price a request before it is allowed to exist. Nothing here compares or
//! digests a creation's content: the backend recognises a replay by the task
//! identity it names, and what keeps a replay's content unchanged is that
//! this owner can only ever hand out the parts it froze.
// Design: ADR-0158 (docs/adr/ADR-0158-task-creation-is-frozen-once-and-replayed-by-identity.md)

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::sync::Arc;

use crate::graph::FrozenFragment;
use novarocks_execution_types::{
    DataStreamPartitionType, DescriptorError, ExchangeDestination, ExchangeEdge, ExchangeEdgeId,
    ExchangeInbound, ExchangeSource, ExchangeTopology, FragmentNodeId, FrozenBytes,
    NodeExecutionRef, OperationEnvelope, PlanNodeId, RuntimeEndpoint, TaskDescriptor, TaskIdentity,
};
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GraphError {
    Schedule(String),
    Descriptor(DescriptorError),
}

impl From<DescriptorError> for GraphError {
    fn from(value: DescriptorError) -> Self {
        Self::Descriptor(value)
    }
}

impl std::fmt::Display for GraphError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Schedule(detail) => write!(
                f,
                "static schedule is not schedulable as a task graph: {detail}"
            ),
            Self::Descriptor(error) => write!(f, "task descriptor is not a legal value: {error}"),
        }
    }
}
impl std::error::Error for GraphError {}

impl GraphError {
    pub fn preparation_input(&self) -> novarocks_coordination_types::ExecutionFailureInput {
        use novarocks_attempt::{error::TaskExecutionError, failure::AttemptFailure};
        let error = match self {
            Self::Descriptor(error) => TaskExecutionError::Descriptor(error.clone()),
            Self::Schedule(detail) => TaskExecutionError::Schedule(detail.clone()),
        };
        novarocks_attempt::port_projection::project_failure(
            &AttemptFailure::TaskProtocol(Box::new(error)),
            &mut |_| None,
        )
        .expect("graph errors carry their own evidence")
        .input()
        .clone()
    }
}

/// Encoding and arithmetic use the same transport representation.
pub struct CreationCodec {
    pub deployment: fn(&TaskCreationSeed) -> Result<usize, GraphError>,
    pub create: fn(
        novarocks_execution_types::MaxWait,
        usize,
        usize,
    ) -> Result<novarocks_attempt::start::OperationSize, GraphError>,
    pub encode: fn(&TaskDescriptor) -> Vec<u8>,
}

/// The role supplies retention accounting separately from the stateless codec.
pub struct CreationServices {
    pub codec: CreationCodec,
    pub priced: fn(),
    pub retain: fn(Vec<u8>) -> FrozenBytes,
}

/// One producer of a shared exchange edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EdgeProducer {
    pub task: TaskIdentity,

    pub sender_ordinal: u32,
    pub position_shard_dop: Option<NonZeroU32>,
}

impl EdgeProducer {
    pub const fn new(task: TaskIdentity, sender_ordinal: u32) -> Self {
        Self {
            task,
            sender_ordinal,
            position_shard_dop: None,
        }
    }
}

/// One destination of a shared exchange edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgeDestination {
    pub task: TaskIdentity,

    pub endpoint: RuntimeEndpoint,
}

impl EdgeDestination {
    pub const fn new(task: TaskIdentity, endpoint: RuntimeEndpoint) -> Self {
        Self { task, endpoint }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn producer_lookups_for_test() -> usize {
    PRODUCER_ORDINAL_LOOKUPS.with(std::cell::Cell::get)
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static PRODUCER_ORDINAL_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One logical exchange edge of an attempt, with its complete membership
/// held once.
///
/// The sender count is the size of the target node's complete producer union,
/// which may span several edges; each producer's ordinal is its position in
/// that union. Every destination counts a producer at the same position, which
/// is why the ordinal belongs to the producer and never to a destination.
#[derive(Clone, Debug)]
pub struct SharedEdge {
    pub edge_id: ExchangeEdgeId,
    pub destination_node_id: FragmentNodeId,
    pub partitioning: DataStreamPartitionType,
    pub delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    pub sender_count: NonZeroU32,
    pub producers: Box<[EdgeProducer]>,
    producer_ordinals: HashMap<TaskIdentity, u32>,
    pub destinations: Box<[EdgeDestination]>,
}

impl SharedEdge {
    pub fn new(
        edge_id: ExchangeEdgeId,
        destination_node_id: FragmentNodeId,
        partitioning: DataStreamPartitionType,
        delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
        sender_count: NonZeroU32,
        producers: Vec<EdgeProducer>,
        destinations: Vec<EdgeDestination>,
    ) -> Result<Self, GraphError> {
        let mut producer_ordinals = HashMap::with_capacity(producers.len());
        for producer in &producers {
            if producer_ordinals
                .insert(producer.task, producer.sender_ordinal)
                .is_some()
            {
                return Err(GraphError::Schedule(format!(
                    "exchange edge {edge_id} repeats producer {}",
                    producer.task
                )));
            }
        }
        Ok(Self {
            edge_id,
            destination_node_id,
            partitioning,
            delivery,
            sender_count,
            producers: producers.into_boxed_slice(),
            producer_ordinals,
            destinations: destinations.into_boxed_slice(),
        })
    }

    pub const fn edge_id(&self) -> ExchangeEdgeId {
        self.edge_id
    }

    /// Fill the actual placement widths only for a checked shard edge.
    pub fn bind_position_shard_source_dops(
        &mut self,
        mut placement_dop: impl FnMut(TaskIdentity) -> Result<NonZeroU32, GraphError>,
    ) -> Result<(), GraphError> {
        for producer in &mut self.producers {
            producer.position_shard_dop = Some(placement_dop(producer.task)?);
        }
        Ok(())
    }

    pub fn producer_ordinal(&self, producer: TaskIdentity) -> Result<u32, GraphError> {
        #[cfg(any(test, feature = "test-support"))]
        PRODUCER_ORDINAL_LOOKUPS.with(|count| count.set(count.get() + 1));
        self.producer_ordinals
            .get(&producer)
            .copied()
            .ok_or_else(|| {
                GraphError::Schedule(format!(
                    "task {producer} is not a producer of exchange edge {}",
                    self.edge_id
                ))
            })
    }

    /// This edge as one of its producers freezes it.
    fn for_producer(&self, producer: TaskIdentity) -> Result<ExchangeEdge, GraphError> {
        let ordinal = self.producer_ordinal(producer)?;
        let destinations = self
            .destinations
            .iter()
            .map(|destination| {
                ExchangeDestination::new(
                    destination.task,
                    destination.endpoint.clone(),
                    self.destination_node_id,
                )
            })
            .collect();
        Ok(ExchangeEdge::try_new(
            self.edge_id,
            self.destination_node_id,
            self.partitioning,
            destinations,
            ordinal,
            self.sender_count,
        )?)
    }
}

/// The frozen exchange membership of one attempt.
///
/// It is built and validated once, shared by every task creation of the
/// attempt, and dropped when the last creation that needs it is frozen. The
/// per-task topology that a creation's wire metadata spells out is derived
/// from it on demand, one task at a time, and never retained.
#[derive(Debug)]
pub struct AttemptTopology {
    edges: BTreeMap<ExchangeEdgeId, SharedEdge>,
}

impl AttemptTopology {
    /// Validates every edge once and every distinct inbound source set once.
    ///
    /// Each check here is the same one the per-task topology would run, so a
    /// membership that could not be frozen for some task is refused before
    /// any task is created from it, not when that task is first sent.
    pub fn try_new(
        edges: Vec<SharedEdge>,
        views: &[&TaskTopologyView],
    ) -> Result<Self, GraphError> {
        let mut by_id = BTreeMap::new();
        for edge in edges {
            if let Some(producer) = edge.producers.first() {
                // One producer is enough to prove the destination set and the
                // ordinal are legal: every producer shares both except the
                // ordinal, which is checked per producer below.
                edge.for_producer(producer.task)?;
            } else {
                return Err(GraphError::Schedule(format!(
                    "exchange edge {} has no producer",
                    edge.edge_id
                )));
            }
            for producer in edge.producers.iter() {
                if producer.sender_ordinal >= edge.sender_count.get() {
                    return Err(GraphError::Schedule(format!(
                        "producer {} of exchange edge {} holds ordinal {} outside sender count {}",
                        producer.task, edge.edge_id, producer.sender_ordinal, edge.sender_count
                    )));
                }
            }
            if by_id.insert(edge.edge_id, edge).is_some() {
                return Err(GraphError::Schedule(
                    "attempt topology repeats an exchange edge".to_owned(),
                ));
            }
        }
        let topology = Self { edges: by_id };
        let mut validated = std::collections::BTreeSet::new();
        for view in views {
            for (node, edge_ids) in view.inbound.iter() {
                if validated.insert((*node, edge_ids.clone())) {
                    topology.inbound(*node, edge_ids)?;
                }
            }
        }
        Ok(topology)
    }

    pub fn edge(&self, edge_id: ExchangeEdgeId) -> Result<&SharedEdge, GraphError> {
        self.edges
            .get(&edge_id)
            .ok_or_else(|| GraphError::Schedule(format!("exchange edge {edge_id} is absent")))
    }

    pub(crate) fn inbound(
        &self,
        node: FragmentNodeId,
        edge_ids: &[ExchangeEdgeId],
    ) -> Result<ExchangeInbound, GraphError> {
        let source_count = edge_ids.iter().try_fold(0usize, |count, edge_id| {
            count
                .checked_add(self.edge(*edge_id)?.producers.len())
                .ok_or_else(|| {
                    GraphError::Schedule("creation inbound source count overflow".into())
                })
        })?;
        let mut sources = Vec::with_capacity(source_count);
        let mut source_dops = Vec::new();
        let mut delivery = None;
        for edge_id in edge_ids {
            let edge = self.edge(*edge_id)?;
            if delivery.is_some_and(|frozen| frozen != edge.delivery) {
                return Err(GraphError::Schedule(format!(
                    "exchange input {} has conflicting delivery requirements",
                    node.get()
                )));
            }
            delivery = Some(edge.delivery);
            for producer in &edge.producers {
                sources.push(ExchangeSource::new(producer.task, producer.sender_ordinal));
                if let Some(dop) = producer.position_shard_dop {
                    if source_dops.is_empty() {
                        source_dops.reserve_exact(source_count);
                    }
                    source_dops.push((producer.sender_ordinal, dop));
                }
            }
        }
        let delivery = delivery.ok_or_else(|| {
            GraphError::Schedule(format!(
                "exchange input {} has no producer edge",
                node.get()
            ))
        })?;
        let inbound = ExchangeInbound::try_new(node, sources, delivery)?;
        if source_dops.is_empty() {
            return Ok(inbound);
        }
        source_dops.sort_unstable_by_key(|(ordinal, _)| *ordinal);
        Ok(inbound.try_with_position_shard_source_dops(
            source_dops.into_iter().map(|(_, dop)| dop).collect(),
        )?)
    }
}

/// Where one task sits in its attempt's shared topology: edge ids only.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskTopologyView {
    outbound: Box<[ExchangeEdgeId]>,
    inbound: Box<[(FragmentNodeId, Box<[ExchangeEdgeId]>)]>,
}

impl TaskTopologyView {
    /// `inbound` names, per exchange node this task consumes, every edge that
    /// feeds that node.
    pub fn new(
        outbound: Vec<ExchangeEdgeId>,
        inbound: BTreeMap<FragmentNodeId, Vec<ExchangeEdgeId>>,
    ) -> Self {
        Self {
            outbound: outbound.into_boxed_slice(),
            inbound: inbound
                .into_iter()
                .map(|(node, edges)| (node, edges.into_boxed_slice()))
                .collect(),
        }
    }

    /// The edges this task produces on, which all start closed.
    pub fn outbound(&self) -> &[ExchangeEdgeId] {
        &self.outbound
    }
}

/// The fragment is shared. The deployment stays unexpanded until admission.
/// Planned scan membership belongs to FE scheduling and is never serialized.
pub struct TaskCreationSeed {
    services: &'static CreationServices,
    topology: Arc<AttemptTopology>,
    view: TaskTopologyView,
    fragment: Arc<dyn FrozenFragment>,
    identity: TaskIdentity,
    node_execution: NodeExecutionRef,
    width: novarocks_execution_types::descriptor::TaskWidth,
    split_plan_nodes: Vec<PlanNodeId>,
}

impl std::fmt::Debug for TaskCreationSeed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TaskCreationSeed")
            .field("identity", &self.identity)
            .field("fragment", &self.fragment.fragment_id())
            .field("split_plan_nodes", &self.split_plan_nodes.len())
            .finish()
    }
}

/// The per-task facts a seed is built from, besides its shared topology and
/// frozen fragment.
pub struct TaskCreationFacts {
    pub identity: TaskIdentity,
    pub node_execution: NodeExecutionRef,
    pub width: novarocks_execution_types::descriptor::TaskWidth,
    pub split_plan_nodes: Vec<PlanNodeId>,
}

impl TaskCreationSeed {
    pub fn new(
        topology: Arc<AttemptTopology>,
        view: TaskTopologyView,
        fragment: Arc<dyn FrozenFragment>,
        facts: TaskCreationFacts,
        services: &'static CreationServices,
    ) -> Self {
        Self {
            topology,
            view,
            fragment,
            services,
            identity: facts.identity,
            node_execution: facts.node_execution,
            width: facts.width,
            split_plan_nodes: facts.split_plan_nodes,
        }
    }

    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    #[cfg(any(test, feature = "test-support"))]
    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn split_plan_nodes(&self) -> &[PlanNodeId] {
        &self.split_plan_nodes
    }

    pub const fn fragment(&self) -> &Arc<dyn FrozenFragment> {
        &self.fragment
    }

    /// This task's protocol descriptor, derived from the shared topology.
    pub fn descriptor(&self) -> Result<TaskDescriptor, GraphError> {
        let outbound = self
            .view
            .outbound
            .iter()
            .map(|edge_id| self.topology.edge(*edge_id)?.for_producer(self.identity))
            .collect::<Result<Vec<_>, _>>()?;
        let inbound = self
            .view
            .inbound
            .iter()
            .map(|(node, edge_ids)| self.topology.inbound(*node, edge_ids))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(TaskDescriptor::new(
            self.identity,
            self.node_execution.coordinator_process_id(),
            self.width,
            ExchangeTopology::try_new(outbound, inbound)?,
        ))
    }

    pub fn outbound(&self) -> &[ExchangeEdgeId] {
        self.view.outbound()
    }
    pub fn inbound(&self) -> &[(FragmentNodeId, Box<[ExchangeEdgeId]>)] {
        &self.view.inbound
    }
    pub fn edge(&self, id: ExchangeEdgeId) -> Result<&SharedEdge, GraphError> {
        self.topology.edge(id)
    }
    pub fn width(&self) -> novarocks_execution_types::descriptor::TaskWidth {
        self.width
    }

    pub fn size_without_projection(&self) -> Result<usize, GraphError> {
        (self.services.codec.deployment)(self)
    }

    pub fn freeze(self, priced: usize) -> Result<Arc<FrozenCreationParts>, GraphError> {
        let deployment = (self.services.codec.encode)(&self.descriptor()?);
        if deployment.len() != priced {
            return Err(GraphError::Schedule(format!(
                "task {} froze {} deployment bytes but was admitted for {priced}",
                self.identity,
                deployment.len()
            )));
        }
        Ok(Arc::new(FrozenCreationParts {
            fragment: self.fragment,
            deployment: (self.services.retain)(deployment),
        }))
    }
}

pub struct PricedTaskCreation {
    pub seed: TaskCreationSeed,
    pub deployment_bytes: usize,
}

impl PricedTaskCreation {
    #[cfg(any(test, feature = "test-support"))]
    pub fn quote(
        seed: TaskCreationSeed,
        resource: novarocks_attempt::start::PayloadRef,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<(novarocks_attempt::start::FrozenCreation, Self), GraphError> {
        let (size, priced) = Self::price(seed, wait)?;
        Ok((
            novarocks_attempt::start::FrozenCreation { resource, size },
            priced,
        ))
    }

    /// The transport length is independent of the host's payload identity.
    pub fn price(
        seed: TaskCreationSeed,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<(novarocks_attempt::start::OperationSize, Self), GraphError> {
        let deployment_bytes = seed.size_without_projection()?;
        (seed.services.priced)();
        let size =
            (seed.services.codec.create)(wait, seed.fragment().content().len(), deployment_bytes)?;
        Ok((
            size,
            Self {
                seed,
                deployment_bytes,
            },
        ))
    }
}

/// Both frozen allocations retain their own charges through the final alias.
#[derive(Debug)]
pub struct FrozenCreationParts {
    fragment: Arc<dyn FrozenFragment>,
    deployment: FrozenBytes,
}

impl FrozenCreationParts {
    pub const fn fragment(&self) -> &Arc<dyn FrozenFragment> {
        &self.fragment
    }
    pub const fn deployment(&self) -> &FrozenBytes {
        &self.deployment
    }
}

/// One create operation, ready to send.
///
/// Every send of one task's create holds the same parts. The envelope is the
/// only thing a send could change, and it is priced separately.
#[derive(Debug)]
struct CreateTaskBody {
    envelope: OperationEnvelope,
    identity: TaskIdentity,
    parts: Arc<FrozenCreationParts>,
}
/// Replays share the same frozen operation and its original deployment.
#[derive(Debug, Clone)]
pub struct CreateTaskIntent {
    original: Arc<CreateTaskBody>,
}
impl CreateTaskIntent {
    pub fn new(
        envelope: OperationEnvelope,
        identity: TaskIdentity,
        parts: Arc<FrozenCreationParts>,
    ) -> Self {
        Self {
            original: Arc::new(CreateTaskBody {
                envelope,
                identity,
                parts,
            }),
        }
    }
    pub fn with_wait(&self, wait: novarocks_execution_types::MaxWait) -> Self {
        if self.envelope().max_wait() == wait {
            return self.clone();
        }
        Self::new(
            OperationEnvelope::new(self.envelope().operation_id(), self.envelope().kind(), wait),
            self.identity(),
            self.original.parts.clone(),
        )
    }
    pub fn envelope(&self) -> OperationEnvelope {
        self.original.envelope
    }
    pub fn identity(&self) -> TaskIdentity {
        self.original.identity
    }
    pub fn parts(&self) -> &FrozenCreationParts {
        &self.original.parts
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn same_original(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.original, &other.original)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn weak_original_lifetimes(
        &self,
    ) -> (
        std::sync::Weak<dyn std::any::Any + Send + Sync>,
        std::sync::Weak<dyn std::any::Any + Send + Sync>,
    ) {
        // Coercion clones only existing Arc counters. Both temporary strong
        // aliases leave before returning these non-owning test observers.
        let original: Arc<dyn std::any::Any + Send + Sync> = Arc::clone(&self.original) as _;
        let parts: Arc<dyn std::any::Any + Send + Sync> = Arc::clone(&self.original.parts) as _;
        (Arc::downgrade(&original), Arc::downgrade(&parts))
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod testing;
#[cfg(test)]
mod tests;
