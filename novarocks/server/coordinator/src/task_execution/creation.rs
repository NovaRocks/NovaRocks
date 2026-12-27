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
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use novarocks_execution::exec::fragment::program::FragmentNodeId;
use novarocks_execution::exec::fragment::sink::DataStreamPartitionType;
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution::task_execution::{
    ExchangeDestination, ExchangeEdge, ExchangeEdgeId, ExchangeInbound, ExchangeSource,
    ExchangeTopology, FrozenBytes, NodeExecutionRef, OperationEnvelope, PlanNodeId, TaskDescriptor,
    TaskIdentity,
};
use novarocks_rpc_codec::descriptor::encode_task_descriptor;
use prost::Message;

use super::error::TaskExecutionError;
use crate::rpc::fragment_encoder::frozen::FragmentArtifact;

/// One producer of a shared exchange edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EdgeProducer {
    task: TaskIdentity,

    sender_ordinal: u32,
    position_shard_dop: Option<NonZeroU32>,
}

impl EdgeProducer {
    pub(crate) const fn new(task: TaskIdentity, sender_ordinal: u32) -> Self {
        Self {
            task,
            sender_ordinal,
            position_shard_dop: None,
        }
    }
}

/// One destination of a shared exchange edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EdgeDestination {
    task: TaskIdentity,

    endpoint: RuntimeEndpoint,
}

impl EdgeDestination {
    pub(crate) const fn new(task: TaskIdentity, endpoint: RuntimeEndpoint) -> Self {
        Self { task, endpoint }
    }
}

#[cfg(test)]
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
pub(crate) struct SharedEdge {
    edge_id: ExchangeEdgeId,
    destination_node_id: FragmentNodeId,
    partitioning: DataStreamPartitionType,
    delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    sender_count: NonZeroU32,
    producers: Box<[EdgeProducer]>,
    producer_ordinals: HashMap<TaskIdentity, u32>,
    destinations: Box<[EdgeDestination]>,
}

impl SharedEdge {
    pub(crate) fn new(
        edge_id: ExchangeEdgeId,
        destination_node_id: FragmentNodeId,
        partitioning: DataStreamPartitionType,
        delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
        sender_count: NonZeroU32,
        producers: Vec<EdgeProducer>,
        destinations: Vec<EdgeDestination>,
    ) -> Result<Self, TaskExecutionError> {
        let mut producer_ordinals = HashMap::with_capacity(producers.len());
        for producer in &producers {
            if producer_ordinals
                .insert(producer.task, producer.sender_ordinal)
                .is_some()
            {
                return Err(TaskExecutionError::Schedule(format!(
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

    pub(crate) const fn edge_id(&self) -> ExchangeEdgeId {
        self.edge_id
    }

    /// Fill the actual placement widths only for a checked shard edge.
    pub(crate) fn bind_position_shard_source_dops(
        &mut self,
        mut placement_dop: impl FnMut(TaskIdentity) -> Result<NonZeroU32, TaskExecutionError>,
    ) -> Result<(), TaskExecutionError> {
        for producer in &mut self.producers {
            producer.position_shard_dop = Some(placement_dop(producer.task)?);
        }
        Ok(())
    }

    fn producer_ordinal(&self, producer: TaskIdentity) -> Result<u32, TaskExecutionError> {
        #[cfg(test)]
        PRODUCER_ORDINAL_LOOKUPS.with(|count| count.set(count.get() + 1));
        self.producer_ordinals
            .get(&producer)
            .copied()
            .ok_or_else(|| {
                TaskExecutionError::Schedule(format!(
                    "task {producer} is not a producer of exchange edge {}",
                    self.edge_id
                ))
            })
    }

    /// This edge as one of its producers freezes it.
    fn for_producer(&self, producer: TaskIdentity) -> Result<ExchangeEdge, TaskExecutionError> {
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
pub(crate) struct AttemptTopology {
    edges: BTreeMap<ExchangeEdgeId, SharedEdge>,
}

impl AttemptTopology {
    /// Validates every edge once and every distinct inbound source set once.
    ///
    /// Each check here is the same one the per-task topology would run, so a
    /// membership that could not be frozen for some task is refused before
    /// any task is created from it, not when that task is first sent.
    pub(crate) fn try_new(
        edges: Vec<SharedEdge>,
        views: &[&TaskTopologyView],
    ) -> Result<Self, TaskExecutionError> {
        let mut by_id = BTreeMap::new();
        for edge in edges {
            if let Some(producer) = edge.producers.first() {
                // One producer is enough to prove the destination set and the
                // ordinal are legal: every producer shares both except the
                // ordinal, which is checked per producer below.
                edge.for_producer(producer.task)?;
            } else {
                return Err(TaskExecutionError::Schedule(format!(
                    "exchange edge {} has no producer",
                    edge.edge_id
                )));
            }
            for producer in edge.producers.iter() {
                if producer.sender_ordinal >= edge.sender_count.get() {
                    return Err(TaskExecutionError::Schedule(format!(
                        "producer {} of exchange edge {} holds ordinal {} outside sender count {}",
                        producer.task, edge.edge_id, producer.sender_ordinal, edge.sender_count
                    )));
                }
            }
            if by_id.insert(edge.edge_id, edge).is_some() {
                return Err(TaskExecutionError::Schedule(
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

    fn edge(&self, edge_id: ExchangeEdgeId) -> Result<&SharedEdge, TaskExecutionError> {
        self.edges.get(&edge_id).ok_or_else(|| {
            TaskExecutionError::Schedule(format!("exchange edge {edge_id} is absent"))
        })
    }

    fn inbound(
        &self,
        node: FragmentNodeId,
        edge_ids: &[ExchangeEdgeId],
    ) -> Result<ExchangeInbound, TaskExecutionError> {
        let source_count = edge_ids.iter().try_fold(0usize, |count, edge_id| {
            count
                .checked_add(self.edge(*edge_id)?.producers.len())
                .ok_or_else(|| {
                    TaskExecutionError::Schedule("creation inbound source count overflow".into())
                })
        })?;
        let mut sources = Vec::with_capacity(source_count);
        let mut source_dops = Vec::new();
        let mut delivery = None;
        for edge_id in edge_ids {
            let edge = self.edge(*edge_id)?;
            if delivery.is_some_and(|frozen| frozen != edge.delivery) {
                return Err(TaskExecutionError::Schedule(format!(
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
            TaskExecutionError::Schedule(format!(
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
pub(crate) struct TaskTopologyView {
    outbound: Box<[ExchangeEdgeId]>,
    inbound: Box<[(FragmentNodeId, Box<[ExchangeEdgeId]>)]>,
}

impl TaskTopologyView {
    /// `inbound` names, per exchange node this task consumes, every edge that
    /// feeds that node.
    pub(crate) fn new(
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
    pub(crate) fn outbound(&self) -> &[ExchangeEdgeId] {
        &self.outbound
    }
}

/// The fragment is shared. The deployment stays unexpanded until admission.
/// Planned scan membership belongs to FE scheduling and is never serialized.
pub(crate) struct TaskCreationSeed {
    topology: Arc<AttemptTopology>,
    view: TaskTopologyView,
    fragment: Arc<FragmentArtifact>,
    identity: TaskIdentity,
    node_execution: NodeExecutionRef,
    pipeline_dop: NonZeroUsize,
    split_plan_nodes: Vec<PlanNodeId>,
}

impl std::fmt::Debug for TaskCreationSeed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TaskCreationSeed")
            .field("identity", &self.identity)
            .field("fragment", &self.fragment.facts().fragment_id())
            .field("split_plan_nodes", &self.split_plan_nodes.len())
            .finish()
    }
}

/// The per-task facts a seed is built from, besides its shared topology and
/// frozen fragment.
pub(crate) struct TaskCreationFacts {
    pub(crate) identity: TaskIdentity,
    pub(crate) node_execution: NodeExecutionRef,
    pub(crate) pipeline_dop: NonZeroUsize,
    pub(crate) split_plan_nodes: Vec<PlanNodeId>,
}

impl TaskCreationSeed {
    pub(crate) fn new(
        topology: Arc<AttemptTopology>,
        view: TaskTopologyView,
        fragment: Arc<FragmentArtifact>,
        facts: TaskCreationFacts,
    ) -> Self {
        Self {
            topology,
            view,
            fragment,
            identity: facts.identity,
            node_execution: facts.node_execution,
            pipeline_dop: facts.pipeline_dop,
            split_plan_nodes: facts.split_plan_nodes,
        }
    }

    pub(crate) const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    #[cfg(test)]
    pub(crate) const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    #[cfg(test)]
    pub(crate) fn split_plan_nodes(&self) -> &[PlanNodeId] {
        &self.split_plan_nodes
    }

    pub(crate) const fn fragment(&self) -> &Arc<FragmentArtifact> {
        &self.fragment
    }

    /// This task's protocol descriptor, derived from the shared topology.
    pub(crate) fn descriptor(&self) -> Result<TaskDescriptor, TaskExecutionError> {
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
            self.pipeline_dop,
            ExchangeTopology::try_new(outbound, inbound)?,
        ))
    }

    /// Price one deployment from its borrowed membership before allocation.
    pub(crate) fn size_without_projection(&self) -> Result<usize, TaskExecutionError> {
        use novarocks_rpc_codec::creation::size as wire_size;
        use prost::encoding::encoded_len_varint;
        let failure = || TaskExecutionError::Schedule("creation sizing overflow".into());
        let add = |a: usize, b: usize| a.checked_add(b).ok_or_else(failure);
        let mut topology_bytes = 0usize;
        for edge_id in self.view.outbound.iter() {
            let edge = self.topology.edge(*edge_id)?;
            let ordinal = edge.producer_ordinal(self.identity)?;
            let mut bytes = wire_size::edge_header(
                edge.edge_id.get(),
                edge.destination_node_id.get(),
                edge.partitioning,
                ordinal,
                edge.sender_count.get(),
            );
            for destination in edge.destinations.iter() {
                let destination = wire_size::destination(
                    destination.task,
                    destination.endpoint.host(),
                    destination.endpoint.port() as u16,
                    edge.destination_node_id.get(),
                )
                .map_err(|_| failure())?;
                bytes = add(
                    bytes,
                    wire_size::message(4, destination).map_err(|_| failure())?,
                )?;
            }
            topology_bytes = add(
                topology_bytes,
                wire_size::message(1, bytes).map_err(|_| failure())?,
            )?;
        }
        for (node, edge_ids) in self.view.inbound.iter() {
            let mut bytes = 0usize;
            let mut source_dop_bytes = 0usize;
            let mut delivery = None;
            for edge_id in edge_ids.iter() {
                let edge = self.topology.edge(*edge_id)?;
                if delivery.is_some_and(|d| d != edge.delivery) {
                    return Err(TaskExecutionError::Schedule(
                        "creation delivery requirements conflict".into(),
                    ));
                }
                delivery = Some(edge.delivery);
                for producer in edge.producers.iter() {
                    let source = wire_size::source(producer.task, producer.sender_ordinal)
                        .map_err(|_| failure())?;
                    bytes = add(bytes, wire_size::message(2, source).map_err(|_| failure())?)?;
                    if let Some(dop) = producer.position_shard_dop {
                        source_dop_bytes =
                            add(source_dop_bytes, encoded_len_varint(u64::from(dop.get())))?;
                    }
                }
            }
            let delivery = delivery.ok_or_else(|| {
                TaskExecutionError::Schedule("creation input has no producer edge".into())
            })?;
            bytes = add(bytes, wire_size::inbound_header(node.get(), delivery))?;
            if source_dop_bytes != 0 {
                let roster = wire_size::packed(1, source_dop_bytes).map_err(|_| failure())?;
                bytes = add(bytes, wire_size::message(4, roster).map_err(|_| failure())?)?;
            }
            topology_bytes = add(
                topology_bytes,
                wire_size::message(2, bytes).map_err(|_| failure())?,
            )?;
        }
        wire_size::descriptor(self.identity, self.pipeline_dop.get(), topology_bytes)
            .map_err(|_| failure())
    }

    pub(crate) fn freeze(
        self,
        priced: usize,
    ) -> Result<Arc<FrozenCreationParts>, TaskExecutionError> {
        let deployment = encode_task_descriptor(&self.descriptor()?).encode_to_vec();
        if deployment.len() != priced {
            return Err(TaskExecutionError::Schedule(format!(
                "task {} froze {} deployment bytes but was admitted for {priced}",
                self.identity,
                deployment.len()
            )));
        }
        #[cfg(test)]
        tests::record_deployment_freeze();
        let retained = crate::metrics::task_creation::create_frozen(deployment.len());
        Ok(Arc::new(FrozenCreationParts {
            fragment: self.fragment,
            deployment: FrozenBytes::freeze_encoded_with_custody(deployment, retained),
        }))
    }
}

pub(crate) struct PricedTaskCreation {
    pub(crate) seed: TaskCreationSeed,
    pub(crate) deployment_bytes: usize,
}

impl PricedTaskCreation {
    #[cfg(test)]
    pub(crate) fn quote(
        seed: TaskCreationSeed,
        resource: novarocks_attempt::start::PayloadRef,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<(novarocks_attempt::start::FrozenCreation, Self), TaskExecutionError> {
        let (size, priced) = Self::price(seed, wait)?;
        Ok((
            novarocks_attempt::start::FrozenCreation { resource, size },
            priced,
        ))
    }

    /// The transport length is independent of the host's payload identity.
    pub(super) fn price(
        seed: TaskCreationSeed,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<(novarocks_attempt::start::OperationSize, Self), TaskExecutionError> {
        #[cfg(all(test, novarocks_dev_controls))]
        tests::pricing_started();
        let deployment_bytes = seed.size_without_projection()?;
        crate::metrics::task_creation::create_priced();
        let fragment = seed.fragment();
        let size = novarocks_attempt::start::OperationSize {
            request: novarocks_rpc_codec::operation::wire_size::pending_create(
                wait,
                fragment.content().len(),
                deployment_bytes,
            )
            .map_err(|_| TaskExecutionError::Schedule("Create request length overflow".into()))?,
            reply: novarocks_rpc_codec::operation::wire_size::create_reply_bound()
                .map_err(|_| TaskExecutionError::Schedule("Create reply length overflow".into()))?,
        };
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
pub(crate) struct FrozenCreationParts {
    fragment: Arc<FragmentArtifact>,
    deployment: FrozenBytes,
}

impl FrozenCreationParts {
    pub(crate) const fn fragment(&self) -> &Arc<FragmentArtifact> {
        &self.fragment
    }
    pub(crate) const fn deployment(&self) -> &FrozenBytes {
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
    pub(crate) fn new(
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
    pub(crate) fn with_wait(&self, wait: novarocks_execution_types::MaxWait) -> Self {
        if self.envelope().max_wait() == wait {
            return self.clone();
        }
        Self::new(
            OperationEnvelope::new(self.envelope().operation_id(), self.envelope().kind(), wait),
            self.identity(),
            self.original.parts.clone(),
        )
    }
    pub(crate) fn envelope(&self) -> OperationEnvelope {
        self.original.envelope
    }
    pub(crate) fn identity(&self) -> TaskIdentity {
        self.original.identity
    }
    pub(crate) fn parts(&self) -> &FrozenCreationParts {
        &self.original.parts
    }
    #[cfg(test)]
    pub(crate) fn same_original(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.original, &other.original)
    }
    #[cfg(test)]
    pub(crate) fn weak_original_lifetimes(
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

#[cfg(test)]
pub(crate) mod tests;
