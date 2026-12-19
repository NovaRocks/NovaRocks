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
//! and consumes from. A task's creation metadata -- the one place that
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

use novarocks_cluster_types::UniqueId;
use novarocks_connector_types::CatalogHandle;
use novarocks_execution::exec::fragment::program::FragmentNodeId;
use novarocks_execution::exec::fragment::sink::DataStreamPartitionType;
use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
use novarocks_execution::task_execution::{
    ExchangeDestination, ExchangeEdge, ExchangeEdgeId, ExchangeInbound, ExchangeSource,
    ExchangeTopology, FrozenBytes, NodeExecutionRef, OperationEnvelope, PlanNodeId, TaskDescriptor,
    TaskIdentity,
};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::creation::encode_creation_metadata;
use novarocks_rpc_codec::lifecycle::ScanRangeParams;
use prost::Message;

use super::error::TaskExecutionError;
use crate::rpc::fragment_encoder::frozen::FragmentArtifact;

/// One producer of a shared exchange edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EdgeProducer {
    task: TaskIdentity,
    task_key: UniqueId,
    sender_ordinal: u32,
    position_shard_dop: Option<NonZeroU32>,
}

impl EdgeProducer {
    pub(crate) const fn new(task: TaskIdentity, task_key: UniqueId, sender_ordinal: u32) -> Self {
        Self {
            task,
            task_key,
            sender_ordinal,
            position_shard_dop: None,
        }
    }
}

/// One destination of a shared exchange edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct EdgeDestination {
    task: TaskIdentity,
    task_key: UniqueId,
    endpoint: RuntimeEndpoint,
}

impl EdgeDestination {
    pub(crate) const fn new(
        task: TaskIdentity,
        task_key: UniqueId,
        endpoint: RuntimeEndpoint,
    ) -> Self {
        Self {
            task,
            task_key,
            endpoint,
        }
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
                    destination.task_key,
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
                sources.push(ExchangeSource::new(
                    producer.task,
                    producer.task_key,
                    producer.sender_ordinal,
                ));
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

/// The encoded sizes a creation is priced by before it is frozen.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct CreationLengths {
    metadata: usize,
    assignment: usize,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct CreationSizing {
    pub(crate) lengths: CreationLengths,
    #[cfg(test)]
    pub(crate) descriptor_encoded_bytes: usize,
}

/// The move-only inputs of one task's creation.
///
/// It owns this task's initial scan ranges and its place in the shared
/// topology. It is consumed by [`TaskCreationSeed::freeze`], after which only
/// the frozen parts remain and the ranges it carried are released.
pub(crate) struct TaskCreationSeed {
    topology: Arc<AttemptTopology>,
    view: TaskTopologyView,
    fragment: Arc<FragmentArtifact>,
    identity: TaskIdentity,
    node_execution: NodeExecutionRef,
    task_key: UniqueId,
    pipeline_dop: NonZeroUsize,
    split_plan_nodes: Vec<PlanNodeId>,
    instance_ordinal: u32,
    initial_scan_ranges: BTreeMap<i32, Vec<ScanRangeParams>>,
    sink_edges: Arc<[ExchangeEdgeId]>,
    catalog_handles: Option<Arc<[CatalogHandle]>>,
}

impl std::fmt::Debug for TaskCreationSeed {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TaskCreationSeed")
            .field("identity", &self.identity)
            .field("fragment", &self.fragment.facts().fragment_id())
            .field("initial_scan_nodes", &self.initial_scan_ranges.len())
            .finish()
    }
}

/// The per-task facts a seed is built from, besides its shared topology and
/// frozen fragment.
pub(crate) struct TaskCreationFacts {
    pub(crate) identity: TaskIdentity,
    pub(crate) node_execution: NodeExecutionRef,
    pub(crate) task_key: UniqueId,
    pub(crate) pipeline_dop: NonZeroUsize,
    pub(crate) split_plan_nodes: Vec<PlanNodeId>,
    pub(crate) instance_ordinal: u32,
    pub(crate) initial_scan_ranges: BTreeMap<i32, Vec<ScanRangeParams>>,
}

impl TaskCreationSeed {
    /// Binds one task's facts to its shared topology and frozen fragment.
    ///
    /// `sink_edges` lists, in the fragment's static sink branch order, the
    /// edge each branch serves; it is shared by every task of the fragment.
    pub(crate) fn new(
        topology: Arc<AttemptTopology>,
        view: TaskTopologyView,
        fragment: Arc<FragmentArtifact>,
        sink_edges: Arc<[ExchangeEdgeId]>,
        facts: TaskCreationFacts,
    ) -> Self {
        Self {
            topology,
            view,
            fragment,
            identity: facts.identity,
            node_execution: facts.node_execution,
            task_key: facts.task_key,
            pipeline_dop: facts.pipeline_dop,
            split_plan_nodes: facts.split_plan_nodes,
            instance_ordinal: facts.instance_ordinal,
            initial_scan_ranges: facts.initial_scan_ranges,
            sink_edges,
            catalog_handles: None,
        }
    }

    pub(crate) fn with_catalog_handles(mut self, handles: Arc<[CatalogHandle]>) -> Self {
        self.catalog_handles = Some(handles);
        self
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
        let descriptor = TaskDescriptor::try_new(
            self.identity,
            self.task_key,
            self.pipeline_dop,
            self.split_plan_nodes.clone(),
            ExchangeTopology::try_new(outbound, inbound)?,
        )?;
        match &self.catalog_handles {
            Some(handles) => Ok(descriptor.try_with_catalog_handles(Arc::clone(handles))?),
            None => Ok(descriptor),
        }
    }

    /// Prices this creation without freezing it.
    ///
    /// The metadata message is built once to be measured and dropped at once;
    /// only the lengths survive. The caller keeps them, so a creation that
    /// waits behind backpressure is never measured twice.
    #[cfg(test)]
    pub(crate) fn lengths(&self) -> Result<CreationLengths, TaskExecutionError> {
        self.size_without_projection().map(|sizing| sizing.lengths)
    }

    /// The same frozen facts as `freeze`, visited without descriptor/assignment
    /// DTOs or cloned ranges. This runs before a paid input or queue is taken.
    pub(crate) fn size_without_projection(&self) -> Result<CreationSizing, TaskExecutionError> {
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
                    destination.task_key,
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
                    let source = wire_size::source(
                        producer.task,
                        producer.task_key,
                        producer.sender_ordinal,
                    )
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
        let split_bytes = self
            .split_plan_nodes
            .iter()
            .try_fold(0usize, |bytes, node| {
                add(bytes, encoded_len_varint(node.get() as u64))
            })?;
        let descriptor = wire_size::descriptor(
            self.identity,
            self.task_key,
            self.pipeline_dop.get(),
            split_bytes,
            topology_bytes,
            self.catalog_handles.as_deref(),
        )
        .map_err(|_| failure())?;
        let mut assignment = wire_size::uint(1, self.instance_ordinal as u64);
        for (&node, ranges) in &self.initial_scan_ranges {
            let mut bytes = wire_size::int(1, node as i64);
            for range in ranges {
                bytes = add(
                    bytes,
                    wire_size::message(2, range.as_proto().encoded_len()).map_err(|_| failure())?,
                )?;
            }
            assignment = add(
                assignment,
                wire_size::message(2, bytes).map_err(|_| failure())?,
            )?;
        }
        let sink_bytes = self.sink_edges.iter().try_fold(0usize, |bytes, edge| {
            add(bytes, encoded_len_varint(edge.get() as u64))
        })?;
        assignment = add(
            assignment,
            wire_size::packed(3, sink_bytes).map_err(|_| failure())?,
        )?;
        let metadata = wire_size::metadata(self.node_execution, descriptor, assignment)
            .map_err(|_| failure())?;
        Ok(CreationSizing {
            lengths: CreationLengths {
                metadata,
                assignment,
            },
            #[cfg(test)]
            descriptor_encoded_bytes: descriptor,
        })
    }

    /// Encodes this creation's metadata, once, consuming the seed.
    ///
    /// `priced` are the lengths admission reserved against. The frozen
    /// metadata must be exactly that long: a creation may not become larger
    /// than the reservation that admitted it.
    pub(crate) fn freeze(
        self,
        priced: CreationLengths,
    ) -> Result<Arc<FrozenCreationParts>, TaskExecutionError> {
        let descriptor = self.descriptor()?;
        let assignment = assignment_message(
            self.instance_ordinal,
            self.initial_scan_ranges.into_iter().map(|(node, ranges)| {
                (
                    node,
                    ranges
                        .into_iter()
                        .map(ScanRangeParams::into_proto)
                        .collect(),
                )
            }),
            &self.sink_edges,
        );
        let assignment_len = assignment.encoded_len();
        let metadata =
            encode_creation_metadata(self.node_execution, &descriptor, assignment, Vec::new())
                .encode_to_vec();
        if metadata.len() != priced.metadata || assignment_len != priced.assignment {
            return Err(TaskExecutionError::Schedule(format!(
                "task {} froze {} metadata bytes and a {}-byte assignment but was admitted for {} and {}",
                self.identity,
                metadata.len(),
                assignment_len,
                priced.metadata,
                priced.assignment
            )));
        }
        #[cfg(test)]
        tests::record_metadata_freeze();
        let retained = crate::metrics::task_creation::create_frozen(metadata.len());
        Ok(Arc::new(FrozenCreationParts {
            fragment: self.fragment,
            metadata: FrozenBytes::freeze_encoded(metadata),
            #[cfg(test)]
            assignment_len,
            _retained: retained,
        }))
    }
}

/// A host-owned Create seed and the invoice fixed before admission.
pub(crate) struct PricedTaskCreation {
    pub(crate) seed: TaskCreationSeed,
    pub(crate) sizing: CreationSizing,
}

impl PricedTaskCreation {
    pub(crate) fn quote(
        seed: TaskCreationSeed,
        resource: novarocks_attempt::start::PayloadRef,
        wait: novarocks_execution_types::MaxWait,
    ) -> Result<(novarocks_attempt::start::FrozenCreation, Self), TaskExecutionError> {
        let sizing = seed.size_without_projection()?;
        crate::metrics::task_creation::create_priced();
        let fragment = seed.fragment();
        let metadata = novarocks_attempt::start::FrozenCreation {
            resource,
            size: novarocks_attempt::start::OperationSize {
                request: novarocks_rpc_codec::operation::wire_size::pending_create(
                    wait,
                    fragment.content().len(),
                    sizing.lengths.metadata,
                )
                .map_err(|_| {
                    TaskExecutionError::Schedule("Create request length overflow".into())
                })?,
                reply: novarocks_rpc_codec::operation::wire_size::create_reply_bound().map_err(
                    |_| TaskExecutionError::Schedule("Create reply length overflow".into()),
                )?,
            },
        };
        Ok((metadata, Self { seed, sizing }))
    }
}

fn assignment_message(
    instance_ordinal: u32,
    initial_scan_ranges: impl Iterator<Item = (i32, Vec<proto::ScanRangeParams>)>,
    sink_edges: &[ExchangeEdgeId],
) -> proto::TaskAssignment {
    proto::TaskAssignment {
        instance_ordinal,
        // A BTreeMap iterates in ascending plan node order, which is the order
        // the codec requires.
        initial_scan_ranges: initial_scan_ranges
            .map(|(plan_node_id, ranges)| proto::TaskScanRanges {
                plan_node_id,
                ranges,
            })
            .collect(),
        sink_edge_ids: sink_edges.iter().map(|edge| edge.get()).collect(),
    }
}

/// A creation's two carriers, frozen once and shared by every send.
#[derive(Debug)]
pub(crate) struct FrozenCreationParts {
    fragment: Arc<FragmentArtifact>,
    metadata: FrozenBytes,
    #[cfg(test)]
    assignment_len: usize,
    /// This creation's share of the retained creation-payload gauges,
    /// returned when the last send or owner holding these parts drops them.
    _retained: crate::metrics::task_creation::RetainedPayload,
}

impl FrozenCreationParts {
    pub(crate) const fn fragment(&self) -> &Arc<FragmentArtifact> {
        &self.fragment
    }

    pub(crate) const fn metadata(&self) -> &FrozenBytes {
        &self.metadata
    }

    #[cfg(test)]
    pub(crate) fn lengths(&self) -> CreationLengths {
        CreationLengths {
            metadata: self.metadata.len(),
            assignment: self.assignment_len,
        }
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
/// Replays share the same frozen operation and its original metadata.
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
