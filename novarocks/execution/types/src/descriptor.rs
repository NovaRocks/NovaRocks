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

//! The task descriptor: the protocol facts a running task is addressed by.
//!
//! A descriptor owns its facts natively — identity, the complete push exchange
//! topology, the derived kernel key, the split plan nodes, and the task's
//! parallelism. It deliberately holds no physical plan. The static plan
//! travels as the immutable bytes its fragment was encoded to once, and only
//! the backend that wins a task's creation decodes it; a descriptor is what
//! remains addressable after that, for the task's whole life.
//!
//! A create replay is decided by the descriptor's identity alone, never by
//! comparing descriptors. Equality below is an ordinary exact comparison of
//! typed facts, for owners that need to prove two values are the same; it is
//! not a creation contract.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroUsize};
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

pub use novarocks_connector_types::CatalogHandle;

use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_cluster_types::{RpcEndpoint, UniqueId};

use crate::failure::{FailureReason, domain};
use crate::task_execution::domain::ExchangeEdgeId;

/// The exact static catalog expected by admitted work is unavailable locally.
pub const CATALOG_NOT_AVAILABLE_REASON: FailureReason =
    FailureReason::new(domain::RPC, std::num::NonZeroU16::new(9023).unwrap());
use crate::task_execution::identity::{NodeExecutionRef, TaskIdentity};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FragmentContractVersion(u16);

impl FragmentContractVersion {
    pub const CURRENT: Self = Self(1);

    pub const fn new(value: u16) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u16 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FragmentNodeId(i32);

impl FragmentNodeId {
    pub const fn new(value: i32) -> Self {
        Self(value)
    }

    pub const fn get(self) -> i32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FragmentSinkKind {
    Result,
    Noop,
    DataStream,
    MultiCastDataStream,
    SplitDataStream,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DataStreamPartitionType {
    Unpartitioned,
    Random,
    HashPartitioned,
    BucketShuffleHashPartitioned,
}

impl DataStreamPartitionType {
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Unpartitioned => "UNPARTITIONED",
            Self::Random => "RANDOM",
            Self::HashPartitioned => "HASH_PARTITIONED",
            Self::BucketShuffleHashPartitioned => "BUCKET_SHUFFLE_HASH_PARTITIONED",
        }
    }

    pub const fn requires_exprs(self) -> bool {
        matches!(
            self,
            Self::HashPartitioned | Self::BucketShuffleHashPartitioned
        )
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RuntimeEndpoint {
    endpoint: RpcEndpoint,
}

impl fmt::Display for RuntimeEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.endpoint.fmt(formatter)
    }
}

impl FromStr for RuntimeEndpoint {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl RuntimeEndpoint {
    pub fn new(host: impl Into<String>, port: i32) -> Result<Self, String> {
        let host = host.into();
        if !(1..=i32::from(u16::MAX)).contains(&port) {
            return Err(format!(
                "runtime endpoint port {port} must be in 1..={}",
                u16::MAX
            ));
        }
        Ok(Self {
            endpoint: RpcEndpoint::from_host_port(&host, port as u16)?,
        })
    }

    pub fn host(&self) -> &str {
        self.endpoint.host()
    }

    pub fn retained_host_capacity(&self) -> usize {
        self.endpoint.host_capacity()
    }

    pub fn port(&self) -> i32 {
        i32::from(self.endpoint.port())
    }

    pub fn from_socket_addr(addr: SocketAddr) -> Self {
        Self {
            endpoint: RpcEndpoint::from_socket_addr(addr),
        }
    }

    pub fn parse(src: &str) -> Result<Self, String> {
        let endpoint = src
            .parse::<RpcEndpoint>()
            .map_err(|error| format!("runtime endpoint is invalid: {error}"))?;
        Ok(Self { endpoint })
    }

    pub fn as_host_port(&self) -> String {
        self.endpoint.as_host_port()
    }

    pub fn rpc_endpoint(&self) -> &RpcEndpoint {
        &self.endpoint
    }
}

/// One frozen destination of one push exchange edge.
///
/// The producer's sender position is not here. Every destination of one edge
/// counts the producer at the same position, so that fact belongs to the
/// [`ExchangeEdge`] and exists once.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExchangeDestination {
    task: TaskIdentity,
    endpoint: RuntimeEndpoint,
    destination_node_id: FragmentNodeId,
}

impl ExchangeDestination {
    pub const fn new(
        task: TaskIdentity,
        endpoint: RuntimeEndpoint,
        destination_node_id: FragmentNodeId,
    ) -> Self {
        Self {
            task,
            endpoint,
            destination_node_id,
        }
    }

    pub const fn task(&self) -> TaskIdentity {
        self.task
    }

    pub const fn endpoint(&self) -> &RuntimeEndpoint {
        &self.endpoint
    }

    pub const fn destination_node_id(&self) -> FragmentNodeId {
        self.destination_node_id
    }
}

/// One outbound push exchange edge of a producer task.
///
/// The destination set is frozen here and nowhere else. Opening an edge grants
/// send permission; it never adds a destination, and this release has no
/// operation that could.
///
/// The sender position is the producer's exact place in the complete inbound
/// producer union of the target exchange node, and the count is that union's
/// size. The union spans every edge feeding the node, so the count is not the
/// number of producers on this edge, and it is one value for every
/// destination because they all count the same producers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExchangeEdge {
    edge_id: ExchangeEdgeId,
    destination_node_id: FragmentNodeId,
    partitioning: DataStreamPartitionType,
    destinations: Vec<ExchangeDestination>,
    sender_ordinal: u32,
    sender_count: NonZeroU32,
}

impl ExchangeEdge {
    pub fn try_new(
        edge_id: ExchangeEdgeId,
        destination_node_id: FragmentNodeId,
        partitioning: DataStreamPartitionType,
        destinations: Vec<ExchangeDestination>,
        sender_ordinal: u32,
        sender_count: NonZeroU32,
    ) -> Result<Self, DescriptorError> {
        if sender_ordinal >= sender_count.get() {
            return Err(DescriptorError::SenderOrdinalOutOfRange {
                ordinal: sender_ordinal,
                count: sender_count.get(),
            });
        }
        if destinations.is_empty() {
            return Err(DescriptorError::EdgeWithoutDestinations(edge_id));
        }
        for destination in &destinations {
            if destination.destination_node_id() != destination_node_id {
                return Err(DescriptorError::EdgeDestinationNodeMismatch(edge_id));
            }
        }
        // Repeating a destination would double-count senders on this edge.
        let mut by_task: Vec<TaskIdentity> = destinations
            .iter()
            .map(|destination| destination.task())
            .collect();
        by_task.sort_unstable();
        by_task.dedup();
        if by_task.len() != destinations.len() {
            return Err(DescriptorError::DuplicateEdgeDestination(edge_id));
        }
        Ok(Self {
            edge_id,
            destination_node_id,
            partitioning,
            destinations,
            sender_ordinal,
            sender_count,
        })
    }

    pub const fn edge_id(&self) -> ExchangeEdgeId {
        self.edge_id
    }

    /// This producer's position in the target node's complete producer union.
    pub const fn sender_ordinal(&self) -> u32 {
        self.sender_ordinal
    }

    /// The size of the target node's complete producer union.
    pub const fn sender_count(&self) -> NonZeroU32 {
        self.sender_count
    }

    pub const fn destination_node_id(&self) -> FragmentNodeId {
        self.destination_node_id
    }

    pub const fn partitioning(&self) -> DataStreamPartitionType {
        self.partitioning
    }

    pub fn destinations(&self) -> &[ExchangeDestination] {
        &self.destinations
    }
}

/// One frozen source of one inbound exchange node.
///
/// An inbound frame names its original Task and its ordinal among all
/// producers of the destination node.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ExchangeSource {
    task: TaskIdentity,
    sender_ordinal: u32,
}

impl ExchangeSource {
    pub const fn new(task: TaskIdentity, sender_ordinal: u32) -> Self {
        Self {
            task,
            sender_ordinal,
        }
    }

    pub const fn task(self) -> TaskIdentity {
        self.task
    }

    pub const fn sender_ordinal(self) -> u32 {
        self.sender_ordinal
    }
}

type InboundSources = HashMap<TaskIdentity, usize>;

/// One inbound exchange node of a consumer task.
///
/// The source set and the expected sender count are frozen together, so an
/// inbound frame can be checked against the topology before anything decodes
/// an Arrow payload or allocates a receiver.
///
/// The expected chunk schema is deliberately absent. It is a property of the
/// plan, and the receive endpoint is built with it. Repeating it here would
/// create a second authority over the same fact.
#[derive(Clone, Debug)]
pub struct ExchangeInbound {
    node_id: FragmentNodeId,
    sources: Vec<ExchangeSource>,
    sender_count: NonZeroU32,
    source_index: OnceLock<Arc<InboundSources>>,
    delivery: crate::ExchangeDeliveryRequirement,
    position_shard_source_dops: Option<Vec<NonZeroU32>>,
}

impl ExchangeInbound {
    pub fn try_new(
        node_id: FragmentNodeId,
        sources: Vec<ExchangeSource>,
        delivery: crate::ExchangeDeliveryRequirement,
    ) -> Result<Self, DescriptorError> {
        if sources.is_empty() {
            return Err(DescriptorError::InboundWithoutSources(node_id));
        }
        let sender_count = u32::try_from(sources.len())
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(DescriptorError::InboundSenderCountOverflow(node_id))?;
        let mut by_task: Vec<TaskIdentity> = sources.iter().map(|source| source.task()).collect();
        by_task.sort_unstable();
        by_task.dedup();
        if by_task.len() != sources.len() {
            return Err(DescriptorError::DuplicateInboundSource(node_id));
        }
        let mut ordinals = sources
            .iter()
            .map(|source| source.sender_ordinal())
            .collect::<Vec<_>>();
        ordinals.sort_unstable();
        let expected = 0..sender_count.get();
        if !ordinals.iter().copied().eq(expected.clone()) {
            return Err(DescriptorError::InvalidInboundSenderOrdinals {
                node: node_id,
                expected: expected.collect(),
                received: ordinals,
            });
        }
        Ok(Self {
            node_id,
            sources,
            sender_count,
            source_index: OnceLock::new(),
            delivery,
            position_shard_source_dops: None,
        })
    }

    pub fn try_with_position_shard_source_dops(
        mut self,
        dops: Vec<NonZeroU32>,
    ) -> Result<Self, DescriptorError> {
        if self.delivery != crate::ExchangeDeliveryRequirement::MustDrain
            || dops.len() != self.sources.len()
            || self.position_shard_source_dops.is_some()
        {
            return Err(DescriptorError::InvalidPositionShardSourceDops(
                self.node_id,
            ));
        }
        self.position_shard_source_dops = Some(dops);
        Ok(self)
    }

    /// Actual producer widths indexed by the frozen sender ordinal.
    pub fn position_shard_source_dops(&self) -> Option<&[NonZeroU32]> {
        self.position_shard_source_dops.as_deref()
    }

    pub const fn node_id(&self) -> FragmentNodeId {
        self.node_id
    }

    pub const fn delivery(&self) -> crate::ExchangeDeliveryRequirement {
        self.delivery
    }

    pub fn sources(&self) -> &[ExchangeSource] {
        &self.sources
    }

    /// How many senders this node waits for, which is exactly the size of the
    /// frozen source set.
    pub const fn expected_sender_count(&self) -> NonZeroU32 {
        self.sender_count
    }

    fn source_index(&self) -> &InboundSources {
        self.source_index.get_or_init(|| {
            Arc::new(
                self.sources
                    .iter()
                    .enumerate()
                    .map(|(index, source)| (source.task(), index))
                    .collect(),
            )
        })
    }

    pub fn accepts_source(&self, source: TaskIdentity) -> bool {
        self.source_index().contains_key(&source)
    }

    /// Resolves the frozen source by its full task identity.
    pub fn source_by_task(&self, task: TaskIdentity) -> Option<ExchangeSource> {
        let index = *self.source_index().get(&task)?;
        Some(self.sources[index])
    }
}

impl PartialEq for ExchangeInbound {
    fn eq(&self, other: &Self) -> bool {
        self.node_id == other.node_id
            && self.sources == other.sources
            && self.delivery == other.delivery
            && self.position_shard_source_dops == other.position_shard_source_dops
    }
}

impl Eq for ExchangeInbound {}

#[derive(Debug)]
struct IndexedInboundNode {
    node_index: usize,
    first_close: usize,
}

/// The exact frozen inbound topology, shared by the installed receiver and
/// its retained route. Its immutable lookup tables materialize at binding.
#[derive(Debug, Default)]
pub struct InboundExchangeIndex {
    nodes: Vec<ExchangeInbound>,
    by_node: OnceLock<HashMap<FragmentNodeId, IndexedInboundNode>>,
}

impl InboundExchangeIndex {
    fn by_node(&self) -> &HashMap<FragmentNodeId, IndexedInboundNode> {
        self.by_node.get_or_init(|| {
            let mut first_close = 0usize;
            self.nodes
                .iter()
                .enumerate()
                .map(|(node_index, node)| {
                    let indexed = IndexedInboundNode {
                        node_index,
                        first_close,
                    };
                    first_close = first_close
                        .checked_add(node.sources().len())
                        .expect("the allocated frozen source lists fit in address space");
                    (node.node_id(), indexed)
                })
                .collect()
        })
    }

    /// Materialize every index before the binding can receive a frame.
    pub fn prepare(&self) {
        self.by_node();
        for node in &self.nodes {
            node.source_index();
        }
    }

    pub fn nodes(&self) -> &[ExchangeInbound] {
        &self.nodes
    }

    /// Find a node and the starting slot for its retained closes. Slots
    /// follow the frozen node order and each node's sender ordinals.
    pub fn find(&self, node: FragmentNodeId) -> Option<(&ExchangeInbound, usize)> {
        let index = self.by_node().get(&node)?;
        Some((&self.nodes[index.node_index], index.first_close))
    }

    /// Inline storage and initialized entries, excluding allocator overhead.
    pub fn metadata_bytes_estimate(&self) -> Option<usize> {
        use std::mem::{size_of, size_of_val};
        let source_index_entry = size_of::<(TaskIdentity, usize)>();
        let mut bytes = size_of::<Self>().checked_add(size_of_val(self.nodes()))?;
        bytes = bytes.checked_add(
            self.by_node
                .get()
                .map_or(0, HashMap::len)
                .checked_mul(size_of::<(FragmentNodeId, IndexedInboundNode)>())?,
        )?;
        for node in self.nodes() {
            bytes = bytes
                .checked_add(size_of_val(node.sources()))?
                .checked_add(node.position_shard_source_dops().map_or(0, size_of_val))?;
            if let Some(index) = node.source_index.get() {
                bytes = bytes
                    .checked_add(size_of::<InboundSources>())?
                    .checked_add(index.len().checked_mul(source_index_entry)?)?;
            }
        }
        Some(bytes)
    }
}

impl PartialEq for InboundExchangeIndex {
    fn eq(&self, other: &Self) -> bool {
        self.nodes == other.nodes
    }
}

impl Eq for InboundExchangeIndex {}

/// The complete, frozen push exchange topology of one task.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ExchangeTopology {
    outbound: Vec<ExchangeEdge>,
    inbound: Arc<InboundExchangeIndex>,
}

impl ExchangeTopology {
    pub fn try_new(
        outbound: Vec<ExchangeEdge>,
        inbound: Vec<ExchangeInbound>,
    ) -> Result<Self, DescriptorError> {
        let mut edge_ids: Vec<ExchangeEdgeId> =
            outbound.iter().map(ExchangeEdge::edge_id).collect();
        edge_ids.sort_unstable();
        let unique = edge_ids.len();
        edge_ids.dedup();
        if edge_ids.len() != unique {
            return Err(DescriptorError::DuplicateEdgeId);
        }
        let mut node_ids: Vec<FragmentNodeId> =
            inbound.iter().map(ExchangeInbound::node_id).collect();
        node_ids.sort_unstable();
        let unique = node_ids.len();
        node_ids.dedup();
        if node_ids.len() != unique {
            return Err(DescriptorError::DuplicateInboundNode);
        }
        Ok(Self {
            outbound,
            inbound: Arc::new(InboundExchangeIndex {
                nodes: inbound,
                by_node: OnceLock::new(),
            }),
        })
    }

    pub fn outbound(&self) -> &[ExchangeEdge] {
        &self.outbound
    }

    pub fn inbound(&self) -> &[ExchangeInbound] {
        self.inbound.nodes()
    }

    pub fn inbound_index(&self) -> &Arc<InboundExchangeIndex> {
        &self.inbound
    }

    /// Every edge this task produces on, all of which start closed.
    pub fn edge_ids(&self) -> impl Iterator<Item = ExchangeEdgeId> + '_ {
        self.outbound.iter().map(ExchangeEdge::edge_id)
    }

    pub fn edge(&self, edge_id: ExchangeEdgeId) -> Option<&ExchangeEdge> {
        self.outbound.iter().find(|edge| edge.edge_id() == edge_id)
    }

    pub fn inbound_node(&self, node_id: FragmentNodeId) -> Option<&ExchangeInbound> {
        self.inbound.find(node_id).map(|(node, _)| node)
    }
}

/// Why a descriptor is not a legal value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DescriptorError {
    SenderOrdinalOutOfRange {
        ordinal: u32,
        count: u32,
    },
    EdgeWithoutDestinations(ExchangeEdgeId),
    EdgeDestinationNodeMismatch(ExchangeEdgeId),
    DuplicateEdgeDestination(ExchangeEdgeId),
    InboundWithoutSources(FragmentNodeId),
    InboundSenderCountOverflow(FragmentNodeId),
    DuplicateInboundSource(FragmentNodeId),
    InvalidInboundSenderOrdinals {
        node: FragmentNodeId,
        expected: Vec<u32>,
        received: Vec<u32>,
    },
    InvalidPositionShardSourceDops(FragmentNodeId),
    DuplicateEdgeId,
    DuplicateInboundNode,
}

impl fmt::Display for DescriptorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SenderOrdinalOutOfRange { ordinal, count } => write!(
                formatter,
                "sender ordinal {ordinal} is not below sender count {count}"
            ),
            Self::EdgeWithoutDestinations(edge) => {
                write!(formatter, "exchange edge {edge} has no destination")
            }
            Self::EdgeDestinationNodeMismatch(edge) => write!(
                formatter,
                "exchange edge {edge} has a destination on another node"
            ),
            Self::DuplicateEdgeDestination(edge) => {
                write!(formatter, "exchange edge {edge} repeats a destination")
            }
            Self::InboundWithoutSources(node) => {
                write!(formatter, "inbound exchange node {node:?} has no source")
            }
            Self::InboundSenderCountOverflow(node) => write!(
                formatter,
                "inbound exchange node {node:?} exceeds the sender count representation"
            ),
            Self::DuplicateInboundSource(node) => write!(
                formatter,
                "inbound exchange node {node:?} repeats a source task"
            ),
            Self::InvalidInboundSenderOrdinals {
                node,
                expected,
                received,
            } => write!(
                formatter,
                "inbound exchange node {node:?} sender ordinals must be contiguous {expected:?}, received {received:?}"
            ),
            Self::InvalidPositionShardSourceDops(node) => write!(
                formatter,
                "inbound exchange node {node:?} requires a single MustDrain position-shard DOP roster for its full sender set"
            ),
            Self::DuplicateEdgeId => formatter.write_str("topology repeats an exchange edge id"),
            Self::DuplicateInboundNode => {
                formatter.write_str("topology repeats an inbound exchange node")
            }
        }
    }
}

impl std::error::Error for DescriptorError {}

impl crate::failure::FailureProjection for DescriptorError {
    fn failure_fact(&self) -> crate::failure::FailureFact {
        use crate::failure::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::SenderOrdinalOutOfRange { .. } => 1020,
            Self::EdgeWithoutDestinations(_) => 1021,
            Self::EdgeDestinationNodeMismatch(_) => 1022,
            Self::DuplicateEdgeDestination(_) => 1023,
            Self::InboundWithoutSources(_) => 1024,
            Self::DuplicateInboundSource(_) => 1025,
            Self::InvalidInboundSenderOrdinals { .. } => 1026,
            Self::DuplicateEdgeId => 1027,
            Self::DuplicateInboundNode => 1028,
            Self::InvalidPositionShardSourceDops(_) => 1030,
            Self::InboundSenderCountOverflow(_) => 1035,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::PROTOCOL, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// A sender whose routing includes driver ordinals needs a width before dispatch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskWidth {
    WorkerLocal,
    Bound(NonZeroUsize),
}

impl From<NonZeroUsize> for TaskWidth {
    fn from(value: NonZeroUsize) -> Self {
        Self::Bound(value)
    }
}

/// Deployment facts known before compiling the fragment package.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskDescriptor {
    identity: TaskIdentity,
    coordinator: CoordinatorProcessId,
    width: TaskWidth,
    topology: ExchangeTopology,
}

impl TaskDescriptor {
    pub fn new(
        identity: TaskIdentity,
        coordinator: CoordinatorProcessId,
        width: impl Into<TaskWidth>,
        topology: ExchangeTopology,
    ) -> Self {
        Self {
            identity,
            coordinator,
            width: width.into(),
            topology,
        }
    }

    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub const fn coordinator_process_id(&self) -> CoordinatorProcessId {
        self.coordinator
    }
    pub const fn worker_process_id(&self) -> WorkerProcessId {
        self.identity.worker_process_id()
    }
    pub const fn node_execution(&self) -> NodeExecutionRef {
        NodeExecutionRef::new(
            self.identity.query_execution_id(),
            self.coordinator,
            self.worker_process_id(),
        )
    }
    pub const fn task_key(&self) -> UniqueId {
        self.identity.task_key()
    }
    pub const fn width(&self) -> TaskWidth {
        self.width
    }
    pub const fn topology(&self) -> &ExchangeTopology {
        &self.topology
    }
}

#[cfg(test)]
mod descriptor_failure_projection_tests {
    use super::*;
    use crate::failure::{FailureClass, FailureProjection, domain};
    #[test]
    fn invalid_sender_geometry_is_a_descriptor_invariant_not_capacity() {
        for (ordinal, count) in [(0, 0), (1, 1), (u32::MAX, u32::MAX)] {
            let fact = DescriptorError::SenderOrdinalOutOfRange { ordinal, count }.failure_fact();
            assert_eq!(fact.class(), FailureClass::Invariant);
            assert_eq!(fact.reason().domain(), domain::PROTOCOL.get());
            assert_eq!(fact.reason().code(), 1020);
            assert_eq!(fact.resource(), None);
        }
    }
}
