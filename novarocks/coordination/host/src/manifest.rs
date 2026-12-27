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

//! Immutable placement facts used to assemble the Task graph.
use crate::{LiveWorkerTarget, PlanScanIdentity};
use novarocks_cluster_types::{UniqueId, WorkerProcessId};
use novarocks_connector_types::CatalogHandle;
use novarocks_execution_types::{
    ExchangeEdgeId, NodeExecutionRef, QueryExecutionId, RuntimeEndpoint, TaskIdentity,
};
use std::{num::NonZeroU32, sync::Arc};

pub type FragmentId = u32;

pub struct Manifest<'a> {
    pub execution: QueryExecutionId,
    pub tasks: &'a [BoundManifestTask],
    pub node_executions: &'a [BoundManifestNodeExecution],
    pub edges: &'a [BoundManifestEdge],
    pub root: TaskIdentity,
}
/// Exact process-local facts frozen with one backend in the dormant attempt.
/// Header creation uses these facts without consulting live membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BoundManifestBackend {
    pub target: LiveWorkerTarget,
    pub worker_index: usize,
    pub process_id: WorkerProcessId,
    pub endpoint: RuntimeEndpoint,
}

impl BoundManifestBackend {
    pub const fn target(&self) -> &LiveWorkerTarget {
        &self.target
    }

    pub const fn worker_index(&self) -> usize {
        self.worker_index
    }

    pub const fn process_id(&self) -> WorkerProcessId {
        self.process_id
    }

    pub const fn endpoint(&self) -> &RuntimeEndpoint {
        &self.endpoint
    }
}

/// One exact scheduled node execution and its complete frozen backend facts.
#[derive(Debug, Eq, PartialEq)]
pub struct BoundManifestNodeExecution {
    pub node_execution: NodeExecutionRef,
    pub backend: BoundManifestBackend,
}

impl BoundManifestNodeExecution {
    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn backend(&self) -> &BoundManifestBackend {
        &self.backend
    }
}

/// Immutable binding for one exact application-scheduled Task.
#[derive(Debug, Eq, PartialEq)]
pub struct BoundManifestTask {
    pub identity: TaskIdentity,
    pub node_execution: NodeExecutionRef,
    pub fragment_id: FragmentId,
    pub instance_index: usize,
    pub task_key: UniqueId,
    pub catalog_handles: Arc<[CatalogHandle]>,
    pub scans: Box<[PlanScanIdentity]>,
}

impl BoundManifestTask {
    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    pub const fn instance_index(&self) -> usize {
        self.instance_index
    }

    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }

    pub const fn catalog_handles(&self) -> &Arc<[CatalogHandle]> {
        &self.catalog_handles
    }

    pub fn scans(&self) -> &[PlanScanIdentity] {
        &self.scans
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct BoundManifestProducer {
    pub task: TaskIdentity,
    pub sender_ordinal: u32,
}

/// Frozen transport-neutral exchange distribution carried by the manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BoundManifestPartitionKind {
    Unpartitioned,
    Random,
    Hash,
}

impl BoundManifestProducer {
    pub const fn task(&self) -> TaskIdentity {
        self.task
    }

    pub const fn sender_ordinal(&self) -> u32 {
        self.sender_ordinal
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct BoundManifestEdge {
    pub edge_id: ExchangeEdgeId,
    pub source_fragment_id: FragmentId,
    pub target_fragment_id: FragmentId,
    pub target_exchange_node_id: i32,
    pub partition_kind: BoundManifestPartitionKind,
    pub delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    pub producers: Box<[BoundManifestProducer]>,
    pub destinations: Box<[TaskIdentity]>,
    pub sender_count: NonZeroU32,
}

impl BoundManifestEdge {
    pub const fn edge_id(&self) -> ExchangeEdgeId {
        self.edge_id
    }

    pub const fn source_fragment_id(&self) -> FragmentId {
        self.source_fragment_id
    }

    pub const fn target_fragment_id(&self) -> FragmentId {
        self.target_fragment_id
    }

    pub const fn target_exchange_node_id(&self) -> i32 {
        self.target_exchange_node_id
    }

    pub const fn partition_kind(&self) -> BoundManifestPartitionKind {
        self.partition_kind
    }

    pub const fn delivery(&self) -> novarocks_execution_types::ExchangeDeliveryRequirement {
        self.delivery
    }

    pub fn producers(&self) -> &[BoundManifestProducer] {
        &self.producers
    }

    pub fn destinations(&self) -> &[TaskIdentity] {
        &self.destinations
    }

    pub const fn sender_count(&self) -> NonZeroU32 {
        self.sender_count
    }
}
