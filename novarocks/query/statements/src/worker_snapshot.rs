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

//! Management and metrics projections of the membership service.

use novarocks_cluster_types::NodeVersion;
use novarocks_coordination::topology::{CoordinatorNodeManager, WorkerClusterSnapshot};
use std::sync::{Arc, OnceLock};
mod management;
mod nodes;
pub use management::{CoordinatorNodeIdentity, NodeConflict, WorkerManagementSnapshot};
pub use nodes::{WorkerNode, WorkerNodes};

/// Read-only topology capability used only by the Coordinator management surface.
pub trait WorkerClusterSnapshotReader: Send + Sync {
    fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot;
    fn workers_snapshot(
        &self,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Result<WorkerManagementSnapshot, String>;
    /// Fails while no topology is installed, which differs from no workers.
    fn worker_nodes(&self) -> Result<WorkerNodes, String>;
}

/// Starts management observability with the Server-materialized node version,
/// then installs the topology owner exactly once after application open.
pub struct LateBoundWorkerClusterSnapshotReader {
    starting: WorkerClusterSnapshot,
    reader: OnceLock<Arc<dyn WorkerClusterSnapshotReader>>,
}

impl LateBoundWorkerClusterSnapshotReader {
    pub fn new(node_version: NodeVersion) -> Self {
        Self {
            starting: WorkerClusterSnapshot::starting(node_version),
            reader: OnceLock::new(),
        }
    }

    pub fn install(&self, reader: Arc<dyn WorkerClusterSnapshotReader>) -> Result<(), String> {
        self.reader
            .set(reader)
            .map_err(|_| "coordinator cluster snapshot reader is already installed".to_owned())
    }
}

impl WorkerClusterSnapshotReader for LateBoundWorkerClusterSnapshotReader {
    fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot {
        self.reader.get().map_or_else(
            || self.starting.clone(),
            |reader| reader.backend_cluster_snapshot(),
        )
    }

    fn workers_snapshot(
        &self,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Result<WorkerManagementSnapshot, String> {
        self.reader
            .get()
            .ok_or_else(|| "coordinator topology reader is not installed".to_string())?
            .workers_snapshot(coordinator)
    }

    fn worker_nodes(&self) -> Result<WorkerNodes, String> {
        self.reader
            .get()
            .ok_or_else(|| "coordinator topology reader is not installed".to_string())?
            .worker_nodes()
    }
}

impl WorkerClusterSnapshotReader for CoordinatorNodeManager {
    fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot {
        self.backend_cluster_snapshot()
    }

    fn workers_snapshot(
        &self,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Result<WorkerManagementSnapshot, String> {
        Ok(
            self.management_snapshot(|workers, descriptors| WorkerManagementSnapshot {
                workers,
                conflicts: management::installation_conflicts(descriptors, coordinator),
            }),
        )
    }

    fn worker_nodes(&self) -> Result<WorkerNodes, String> {
        WorkerNodes::observe(self)
    }
}

#[cfg(test)]
mod tests;
