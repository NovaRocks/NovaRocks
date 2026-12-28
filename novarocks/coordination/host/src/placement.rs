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

//! Role-neutral values produced by a query execution scheduler.
//!
//! Frozen placements for instance assignment and runtime-filter routing.

use std::collections::BTreeMap;

use crate::manifest::{BoundManifestBackend, BoundManifestTask, FragmentId};
use novarocks_cluster_types::UniqueId;
#[cfg(any(test, feature = "test-support"))]
use novarocks_execution_types::RuntimeEndpoint;

/// Placement information for one fragment instance.
#[derive(Clone, Debug)]
pub struct TaskPlacement {
    pub fragment_id: FragmentId,
    pub instance_index: usize,
    pub task_key: UniqueId,
    pub worker_index: usize,
    #[cfg(any(test, feature = "test-support"))]
    pub endpoint: RuntimeEndpoint,
    #[cfg(any(test, feature = "test-support"))]
    pub scan_nodes: Vec<i32>,
}

/// A sealed, role-neutral scheduling result.
#[derive(Clone, Debug)]
pub struct SchedulingPlan {
    pub root_fragment_id: FragmentId,
    pub by_fragment: BTreeMap<FragmentId, Vec<TaskPlacement>>,
    pub root_task_key: UniqueId,
    pub root_worker_index: usize,
}

impl SchedulingPlan {
    pub fn fragment_ids(&self) -> impl ExactSizeIterator<Item = FragmentId> + '_ {
        self.by_fragment.keys().copied()
    }
}
impl TaskPlacement {
    pub fn from_manifest(task: &BoundManifestTask, backend: &BoundManifestBackend) -> Self {
        TaskPlacement {
            fragment_id: task.fragment_id(),
            instance_index: task.instance_index(),
            task_key: task.task_key(),
            worker_index: backend.worker_index(),
            #[cfg(any(test, feature = "test-support"))]
            endpoint: backend.endpoint().clone(),
            #[cfg(any(test, feature = "test-support"))]
            scan_nodes: task.scans().iter().map(|scan| scan.node_id()).collect(),
        }
    }
}
