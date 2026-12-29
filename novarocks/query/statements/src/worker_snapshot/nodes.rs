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

//! The cluster monitor's view of the workers, from one membership reading.

use std::collections::BTreeMap;
use std::convert::Infallible;

use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::topology::{CoordinatorNodeManager, WorkerNodeState};

/// One listed worker process. Two processes sharing a node ID stay apart.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerNode {
    pub process_id: WorkerProcessId,
    pub node_id: String,
    pub host: String,
    pub node_version: String,
    pub active: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WorkerNodes {
    /// Active and inactive workers. A draining one has left the listing.
    pub listed: Vec<WorkerNode>,
    pub active_workers: usize,
    /// Core reports of the active and draining processes.
    pub reported_cores: u64,
}

impl WorkerNodes {
    pub(super) fn observe(manager: &CoordinatorNodeManager) -> Result<Self, String> {
        let mut processes = BTreeMap::<WorkerProcessId, (WorkerNodeState, u32, WorkerNode)>::new();
        let Ok(()) = manager.visit_worker_nodes(|node| {
            // One process can be registered at several control addresses. The
            // registration that serves the most speaks for it.
            if processes
                .get(&node.process_id)
                .is_none_or(|(state, ..)| service(node.state) > service(*state))
            {
                let row = WorkerNode {
                    process_id: node.process_id,
                    node_id: node.node_id.to_owned(),
                    host: node.host.to_owned(),
                    node_version: node.node_version.to_owned(),
                    active: node.state == WorkerNodeState::Active,
                };
                processes.insert(node.process_id, (node.state, node.reported_cores, row));
            }
            Ok::<_, Infallible>(())
        })?;
        let mut nodes = Self::default();
        for (state, cores, row) in processes.into_values() {
            nodes.active_workers += usize::from(row.active);
            if state != WorkerNodeState::Inactive {
                nodes.reported_cores += u64::from(cores);
            }
            if state != WorkerNodeState::Draining {
                nodes.listed.push(row);
            }
        }
        Ok(nodes)
    }
}

const fn service(state: WorkerNodeState) -> u8 {
    match state {
        WorkerNodeState::Inactive => 0,
        WorkerNodeState::Draining => 1,
        WorkerNodeState::Active => 2,
    }
}
