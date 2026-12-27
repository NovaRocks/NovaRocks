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

//! One node's physical channels and facts. Only the external reader holds
//! a directory projection. A held endpoint survives directory removal.
pub(crate) mod endpoints;
pub(crate) mod installation;
pub(crate) mod root;
use novarocks_execution_types::{
    NodeExecutionRef, TaskIdentity, root_lifetime::RootRetentionClose, root_result::RootResultRead,
};
use novarocks_worker::{
    EndpointSeal, ExchangeRetentionSnapshot, NodeDataControl, RootAccessError,
    RootOwnershipSnapshot, RootSeal, WorkerDataRoutes, WorkerTaskControl,
};
use root::{WorkerRootRead, WorkerRootReadError};
use std::sync::Arc;

pub struct NodeData {
    pub(crate) node: NodeExecutionRef,
    pub(crate) slot: crate::worker_task_execution::NodeSlot,
    endpoints: endpoints::EndpointCustody,
    roots: root::RootCustody,
}
impl NodeData {
    pub fn new(node: NodeExecutionRef) -> Arc<Self> {
        Arc::new(Self {
            node,
            slot: Default::default(),
            endpoints: Default::default(),
            roots: Default::default(),
        })
    }
}
impl NodeDataControl for NodeData {
    fn seal_endpoints(&self, seal: EndpointSeal) {
        self.endpoints.seal(seal)
    }
    fn retains_normal_close(&self) -> bool {
        self.endpoints.retains_normal_close()
    }
    fn seal_roots(&self, reason: RootRetentionClose) -> Vec<RootSeal> {
        self.roots.seal(reason)
    }
    fn retire_roots(&self) {
        self.roots.retire()
    }
    fn root_snapshot(
        &self,
        terminal: &mut dyn FnMut(TaskIdentity) -> Option<bool>,
    ) -> Option<RootOwnershipSnapshot> {
        self.roots.try_snapshot(terminal)
    }
    fn exchange_snapshot(&self) -> Option<ExchangeRetentionSnapshot> {
        self.endpoints.try_retention()
    }
}

#[derive(Clone)]
pub struct WorkerData {
    routes: WorkerDataRoutes<NodeData>,
    control: WorkerTaskControl,
}
impl WorkerData {
    pub fn new(control: WorkerTaskControl, routes: WorkerDataRoutes<NodeData>) -> Self {
        Self { routes, control }
    }
    pub fn control(&self) -> &WorkerTaskControl {
        &self.control
    }
    pub fn begin_root_read(
        &self,
        node: Option<NodeExecutionRef>,
        request: &RootResultRead,
    ) -> Result<WorkerRootRead, WorkerRootReadError> {
        let (data, status) = self
            .routes
            .authorize_root(&self.control, node, request.root_task())
            .map_err(|err| match err {
                RootAccessError::ForeignProcess(id) => WorkerRootReadError::ForeignProcess(id),
                RootAccessError::UnknownNodeExecution(id) => {
                    WorkerRootReadError::UnknownNodeExecution(id)
                }
                RootAccessError::WrongOwner => WorkerRootReadError::WrongOwner,
            })?;
        data.roots
            .begin(request, status, self.control.root_deliveries())
    }
}

#[cfg(novarocks_dev_controls)]
pub fn fixture_nodes(
    shared: Arc<dyn novarocks_worker::SharedHostFactory>,
    execution: Arc<dyn crate::TaskPreparer>,
) -> Arc<dyn Fn(NodeExecutionRef) -> novarocks_worker::NodeServices<NodeData> + Send + Sync> {
    Arc::new(move |node| {
        let data = NodeData::new(node);
        novarocks_worker::NodeServices {
            shared: shared.clone(),
            jobs: Arc::new(crate::WorkerTaskJobs::new(execution.clone(), data.clone())),
            data,
        }
    })
}

#[cfg(test)]
mod tests {
    use novarocks_cluster_types::testkit::{coordinator_process_id, worker_process_id};
    use novarocks_execution_types::{
        AttemptId, NodeExecutionRef, QueryExecutionId, QueryId, StageId, TaskId, TaskIdentity,
    };
    use std::sync::OnceLock;
    pub(crate) fn node() -> NodeExecutionRef {
        static NODE: OnceLock<NodeExecutionRef> = OnceLock::new();
        *NODE.get_or_init(|| {
            NodeExecutionRef::new(
                QueryExecutionId::new(QueryId::new(1, 21), AttemptId::new(1).unwrap()).unwrap(),
                coordinator_process_id(),
                worker_process_id(),
            )
        })
    }
    pub(crate) fn task(id: u32) -> TaskIdentity {
        TaskIdentity::new(
            node().query_execution_id(),
            StageId::new(1).unwrap(),
            TaskId::new(id).unwrap(),
            node().worker_process_id(),
        )
    }
}
