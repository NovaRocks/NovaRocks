// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.
//! A node execution owns the receive endpoints of its installed Tasks until it
//! leaves the directory. Each Task's execution job closes that Task's inputs.
//! The node writer adopts endpoints and seals them when the node closes.
//! A seal never waits for a copy in progress and never destroys a queue.
use super::api::WorkerTaskControl;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::runtime::{
    exchange::ExchangeReceiveEndpoint, task::io::exchange_unit::ExchangeStreamObservation,
};
use novarocks_execution_types::{ExchangeStreamIdentity, FragmentNodeId, TaskIdentity};
use novarocks_worker_decisions::node_execution::NodeExecutionClose;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

/// What the Data plane needs from the node executions of this process.
pub trait ExchangeEndpoints: Send + Sync {
    /// `None` when no node execution holds this input.
    fn find(
        &self,
        destination: TaskIdentity,
        node: FragmentNodeId,
    ) -> Option<Arc<ExchangeReceiveEndpoint>>;

    /// One page of open streams from `source`, in stream order.
    fn open_streams(
        &self,
        source: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation>;
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum EndpointSeal {
    /// Adopted endpoints stay with their Tasks. Later ones stop at once.
    Released,
    /// Every endpoint stops, including one that already closed normally.
    Aborted,
}

impl From<NodeExecutionClose> for EndpointSeal {
    fn from(close: NodeExecutionClose) -> Self {
        match close {
            NodeExecutionClose::Release => Self::Released,
            NodeExecutionClose::Abort(_) => Self::Aborted,
        }
    }
}

type TaskInputs = Box<[Arc<ExchangeReceiveEndpoint>]>;

#[derive(Default)]
struct Endpoints {
    tasks: BTreeMap<TaskIdentity, TaskInputs>,
    seal: Option<EndpointSeal>,
}

/// Closed inputs that still answer replays, counted by Task. The bytes are a
/// structural estimate, never actual heap.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExchangeRetentionSnapshot {
    pub records: usize,
    pub metadata_bytes_estimate: usize,
}

#[derive(Default)]
pub(crate) struct EndpointCustody(Mutex<Endpoints>);

impl EndpointCustody {
    fn lock(&self) -> MutexGuard<'_, Endpoints> {
        self.0.lock().expect("node exchange endpoints")
    }

    /// Called before the installed status becomes visible.
    pub fn adopt(&self, task: TaskIdentity, inputs: TaskInputs) {
        if inputs.is_empty() {
            return;
        }
        let late = {
            let mut endpoints = self.lock();
            let late = endpoints.seal.is_some().then(|| inputs.clone());
            assert!(
                endpoints.tasks.insert(task, inputs).is_none(),
                "Exchange inputs installed twice"
            );
            late
        };
        for endpoint in late.iter().flatten() {
            endpoint.fail_stop();
        }
    }

    /// An abort overrides an earlier release, but not the other way round.
    pub fn seal(&self, seal: EndpointSeal) {
        let stopped: Vec<_> = {
            let mut endpoints = self.lock();
            if endpoints.seal >= Some(seal) {
                return;
            }
            endpoints.seal = Some(seal);
            if seal == EndpointSeal::Released {
                return;
            }
            endpoints.tasks.values().flatten().cloned().collect()
        };
        for endpoint in stopped {
            endpoint.fail_stop();
        }
    }

    pub fn find(
        &self,
        task: TaskIdentity,
        node: FragmentNodeId,
    ) -> Option<Arc<ExchangeReceiveEndpoint>> {
        self.lock()
            .tasks
            .get(&task)?
            .iter()
            .find(|endpoint| endpoint.key().node_id == node.get())
            .cloned()
    }

    fn all(&self) -> Vec<Arc<ExchangeReceiveEndpoint>> {
        self.lock().tasks.values().flatten().cloned().collect()
    }

    /// Whether some Task's inputs can still answer with their final facts.
    pub fn retains_normal_close(&self) -> bool {
        self.lock()
            .tasks
            .values()
            .any(|inputs| inputs.iter().all(|endpoint| endpoint.is_normally_closed()))
    }

    pub fn try_retention(&self) -> Option<ExchangeRetentionSnapshot> {
        let endpoints = self.0.try_lock().ok()?;
        let mut retention = ExchangeRetentionSnapshot::default();
        for inputs in endpoints.tasks.values() {
            if inputs.iter().any(|endpoint| endpoint.is_open()) {
                continue;
            }
            retention.records += 1;
            retention.metadata_bytes_estimate += inputs
                .iter()
                .map(|endpoint| endpoint.retained_bytes_estimate())
                .sum::<usize>();
        }
        Some(retention)
    }
}

impl ExchangeEndpoints for WorkerTaskControl {
    fn find(
        &self,
        destination: TaskIdentity,
        node: FragmentNodeId,
    ) -> Option<Arc<ExchangeReceiveEndpoint>> {
        self.front
            .routes
            .task(destination)?
            .published
            .endpoints
            .find(destination, node)
    }

    fn open_streams(
        &self,
        source: WorkerProcessId,
        after: Option<ExchangeStreamIdentity>,
        limit: usize,
    ) -> Vec<ExchangeStreamObservation> {
        let nodes = self.front.routes.addresses().into_iter();
        let endpoints = nodes.flat_map(|route| route.published.endpoints.all());
        open_page(endpoints, source, after, limit)
    }
}

impl WorkerTaskControl {
    /// `None` when a node execution is changing its inputs right now.
    pub fn try_exchange_retention_snapshot(&self) -> Option<ExchangeRetentionSnapshot> {
        let mut total = ExchangeRetentionSnapshot::default();
        for route in self.front.routes.addresses() {
            let node = route.published.endpoints.try_retention()?;
            total.records += node.records;
            total.metadata_bytes_estimate += node.metadata_bytes_estimate;
        }
        Some(total)
    }
}

fn open_page(
    endpoints: impl Iterator<Item = Arc<ExchangeReceiveEndpoint>>,
    source: WorkerProcessId,
    after: Option<ExchangeStreamIdentity>,
    limit: usize,
) -> Vec<ExchangeStreamObservation> {
    let mut page = BTreeMap::new();
    for endpoint in endpoints {
        endpoint.visit_open_streams(source, after, |observation| {
            page.insert(observation.stream, observation);
            if page.len() > limit {
                page.pop_last();
            }
        });
    }
    page.into_values().collect()
}

#[cfg(test)]
mod tests;
