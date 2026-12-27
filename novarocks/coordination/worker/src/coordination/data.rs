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

//! One instance per elected node. The writer owns installation and sealing,
//! while readers reach the typed instance through the same registration.
use super::api::WorkerTaskControl;
use novarocks_execution_types::{ExchangeEdgeId, TaskIdentity, root_lifetime::RootRetentionClose};
use novarocks_worker_decisions::node_execution::{CoreError, NodeExecutionClose};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

pub struct NodeServices<D> {
    pub data: Arc<D>,
    pub shared: Arc<dyn crate::SharedHostFactory>,
    pub jobs: Arc<dyn crate::TaskJobFactory>,
}
pub trait NodeDataControl: Send + Sync + 'static {
    fn seal_endpoints(&self, seal: EndpointSeal);
    fn retains_normal_close(&self) -> bool;
    fn seal_roots(&self, reason: RootRetentionClose) -> Vec<RootSeal>;
    fn retire_roots(&self);
    fn root_snapshot(
        &self,
        terminal: &mut dyn FnMut(TaskIdentity) -> Option<bool>,
    ) -> Option<RootOwnershipSnapshot>;
    fn exchange_snapshot(&self) -> Option<ExchangeRetentionSnapshot>;
}

pub struct TaskInstallation {
    pub withdrawable_edges: BTreeSet<ExchangeEdgeId>,
    pub install: Box<dyn FnOnce() -> Result<Option<RootSeal>, CoreError> + Send>,
}
pub struct RootSeal {
    pub task: TaskIdentity,
    pub finish: Box<dyn FnOnce() + Send>,
}
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum EndpointSeal {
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

/// Closed inputs that still answer replays, counted by Task. The bytes are a
/// structural estimate, never actual heap.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExchangeRetentionSnapshot {
    pub records: usize,
    pub metadata_bytes_estimate: usize,
}
/// Root ownership at one moment, read under the channel lock. A response the
/// transport is still writing appears in `deliveries` only.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RootOwnershipSnapshot {
    pub channels: usize,
    pub terminal_task_records: usize,
    pub ends_published: usize,
    pub ends_acknowledged: usize,
    pub sealed: usize,
    pub data_positions: usize,
    pub payload_bytes: usize,
    pub segments: usize,
    pub deliveries: usize,
    pub queued_bytes: usize,
    pub watermark_bytes: usize,
    pub output_blocked: usize,
    pub pool_blocked: usize,
}

impl RootOwnershipSnapshot {
    pub fn try_add(&mut self, other: Self) -> Option<()> {
        self.channels = self.channels.checked_add(other.channels)?;
        self.terminal_task_records = self
            .terminal_task_records
            .checked_add(other.terminal_task_records)?;
        self.ends_published = self.ends_published.checked_add(other.ends_published)?;
        self.ends_acknowledged = self
            .ends_acknowledged
            .checked_add(other.ends_acknowledged)?;
        self.sealed = self.sealed.checked_add(other.sealed)?;
        self.data_positions = self.data_positions.checked_add(other.data_positions)?;
        self.payload_bytes = self.payload_bytes.checked_add(other.payload_bytes)?;
        self.segments = self.segments.checked_add(other.segments)?;
        self.deliveries = self.deliveries.checked_add(other.deliveries)?;
        self.queued_bytes = self.queued_bytes.checked_add(other.queued_bytes)?;
        self.watermark_bytes = self.watermark_bytes.checked_add(other.watermark_bytes)?;
        self.output_blocked = self.output_blocked.checked_add(other.output_blocked)?;
        self.pool_blocked = self.pool_blocked.checked_add(other.pool_blocked)?;

        Some(())
    }
}
/// Root responses being written anywhere in this Worker process. Each read
/// holds one place until the transport drops its last alias.
#[derive(Clone, Debug, Default)]
pub struct RootDeliveries(Arc<AtomicUsize>);
impl RootDeliveries {
    pub fn live(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
    pub fn occupy(&self) -> CountedDelivery {
        self.0.fetch_add(1, Ordering::AcqRel);
        CountedDelivery(self.clone())
    }
}
pub struct CountedDelivery(RootDeliveries);
impl Drop for CountedDelivery {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::AcqRel);
    }
}
impl WorkerTaskControl {
    pub fn root_deliveries(&self) -> &RootDeliveries {
        &self.front.root_deliveries
    }

    /// `None` when a node execution is changing its inputs right now.
    pub fn try_exchange_retention_snapshot(&self) -> Option<ExchangeRetentionSnapshot> {
        let mut total = ExchangeRetentionSnapshot::default();
        for route in self.front.routes.addresses() {
            let node = route.published.data.exchange_snapshot()?;
            total.records += node.records;
            total.metadata_bytes_estimate += node.metadata_bytes_estimate;
        }
        Some(total)
    }
}
