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

//! Independent observations of the current execution and queue owners.
use super::{
    api::WorkerTaskControl, publication::TaskReadBinding, worker_control::Front, writer::Board,
};
use crate::RootOwnershipSnapshot;
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

struct Active<'a>(&'a AtomicU64);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
impl Front {
    pub fn active_request(&self) -> impl Drop + '_ {
        self.requests.fetch_add(1, Ordering::Relaxed);
        Active(&self.requests)
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerNodeMetricsSnapshot {
    pub active_tasks: u64,
    pub preparing_tasks: u64,
    pub preparing_bytes: u64,
    pub requests: u64,
    pub node_executions: u64,
    pub queued_messages: u64,
    pub queued_body_bytes: u64,
    pub oldest_message: Duration,
    pub oldest_update: Duration,
}

/// Preparation ownership and executor occupancy sampled under the FIFO queue lock.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerPreparationSnapshot {
    pub positions: u64,
    pub waiting: u64,
    pub withdrawn: u64,
    pub exited: u64,
    pub queued_positions: u64,
    pub workers: u64,
    pub worker_limit: u64,
    pub bytes: u64,
    pub oldest: Duration,
}

/// Execution responsibility and physical Root borrows sampled from original
/// owners. Cold directory/channel/core metadata are diagnostic, not busy work.
/// This bounded observation interval is not a cross-owner instant or an exit receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerExecutionQuiescenceSnapshot {
    pub active_tasks: u64,
    pub preparing_tasks: u64,
    pub preparing_bytes: u64,
    pub requests: u64,
    pub node_executions_with_execution_custody: u64,
    pub root_data_positions: u64,
    pub root_payload_bytes: u64,
    pub root_segments: u64,
    pub root_deliveries: u64,
    pub root_queued_bytes: u64,
    pub root_watermark_bytes: u64,
    pub root_output_blocked: u64,
    pub root_pool_blocked: u64,

    pub node_execution_records: u64,
    pub root_channels: u64,
}
/// Nonblocking original-owner observations, not a coherent instant or exit
/// receipt. Estimates cover only documented inline fields; all indirect backing
/// and allocator overhead remain unmeasured. No estimate is a capacity grant.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WorkerNodeExecutionRetentionSnapshot {
    pub compact_node_executions: usize,
    pub failed_custodians: usize,
    pub decided_task_records: Option<usize>,
    /// Includes the public Task details, which have their own deadline.
    pub metadata_bytes_estimate: Option<usize>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerProtocolRetentionSnapshot {
    pub node_executions: WorkerNodeExecutionRetentionSnapshot,
    pub control: novarocks_worker_decisions::control::ControlRetentionInventory,
}
impl WorkerTaskControl {
    pub fn preparation_snapshot(&self) -> WorkerPreparationSnapshot {
        let queue = self.front.queue.usage();
        WorkerPreparationSnapshot {
            positions: (queue.waiting + queue.running + queue.disposing) as u64,
            waiting: queue.waiting as u64,
            queued_positions: queue.waiting as u64,
            workers: queue.running as u64,
            worker_limit: self.front.workers as u64,
            bytes: queue.retained_bytes + queue.waiting_bytes,
            withdrawn: queue.withdrawn,
            exited: queue.exited,
            oldest: queue.oldest,
        }
    }
    pub fn metrics_snapshot(&self) -> WorkerNodeMetricsSnapshot {
        let preparation = self.preparation_snapshot();
        let routes = self.front.routes.addresses();
        let mut result = WorkerNodeMetricsSnapshot {
            active_tasks: 0,
            preparing_tasks: preparation.positions,
            preparing_bytes: preparation.bytes,
            requests: self.front.requests.load(Ordering::Relaxed),
            node_executions: routes.len() as u64,
            queued_messages: 0,
            queued_body_bytes: 0,
            oldest_message: Duration::ZERO,
            oldest_update: Duration::ZERO,
        };
        for route in routes {
            let board = &route.published;
            result.active_tasks += board.controls.read().expect("execution controls").len() as u64;
            let snapshot = route.sender.snapshot();
            result.queued_messages += snapshot.messages as u64;
            result.queued_body_bytes = result.queued_body_bytes.saturating_add(snapshot.body_bytes);
            if let Some(since) = snapshot.oldest {
                result.oldest_message = result.oldest_message.max(since.elapsed());
            }
            for since in board.applying.lock().expect("node update times").values() {
                result.oldest_update = result.oldest_update.max(since.elapsed());
            }
        }
        result
    }
    pub fn try_root_ownership_snapshot(&self) -> Option<RootOwnershipSnapshot> {
        let mut root = RootOwnershipSnapshot::default();
        for route in self.front.routes.addresses() {
            root.try_add(route.published.data.root_snapshot(&mut |task| {
                Some(
                    route
                        .published
                        .binding(task)?
                        .snapshot()
                        .ok()?
                        .status
                        .is_terminal(),
                )
            })?)?;
        }
        // A response can outlive its node's directory entry.
        root.deliveries = self.front.root_deliveries.live();
        Some(root)
    }
    pub fn try_protocol_retention_snapshot(&self) -> Option<WorkerProtocolRetentionSnapshot> {
        let mut result = WorkerNodeExecutionRetentionSnapshot {
            decided_task_records: Some(0),
            metadata_bytes_estimate: Some(0),
            ..Default::default()
        };
        for route in self.front.routes.addresses() {
            let board = &route.published;
            result.failed_custodians += usize::from(board.failed.load(Ordering::Acquire));
            if board.retired.load(Ordering::Acquire) {
                result.compact_node_executions += 1;
                let count = board.tasks.try_read().ok()?.len();
                result.decided_task_records = result
                    .decided_task_records
                    .and_then(|n| n.checked_add(count));
                result.metadata_bytes_estimate = result.metadata_bytes_estimate.and_then(|n| {
                    n.checked_add(size_of::<Board>())?
                        .checked_add(count.checked_mul(size_of::<TaskReadBinding>())?)
                });
            }
        }
        let public = self.front.task_info.try_bytes_estimate()?;
        result.metadata_bytes_estimate = result
            .metadata_bytes_estimate
            .and_then(|n| n.checked_add(public));
        Some(WorkerProtocolRetentionSnapshot {
            node_executions: result,
            control: *self.front.inventory.borrow(),
        })
    }
    pub fn try_execution_quiescence_snapshot(&self) -> Option<WorkerExecutionQuiescenceSnapshot> {
        let snapshot = self.metrics_snapshot();
        let root = self.try_root_ownership_snapshot()?;
        Some(WorkerExecutionQuiescenceSnapshot {
            active_tasks: snapshot.active_tasks,
            preparing_tasks: snapshot.preparing_tasks,
            preparing_bytes: snapshot.preparing_bytes,
            requests: snapshot.requests,
            node_execution_records: snapshot.node_executions,
            node_executions_with_execution_custody: self
                .front
                .routes
                .addresses()
                .iter()
                .filter(|r| !r.published.retired.load(Ordering::Acquire))
                .count() as u64,
            root_data_positions: u64::try_from(root.data_positions).ok()?,
            root_payload_bytes: u64::try_from(root.payload_bytes).ok()?,
            root_segments: u64::try_from(root.segments).ok()?,
            root_deliveries: u64::try_from(root.deliveries).ok()?,
            root_queued_bytes: u64::try_from(root.queued_bytes).ok()?,
            root_watermark_bytes: u64::try_from(root.watermark_bytes).ok()?,
            root_output_blocked: u64::try_from(root.output_blocked).ok()?,
            root_pool_blocked: u64::try_from(root.pool_blocked).ok()?,

            root_channels: u64::try_from(root.channels).ok()?,
        })
    }
}
