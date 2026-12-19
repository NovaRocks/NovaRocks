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

//! First-wins original receipt custody. Pure P05 projections classify wire
//! evidence; neither this guard nor the host chooses a retry or protocol exit.
use super::{SendKey, send_reports::SendReports};
use crate::{
    rpc::task_transport::wire::{self, AckAddress, SentOperation},
    task_execution::{
        host::failure_lifecycle::LifecycleStarts,
        intent::{AckPayload, OperationAcknowledgement},
        operation::OperationDispatchResult,
    },
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_execution_types::OperationOutcome;
use novarocks_proto::novarocks as proto;
use std::collections::VecDeque;

pub(crate) struct PendingReceipt {
    pub(crate) key: SendKey,
    pub(crate) sent: SentOperation,
}
pub(crate) struct AcceptedReceipts {
    pending: VecDeque<PendingReceipt>,
    reports: SendReports,
}
impl AcceptedReceipts {
    pub(super) fn new(sent: Vec<PendingReceipt>, reports: SendReports) -> Self {
        Self {
            pending: sent.into(),
            reports,
        }
    }
    pub(super) fn record_lifecycle_starts(&self, starts: &LifecycleStarts) {
        for item in &self.pending {
            let node_execution = match item.sent.address {
                AckAddress::NodeExecution(node_execution) => node_execution,
                AckAddress::Task(_) | AckAddress::None => continue,
            };
            starts.record(node_execution);
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn record_cleanup_submissions(&self, waits: &[Option<u64>]) {
        use novarocks_execution_types::OperationKind;
        for (item, wait) in self.pending.iter().zip(waits) {
            let (AckAddress::NodeExecution(p), Some(wait)) = (item.sent.address, wait) else {
                continue;
            };
            let kind = match item.sent.kind {
                OperationKind::ReleaseNodeExecution => "Release",
                OperationKind::AbortNodeExecution => "Abort",
                _ => continue,
            };
            let execution = p.query_execution_id();
            eprintln!(
                "{} execution_id={}:{}:{} backend={} kind={kind} wait_ms={wait}",
                novarocks_observation_markers::NODE_EXECUTION_CLEANUP_SENT,
                execution.query_id().high(),
                execution.query_id().low(),
                execution.attempt_id().get(),
                p.worker_process_id()
            );
        }
    }

    pub(super) fn report_submission(&self, clock: &dyn MonotonicClock) {
        self.reports.send_started(clock.now());
    }
    fn next(&mut self, ack: OperationAcknowledgement, violation: bool) {
        let item = self
            .pending
            .pop_front()
            .expect("a checked response cannot outnumber its original request");
        assert_eq!(
            item.key.operation,
            ack.operation_id(),
            "canonical request order is unchanged"
        );
        self.reports.record_ack(item.key, ack, violation);
    }
    pub(crate) fn uniform(&mut self, dispatch: OperationDispatchResult) {
        while let Some(item) = self.pending.front() {
            self.next(
                OperationAcknowledgement::from_dispatch_result(
                    item.key.operation,
                    item.sent.kind,
                    dispatch,
                    AckPayload::None,
                ),
                dispatch == OperationDispatchResult::ApplyReplyContractViolation,
            );
        }
    }
    pub(super) fn response(
        &mut self,
        response: proto::ApplyTaskOperationsResponse,
        #[cfg(novarocks_dev_controls)] probe: Option<&crate::test_session::control_rpc::ControlRpc>,
        on_identity_mismatch: impl FnOnce(),
    ) {
        let sent = self
            .pending
            .iter()
            .map(|item| item.sent)
            .collect::<Vec<_>>();
        let mut on_identity_mismatch = Some(on_identity_mismatch);
        for projection in wire::project_apply_response(&sent, &response) {
            if let Some(detail) = projection.unreadable_ack.as_ref() {
                tracing::warn!(detail=%detail,"task operation acknowledgement is unreadable");
            }
            if projection.acknowledgement.worker_outcome()
                == Some(OperationOutcome::IdentityMismatch)
                && let Some(retire) = on_identity_mismatch.take()
            {
                retire();
            }
            #[cfg(novarocks_dev_controls)]
            if let Some(probe) = probe
                && !projection.reply_contract_violation
                && projection.acknowledgement.is_applied()
                && let AckPayload::Update(receipt) = projection.acknowledgement.payload()
            {
                probe.observe_exchange_open(receipt, projection.acknowledgement.operation_id());
            }
            self.next(
                projection.acknowledgement,
                projection.reply_contract_violation,
            );
        }
    }
}
impl Drop for AcceptedReceipts {
    fn drop(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        // An unobserved outcome cannot prove the Worker did not receive it.
        self.uniform(OperationDispatchResult::TransportUnknown);
    }
}
