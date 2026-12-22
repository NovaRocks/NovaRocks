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

//! Project the actual Apply reply in request order. A dropped job is settled after join.
use super::report::{Reporter, SendOutcome};
use crate::{
    rpc::task_transport::wire::{self, SentOperation},
    task_execution::{
        intent::{AckPayload, OperationAcknowledgement},
        operation::OperationDispatchResult,
    },
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_coordinator_rpc::apply::ApplyReply;
use std::collections::VecDeque;

pub(super) struct AcceptedReceipts<'a> {
    pending: VecDeque<SentOperation>,
    reports: &'a Reporter,
}
impl<'a> AcceptedReceipts<'a> {
    pub(super) fn new(sent: Vec<SentOperation>, reports: &'a Reporter) -> Self {
        Self {
            pending: sent.into(),
            reports,
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub(super) fn record_cleanup_submissions(&self, waits: &[Option<u64>]) {
        use crate::rpc::task_transport::wire::AckAddress;
        use novarocks_execution_types::OperationKind;
        for (item, wait) in self.pending.iter().zip(waits) {
            let (AckAddress::NodeExecution(p), Some(wait)) = (item.address, wait) else {
                continue;
            };
            let kind = match item.kind {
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

    pub(super) fn report_submission(&mut self, clock: &dyn MonotonicClock) {
        self.reports.progress(SendOutcome::Submitted, clock.now());
    }
    fn next(&mut self, ack: OperationAcknowledgement, violation: bool) {
        let item = self
            .pending
            .pop_front()
            .expect("a checked response cannot outnumber its original request");
        assert_eq!(
            item.operation_id,
            ack.operation_id(),
            "canonical request order is unchanged"
        );
        self.reports.result(SendOutcome::Operation {
            acknowledgement: ack,
            violation,
        });
    }
    pub(crate) fn uniform(&mut self, dispatch: OperationDispatchResult) {
        while let Some(item) = self.pending.front() {
            self.next(
                OperationAcknowledgement::from_dispatch_result(
                    item.operation_id,
                    item.kind,
                    dispatch,
                    AckPayload::None,
                ),
                dispatch == OperationDispatchResult::ApplyReplyContractViolation,
            );
        }
    }
    pub(super) fn len(&self) -> usize {
        self.pending.len()
    }
    pub(super) fn response(
        &mut self,
        response: ApplyReply,
        #[cfg(novarocks_dev_controls)] probe: Option<&crate::test_session::control_rpc::ControlRpc>,
    ) {
        let sent = self.pending.make_contiguous();
        for projection in response
            .project(sent)
            .into_iter()
            .map(wire::project_receipt)
        {
            if let Some(detail) = projection.unreadable_ack.as_ref() {
                tracing::warn!(detail=%detail,"task operation acknowledgement is unreadable");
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
use crate::rpc::task_transport::wire::EncodedMethodRequest;
#[cfg(any(test, novarocks_dev_controls))]
use crate::rpc::transport::Client;
use novarocks_coordinator_rpc::apply::ReadyApply;
pub(super) async fn send_operations_in(
    #[cfg(any(test, novarocks_dev_controls))] client: &Client,
    request: EncodedMethodRequest,
    expires_at: tokio::time::Instant,
    receipts: &mut AcceptedReceipts<'_>,
    clock: &dyn MonotonicClock,
    selected: ReadyApply,
) -> Result<(), OperationDispatchResult> {
    #[cfg(novarocks_dev_controls)]
    let cleanup_probe = client
        .control_rpc()
        .and_then(|control| control.subscription_scope())
        .and_then(|scope| match &request {
            EncodedMethodRequest::Control(batch) => Some((
                scope,
                batch
                    .operations
                    .iter()
                    .map(|operation| operation.envelope.as_ref().map(|e| e.max_wait_millis))
                    .collect::<Vec<_>>(),
            )),
            EncodedMethodRequest::Ordinary(_) => None,
        });

    let reply = selected
        .submit(request, receipts.len(), expires_at, || {
            #[cfg(test)]
            client.observe_apply(crate::rpc::transport::ApplyEvent::Submitted);
            receipts.report_submission(clock);
            #[cfg(novarocks_dev_controls)]
            if let Some((scope, waits)) = &cleanup_probe
                && scope.is_active()
            {
                receipts.record_cleanup_submissions(waits);
            }
        })
        .await?;
    receipts.response(
        reply,
        #[cfg(novarocks_dev_controls)]
        client.control_rpc(),
    );
    Ok(())
}
