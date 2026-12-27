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
use crate::intent::{AckPayload, OperationAcknowledgement};
use novarocks_coordination_types::MonotonicClock;
use novarocks_coordination_types::OperationDispatchResult;

use crate::intent::SentOperation;
use std::collections::VecDeque;

pub struct AcceptedReceipts<'a> {
    pending: VecDeque<SentOperation>,
    reports: &'a Reporter,
}
impl<'a> AcceptedReceipts<'a> {
    pub fn new(sent: Vec<SentOperation>, reports: &'a Reporter) -> Self {
        Self {
            pending: sent.into(),
            reports,
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub fn record_cleanup_submissions(&self, waits: &[Option<u64>]) {
        use crate::intent::AckAddress;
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

    pub fn report_submission(&mut self, clock: &dyn MonotonicClock) {
        self.reports.progress(SendOutcome::Submitted, clock.now());
    }
    pub fn next(&mut self, ack: OperationAcknowledgement, violation: bool) {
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
    pub fn uniform(&mut self, dispatch: OperationDispatchResult) {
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
    pub fn len(&self) -> usize {
        self.pending.len()
    }
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
    pub fn pending(&mut self) -> &[SentOperation] {
        self.pending.make_contiguous()
    }
}
