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

use super::{
    CustodyError, OriginalTransportJoinObligation, actor_result::ReturnedActorTransportResult,
};
use crate::task_execution::host::transport::{
    SendReportRetirement, SendReportRetirementStep, SendReportReturn,
};
use novarocks_control_runtime::{
    actor_turn::ActorTurnError, obligation::ReservationObligation, transaction::ScopeHandle,
};
use std::task::{Context, Poll};
use tokio::runtime::Handle;

#[must_use = "retain each original refused proof and its actual failure"]
#[allow(
    dead_code,
    reason = "Failed retirement transfers unresolved receipts and typed causes to their original failure owner."
)]
pub(crate) enum TransportRetirementError {
    Custody(CustodyError),
    ReportInput(ActorTurnError),
}

#[must_use]
#[expect(
    clippy::large_enum_variant,
    reason = "A bounded retirement turn moves the original send report back to its source by value."
)]
pub(crate) enum TransportRetirementStep {
    Advanced,
    Scanned,
    Report(SendReportReturn),
    Retired,
}

/// Drive the actual Join, physical queue release and report retirement independently.
#[must_use = "drive or retain the original transport and cleanup custody"]
pub(crate) struct TransportRetirement {
    original: OriginalTransportJoinObligation,
    joining: bool,
    queue: Option<ReservationObligation>,
    reports: Option<SendReportRetirement>,
    report_scan_remaining: usize,
    failed: bool,
    retired: bool,
}

impl TransportRetirement {
    pub(crate) fn new(original: OriginalTransportJoinObligation) -> Self {
        Self {
            original,
            joining: true,
            queue: None,
            reports: None,
            report_scan_remaining: 0,
            failed: false,
            retired: false,
        }
    }

    pub(crate) fn original(&self) -> &OriginalTransportJoinObligation {
        &self.original
    }

    pub(crate) fn scope(&self) -> &ScopeHandle {
        &self.original.transport_registration.scope
    }

    pub(super) fn retain_unresolved(&mut self) {
        self.failed = true;
    }

    pub(crate) fn take_actor_result(
        &mut self,
    ) -> Result<Option<ReturnedActorTransportResult>, ReturnedActorTransportResult> {
        let Some(mut result) = self.original.take_actor_result() else {
            return Ok(None);
        };
        match result.take_send_report_retirement() {
            Ok(reports) => {
                self.report_scan_remaining = reports.as_ref().map_or(0, |r| r.positions());
                self.reports = reports;
                Ok(Some(result))
            }
            Err(_) => {
                self.failed = true;
                Err(result)
            }
        }
    }

    /// One charged continuation. Pending depends on original Join/Backend
    /// wakes or on the caller's original input/Work retirement progress.
    pub(crate) fn poll_step(
        &mut self,
        runtime: &Handle,
        cx: &mut Context<'_>,
    ) -> Poll<Result<TransportRetirementStep, TransportRetirementError>> {
        if self.retired || self.failed {
            return Poll::Pending;
        }
        let result = self.advance(runtime, cx);
        match &result {
            Poll::Ready(Err(_)) => self.failed = true,
            Poll::Ready(Ok(TransportRetirementStep::Retired)) => self.retired = true,
            _ => (),
        }
        result
    }

    fn advance(
        &mut self,
        _runtime: &Handle,
        cx: &mut Context<'_>,
    ) -> Poll<Result<TransportRetirementStep, TransportRetirementError>> {
        use TransportRetirementError as Error;
        use TransportRetirementStep::{Advanced, Retired};
        if self.joining {
            self.queue = std::task::ready!(self.original.poll_shared_completion(cx))
                .map_err(Error::Custody)?;
            self.joining = false;
            return Poll::Ready(Ok(Advanced));
        }
        if let Some(queue) = &mut self.queue {
            let remaining = queue
                .resources()
                .map_err(CustodyError::from)
                .map_err(Error::Custody)?;
            queue
                .release_quota_with_keyed(&remaining.quota, remaining.keyed.as_ref())
                .map_err(CustodyError::from)
                .map_err(Error::Custody)?;
            queue
                .finish()
                .map_err(CustodyError::from)
                .map_err(Error::Custody)?;
            self.queue = None;
            return Poll::Ready(Ok(Advanced));
        }
        if let Some(reports) = &mut self.reports {
            self.report_scan_remaining -= 1;
            match reports.advance().map_err(Error::ReportInput)? {
                SendReportRetirementStep::Advanced(returned) => {
                    self.report_scan_remaining = reports.positions();
                    return Poll::Ready(Ok(
                        returned.map_or(Advanced, TransportRetirementStep::Report)
                    ));
                }
                SendReportRetirementStep::Pending if self.report_scan_remaining != 0 => {
                    return Poll::Ready(Ok(TransportRetirementStep::Scanned));
                }
                SendReportRetirementStep::Pending => {
                    // This pass only inspected busy or closed positions.
                    // Check Backend readiness, then wait for an actual wake.
                    self.report_scan_remaining = reports.positions();
                }
                SendReportRetirementStep::Retired => {
                    self.reports = None;
                    return Poll::Ready(Ok(Advanced));
                }
            }
        }
        if self.reports.is_none() && self.original.try_retire().map_err(Error::Custody)? {
            return Poll::Ready(Ok(Retired));
        }
        let reaped = self
            .original
            .transport_registration
            .scope
            .reap_ready(1)
            .map_err(CustodyError::from)
            .map_err(Error::Custody)?;
        if reaped != 0 {
            Poll::Ready(Ok(Advanced))
        } else {
            Poll::Pending
        }
    }
}
