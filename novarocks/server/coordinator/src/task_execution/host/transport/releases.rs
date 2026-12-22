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

//! Actual retirement of rich transport captures returned to the host.

use super::{AttemptCallSource, call_source::TransportRelease};
use crate::task_execution::host::{
    adapter::AttemptNotice,
    custody::{CustodyError, HostDisposal},
    observations::{ObservationError, backing, host_turn::OrderedObservationHost},
};
use novarocks_control_runtime::{obligation::WorkRetirementObserver, transaction::RuntimeError};
use novarocks_control_runtime_core::{capacity::CapacityError, scope::ScopeError};
use novarocks_workload_control::WorkOwner;
use std::{
    any::Any,
    collections::VecDeque,
    mem::ManuallyDrop,
    sync::{Arc, Weak},
    task::{Context, Poll, Waker},
};
use tokio::{runtime::Handle, task::JoinError};

type Original = Box<dyn Any + Send>;

/// Constructed only by the original AP Source after its real producer and
/// both original LP fact positions closed. The index is retained from the
/// same activation link, never used to issue Work or reconstruct an author.
/// Checked by the original metadata disposal body and its real Join/header.
/// This value has no Drop completion; issuance alone cannot return the author.
#[must_use = "Return the same original author through its actual metadata work"]
pub(super) struct OriginalInputAuthorReturnObligation {
    bank: Weak<crate::control_runtime::logical::LogicalInputBank>,
    index: usize,
    endpoints: Arc<crate::task_execution::host::port::AttemptPortEndpoints>,
}
impl OriginalInputAuthorReturnObligation {
    pub(super) fn after_close(
        bank: Weak<crate::control_runtime::logical::LogicalInputBank>,
        index: usize,
        endpoints: Arc<crate::task_execution::host::port::AttemptPortEndpoints>,
    ) -> Option<Self> {
        (endpoints.producer_exited() && endpoints.facts.is_closed()).then_some(Self {
            bank,
            index,
            endpoints,
        })
    }
}
async fn return_original_input_author(original: OriginalInputAuthorReturnObligation) {
    assert!(original.endpoints.producer_exited() && original.endpoints.facts.is_closed());
    let bank = original
        .bank
        .upgrade()
        .expect("same LP inventory outlives its original AP child");
    let mut loan = bank
        .loan()
        .await
        .expect("issued original AP input author is not retired");
    loan.ap_inputs_closed_after_producer_exit(original.index)
        .unwrap_or_else(|original| std::panic::panic_any(original));
}

pub(super) enum ReleaseCapture {
    BackendOriginals(
        Box<crate::query_execution::backend_execution_adapter::AttemptSourceOriginalsObligation>,
    ),
    FailureResidual(
        Arc<crate::task_execution::host::failure_residual::OriginalFailureResidualRecord>,
    ),
    InputAuthor(OriginalInputAuthorReturnObligation),
    Original(Original),
    Transport(TransportRelease),
    Subscription(WorkOwner),
    Observations(OrderedObservationHost),
    Notice(Arc<AttemptNotice>),
}

impl ReleaseCapture {
    pub(super) fn dispose(self) {
        match self {
            Self::BackendOriginals(original) => original.dispose_on_executor(),
            Self::FailureResidual(original) => original.dispose_on_executor(),
            Self::InputAuthor(original) => std::panic::resume_unwind(Box::new(original)),
            Self::Original(original) => drop(original),
            Self::Transport(original) => original.dispose(),
            Self::Subscription(owner) => owner.complete_after_terminal_cancel_settled(),
            Self::Observations(owner) => owner.close_on_executor(),
            Self::Notice(notice) => crate::task_execution::host::auxiliary::report_notice(&notice),
        }
    }
}

#[derive(Debug)]
#[allow(
    dead_code,
    reason = "Release refusal retains the original admission or report error with disposal custody."
)]
pub(super) enum ReleaseError {
    Admission(RuntimeError),
    Retirement(CustodyError),
}

#[allow(
    dead_code,
    reason = "A failed release retains the typed cause and original launch, Join and panic evidence."
)]
pub(super) struct ReleaseFailure {
    pub(super) error: ReleaseError,
    pub(super) handoff: Option<Original>,
    pub(super) join: Option<JoinError>,
    pub(super) panic: Option<Original>,
}

enum Disposal {
    Blocking(HostDisposal<ReleaseCapture>),
    InputAuthor(HostDisposal<OriginalInputAuthorReturnObligation>),
}
impl Disposal {
    fn poll_complete(&self, cx: &mut Context<'_>) -> Poll<Result<(), CustodyError>> {
        match self {
            Self::Blocking(original) => original.poll_complete(cx),
            Self::InputAuthor(original) => original.poll_complete(cx),
        }
    }
    fn take_failure(&self) -> (Option<Original>, Option<JoinError>, Option<Original>) {
        match self {
            Self::Blocking(original) => original.take_failure(),
            Self::InputAuthor(original) => original.take_failure(),
        }
    }
}

struct Active {
    header: WorkRetirementObserver,
    original: Disposal,
    _observation_backing: Option<backing::ObservationBackingPin>,
    residual:
        Option<Arc<crate::task_execution::host::failure_residual::OriginalFailureResidualRecord>>,
}

/// One blocking job, one host batch (at most two objects), and the sole
/// refused root-control input. The host stops retiring more batches when its
/// preallocated batch is occupied.
pub(in crate::task_execution::host) struct TransportReleases {
    pending: VecDeque<ManuallyDrop<ReleaseCapture>>,
    refused_root: Option<ManuallyDrop<Original>>,
    active: Option<Active>,
    executor: Handle,
    wake: Waker,
    failed: bool,
}

impl TransportReleases {
    pub(super) fn new(executor: Handle, wake: Waker) -> Self {
        Self {
            pending: VecDeque::with_capacity(2),
            refused_root: None,
            active: None,
            executor,
            wake,
            failed: false,
        }
    }

    pub(super) fn accepts_batch(&self) -> bool {
        !self.failed && self.pending.is_empty()
    }

    pub(super) fn executor(&self) -> &Handle {
        &self.executor
    }

    pub(super) fn wake(&self) -> &Waker {
        &self.wake
    }

    pub(super) fn retain(&mut self, original: ReleaseCapture) {
        assert!(self.pending.len() < 2);
        self.pending.push_back(ManuallyDrop::new(original));
    }

    pub(super) fn retain_refused_root(&mut self, original: Original) {
        assert!(self.refused_root.is_none());
        self.refused_root = Some(ManuallyDrop::new(original));
    }

    pub(super) fn is_empty(&self) -> bool {
        !self.failed
            && self.active.is_none()
            && self.pending.is_empty()
            && self.refused_root.is_none()
    }

    pub(super) fn has_work(&self) -> bool {
        !self.failed && !self.is_empty()
    }

    pub(in crate::task_execution::host) fn backing_bytes() -> Result<usize, ObservationError> {
        let blocking = HostDisposal::<ReleaseCapture>::backing_layouts()
            .map_err(|_| ObservationError::Budget)?;
        let asynchronous =
            HostDisposal::<OriginalInputAuthorReturnObligation>::future_backing_layouts(
                return_original_input_author,
            )
            .map_err(|_| ObservationError::Budget)?;
        // There is still ONE sequential Active. Both the actual boxed inner
        // metadata future and its obligated carrier are priced; the original
        // inventory/endpoints already have their original Source allocation.
        let blocking = backing::sum(blocking.map(|layout| layout.size()))?;
        let asynchronous = backing::sum(asynchronous.map(|layout| layout.size()))?;
        backing::sum([
            std::mem::size_of::<Self>(),
            backing::array::<ManuallyDrop<ReleaseCapture>>(2)?,
            blocking.max(asynchronous),
        ])
    }

    pub(super) fn progress(&mut self, author: &AttemptCallSource) -> Result<bool, ReleaseFailure> {
        if self.failed {
            return Ok(false);
        }
        if let Some(active) = &self.active {
            match active
                .original
                .poll_complete(&mut Context::from_waker(&self.wake))
            {
                Poll::Pending => return Ok(false),
                Poll::Ready(Ok(())) => match author.reap_disposal(&active.header) {
                    Ok(true) => {
                        if let Some(original) = &active.residual {
                            original.disposal_retired();
                        }
                        self.active = None;
                        return Ok(true);
                    }
                    Ok(false) => return Ok(false),
                    Err(error) => return Err(self.admission_failure(error)),
                },
                Poll::Ready(Err(error)) => {
                    self.failed = true;
                    let (handoff, join, panic) = active.original.take_failure();
                    return Err(ReleaseFailure {
                        error: ReleaseError::Retirement(error),
                        handoff,
                        join,
                        panic,
                    });
                }
            }
        }
        if self.pending.is_empty() && self.refused_root.is_none() {
            return Ok(false);
        }
        let work = match author.reserve_disposal() {
            Ok(work) => work,
            Err(
                RuntimeError::Scope(ScopeError::GenerationMismatch)
                | RuntimeError::Capacity(CapacityError::Scope(ScopeError::GenerationMismatch)),
            ) => {
                // A concurrent owner failure advanced the same original
                // Scope. The next host visit derives Cleanup in that epoch.
                return Ok(true);
            }
            Err(error) => return Err(self.admission_failure(error)),
        };
        let original = self
            .pending
            .pop_front()
            .or_else(|| {
                self.refused_root.take().map(|root| {
                    ManuallyDrop::new(ReleaseCapture::Original(ManuallyDrop::into_inner(root)))
                })
            })
            .expect("original pending transport release");
        let original = ManuallyDrop::into_inner(original);
        let observation_backing = match &original {
            ReleaseCapture::Observations(original) => original.backing_pin(),
            _ => None,
        };
        let residual = match &original {
            ReleaseCapture::FailureResidual(original) => Some(original.clone()),
            _ => None,
        };
        let header = work.work().retirement_observer();
        let original = match original {
            ReleaseCapture::InputAuthor(original) => Disposal::InputAuthor(
                HostDisposal::start_future(
                    &self.executor,
                    work,
                    author.observer(),
                    original,
                    return_original_input_author,
                )
                .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused))),
            ),
            original => Disposal::Blocking(
                HostDisposal::start(
                    &self.executor,
                    work,
                    author.observer(),
                    original,
                    ReleaseCapture::dispose,
                )
                .unwrap_or_else(|refused| std::panic::resume_unwind(Box::new(refused))),
            ),
        };
        self.active = Some(Active {
            header,
            original,
            _observation_backing: observation_backing,
            residual,
        });
        Ok(true)
    }

    fn admission_failure(&mut self, error: RuntimeError) -> ReleaseFailure {
        self.failed = true;
        ReleaseFailure {
            error: ReleaseError::Admission(error),
            handoff: None,
            join: None,
            panic: None,
        }
    }
}
