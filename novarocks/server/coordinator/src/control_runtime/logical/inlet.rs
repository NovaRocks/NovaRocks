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

//! One original, prepaid standing position. The outer logical Source retains
//! its same ReportedWork; this inlet neither admits Work nor certifies its exit.

use crate::control_runtime::actor::{CoordinatorActor, CoordinatorInput};
use futures::task::AtomicWaker;
use novarocks_control_runtime::actor_turn::{ActorTurnError, StandingInputObligation};
use novarocks_control_runtime_core::identity::InputId;
use novarocks_logical_execution::LogicalSourceId;
use novarocks_query::api::{
    LogicalFactSource, LogicalFuture, LogicalHostFact, LogicalSourceClosed, LogicalSourceKind,
    LogicalSourceRefusal,
};
use std::{
    sync::{
        Arc, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum InletFailureCause {
    WrongKind,
    Kernel(ActorTurnError),
}
/// The original rejected passive input goes to the Source's already-paid
/// failure custodian. It is never queued or replayed by this inlet. The
/// exact fields remain retained with that raw packet, without a second decision.
pub(super) struct InletFailure {
    pub(super) _source: LogicalSourceId,
    pub(super) _expected: LogicalSourceKind,
    pub(super) _cause: InletFailureCause,
    pub(super) _original: CoordinatorInput,
}
pub(super) type InletFailureCallback = Arc<dyn Fn(InletFailure) + Send + Sync>;

#[derive(Default)]
struct IngressCloseState {
    closed: AtomicBool,
    waiter: AtomicWaker,
}
/// Passive observation of the original ingress fence and pending send
/// settlement. This retains no Shared, standing position, Work or owner, and
/// proves neither producer exit nor physical role/resource exit.
/// Clones share one original observer registration for the Registry waiter.
#[derive(Clone)]
pub(crate) struct LogicalIngressCloseObserver {
    state: Arc<IngressCloseState>,
}
impl LogicalIngressCloseObserver {
    pub(crate) fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.state.closed.load(Ordering::Acquire) {
            return Poll::Ready(());
        }
        self.state.waiter.register(cx.waker());
        if self.state.closed.load(Ordering::Acquire) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

struct State {
    position: Option<StandingInputObligation<CoordinatorActor>>,
    submitted: Option<InputId>,
    submission_unsettled: bool,
    closing: bool,
    closed: bool,
    failure_reported: bool,
    frames: usize,
    host_waiting_loan: bool,
    host_waiting_frames: bool,
    sender_waiting_loan: Option<Waker>,
}
struct Shared {
    source: LogicalSourceId,
    kind: LogicalSourceKind,
    state: Mutex<State>,
    retired_or_closed: Notify,
    host: Waker,
    fail_owner: InletFailureCallback,
    admission_closed: Option<Arc<AtomicBool>>,
    ingress_close: Arc<IngressCloseState>,
}
fn wake_after_return(wake: impl FnOnce()) {
    if std::thread::panicking() {
        // The original loan/frame is already stable. A secondary foreign
        // waker panic must not replace the work's primary unwind.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(wake));
    } else {
        wake();
    }
}
impl Shared {
    fn publish_ingress_closed(&self) {
        if self.ingress_close.closed.load(Ordering::Acquire) {
            return;
        }
        let ready = {
            let state = self.lock();
            state.closed
                || (state.closing || self.admission_closed())
                    && state.submitted.is_none()
                    && !state.submission_unsettled
                    && state.frames == 0
                    && state.position.is_some()
        };
        if ready && !self.ingress_close.closed.swap(true, Ordering::AcqRel) {
            // The original custody metadata is stable before any foreign wake.
            // Later rejected frames and read-only host loans cannot reopen it.
            self.ingress_close.waiter.wake();
        }
    }
    fn admission_closed(&self) -> bool {
        self.admission_closed
            .as_ref()
            .is_some_and(|gate| gate.load(Ordering::Acquire))
    }
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn close(&self) {
        let wake_sender = {
            let mut state = self.lock();
            if state.closing {
                return;
            }
            state.closing = true;
            state.sender_waiting_loan.take()
        };
        self.publish_ingress_closed();
        // A close is a real state change. Neither a Busy check nor a loan
        // return sends this notification.
        self.retired_or_closed.notify_waiters();
        if let Some(waker) = wake_sender {
            waker.wake();
        }
        self.host.wake_by_ref();
    }
    fn fail(&self, cause: InletFailureCause, original: CoordinatorInput) {
        let report = {
            let mut state = self.lock();
            if state.failure_reported {
                false
            } else {
                state.failure_reported = true;
                true
            }
        };
        self.close();
        if report {
            (self.fail_owner)(InletFailure {
                _source: self.source,
                _expected: self.kind,
                _cause: cause,
                _original: original,
            });
        }
    }
    fn host_loan(self: &Arc<Self>) -> Option<PositionLoanObligation> {
        let mut state = self.lock();
        if state.closed {
            return None;
        }
        match state.position.take() {
            Some(position) => Some(PositionLoanObligation {
                shared: Arc::clone(self),
                position: Some(position),
            }),
            None => {
                state.host_waiting_loan = true;
                None
            }
        }
    }
    fn sender_loan(self: &Arc<Self>) -> SendPosition {
        let mut state = self.lock();
        if state.closing || self.admission_closed() {
            SendPosition::Closed
        } else if state.submitted.is_some() || state.submission_unsettled {
            SendPosition::Retirement
        } else if let Some(position) = state.position.take() {
            // Until the SAME position returns, a caller unwind may leave an
            // actual kernel fill without its local submitted-id assignment.
            state.submission_unsettled = true;
            SendPosition::Loan(PositionLoanObligation {
                shared: Arc::clone(self),
                position: Some(position),
            })
        } else {
            SendPosition::Availability
        }
    }
    fn poll_sender_availability(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.lock();
        if state.closing || self.admission_closed() || state.position.is_some() {
            Poll::Ready(())
        } else {
            // &mut LogicalInletSender admits at most one live send waiter.
            // This is one requested availability wake, not another input slot.
            if state
                .sender_waiting_loan
                .as_ref()
                .is_none_or(|old| !old.will_wake(cx.waker()))
            {
                state.sender_waiting_loan = Some(cx.waker().clone());
            }
            Poll::Pending
        }
    }
}

enum SendPosition {
    Loan(PositionLoanObligation),
    Retirement,
    Availability,
    Closed,
}

/// Checked on normal return and unwinding. Drop returns the SAME position
/// before invoking a foreign waker and never reports producer/capture exit.
#[must_use = "return the original standing-position loan"]
struct PositionLoanObligation {
    shared: Arc<Shared>,
    position: Option<StandingInputObligation<CoordinatorActor>>,
}
impl PositionLoanObligation {
    fn position(&self) -> &StandingInputObligation<CoordinatorActor> {
        self.position.as_ref().expect("one original position loan")
    }
    fn position_mut(&mut self) -> &mut StandingInputObligation<CoordinatorActor> {
        self.position.as_mut().expect("one original position loan")
    }
}
impl Drop for PositionLoanObligation {
    fn drop(&mut self) {
        let (wake_host, wake_sender) = {
            let mut state = self.shared.lock();
            assert!(
                state.position.is_none(),
                "one standing-position loan exists"
            );
            state.position = self.position.take();
            assert!(state.position.is_some(), "the original loan returns intact");
            (
                std::mem::take(&mut state.host_waiting_loan),
                state.sender_waiting_loan.take(),
            )
        };
        // No producer Notify here: a Busy retirement loan has changed no
        // input capacity and must not spin the sender or installed host.
        wake_after_return(|| {
            self.shared.publish_ingress_closed();
            if wake_host {
                self.shared.host.wake_by_ref();
            }
            if let Some(waker) = wake_sender {
                waker.wake();
            }
        });
    }
}

#[must_use = "the active sender frame remains distinct from original producer Work exit"]
struct SenderFrameObligation {
    shared: Arc<Shared>,
}
impl SenderFrameObligation {
    fn enter(shared: Arc<Shared>) -> Self {
        {
            let mut state = shared.lock();
            state.frames = state.frames.checked_add(1).expect("bounded sender frames");
        }
        Self { shared }
    }
}
impl Drop for SenderFrameObligation {
    fn drop(&mut self) {
        let wake = {
            let mut state = self.shared.lock();
            state.frames = state
                .frames
                .checked_sub(1)
                .expect("one actual sender frame");
            state.sender_waiting_loan = None;
            state.frames == 0 && std::mem::take(&mut state.host_waiting_frames)
        };
        wake_after_return(|| {
            self.shared.publish_ingress_closed();
            if wake {
                self.shared.host.wake_by_ref();
            }
        });
    }
}

/// Host-owned, non-cloneable original role. It has no destructor that invents
/// exit. The kernel retains role credit until progress closes this position.
/// The outer Source must retain the original bound ReportedWork throughout.
#[must_use = "close the original inlet only after actual producer and input retirement"]
pub(super) struct LogicalInletObligation {
    shared: Arc<Shared>,
    sender_taken: bool,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum InletProgress {
    Idle,
    Changed,
    Closed,
}
impl LogicalInletObligation {
    pub(super) fn new(
        position: StandingInputObligation<CoordinatorActor>,
        source: LogicalSourceId,
        kind: LogicalSourceKind,
        host: Waker,
        fail_owner: InletFailureCallback,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                source,
                kind,
                state: Mutex::new(State {
                    position: Some(position),
                    submitted: None,
                    submission_unsettled: false,
                    closing: false,
                    closed: false,
                    failure_reported: false,
                    frames: 0,
                    host_waiting_loan: false,
                    host_waiting_frames: false,
                    sender_waiting_loan: None,
                }),
                retired_or_closed: Notify::new(),
                host,
                fail_owner,
                admission_closed: None,
                ingress_close: Arc::new(IngressCloseState::default()),
            }),
            sender_taken: false,
        }
    }
    /// Installation chooses the SAME execution-wide admission gate before
    /// publishing a weak sender. This flag never certifies producer exit.
    pub(super) fn with_admission_gate(mut self, gate: Arc<AtomicBool>) -> Self {
        Arc::get_mut(&mut self.shared)
            .expect("unpublished original inlet")
            .admission_closed = Some(gate);
        self
    }
    pub(super) fn take_sender(&mut self) -> Result<LogicalInletSender, LogicalSourceRefusal> {
        if self.shared.lock().closing || self.shared.admission_closed() {
            return Err(LogicalSourceRefusal::Closed);
        }
        if self.sender_taken {
            return Err(LogicalSourceRefusal::AlreadyTaken);
        }
        self.sender_taken = true;
        Ok(LogicalInletSender {
            shared: Arc::downgrade(&self.shared),
            source: self.shared.source,
        })
    }
    /// Close admission, not Work/capture custody. Weak handles need not drop.
    pub(super) fn close(&self) {
        self.shared.close();
    }
    /// The execution-wide gate already rejects new senders. A normal Source
    /// drains each admitted sender frame before closing its original inlet,
    /// so gate closure cannot overturn that frame's actual retirement reply.
    /// Failure fencing instead uses close() immediately and preserves Closed.
    pub(super) fn close_after_sender_frames(&self) {
        assert!(
            self.shared.admission_closed(),
            "normal inlet close requires its original admission fence"
        );
        {
            let mut state = self.shared.lock();
            if state.frames != 0 {
                state.host_waiting_frames = true;
                return;
            }
        }
        self.shared.close();
    }
    pub(super) fn ingress_close_observer(&self) -> LogicalIngressCloseObserver {
        self.shared.publish_ingress_closed();
        LogicalIngressCloseObserver {
            state: Arc::clone(&self.shared.ingress_close),
        }
    }
    pub(super) fn is_closed(&self) -> bool {
        self.shared.lock().closed
    }
    /// One paid host visit. producer_exited is the outer Source's actual
    /// original body/capture exit observation, not a gate/terminal/empty flag.
    /// failed means the original actor is kernel-fenced, not logical Failed.
    /// All kernel operations and callbacks occur outside the inlet mutex.
    pub(super) fn progress(
        &mut self,
        producer_exited: bool,
        failed: bool,
    ) -> Result<InletProgress, ActorTurnError> {
        if self.is_closed() {
            return Ok(InletProgress::Closed);
        }
        if failed {
            self.close();
        }
        let Some(mut loan) = self.shared.host_loan() else {
            return Ok(InletProgress::Idle);
        };
        let actual = loan.position().in_flight()?;
        let retired = {
            let mut state = self.shared.lock();
            let unsettled = state.submission_unsettled;
            let retired = match (state.submitted, actual) {
                (Some(held), Some(real)) if held != real => {
                    return Err(ActorTurnError::InputAuthorMismatch);
                }
                // Recover the original kernel fact even if a fill/retirement
                // waker unwound before the local metadata update. No identity
                // or exit is reconstructed from absence of a caller future.
                (None, Some(real)) => {
                    state.submitted = Some(real);
                    false
                }
                (Some(_), None) => {
                    state.submitted = None;
                    true
                }
                _ => false,
            };
            // This visit holds the returned SAME position and has read its
            // actual kernel occurrence. Host scans cannot clear a live loan.
            state.submission_unsettled = false;
            retired || unsettled && actual.is_none()
        };
        let mut changed = retired;
        let mut notify_retired = retired;
        if actual.is_some() {
            if loan.position().retire_ready_after_exit()? {
                self.shared.lock().submitted = None;
                changed = true;
                notify_retired = true;
            } else {
                if failed {
                    match loan.position().take_failed_role_payload() {
                        Ok(Some(original)) => {
                            // CoordinatorInput::Logical contains passive facts only.
                            // Disposal remains outside the inlet mutex.
                            original.dispose()?;
                            changed = true;
                        }
                        // A prior role at the same original Source FIFO must
                        // retire first; this role cannot jump over it.
                        Ok(None) | Err(ActorTurnError::InputAuthorMismatch) => {}
                        Err(error) => return Err(error),
                    }
                }
                return Ok(if changed {
                    InletProgress::Changed
                } else {
                    InletProgress::Idle
                });
            }
        }
        let close_now = {
            let mut state = self.shared.lock();
            if state.closing && state.frames != 0 {
                state.host_waiting_frames = true;
            }
            state.closing && producer_exited && state.frames == 0 && state.submitted.is_none()
        };
        if close_now {
            loan.position_mut().close_after_exit()?;
            self.shared.lock().closed = true;
            changed = true;
        }
        drop(loan);
        if notify_retired {
            self.shared.retired_or_closed.notify_waiters();
        }
        Ok(if self.is_closed() {
            InletProgress::Closed
        } else if changed {
            InletProgress::Changed
        } else {
            InletProgress::Idle
        })
    }
}

/// One weak, non-cloneable endpoint. Dropping it is never producer exit proof.
pub(crate) struct LogicalInletSender {
    shared: Weak<Shared>,
    source: LogicalSourceId,
}
impl LogicalFactSource for LogicalInletSender {
    fn id(&self) -> LogicalSourceId {
        self.source
    }
    fn send(
        &mut self,
        fact: LogicalHostFact,
    ) -> LogicalFuture<'_, Result<(), LogicalSourceClosed>> {
        Box::pin(async move {
            let shared = self.shared.upgrade().ok_or(LogicalSourceClosed)?;
            let _frame = SenderFrameObligation::enter(Arc::clone(&shared));
            if shared.lock().closing || shared.admission_closed() {
                return Err(LogicalSourceClosed);
            }
            let allowed = fact.belongs_to(shared.kind);
            let input = CoordinatorInput::Logical(Box::new(fact.into_input(shared.source)));
            if !allowed {
                shared.fail(InletFailureCause::WrongKind, input);
                return Err(LogicalSourceClosed);
            }
            // This future owns exactly this one passive input. It never
            // buffers another fact or retries a Busy kernel fill.
            let loan = loop {
                let retired = shared.retired_or_closed.notified();
                tokio::pin!(retired);
                retired.as_mut().enable(); // register before checking the original position
                match shared.sender_loan() {
                    SendPosition::Loan(loan) => break loan,
                    SendPosition::Closed => return Err(LogicalSourceClosed),
                    SendPosition::Retirement => retired.await,
                    SendPosition::Availability => {
                        std::future::poll_fn(|cx| shared.poll_sender_availability(cx)).await;
                    }
                }
            };
            let submitted = match loan.position().fill(input) {
                Ok(input) => input,
                Err((error, original)) => {
                    shared.lock().submission_unsettled = false;
                    drop(loan);
                    if matches!(error, ActorTurnError::Closed | ActorTurnError::ActorFailed) {
                        shared.close();
                    } else {
                        shared.fail(InletFailureCause::Kernel(error), original);
                    }
                    return Err(LogicalSourceClosed);
                }
            };
            {
                let mut state = shared.lock();
                assert!(
                    state.submitted.replace(submitted).is_none(),
                    "the sole original position accepts one occurrence"
                );
                state.submission_unsettled = false;
            }
            drop(loan);
            shared.host.wake_by_ref();
            loop {
                let retired = shared.retired_or_closed.notified();
                tokio::pin!(retired);
                retired.as_mut().enable();
                let (same_occurrence, closing) = {
                    let state = shared.lock();
                    (state.submitted == Some(submitted), state.closing)
                };
                if !same_occurrence {
                    return if closing {
                        Err(LogicalSourceClosed)
                    } else {
                        Ok(())
                    };
                }
                // Closing alone cannot acknowledge a submitted occurrence.
                // Even its cancelled waiter leaves this identity in the role.
                retired.await;
            }
        })
    }
}
