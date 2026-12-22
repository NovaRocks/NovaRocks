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

//! Original failure-work handoff and bounded local-custody verification.
//! The logical core decides remote convergence for the original attempt.

use super::{
    auxiliary::AttemptRawFailurePublisher,
    failure_supervisor::FailureCleanupRequest,
    transport::{FailureAttempt, FailureResidualPort},
};
use crate::control_runtime::membership::FrozenMember;
use novarocks_control_runtime::actor_turn::ActorRegistration;
use novarocks_coordination_types::AttemptActivationIdentity;
use std::{
    fmt,
    future::Future,
    mem::ManuallyDrop,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicU8, Ordering},
    },
    task::Waker,
};

pub(crate) struct OriginalFailureResidual {
    pub(crate) request: FailureCleanupRequest,
    pub(crate) attempts: Vec<FailureAttempt>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResidualVerdict {
    LocallyProven,
    TypedRefusal,
    UnresolvedLocalCustody,
}
/// Same original raw objects, retained by the existing passive health observer.
/// ManuallyDrop prevents an observer's last alias from destroying opaque causes
/// on a poller. It allocates no Scope or Work and grants no exit authority.
/// Unproven original capabilities remain here; settled rich remainders still
/// require explicit controlled disposal before their Source can report exit.
#[repr(u8)]
enum ResidualDisposal {
    Retained,
    Issued,
    BodyDropped,
    Retired,
}
struct SelectedResidualFailures {
    // These exact causes remain in custody after selection; retention itself
    // is not another failure decision or an actual-exit receipt.
    _publication: Option<Arc<super::failure_publication::FailurePublicationError>>,
    _root_reply: Option<Arc<super::publication::PublicationError>>,
}
pub(crate) struct OriginalFailureResidualRecord {
    original: Mutex<Option<ManuallyDrop<OriginalFailureResidual>>>,
    verdict: OnceLock<ResidualVerdict>,
    selected: OnceLock<SelectedResidualFailures>,
    disposal: AtomicU8,
}
impl OriginalFailureResidualRecord {
    pub(crate) fn verdict(&self) -> Option<ResidualVerdict> {
        self.verdict.get().copied()
    }
    #[cfg(test)]
    pub(crate) fn original_publication_refusal(
        &self,
    ) -> Option<&Arc<super::failure_publication::FailurePublicationError>> {
        self.selected.get()?._publication.as_ref()
    }
    #[cfg(test)]
    pub(crate) fn original_root_reply_refusal(
        &self,
    ) -> Option<&Arc<super::publication::PublicationError>> {
        self.selected.get()?._root_reply.as_ref()
    }
    /// Called by the SAME credentialed blocking disposal body. A last observer
    /// alias never executes this opaque destructor, and panic never marks it done.
    pub(in crate::task_execution::host) fn dispose_on_executor(&self) {
        assert_eq!(
            self.disposal.load(Ordering::Acquire),
            ResidualDisposal::Issued as u8
        );
        let original = self
            .original
            .lock()
            .expect("original residual disposal")
            .take()
            .expect("same original residual is consumed once");
        drop(ManuallyDrop::into_inner(original));
        self.disposal
            .store(ResidualDisposal::BodyDropped as u8, Ordering::Release);
    }
    /// The original TransportReleases owner calls this only after its actual
    /// HostDisposal Join/report and original header reaping both succeeded.
    pub(in crate::task_execution::host) fn disposal_retired(&self) {
        assert!(
            self.disposal
                .compare_exchange(
                    ResidualDisposal::BodyDropped as u8,
                    ResidualDisposal::Retired as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok(),
            "same original residual disposal actually retired once"
        );
    }
    fn is_retired(&self) -> bool {
        self.disposal.load(Ordering::Acquire) == ResidualDisposal::Retired as u8
    }
    #[cfg(test)]
    pub(in crate::task_execution::host) fn disposal_body_returned(&self) -> bool {
        self.disposal.load(Ordering::Acquire) >= ResidualDisposal::BodyDropped as u8
    }
}
impl fmt::Debug for OriginalFailureResidualRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OriginalFailureResidualRecord")
            .field("verdict", &self.verdict())
            .finish_non_exhaustive()
    }
}
impl fmt::Display for OriginalFailureResidualRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("original attempt failure residual and raw causes retained")
    }
}
impl std::error::Error for OriginalFailureResidualRecord {}

enum Handoff {
    Awaiting,
    Ready(ManuallyDrop<OriginalFailureResidual>),
    Taken,
    Unused,
}
struct ResidualSlot {
    state: Mutex<Handoff>,
    wake: Waker,
}
struct ResidualSink(Weak<ResidualSlot>);
struct RefusedResidual {
    _original: ManuallyDrop<OriginalFailureResidual>,
}
impl FailureResidualPort for ResidualSink {
    fn finish(
        self: Box<Self>,
        request: FailureCleanupRequest,
        attempts: Vec<FailureAttempt>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(async move {
            if !request.unconfirmed.is_empty() {
                tracing::warn!(unconfirmed=?request.unconfirmed,"Worker closure tracking ended without confirmation");
                for attempt in attempts.iter().filter(|a| !a.confirmed()) {
                    match &attempt.result {
                        Ok(result) => {
                            if let Some(last) = &result.receipt {
                                tracing::warn!(send=?last.key, dispatch=?last.dispatch, verdict=?last.verdict, "Last unconfirmed worker closure send");
                            }
                        }
                        Err(error) => {
                            tracing::warn!(?error,request=?attempt.request,"Worker closure send failed")
                        }
                    }
                }
            }
            let original = ManuallyDrop::new(OriginalFailureResidual { request, attempts });
            let Some(slot) = self.0.upgrade() else {
                std::panic::resume_unwind(Box::new(RefusedResidual {
                    _original: original,
                }));
            };
            let mut state = slot
                .state
                .lock()
                .expect("original failure residual handoff");
            if !matches!(*state, Handoff::Awaiting) {
                drop(state);
                std::panic::resume_unwind(Box::new(RefusedResidual {
                    _original: original,
                }));
            }
            *state = Handoff::Ready(original);
            drop(state);
            slot.wake.wake_by_ref();
        })
    }
}

/// Receiving state for the original supervisor's one actual residual. Explicit
/// progress checks its local custody; Drop never certifies resource or host exit.
#[must_use = "Retain the original residual until its actual supervisor and local custody settle"]
pub(crate) struct FailureResidualReceiveObligation {
    registration: ActorRegistration,
    activation: AttemptActivationIdentity,
    members: Arc<[FrozenMember]>,
    slot: Arc<ResidualSlot>,
    raw: AttemptRawFailurePublisher,
    record: Arc<OriginalFailureResidualRecord>,
    received: bool,
    published: bool,
    cursor: usize,
    typed_refusal: bool,
    unresolved: bool,
    unused: bool,
    refusal: Option<ResidualReceiveError>,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ResidualReceiveError {
    MissingOriginal,
    RawObserverUnavailable,
}
pub(crate) struct ResidualProgress {
    pub(crate) units: usize,
    pub(crate) more: bool,
    pub(crate) error: Option<ResidualReceiveError>,
}
impl FailureResidualReceiveObligation {
    pub(crate) fn new(
        registration: ActorRegistration,
        activation: AttemptActivationIdentity,
        members: Arc<[FrozenMember]>,
        wake: Waker,
        raw: AttemptRawFailurePublisher,
    ) -> (Self, Box<dyn FailureResidualPort>) {
        assert!(
            raw.matches(&registration),
            "same original infrastructure raw record"
        );
        assert!(
            members
                .iter()
                .all(|m| m.node_execution.query_execution_id() == activation.execution())
        );
        assert!(
            members
                .windows(2)
                .all(|p| p[0].node_execution < p[1].node_execution)
        );
        let slot = Arc::new(ResidualSlot {
            state: Mutex::new(Handoff::Awaiting),
            wake,
        });
        let sink = Box::new(ResidualSink(Arc::downgrade(&slot)));
        (
            Self {
                registration,
                activation,
                members,
                slot,
                raw,
                record: Arc::new(OriginalFailureResidualRecord {
                    original: Mutex::new(None),
                    verdict: OnceLock::new(),
                    selected: OnceLock::new(),
                    disposal: AtomicU8::new(ResidualDisposal::Retained as u8),
                }),
                received: false,
                published: false,
                cursor: 0,
                typed_refusal: false,
                unresolved: false,
                unused: false,
                refusal: None,
            },
            sink,
        )
    }
    pub(crate) fn matches(
        &self,
        registration: &ActorRegistration,
        activation: AttemptActivationIdentity,
    ) -> bool {
        self.registration.same_registration(registration) && self.activation == activation
    }
    pub(crate) fn record(&self) -> Option<&Arc<OriginalFailureResidualRecord>> {
        self.received.then_some(&self.record)
    }
    /// supervisor_exited is present only after the SAME supervisor's actual
    /// Join, result/report, input retirement and header reap. Its bool records
    /// whether that original AP actually failed, never a guessed terminal.
    pub(crate) fn progress(
        &mut self,
        budget: usize,
        supervisor_exited: Option<bool>,
    ) -> ResidualProgress {
        let mut out = ResidualProgress {
            units: 0,
            more: false,
            error: self.refusal,
        };
        if self.refusal.is_some() || self.unused || self.received && self.record.verdict().is_some()
        {
            return out;
        }
        if budget == 0 {
            out.more = true;
            return out;
        }
        if !self.received {
            out.units += 1;
            let mut state = self
                .slot
                .state
                .lock()
                .expect("original failure residual handoff");
            match &*state {
                Handoff::Awaiting if supervisor_exited == Some(false) => {
                    *state = Handoff::Unused;
                    self.unused = true;
                    return out;
                }
                Handoff::Awaiting if supervisor_exited == Some(true) => {
                    self.refusal = Some(ResidualReceiveError::MissingOriginal);
                    out.error = self.refusal;
                    return out;
                }
                Handoff::Awaiting => return out,
                Handoff::Ready(_) => {}
                Handoff::Taken | Handoff::Unused => unreachable!("same one-shot residual receiver"),
            }
            let Handoff::Ready(original) = std::mem::replace(&mut *state, Handoff::Taken) else {
                unreachable!()
            };
            // The raw payload moves once; no opaque destructor or notification
            // occurs while the handoff metadata mutex is held.
            drop(state);
            let mut destination = self
                .record
                .original
                .lock()
                .expect("original raw receiving record");
            assert!(destination.is_none(), "one original residual payload");
            *destination = Some(original);
            drop(destination);
            self.received = true;
        }
        let record = &self.record;
        if !self.published {
            if out.units == budget {
                out.more = true;
                return out;
            }
            out.units += 1;
            if self.raw.publish(record.clone()).is_err() {
                self.refusal = Some(ResidualReceiveError::RawObserverUnavailable);
                out.error = self.refusal;
                return out;
            }
            self.published = true;
            let held = record
                .original
                .lock()
                .expect("original residual local facts");
            let original = held.as_ref().expect("same retained raw original");
            assert!(
                record
                    .selected
                    .set(SelectedResidualFailures {
                        _publication: original.request.publication.as_ref().err().cloned(),
                        _root_reply: original
                            .request
                            .root_reply
                            .as_ref()
                            .and_then(|r| r.as_ref().err())
                            .cloned(),
                    })
                    .is_ok(),
                "one original typed residual selection"
            );
            self.typed_refusal = original.request.publication.is_err()
                || original
                    .request
                    .root_reply
                    .as_ref()
                    .is_some_and(Result::is_err);
            // This is the original queued/tail disposal proof, not a business
            // rejection. Its Err never certifies that those local captures exited.
            self.unresolved = original.request.observation_drain.is_err();
        }
        let held = record
            .original
            .lock()
            .expect("original residual local facts");
        let original = held.as_ref().expect("same retained raw original");
        let count = original.attempts.len();
        while self.cursor < count && out.units < budget {
            let index = self.cursor;
            self.cursor += 1;
            out.units += 1;
            let attempt = &original.attempts[index];
            let node = attempt.request.node_execution();
            self.typed_refusal |= (index > 0
                && original.attempts[index - 1].request.node_execution() >= node)
                || self
                    .members
                    .binary_search_by_key(&node, |m| m.node_execution)
                    .is_err();
            // A refusal or unknown remote verdict is not by itself evidence
            // that this original transport still has live local work.
            self.unresolved |= attempt
                .result
                .as_ref()
                .is_err_and(|error| error.exit_unproven());
        }
        drop(held);
        if self.cursor == count && supervisor_exited.is_some() {
            if out.units == 0 {
                out.units = 1;
            }
            self.typed_refusal |= supervisor_exited == Some(false);
            let verdict = if self.unresolved {
                ResidualVerdict::UnresolvedLocalCustody
            } else if self.typed_refusal {
                ResidualVerdict::TypedRefusal
            } else {
                ResidualVerdict::LocallyProven
            };
            assert!(
                record.verdict.set(verdict).is_ok(),
                "one original local residual verdict"
            );
            if !self.raw.verdict_committed(record) {
                self.refusal = Some(ResidualReceiveError::RawObserverUnavailable);
                out.error = self.refusal;
            }
        } else {
            // Actual supervisor exit supplies the later wake. Do not spin on
            // an empty receiver or on a still-running original Join.
            out.more = self.cursor < count;
        }
        out
    }
    pub(crate) fn ready_for_disposal(&self) -> bool {
        self.unused
            || self.refusal.is_none()
                && self.published
                && self.received
                && matches!(
                    self.record.verdict(),
                    Some(ResidualVerdict::LocallyProven | ResidualVerdict::TypedRefusal)
                )
    }
    pub(crate) fn needs_disposal(&self) -> bool {
        !self.unused
            && self.ready_for_disposal()
            && self.record.disposal.load(Ordering::Acquire) == ResidualDisposal::Retained as u8
    }

    pub(in crate::task_execution::host) fn backing_bytes()
    -> Result<usize, super::observations::ObservationError> {
        use super::observations::backing;
        backing::sum([
            std::mem::size_of::<Self>(),
            AttemptRawFailurePublisher::backing_bytes()?,
            backing::arc::<ResidualSlot>()?.size(),
            backing::arc::<OriginalFailureResidualRecord>()?.size(),
            std::alloc::Layout::new::<ResidualSink>().size(),
        ])
    }

    pub(crate) fn take_disposal(&self) -> Option<Arc<OriginalFailureResidualRecord>> {
        if self.unused || !self.ready_for_disposal() {
            return None;
        }
        self.record
            .disposal
            .compare_exchange(
                ResidualDisposal::Retained as u8,
                ResidualDisposal::Issued as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .ok()
            .map(|_| self.record.clone())
    }
    pub(crate) fn is_retired(&self) -> bool {
        self.unused || self.received && self.record.is_retired()
    }
}
