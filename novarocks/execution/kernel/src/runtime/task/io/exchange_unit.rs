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

//! Unit transport capabilities. Generated wire values stay in the adapter.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use novarocks_execution_types::ExchangeStreamIdentity;
use novarocks_execution_types::failure::FailureFact;
pub use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeBatchRange, ExchangeEnd,
    ExchangeStreamFacts, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_memory::lane::LaneShards;

use crate::runtime::endpoint::RuntimeEndpoint;

/// Positive stop of an installed exact route. This fact is meaningful only
/// inside a validated response to the original exchange request.
pub const EXCHANGE_ROUTE_FAILURE_STOP: FailureFact =
    FailureFact::stop_observation(novarocks_execution_types::failure::FailureReason::new(
        novarocks_execution_types::failure::domain::EXCHANGE,
        std::num::NonZeroU16::new(466).unwrap(),
    ));

#[derive(Clone, Debug)]
pub struct ExchangeUnitFrame {
    pub destination: RuntimeEndpoint,
    pub receiver: ExchangeUnitReceiverFrame,
}

#[derive(Clone, Debug)]
pub struct ExchangeUnitReceiverFrame {
    pub stream: ExchangeStreamIdentity,
    pub sender_count: u32,
    pub units: Vec<ExchangeUnitPayload>,
    pub terminal_end: Option<ExchangeEnd>,
    pub backlog: Option<ExchangeBacklog>,
}

impl ExchangeUnitReceiverFrame {
    pub fn request_range(&self) -> Option<ExchangeBatchRange> {
        Some(ExchangeBatchRange {
            first: self.units.first()?.range.sequence,
            last: self.units.last()?.range.sequence,
        })
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn test_single_unit(
        stream: ExchangeStreamIdentity,
        sender_count: u32,
        sequence: u64,
        start_offset: u64,
        payload: Bytes,
        end: bool,
    ) -> Self {
        let range = ExchangeUnitRange {
            sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
            start_offset,
            wire_bytes: payload.len() as u64,
        };
        Self {
            stream,
            sender_count,
            units: vec![ExchangeUnitPayload { range, payload }],
            terminal_end: end.then(|| ExchangeEnd {
                sequence: range.sequence.checked_next().unwrap(),
                end_offset: range.end_offset().unwrap(),
            }),
            backlog: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ExchangeUnitPayload {
    pub range: ExchangeUnitRange,
    pub payload: Bytes,
}

/// The transport owns the encoded length of its envelope, without seeing the
/// original byte backing or holding a sender state capability.
pub struct ExchangeDeliverySizing<'a> {
    pub target_bytes: usize,
    pub stream: ExchangeStreamIdentity,
    pub sender_count: u32,
    pub units: &'a [ExchangeUnitRange],
    pub terminal_end: Option<ExchangeEnd>,
    pub backlog: Option<&'a ExchangeBacklog>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeUnitReceipt {
    pub request_range: ExchangeBatchRange,
    pub verdict: ExchangeAdmissionVerdict,
    pub facts: ExchangeStreamFacts,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExchangeStreamObservation {
    pub stream: ExchangeStreamIdentity,
    pub facts: ExchangeStreamFacts,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExchangeDemandOperation {
    Register(ExchangeBacklog),
    TerminalEnd(ExchangeEnd),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExchangeDemandEntry {
    pub stream: ExchangeStreamIdentity,
    pub operation: ExchangeDemandOperation,
}

#[cfg(any(test, novarocks_dev_controls))]
impl ExchangeDemandEntry {
    pub fn test_backlog(
        stream: ExchangeStreamIdentity,
        sequence: u64,
        start_offset: u64,
        bytes: u64,
    ) -> Self {
        Self {
            stream,
            operation: ExchangeDemandOperation::Register(ExchangeBacklog {
                next_sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
                start_offset,
                pending_wire_bytes: bytes,
                head_wire_bytes: bytes,
                following_wire_lengths: Vec::new(),
            }),
        }
    }

    pub fn test_end(stream: ExchangeStreamIdentity, sequence: u64, end_offset: u64) -> Self {
        Self {
            stream,
            operation: ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
                sequence: ExchangeUnitSequence::try_new(sequence).unwrap(),
                end_offset,
            }),
        }
    }
}

#[derive(Clone, Debug)]
pub enum ExchangeCallOutcome {
    Observed(ExchangeUnitReceipt),
    Refused(FailureFact),
    NotProcessed(Box<str>),
    Unknown(Box<str>),
}

#[derive(Clone, Debug)]
pub enum ExchangeDemandCallOutcome {
    Observed(
        std::num::NonZeroUsize,
        Vec<(
            ExchangeStreamIdentity,
            Result<ExchangeStreamFacts, FailureFact>,
        )>,
    ),
    Refused(FailureFact),
    NotProcessed(Box<str>),
    Unknown(Box<str>),
}

/// Move this guard with the actual request owner, including any transport
/// aliases. A deadline observation must not drop it while that owner is live.
pub struct ExchangeCallActivity {
    on_exit: Option<Box<dyn FnOnce() + Send + 'static>>,
    observation: Option<LaneShards>,
    task_memory: Option<ExchangeCallMemory>,
}

#[derive(Clone)]
pub(super) struct ExchangeCallMemory {
    pub context: novarocks_memory::MemoryTrackingContext,
    pub control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
}

impl ExchangeCallActivity {
    pub(crate) fn new(
        observation: Option<&LaneShards>,
        on_exit: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            on_exit: Some(Box::new(on_exit)),
            observation: observation.cloned(),
            task_memory: None,
        }
    }

    pub(super) fn with_task_memory(mut self, memory: Option<&ExchangeCallMemory>) -> Self {
        self.task_memory = memory.cloned();
        self
    }

    pub fn task_memory(&self) -> Option<&novarocks_memory::MemoryTrackingContext> {
        self.task_memory.as_ref().map(|binding| &binding.context)
    }

    pub fn report_memory_binding_failure(&self, cause: novarocks_memory::lane::CoverageError) {
        if let Some(binding) = &self.task_memory {
            binding
                .control
                .set_error(crate::runtime::task::ExecutionFailure::from_domain(
                    novarocks_memory_failure::CoverageFailure(cause),
                ));
        }
    }

    /// Report that cleaning up one call failed.
    pub fn report_cleanup(&self, cause: super::TaskIoError) {
        if let Some(binding) = &self.task_memory {
            binding
                .control
                .report_cleanup(&crate::runtime::task::ExecutionFailure::from_domain(cause));
        }
    }

    pub fn report_memory_limit(&self) {
        if let Some(binding) = &self.task_memory
            && let Err(cause) = binding.context.check_limit()
        {
            binding
                .control
                .set_error(crate::runtime::task::ExecutionFailure::task_memory_limit(
                    &binding.context,
                    cause,
                ));
        }
    }

    pub fn memory_observation(&self) -> Option<&LaneShards> {
        self.observation.as_ref()
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test(on_exit: impl FnOnce() + Send + 'static) -> Self {
        Self::new(None, on_exit)
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub fn for_test_with_task_memory(
        context: novarocks_memory::MemoryTrackingContext,
        control: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
        on_exit: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self::new(None, on_exit).with_task_memory(Some(&ExchangeCallMemory { context, control }))
    }
}

impl fmt::Debug for ExchangeCallActivity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExchangeCallActivity")
            .finish_non_exhaustive()
    }
}

impl Drop for ExchangeCallActivity {
    fn drop(&mut self) {
        if let Some(on_exit) = self.on_exit.take() {
            on_exit();
        }
    }
}

pub type ExchangeDeliveryCallback = Box<dyn FnOnce(ExchangeCallOutcome) + Send + 'static>;
pub type ExchangeDemandCallback = Box<dyn FnOnce(ExchangeDemandCallOutcome) + Send + 'static>;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangeGrantNotice {
    Facts(ExchangeStreamFacts),
    /// A complete subscription snapshot omitted this still-watched stream.
    /// Its owner must replay its original demand/item through Worker routing
    /// to obtain authoritative live or closed facts; absence is not a fact.
    Resynchronize,
    /// A definite observation-protocol refusal is terminal, not a reconnect.
    Refused(FailureFact),
}

/// The waiting stream owns the outcome independently of the activity that
/// protects transport captures. A dropped callback never proves non-delivery.
pub type ExchangeRetryCallback = Box<dyn FnOnce(Result<(), FailureFact>) + Send>;

pub(super) fn unexpected_exit() -> FailureFact {
    use novarocks_failure_types::FailureProjection;
    super::TaskIoError::new(
        super::TaskIoOperation::ExchangeTransmit,
        super::TaskIoErrorKind::Internal,
        "exchange operation exited before reporting its result",
    )
    .failure_fact()
}

pub(super) fn isolated<T>(call: impl FnOnce() -> T) -> Option<T> {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(result) => Some(result),
        Err(payload) => {
            if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
                std::mem::forget(secondary);
            }
            None
        }
    }
}

struct PendingCall<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for PendingCall<F> {
    fn drop(&mut self) {
        if let Some(failure) = self.0.take() {
            let _ = isolated(failure);
        }
    }
}

impl<F: FnOnce()> PendingCall<F> {
    fn complete(mut self, call: impl FnOnce()) {
        if isolated(call).is_some() {
            self.0 = None;
        }
    }
}

/// Install the failure path before handing the operation to any adapter.
/// A refusal is a regular typed result. Cancellation, a panic before the
/// callback, or an unwinding callback takes the independent path exactly once.
pub(super) fn supervised<T: 'static>(
    done: impl FnOnce(T) + Send + 'static,
    failure: impl FnOnce() + Send + 'static,
) -> Box<dyn FnOnce(T) + Send> {
    let pending = PendingCall(Some(failure));
    Box::new(move |result| pending.complete(|| done(result)))
}

/// A copied subscription notice carries a separate exit for the original
/// stream. Never report an exception through the callback that just failed.
#[derive(Clone)]
pub struct ExchangeGrantWake {
    notify: Arc<dyn Fn(ExchangeGrantNotice) + Send + Sync>,
    failure: Arc<dyn Fn(FailureFact) + Send + Sync>,
}

impl ExchangeGrantWake {
    pub fn new(
        notify: impl Fn(ExchangeGrantNotice) + Send + Sync + 'static,
        failure: impl Fn(FailureFact) + Send + Sync + 'static,
    ) -> Self {
        Self {
            notify: Arc::new(notify),
            failure: Arc::new(failure),
        }
    }

    pub fn deliver(&self, notice: ExchangeGrantNotice) {
        if isolated(|| (self.notify)(notice)).is_none() {
            self.fail(unexpected_exit());
        }
    }

    pub fn fail(&self, cause: FailureFact) {
        let _ = isolated(|| (self.failure)(cause));
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observe(self, before: impl Fn(ExchangeGrantNotice) + Send + Sync + 'static) -> Self {
        let notify = self.notify;
        Self {
            notify: Arc::new(move |notice| {
                before(notice);
                notify(notice);
            }),
            failure: self.failure,
        }
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn same_watch(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.notify, &other.notify)
    }
}

/// Hold only while this stream still wants observations. Drop outside the
/// stream lock, including when an installation returns after withdrawal.
#[must_use]
pub struct ExchangeGrantRegistration(Option<Box<dyn FnOnce() + Send>>);

impl ExchangeGrantRegistration {
    pub fn new(revoke: impl FnOnce() + Send + 'static) -> Self {
        Self(Some(Box::new(revoke)))
    }
}

impl Drop for ExchangeGrantRegistration {
    fn drop(&mut self) {
        if let Some(revoke) = self.0.take() {
            revoke();
        }
    }
}

/// The receiver publishes after releasing its state lock. Observers only wake
/// or coalesce by exact stream; the receiver's cumulative state is authoritative.
pub trait ExchangeUnitStateListener: Send + Sync + 'static {
    fn changed(&self, observation: ExchangeStreamObservation);
}
