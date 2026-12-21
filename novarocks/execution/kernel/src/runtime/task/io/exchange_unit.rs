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
    pub sender_id: i32,
    pub backend_number: i32,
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
            sender_id: stream.source().sender_ordinal() as i32,
            backend_number: 0,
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
    pub sender_id: i32,
    pub backend_number: i32,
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
    StopSender,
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
    /// The destination lifecycle owner fenced this exact route. This is not
    /// SenderStopped, Consumed or proof that local request captures exited.
    RouteRetired(ExchangeStreamIdentity),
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
        on_exit: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self::new(None, on_exit).with_task_memory(Some(&ExchangeCallMemory {
            context,
            control: Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        }))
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

pub type ExchangeGrantWake = Arc<dyn Fn(ExchangeGrantNotice) + Send + Sync + 'static>;

/// The receiver publishes after releasing its state lock. Observers only wake
/// or coalesce by exact stream; the receiver's cumulative state is authoritative.
pub trait ExchangeUnitStateListener: Send + Sync + 'static {
    fn changed(&self, observation: ExchangeStreamObservation);
}
