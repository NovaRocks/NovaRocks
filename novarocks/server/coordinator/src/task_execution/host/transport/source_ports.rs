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

//! Seams implemented only by P10a's original per-attempt Source. They are not
//! alternate protocol owners, result stores, Work factories or quota wallets.

use super::queue_input::OriginalQueuedInput;
use crate::task_execution::{creation::CreateTaskIntent, error::TaskExecutionError};
use novarocks_control_runtime::exit_custody::ExitObligation;
use novarocks_workload_control::WorkError;
use std::{any::Any, sync::Arc};

#[cfg_attr(
    test,
    expect(
        clippy::large_enum_variant,
        reason = "The test-only original failure variants widen the reply in the existing paid join handoff."
    )
)]
pub(crate) enum BodyOutcome {
    ControlPrepared,
    /// The same real WC grant moves to its original Join owner.
    InputAdmitted {
        creation: Option<CreateTaskIntent>,
        input: OriginalQueuedInput,
    },
    /// Individual original ACK cells contain every exact operation result.
    ReceiptsRecorded,
    /// GatedWork destroyed pre-handoff, captures and unused original authority.
    #[allow(
        dead_code,
        reason = "Unused work retains the original start-fence or withdrawal reason."
    )]
    Unused(novarocks_control_runtime::exit_work::GatedNotStarted),
    /// Original first-party cause; the Source pins this same cause through its
    /// final logical/error consumer, independently of Core input consumption.
    LocalFailure(WorkError),
    CreationFailed(TaskExecutionError),
    Call(super::call_source::AttemptCallReply),
    /// The metadata call's real start fence refused it after its original
    /// future/captures exited. An LP reply may already fill its result position.
    CallNotStarted(novarocks_control_runtime::exit_custody::ExitCustodyError),
    Pump(crate::task_execution::host::pumps::PumpOutcome),
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "The unresolved original result retains the raw payload until disposal."
        )
    )]
    RawFailure(Box<dyn Any + Send>),
}

/// Original per-job result obligation, supplied by the same admitted Source.
/// The adapter moves the original return leg here without minting new Work.
/// Completing it reports body outcome only; Source independently retains its
/// actual Join, report/custody, physical-return and cleanup responsibilities.
pub(crate) trait TransportCompletionObligation: Send {
    fn body_finished(self: Box<Self>, outcome: BodyOutcome);
}
pub(crate) struct TransportLeg {
    pub(crate) exit: ExitObligation,
    pub(crate) handoff: Arc<novarocks_control_runtime::exit_work::HandoffCell>,
    pub(crate) panic: novarocks_control_runtime::exit_work::PanicSink,
    pub(crate) result: Box<dyn TransportCompletionObligation>,
}
