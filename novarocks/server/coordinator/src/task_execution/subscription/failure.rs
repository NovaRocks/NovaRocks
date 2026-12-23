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

//! Keep the original backend/codec evidence beside its safe attempt projection.

use super::read_record::StreamKey;
use crate::{
    rpc::task_transport::wire::CoveredEventValidationError,
    task_execution::error::{NodeExecutionObservationFailure, TaskExecutionError},
};
use novarocks_attempt::{
    failure::{AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure},
    input::{ObservationFailure, ObservationFailureKind},
};
use novarocks_coordination_types::{
    AttemptActionId, ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_coordinator_rpc::{
    subscription::SubscriptionFailure, transport::ChannelAcquisitionError,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_rpc_codec::ProtocolError;
use std::{fmt, num::NonZeroU64};

#[derive(Debug)]
pub(super) enum SubscriptionError {
    Rpc(SubscriptionFailure),
    Silence,
    Decode(ProtocolError),
    Validate(CoveredEventValidationError),
}

impl SubscriptionError {
    pub(super) fn kind(&self) -> ObservationFailureKind {
        use ObservationFailureKind as Kind;
        use SubscriptionFailure as Rpc;
        match self {
            Self::Rpc(Rpc::ForeignProcess(_)) => Kind::ForeignProcess,
            Self::Silence => Kind::RecoverableTransport {
                observed_connection_loss: false,
            },
            Self::Rpc(
                Rpc::WrongClient { .. } | Rpc::Channel(ChannelAcquisitionError::Fatal(_)),
            ) => Kind::ProtocolViolation,
            Self::Rpc(Rpc::Channel(error)) => Kind::RecoverableTransport {
                observed_connection_loss: error.observed_connection_loss(),
            },
            Self::Rpc(Rpc::Open(status) | Rpc::Read(status)) if status.rejected() => {
                Kind::RpcRejected
            }
            Self::Rpc(Rpc::Open(status) | Rpc::Read(status)) => Kind::RecoverableTransport {
                observed_connection_loss: status.observed_connection_loss(),
            },
            Self::Validate(CoveredEventValidationError::ProcessMismatch) => Kind::ProcessMismatch,
            Self::Validate(CoveredEventValidationError::QueryMismatch) => Kind::QueryMismatch,
            Self::Decode(_) | Self::Validate(CoveredEventValidationError::Protocol(_)) => {
                Kind::ProtocolViolation
            }
        }
    }

    fn observation_state(&self) -> NodeExecutionObservationFailure {
        use NodeExecutionObservationFailure::{IdentityViolation, Transport};
        match self.kind() {
            ObservationFailureKind::ProcessMismatch => IdentityViolation("process_mismatch"),
            ObservationFailureKind::QueryMismatch => IdentityViolation("query_mismatch"),
            ObservationFailureKind::ProtocolViolation
                if matches!(self, Self::Rpc(SubscriptionFailure::WrongClient { .. })) =>
            {
                IdentityViolation("process_mismatch")
            }
            ObservationFailureKind::ProtocolViolation | ObservationFailureKind::RpcRejected => {
                Transport("rejected")
            }
            ObservationFailureKind::ForeignProcess => {
                NodeExecutionObservationFailure::ForeignProcess
            }
            ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: true,
            } => NodeExecutionObservationFailure::ConnectionLost,
            ObservationFailureKind::RecoverableTransport { .. } => Transport(match self {
                Self::Silence => "silence",
                Self::Rpc(SubscriptionFailure::Open(_)) => "open_failed",
                Self::Rpc(SubscriptionFailure::Channel(_)) => "channel_failed",
                _ => "read_failed",
            }),
        }
    }
}

#[derive(Debug)]
pub(crate) struct OriginalSubscriptionFailure {
    key: StreamKey,
    reference: HostFailureRef,
    pub(super) original: SubscriptionError,
}

impl OriginalSubscriptionFailure {
    pub(super) fn new(
        effect: AttemptActionId,
        key: StreamKey,
        original: SubscriptionError,
    ) -> Self {
        Self {
            key,
            reference: reference(effect),
            original,
        }
    }

    pub(crate) fn reference(&self) -> HostFailureRef {
        self.reference
    }

    pub(crate) fn preparation_input(&self) -> ExecutionFailureInput {
        TaskExecutionError::NodeExecutionUnobservable {
            backend: self.key.node_execution.worker_process_id(),
            state: self.original.observation_state(),
        }
        .preparation_input()
    }

    pub(super) fn projection(&self) -> ObservationFailure {
        ObservationFailure {
            kind: self.original.kind(),
            cause: HostProjectedFailure {
                original: self.reference(),
                kind: HostFailureKind::RpcTransport,
                class: self.preparation_input().attempt_class(),
                site: AttemptFailureSite::NodeExecution(self.key.node_execution),
            },
        }
    }
}

impl fmt::Display for OriginalSubscriptionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Rpc covered subscription generation {} failed",
            self.key.generation
        )
    }
}
impl std::error::Error for OriginalSubscriptionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.original {
            SubscriptionError::Rpc(
                SubscriptionFailure::ForeignProcess(status)
                | SubscriptionFailure::Open(status)
                | SubscriptionFailure::Read(status),
            ) => Some(status.original()),
            SubscriptionError::Decode(error) => Some(error),
            SubscriptionError::Rpc(SubscriptionFailure::Channel(error)) => Some(error),
            SubscriptionError::Silence
            | SubscriptionError::Rpc(SubscriptionFailure::WrongClient { .. })
            | SubscriptionError::Validate(_) => None,
        }
    }
}

fn reference(effect: AttemptActionId) -> HostFailureRef {
    HostFailureRef(NonZeroU64::new(effect.get()).expect("nonzero Open effect"))
}

pub(super) fn reader_failure(
    effect: AttemptActionId,
    panicked: bool,
) -> (HostProjectedFailure, ExecutionFailureInput) {
    let (reason, detail) = if panicked {
        (
            QueryFailureReason::ExecutorWorkerPanicked,
            "status reader panicked",
        )
    } else {
        (
            QueryFailureReason::ExecutorSourceContract,
            "status reader exited without a result",
        )
    };
    let original = ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    );
    (
        HostProjectedFailure {
            original: reference(effect),
            kind: HostFailureKind::Execution,
            class: original.attempt_class(),
            site: AttemptFailureSite::Attempt,
        },
        original,
    )
}
