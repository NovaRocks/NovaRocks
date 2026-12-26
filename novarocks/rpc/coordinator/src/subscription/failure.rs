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

//! Classify a single opening, read or application decode failure.
use super::{CoveredEventValidationError, SubscriptionFailure};
use crate::transport::ChannelAcquisitionError;
use novarocks_attempt::{error::NodeExecutionObservationFailure, input::ObservationFailureKind};
use novarocks_coordination::subscription::failure::SubscriptionCause;
use novarocks_rpc_codec::ProtocolError;
#[derive(Debug)]
pub enum SubscriptionError {
    Rpc(SubscriptionFailure),
    Silence,
    Decode(ProtocolError),
    Validate(CoveredEventValidationError),
}

impl SubscriptionCause for SubscriptionError {
    fn kind(&self) -> ObservationFailureKind {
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
                NodeExecutionObservationFailure::ConnectionLost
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
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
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
