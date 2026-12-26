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

use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_logical_execution::{
    LogicalRequestToken, LogicalSourceId,
    cancel::LogicalCancellationReason,
    input::{InternalRequest, LogicalInput, RelayRequest},
};
use std::{future::Future, pin::Pin};
pub type LogicalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The registered source determines which inputs it can submit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalSourceKind {
    AttemptData(AttemptActivationIdentity),
    Cancellation,
    Consumer,
    Registry,
}

/// Continuous sources use this envelope. The writer handles each job
/// result separately, together with its original action.
#[derive(Clone, Debug)]
pub enum LogicalHostFact {
    Relay {
        token: LogicalRequestToken,
        activation: AttemptActivationIdentity,
        request: RelayRequest,
    },
    Internal {
        token: LogicalRequestToken,
        activation: AttemptActivationIdentity,
        request: InternalRequest,
    },
    Cancelled(LogicalCancellationReason),
    RegistryJoinReadiness {
        token: LogicalRequestToken,
        close_ingress: bool,
    },
    ConsumerClosed,
}

impl LogicalHostFact {
    /// Identity is attached by the registered inlet, never minted by a payload.
    pub fn into_input(self, source: LogicalSourceId) -> LogicalInput {
        match self {
            Self::Relay {
                token,
                activation,
                request,
            } => LogicalInput::Relay {
                source,
                token,
                activation,
                request,
            },
            Self::Internal {
                token,
                activation,
                request,
            } => LogicalInput::Internal {
                source,
                token,
                activation,
                request,
            },
            Self::Cancelled(reason) => LogicalInput::Cancelled(reason),
            Self::RegistryJoinReadiness {
                token,
                close_ingress,
            } => LogicalInput::RegistryJoinReadiness {
                source,
                token,
                close_ingress,
            },
            Self::ConsumerClosed => LogicalInput::ConsumerClosed { source },
        }
    }
    pub fn belongs_to(&self, kind: LogicalSourceKind) -> bool {
        match (self, kind) {
            (Self::Relay { activation, .. }, LogicalSourceKind::AttemptData(expected)) => {
                *activation == expected
            }
            (Self::Internal { .. } | Self::ConsumerClosed, LogicalSourceKind::Consumer)
            | (Self::Cancelled(_), LogicalSourceKind::Cancellation)
            | (Self::RegistryJoinReadiness { .. }, LogicalSourceKind::Registry) => true,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalSourceClosed;
impl std::fmt::Display for LogicalSourceClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original logical source is closed")
    }
}
impl std::error::Error for LogicalSourceClosed {}

/// Failure to acquire a source is a registration-contract error, never Busy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalSourceRefusal {
    AlreadyTaken,
    ForeignActivation,
    Closed,
}

pub trait LogicalFactSource: Send {
    fn id(&self) -> LogicalSourceId;
    /// Waits for this source's original standing position to retire. No retry,
    /// polling, fresh queue or caller-selected capacity exists on this port.
    fn send(&mut self, fact: LogicalHostFact)
    -> LogicalFuture<'_, Result<(), LogicalSourceClosed>>;
}

/// An action either finished on the writer or owns work to be joined.
/// Creating a waiting step may already have handed off an End or signalled stop.
#[must_use]
pub enum ExecutorStep<'a, T> {
    Done(T),
    Wait(LogicalFuture<'a, T>),
}

impl<T> ExecutorStep<'_, T> {
    pub async fn finish(self) -> T {
        match self {
            Self::Done(fact) => fact,
            Self::Wait(work) => work.await,
        }
    }
}
