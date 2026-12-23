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

//! Local sender contract for a single installed runtime-filter participant.

use crate::runtime_filter_envelope::{WorkerRpcRouteIdentity, WorkerRuntimeFilterEnvelope};
use novarocks_worker::{
    FilterSenders, ReliableTransportPolicy, RuntimeFilterSenderWork,
    runtime_filter::{
        domain::{BackendAcceptStatus, BackendRemoteRoute},
        participant::RuntimeFilterMemoryDelivery,
    },
};
use std::{sync::Arc, time::Duration};

/// One participant starts exactly one sender. The execution job does not own
/// its lifetime or memory, since contributions can span several Tasks.
pub enum RuntimeFilterLaunch {
    Admitted(RuntimeFilterSenderWork),
    Scoped {
        senders: FilterSenders,
        memory: novarocks_memory::MemoryTrackingContext,
    },
}

impl RuntimeFilterLaunch {
    pub fn memory_context(&self) -> Option<&novarocks_memory::MemoryTrackingContext> {
        match self {
            Self::Admitted(work) => work.memory_context(),
            Self::Scoped { memory, .. } => Some(memory),
        }
    }

    pub(crate) fn delivery_failure_reporter(
        &self,
    ) -> Arc<dyn Fn(novarocks_execution_types::failure::SharedFailureCause) + Send + Sync> {
        match self {
            Self::Admitted(work) => work.delivery_failure_reporter(),
            Self::Scoped { senders, .. } => senders.delivery_failure_reporter(),
        }
    }
}

/// Prepare a sink, bind it to the participant and its failure reporter, then
/// start the original sender under the NodeExecution memory scope.
pub trait RuntimeFilterSenderFactory: Send + Sync {
    fn prepare(&self) -> Box<dyn PreparedRuntimeFilterSender>;
}

pub trait PreparedRuntimeFilterSender: Send {
    fn sink(&self) -> Arc<dyn WorkerRuntimeFilterEnvelopeSink>;
    fn start_with_memory(
        self: Box<Self>,
        launch: RuntimeFilterLaunch,
        delivery: RuntimeFilterMemoryDelivery,
    );
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerRuntimeFilterUnaryError {
    Transport(String),
    Contract(String),
}

impl WorkerRuntimeFilterUnaryError {
    pub fn transport(error: impl Into<String>) -> Self {
        Self::Transport(error.into())
    }

    pub fn contract(error: impl Into<String>) -> Self {
        Self::Contract(error.into())
    }
}

/// Frozen per-query policy for RPC runtime-filter unary delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerRuntimeFilterRetryPolicy {
    retry_interval: Duration,
    max_attempts: u32,
    deadline: Duration,
    max_pending_entries: usize,
    max_pending_bytes: usize,
}

impl WorkerRuntimeFilterRetryPolicy {
    pub fn new(
        retry_interval: Duration,
        max_attempts: u32,
        deadline: Duration,
        max_pending_entries: usize,
        max_pending_bytes: usize,
    ) -> Result<Self, WorkerRuntimeFilterUnaryError> {
        if retry_interval.is_zero()
            || max_attempts == 0
            || deadline.is_zero()
            || max_pending_entries == 0
            || max_pending_bytes == 0
        {
            return Err(WorkerRuntimeFilterUnaryError::contract(
                "runtime filter retry policy values must be non-zero",
            ));
        }
        Ok(Self {
            retry_interval,
            max_attempts,
            deadline,
            max_pending_entries,
            max_pending_bytes,
        })
    }
}

impl ReliableTransportPolicy for WorkerRuntimeFilterRetryPolicy {
    fn retry_interval(self) -> Duration {
        self.retry_interval
    }

    fn max_attempts(self) -> u32 {
        self.max_attempts
    }

    fn deadline(self) -> Duration {
        self.deadline
    }

    fn max_pending_entries(self) -> usize {
        self.max_pending_entries
    }

    fn max_pending_bytes(self) -> usize {
        self.max_pending_bytes
    }
}

#[derive(Clone, Debug)]
pub struct BackendRpcRuntimeFilterTransportEnvelope {
    envelope: Arc<WorkerRuntimeFilterEnvelope>,
    policy: WorkerRuntimeFilterRetryPolicy,
}

impl BackendRpcRuntimeFilterTransportEnvelope {
    pub fn new(
        envelope: Arc<WorkerRuntimeFilterEnvelope>,
        policy: WorkerRuntimeFilterRetryPolicy,
    ) -> Result<Self, WorkerRuntimeFilterUnaryError> {
        Ok(Self { envelope, policy })
    }

    pub fn envelope(&self) -> &WorkerRuntimeFilterEnvelope {
        &self.envelope
    }

    pub fn into_parts(
        self,
    ) -> (
        Arc<WorkerRuntimeFilterEnvelope>,
        WorkerRuntimeFilterRetryPolicy,
    ) {
        (self.envelope, self.policy)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerRuntimeFilterSinkSubmitOutcome {
    Submitted,
    QueueFull,
    Shutdown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkerRuntimeFilterSinkCompletion {
    Ack(WorkerRpcRouteIdentity, BackendAcceptStatus),
    Retried(WorkerRpcRouteIdentity),
    TransportFailure(
        WorkerRpcRouteIdentity,
        WorkerRuntimeFilterUnaryError,
        WorkerRuntimeFilterTransportFailureReason,
    ),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerRuntimeFilterTransportFailureReason {
    Deadline,
    AttemptsExhausted,
    ContractRejected,
}

/// Backend-rpc sink contract. It deliberately does not expose the old Core
/// router transport types; the Backend reliable transport integrates through
/// this port once it owns the physical route session.
pub trait WorkerRuntimeFilterEnvelopeSink: Send + Sync {
    fn try_send(
        &self,
        route: BackendRemoteRoute,
        envelope: BackendRpcRuntimeFilterTransportEnvelope,
    ) -> WorkerRuntimeFilterSinkSubmitOutcome;

    fn try_recv_completion(&self) -> Option<WorkerRuntimeFilterSinkCompletion>;

    fn shutdown(&self);
}
