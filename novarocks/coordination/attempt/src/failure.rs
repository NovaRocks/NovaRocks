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

//! Passive failure facts. Original application errors stay in host custody.

use novarocks_coordination_types::AttemptFailureClass;
use novarocks_execution_types::failure::FailureFact;
use novarocks_execution_types::{
    OperationKind, ParticipationRef, SafeDetail, TaskIdentity, TaskOperationId,
};
use std::num::NonZeroU64;

/// Reference to an original typed host error, scoped to this activation.
/// It is neither an error classifier nor permission to access another owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct HostFailureRef(pub NonZeroU64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HostFailureKind {
    Workload,
    Execution,
    SplitAssignment,
    LogicalActor,
    RpcTransport,
    EstablishAuthorization,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptFailureSite {
    Attempt,
    Participation(ParticipationRef),
    Task {
        identity: TaskIdentity,
        phase: novarocks_execution_types::TaskFailurePhase,
    },
    TaskControl {
        identity: TaskIdentity,
    },
    RootRead {
        root: TaskIdentity,
    },
    Backend {
        process: novarocks_cluster_types::WorkerProcessId,
    },
    Operation {
        participation: ParticipationRef,
        operation_id: TaskOperationId,
        kind: OperationKind,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProtocolFailure {
    pub fact: FailureFact,
    pub detail: SafeDetail,
    pub site: AttemptFailureSite,
}

/// The original typed host projection, including its unmodified site and phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HostProjectedFailure {
    pub original: HostFailureRef,
    pub kind: HostFailureKind,
    pub class: AttemptFailureClass,
    pub site: AttemptFailureSite,
}

impl std::fmt::Display for HostProjectedFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "host failure {:?} at {:?} (reference {})",
            self.kind, self.site, self.original.0
        )
    }
}
impl std::error::Error for HostProjectedFailure {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttemptFailure {
    /// The coordinator attempt owner failed internally and cannot be recovered.
    OwnerFailed,
    Protocol(ProtocolFailure),
    /// The logical owner already selected this complete passive failure.
    /// Preserve its original fact, site, detail and replacement witness.
    Logical(novarocks_coordination_types::ExecutionFailure),
    TaskProtocol(Box<crate::error::TaskExecutionError>),
    Host(HostProjectedFailure),
    SelectedTask(novarocks_coordination_types::SelectedTaskTermination),
    /// The original pure gate combines its same-operation transport-unknown
    /// history with QA's independent typed exhausted-budget reply. The original
    /// host error remains retained; kind/class/text cannot infer this fact.
    EstablishReplayExhausted {
        original: novarocks_coordination_types::ExecutionFailure,
        participation: ParticipationRef,
        operation_id: TaskOperationId,
    },
    /// Positive replacement at the original frozen endpoint. The bridge uses
    /// the existing BackendLost author; this is not heartbeat/admission loss.
    BackendReplaced {
        original: novarocks_cluster_types::WorkerProcessId,
        replacement: novarocks_cluster_types::WorkerProcessId,
    },
    /// Independent accepted replacement evidence beside the SAME definitive
    /// refusal. The bridge still invokes QA's existing witness validation and
    /// attach operation; this fact grants no retry, admission or exit proof.
    PreReadyReplacement {
        refusal: Box<AttemptFailure>,
        participation: ParticipationRef,
        operation_id: TaskOperationId,
        kind: OperationKind,
        replacement: novarocks_cluster_types::WorkerProcessId,
    },
}

impl AttemptFailure {
    /// Passive evidence carried by the exact Create failure. Neither a
    /// transport failure nor a later refusal after an unknown send qualifies.
    pub fn rejected_create_without_custody(&self) -> Option<TaskIdentity> {
        match self {
            Self::TaskProtocol(error) => match error.as_ref() {
                crate::error::TaskExecutionError::OperationFailed {
                    task: Some(task),
                    kind: OperationKind::CreateTask,
                    create_rejected_without_custody: true,
                    ..
                } => Some(*task),
                _ => None,
            },
            Self::PreReadyReplacement { refusal, .. } => refusal.rejected_create_without_custody(),
            _ => None,
        }
    }
}
