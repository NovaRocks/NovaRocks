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

//! Preserve original transport evidence and its safe attempt projection.
use super::read_record::StreamKey;
use novarocks_attempt::{
    error::{NodeExecutionObservationFailure, TaskExecutionError},
    failure::AttemptFailure,
};
use novarocks_attempt::{
    failure::{AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure},
    input::{ObservationFailure, ObservationFailureKind},
};
use novarocks_coordination_types::{
    AttemptActionId, ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use std::{fmt, num::NonZeroU64};

pub trait SubscriptionCause: fmt::Debug + Send + Sync + std::any::Any {
    fn kind(&self) -> ObservationFailureKind;
    fn observation_state(&self) -> NodeExecutionObservationFailure;
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)>;
}

#[derive(Debug)]
pub struct OriginalSubscriptionFailure {
    key: StreamKey,
    reference: HostFailureRef,
    original: Box<dyn SubscriptionCause>,
}

impl OriginalSubscriptionFailure {
    pub fn new(effect: AttemptActionId, key: StreamKey, original: impl SubscriptionCause) -> Self {
        Self {
            key,
            reference: reference(effect),
            original: Box::new(original),
        }
    }

    pub fn reference(&self) -> HostFailureRef {
        self.reference
    }

    pub fn preparation_input(&self) -> ExecutionFailureInput {
        let error = TaskExecutionError::NodeExecutionUnobservable {
            backend: self.key.node_execution.worker_process_id(),
            state: self.original.observation_state(),
        };
        novarocks_attempt::port_projection::project_failure(
            &AttemptFailure::TaskProtocol(Box::new(error)),
            &mut |_| None,
        )
        .expect("a direct observation state has no unresolved host reference")
        .input()
        .clone()
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn cause_for_test<T: 'static>(&self) -> &T {
        (&*self.original as &dyn std::any::Any)
            .downcast_ref()
            .expect("expected typed cause")
    }

    pub fn projection(&self) -> ObservationFailure {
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
        self.original.source()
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
