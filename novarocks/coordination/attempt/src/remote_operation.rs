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

//! An operation can stop retrying before its current send reports.
use crate::{config::TaskUpdateRetryPolicy, error::TaskExecutionError};
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant as Time};
use novarocks_execution_types::{OperationKind, TaskOperationId};
use std::time::Duration;

#[derive(Debug)]
pub(crate) struct RemoteOperation<R> {
    pub request: R,
    pub state: SendState,
}

impl<R> RemoteOperation<R> {
    pub(crate) fn new(request: R) -> Self {
        Self {
            request,
            state: SendState::default(),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct SendState {
    pub in_flight: Option<AttemptActionId>,
    pub replay: Option<Replay>,
}

impl SendState {
    pub(crate) fn dispatch(
        &mut self,
        send: AttemptActionId,
        first: Replay,
    ) -> Result<Time, TaskExecutionError> {
        if self.in_flight.is_some() {
            return Err(TaskExecutionError::UnknownOperation);
        }
        self.in_flight = Some(send);
        let replay = self.replay.get_or_insert(first);
        replay.retry_at = None;
        Ok(replay.deadline)
    }

    pub(crate) fn receive(&mut self, send: AttemptActionId) -> Result<(), TaskExecutionError> {
        if self.in_flight != Some(send) {
            return Err(TaskExecutionError::UnknownOperation);
        }
        self.in_flight = None;
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct Replay {
    start: Time,
    pub deadline: Time,
    backoff: Duration,
    pub retry_at: Option<Time>,
}

impl Replay {
    pub(crate) fn new(start: Time, deadline: Time, policy: TaskUpdateRetryPolicy) -> Self {
        Self {
            start,
            deadline,
            backoff: policy.initial_backoff(),
            retry_at: None,
        }
    }

    pub(crate) fn backoff(&mut self, now: Time, policy: TaskUpdateRetryPolicy) -> Time {
        let due = now.saturating_add(self.backoff).min(self.deadline);
        self.backoff = self.backoff.saturating_mul(2).min(policy.max_backoff());
        self.retry_at = Some(due);
        due
    }

    pub(crate) fn expired(
        &self,
        now: Time,
        operation_id: TaskOperationId,
        kind: OperationKind,
    ) -> TaskExecutionError {
        TaskExecutionError::OperationDeadlineExpired {
            operation_id,
            kind,
            waited: now.saturating_duration_since(self.start),
        }
    }
}
