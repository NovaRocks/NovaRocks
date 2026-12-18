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

//! Original RPC state survives execution compaction. A ready body retains
//! its original decision time; new requests never borrow an older R's result.

use super::*;

#[derive(Debug, Default)]
pub(super) struct RequestState {
    pub(super) requests: BTreeMap<NonZeroU64, RequestReplyTag>,
    pub(super) request_tasks: BTreeMap<NonZeroU64, TaskIdentity>,
    pub(super) request_deadlines: BTreeSet<(MonotonicInstant, NonZeroU64)>,
    pub(super) task_read_waiters: BTreeMap<NonZeroU64, TaskReadCommand>,
}
impl RequestState {
    pub(super) fn await_task_read(
        &mut self,
        token: NonZeroU64,
        command: TaskReadCommand,
    ) -> Result<(), CoreError> {
        if !self.requests.contains_key(&token)
            || !self.request_tasks.contains_key(&token)
            || self.task_read_waiters.contains_key(&token)
        {
            return Err(CoreError::WrongIdentity);
        }
        self.task_read_waiters.insert(token, command);
        Ok(())
    }
    /// Absence, a different Task, or an already selected decision never
    /// grants a late continuation permission to read or revive the old R.
    pub(super) fn take_task_read(
        &mut self,
        token: NonZeroU64,
        task: TaskIdentity,
    ) -> Option<(RequestReplyTag, TaskReadCommand)> {
        if !self.task_read_waiters.contains_key(&token)
            || self.request_tasks.get(&token) != Some(&task)
        {
            return None;
        }
        let request = *self.requests.get(&token)?;
        let command = self.task_read_waiters.remove(&token)?;
        Some((request, command))
    }
    pub(super) fn remove(&mut self, token: NonZeroU64) -> Option<RequestReplyTag> {
        self.task_read_waiters.remove(&token);
        let request = self.requests.remove(&token)?;
        self.request_deadlines.remove(&(request.deadline, token));
        self.request_tasks.remove(&token);
        Some(request)
    }

    pub(super) fn complete(
        &mut self,
        token: NonZeroU64,
        body: Arc<NodeExecutionReplyBody>,
        settled_at: MonotonicInstant,
        step: &mut NodeExecutionStep,
    ) {
        let task = self.request_tasks.get(&token).copied();
        if let Some(request) = self.remove(token) {
            step.requests.push(if settled_at >= request.deadline {
                NodeExecutionRequestSettlement::verdict(
                    request,
                    task,
                    RequestResult::TimeoutWhileAccepted,
                )
            } else {
                NodeExecutionRequestSettlement::new(request, task, body)
            });
        }
    }
}
