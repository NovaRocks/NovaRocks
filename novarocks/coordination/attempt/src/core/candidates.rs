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

//! Resume the original participant and Task candidate scan after QA settles.

use crate::{
    effect::OperationIntent,
    execution::ReleaseCheck,
    input::{ExecutorFact, SendGeneration},
};
use novarocks_execution_types::TaskId;
use novarocks_execution_types::{ParticipationRef, TaskIdentity, TaskOperationId};

#[derive(Debug)]
pub(super) enum Authorization {
    Waiting(OperationIntent),
    Ready(OperationIntent),
}

#[derive(Debug)]
pub(super) enum Maintenance {
    Quiesce,
    Renew,
    Release(ReleaseCheck),
}

#[derive(Debug, Default)]
pub(super) enum TaskCandidate {
    #[default]
    Cancel,
    Create,
    Update,
}

#[derive(Debug)]
pub(super) enum AdmissionPause {
    Awaiting(TaskOperationId, SendGeneration),
    Ready,
}

#[derive(Debug, Default)]
pub(super) struct Candidates {
    pub(super) enabled: bool,
    pub(super) wake: bool,
    pub(super) split_after: Option<TaskIdentity>,
    pub(super) splits_done: bool,
    pub(super) edge_after: Option<TaskIdentity>,
    pub(super) edges_done: bool,
    pub(super) stage_cancel_after: Option<TaskOperationId>,
    pub(super) stage_cancels_done: bool,
    pub(super) participant_after: Option<ParticipationRef>,
    pub(super) maintaining: Option<Maintenance>,
    pub(super) task_after: Option<TaskId>,
    // Keep the ordinary cursor intact until its exact result arrives.
    // This cursor only advances cancellation and already ordered closes.
    pub(super) control_after: Option<TaskId>,
    pub(super) creates: bool,
    pub(super) task_candidate: TaskCandidate,
    pub(super) authorization: Option<Authorization>,
    pub(super) admission_pause: Option<AdmissionPause>,
}

impl Candidates {
    pub(super) fn begin_participants(&mut self) {
        self.participant_after = None;
        self.maintaining = None;
        self.creates = false;
    }

    pub(super) fn observe_admission(&mut self, fact: &ExecutorFact) {
        let Some(AdmissionPause::Awaiting(expected_operation, expected_generation)) =
            self.admission_pause
        else {
            return;
        };
        let (operation, generation) = match fact {
            ExecutorFact::QueuedInputGranted {
                operation, grant, ..
            } => (*operation, grant.generation()),
            ExecutorFact::QueuedInputFailed {
                operation,
                generation,
                ..
            }
            | ExecutorFact::QueuedInputWithdrawn {
                operation,
                generation,
            } => (*operation, *generation),
            _ => return,
        };
        if (operation, generation) == (expected_operation, expected_generation) {
            self.admission_pause = Some(AdmissionPause::Ready);
        }
    }

    pub(super) fn begin_round(&mut self) {
        self.wake = false;
        self.split_after = None;
        self.splits_done = false;
        self.edge_after = None;
        self.edges_done = false;
        self.stage_cancel_after = None;
        self.stage_cancels_done = false;
        self.begin_participants();
        self.task_after = None;
        self.task_candidate = TaskCandidate::Cancel;
    }
}
