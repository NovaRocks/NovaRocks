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

use crate::QueryId;

/// What one publisher reported for one channel, as the task carrier delivers it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskFeedbackOutcome {
    CanonicalDomain(Vec<u8>),
    /// This publisher will never produce a usable domain for this channel.
    Unavailable,
}

/// One channel's terminal feedback, recovered from a task's dynamic filter
/// domain.
///
/// This is the read side of what a backend advertises through its task status
/// and retains for a `FetchTaskDynamicFilters`. The FE admits the decoded feedback against its original channel.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskRuntimeFilterFeedback {
    pub query_id: QueryId,
    pub channel_id: u32,
    pub deployment_epoch: u64,
    pub contract_digest: [u8; 32],
    pub outcome: TaskFeedbackOutcome,
}

impl TaskRuntimeFilterFeedback {
    pub const fn query_id(&self) -> QueryId {
        self.query_id
    }
    pub const fn deployment_epoch(&self) -> u64 {
        self.deployment_epoch
    }
    pub const fn contract_digest(&self) -> &[u8; 32] {
        &self.contract_digest
    }
    pub const fn outcome(&self) -> &TaskFeedbackOutcome {
        &self.outcome
    }
    pub const fn channel_id(&self) -> u32 {
        self.channel_id
    }
}
