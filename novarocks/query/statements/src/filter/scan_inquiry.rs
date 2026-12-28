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
//! Required presence outcomes for deferred aggregate-repair scans.

//! What split assignment asks of dynamic filter feedback about one scan.
//!
//! Answering decodes filter domains, so the job that admits a feedback answers
//! afterwards. A resolved answer never goes back to pending.

use std::sync::Arc;

use novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle;

use super::feedback::AttemptScopePresence;
use super::feedback::RuntimeFilterFeedbackState;
use novarocks_coordination::split::ScanNodeKey;
use novarocks_coordination::split::supply::InitialSplitFeedbackWait;

#[derive(Clone)]
pub struct ScanInquiry {
    scan: ScanNodeKey,
    bindings: Arc<[u32]>,
    /// Only a deferred scan asks whether it has anything to read.
    presence: Option<Arc<dyn AttemptScopePresence>>,
}

use novarocks_coordination::split::supply::ScanAnswer;
impl ScanInquiry {
    pub fn new(
        scan: ScanNodeKey,
        bindings: &[(u32, ConnectorReadColumnHandle)],
        presence: Option<Arc<dyn AttemptScopePresence>>,
    ) -> Self {
        Self {
            scan,
            bindings: bindings.iter().map(|(id, _)| *id).collect(),
            presence,
        }
    }

    pub const fn scan(&self) -> ScanNodeKey {
        self.scan
    }

    pub fn is_unfiltered(&self) -> bool {
        self.bindings.is_empty()
    }

    pub fn wait(&self, feedback: &RuntimeFilterFeedbackState) -> InitialSplitFeedbackWait {
        feedback.initial_split_feedback_wait(self.scan, self.bindings.iter().copied())
    }

    pub fn answer(&self, feedback: &RuntimeFilterFeedbackState) -> ScanAnswer {
        ScanAnswer {
            scan: self.scan,
            wait: self.wait(feedback),
            presence: self
                .presence
                .as_ref()
                .and_then(|scope| scope.presence())
                .map(|res| res.map_err(|cause| open_failure(self.scan, cause))),
        }
    }
}

pub fn open_failure(
    scan: ScanNodeKey,
    cause: crate::preparation::contract::DistributedQueryError,
) -> novarocks_coordination::split::SplitAssignmentSchedulerError {
    novarocks_coordination::split::SplitAssignmentSchedulerError::DeferredOpen {
        scan,
        input: cause.clone().into_execution_failure_input(),
        cause: std::sync::Arc::new(cause),
    }
}
