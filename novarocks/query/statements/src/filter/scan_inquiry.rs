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

//! Whether a deferred scan has anything to read.
//!
//! The job that admits a feedback answers afterwards. A resolved answer never
//! goes back to pending.

use std::sync::Arc;

use super::feedback::AttemptScopePresence;
use novarocks_coordination::split::ScanNodeKey;

#[derive(Clone)]
pub struct ScanInquiry {
    scan: ScanNodeKey,
    presence: Arc<dyn AttemptScopePresence>,
}

use novarocks_coordination::split::supply::ScanAnswer;
impl ScanInquiry {
    pub fn new(scan: ScanNodeKey, presence: Arc<dyn AttemptScopePresence>) -> Self {
        Self { scan, presence }
    }

    pub fn answer(&self) -> ScanAnswer {
        ScanAnswer {
            scan: self.scan,
            presence: self
                .presence
                .presence()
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
