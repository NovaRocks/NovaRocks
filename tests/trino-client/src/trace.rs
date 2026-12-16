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

use crate::{StatementDetailHandle, StatementFailure};
use serde::Serialize;
use std::{sync::OnceLock, time::Instant};

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StatementTraceState {
    Submitted,
    Finished,
    Failed,
}

/// Borrowed protocol facts for the caller's diagnostic sink. They grant no
/// retry, cancellation, session effect, or result-comparison authority.
#[derive(Debug, Serialize)]
pub struct StatementTrace<'a> {
    pub query_id: Option<&'a str>,
    /// Retain presence only. The actual URL authorizes replay and cancellation.
    pub initial_continuation: bool,
    pub pages: usize,
    pub update_type: Option<&'a str>,
    pub update_count: Option<u64>,
    pub state: StatementTraceState,
    pub failure: Option<&'a StatementFailure>,
    #[serde(skip)]
    pub detail: Option<&'a StatementDetailHandle>,
    pub submitted_monotonic_nanos: Option<u64>,
    pub terminal_monotonic_nanos: Option<u64>,
}

#[derive(Clone, Default)]
pub(crate) struct TraceProgress {
    pub query_id: Option<String>,
    pub initial_continuation: bool,
    pub pages: usize,
    pub update_type: Option<String>,
    pub update_count: Option<u64>,
    pub detail: Option<StatementDetailHandle>,
    pub submitted_monotonic_nanos: Option<u64>,
    pub terminal_monotonic_nanos: Option<u64>,
}
impl TraceProgress {
    pub fn observation<'a>(
        &'a self,
        state: StatementTraceState,
        failure: Option<&'a StatementFailure>,
    ) -> StatementTrace<'a> {
        StatementTrace {
            query_id: self.query_id.as_deref(),
            initial_continuation: self.initial_continuation,
            pages: self.pages,
            update_type: self.update_type.as_deref(),
            update_count: self.update_count,
            state,
            failure,
            detail: self.detail.as_ref(),
            submitted_monotonic_nanos: self.submitted_monotonic_nanos,
            terminal_monotonic_nanos: self.terminal_monotonic_nanos,
        }
    }
}

/// One process-local monotonic clock binds submission, paging and detail reads.
/// These timestamps are comparable only within the same runner process.
pub fn observation_monotonic_nanos() -> u64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    u64::try_from(ORIGIN.get_or_init(Instant::now).elapsed().as_nanos())
        .expect("the test process clock fits in u64 nanoseconds")
}
