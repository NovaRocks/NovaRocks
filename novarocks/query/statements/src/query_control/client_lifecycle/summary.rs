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

//! What the client queries of this process do now and did since it started.

use super::{ClientQueries, ClientQueryState};
use novarocks_statement_context::statement_usage::{StatementSample, StatementWork};

/// Work added across statements, in its original units.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClientQueryWork {
    pub cpu_time_nanos: u128,
    pub physical_input_bytes: u128,
    pub network_input_bytes: u128,
    /// Rows that every input pipeline processed, including exchange receivers.
    pub processed_rows: u128,
}

impl ClientQueryWork {
    pub(super) fn add(&mut self, work: &StatementWork) {
        self.cpu_time_nanos += u128::from(work.cpu_time_nanos);
        self.physical_input_bytes += u128::from(work.physical_input_bytes);
        self.network_input_bytes += u128::from(work.network_input_bytes);
        self.processed_rows += u128::from(work.processed_rows);
    }
}

/// Counts and sums only. It names no query and no user, so reading it needs no
/// query authorization.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ClientQuerySummary {
    pub running: usize,
    /// In the running state with every unfinished Task fully blocked.
    pub blocked: usize,
    pub queued: usize,
    pub runnable_drivers: u128,
    pub user_memory_bytes: u128,
    /// The settled statements and the active ones, each on exactly one side.
    pub work: ClientQueryWork,
}

impl ClientQueries {
    // Design: ADR-0438 (docs/adr/ADR-0438-report-statement-progress-and-usage-from-the-original-statement.md)
    /// The caller holds the registry, so no statement can settle in between.
    pub(super) fn summary(&self) -> ClientQuerySummary {
        let mut summary = ClientQuerySummary {
            work: self.settled,
            ..Default::default()
        };
        for live in self.active.values() {
            let sample = live.usage();
            match live.registration.state_with(&sample) {
                ClientQueryState::Queued => summary.queued += 1,
                ClientQueryState::Running if sample.fully_blocked => summary.blocked += 1,
                ClientQueryState::Running => summary.running += 1,
                _ => {}
            }
            summary.runnable_drivers += u128::from(sample.runnable_drivers);
            summary.user_memory_bytes += u128::from(sample.user_memory_bytes);
            summary.work.add(&sample.work);
        }
        summary
    }
}

impl super::LiveQuery {
    /// A statement that was never installed used nothing.
    pub(super) fn usage(&self) -> StatementSample {
        self.decision
            .as_ref()
            .map(|decision| decision.usage_reader().sample())
            .unwrap_or_default()
    }
}
