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

//! What one registered statement has actually entered. Its state, its start and
//! its planning time are all read from this record.

use super::StatementDecision;
use crate::query_control::{ClientQueryState, ClientQueryTime};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

#[derive(Default)]
pub(crate) struct StatementProgress(Mutex<Facts>);

#[derive(Default)]
struct Facts {
    started: Option<SystemTime>,
    /// The planning segments that ended. A statement can have several.
    planned: Option<Duration>,
    planning_since: Option<Instant>,
    worker_waits: usize,
    starting: bool,
    executing: bool,
}

impl StatementProgress {
    /// Enter one planning segment. Leaving it ends its time, however it left.
    pub(crate) fn plan(&self) -> PlanningSegment<'_> {
        self.enter_planning(ClientQueryTime::now());
        PlanningSegment(self)
    }

    pub(crate) fn enter_planning(&self, now: ClientQueryTime) {
        let mut facts = self.0.lock().unwrap();
        facts.started.get_or_insert(now.wall_clock);
        facts.planned.get_or_insert_default();
        facts.planning_since = Some(now.monotonic);
    }

    /// Whether a planning segment is open now, including one that follows an
    /// execution of the same statement.
    pub(super) fn is_planning(&self) -> bool {
        self.0.lock().unwrap().planning_since.is_some()
    }

    pub(crate) fn leave_planning(&self, now: ClientQueryTime) {
        let mut facts = self.0.lock().unwrap();
        if let Some(since) = facts.planning_since.take() {
            *facts.planned.get_or_insert_default() +=
                now.monotonic.saturating_duration_since(since);
        }
    }

    /// The statement really waits for workers until the guard is dropped.
    pub(crate) fn wait_for_workers(&self) -> WorkerWait<'_> {
        self.0.lock().unwrap().worker_waits += 1;
        WorkerWait(self)
    }

    /// The plan is ready and its distributed execution starts now.
    pub(crate) fn start_scheduling(&self) {
        self.0.lock().unwrap().starting = true;
    }

    /// A command without Tasks does its work now. One that never planned starts
    /// here.
    pub(crate) fn begin_execution(&self, now: ClientQueryTime) {
        let mut facts = self.0.lock().unwrap();
        facts.started.get_or_insert(now.wall_clock);
        facts.executing = true;
    }

    /// The latest stage entered after admission. `advanced` says that a Task
    /// report has left `Planned`. Later computations of the statement never move
    /// it back.
    pub(crate) fn stage(&self, advanced: bool) -> Option<ClientQueryState> {
        let facts = self.0.lock().unwrap();
        if advanced || facts.executing {
            Some(ClientQueryState::Running)
        } else if facts.starting {
            Some(ClientQueryState::Starting)
        } else if facts.worker_waits > 0 {
            Some(ClientQueryState::WaitingForResources)
        } else if facts.planned.is_some() {
            Some(ClientQueryState::Planning)
        } else {
            None
        }
    }

    pub(crate) fn started(&self) -> Option<SystemTime> {
        self.0.lock().unwrap().started
    }

    /// Every ended segment, and the current one up to `now`.
    pub(crate) fn planning_time(&self, now: ClientQueryTime) -> Option<Duration> {
        let facts = self.0.lock().unwrap();
        let current = facts.planning_since.map_or(Duration::ZERO, |since| {
            now.monotonic.saturating_duration_since(since)
        });
        facts.planned.map(|planned| planned + current)
    }
}

pub(crate) struct PlanningSegment<'a>(&'a StatementProgress);
impl Drop for PlanningSegment<'_> {
    fn drop(&mut self) {
        self.0.leave_planning(ClientQueryTime::now());
    }
}

pub(crate) struct WorkerWait<'a>(&'a StatementProgress);
impl Drop for WorkerWait<'_> {
    fn drop(&mut self) {
        self.0.0.lock().unwrap().worker_waits -= 1;
    }
}

/// Reports once that a command without Tasks really does its work. A stage that
/// only prepares the command does not carry it.
pub struct CommandStart(Arc<StatementDecision>);

impl CommandStart {
    pub(crate) fn new(decision: &Arc<StatementDecision>) -> Self {
        Self(Arc::clone(decision))
    }

    pub fn begin(self) {
        self.0.begin_execution();
    }
}
