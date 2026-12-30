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

//! The one timing rule of every planning flow. A registered statement records
//! each segment in its progress, with or without a limit.
//!
//! Design: ADR-0390 (docs/adr/ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md)

use super::QueryCancellationView;
use crate::statement_usage::StatementUsageWriter;
use novarocks_query_admission::AdmissionError;
use novarocks_sql::compiler::SqlCompileError;

impl QueryCancellationView {
    /// Run one planning segment of the original statement under its limit.
    ///
    /// The caller has finished binding and access checks, and never nests
    /// segments. Compile checkpoints read the limit from this cancellation, and
    /// the process deadline driver wakes work that waits for I/O. An expired
    /// segment is awaited until it leaves through its cancellation path.
    ///
    /// Work without a registered statement is not timed.
    pub async fn within_planning_limit<T, E>(
        &self,
        planning: impl Future<Output = Result<T, E>>,
        stopped: impl FnOnce(SqlCompileError) -> E,
    ) -> Result<T, E> {
        let Some(statement) = self.decision() else {
            return planning.await;
        };
        let Some(limit) = statement.planning_limit.get() else {
            let _segment = statement.progress.plan();
            return planning.await;
        };
        if let Err(error) = statement.requester.set_planning(Some(limit.clone())) {
            return Err(stopped(planning_error(error)));
        }
        let segment = statement.progress.plan();
        let result = planning.await;
        drop(segment);
        match (result, statement.requester.set_planning(None)) {
            (Ok(_), Err(error)) => Err(stopped(planning_error(error))),
            (result, _) => result,
        }
    }
}

impl QueryCancellationView {
    /// Charge this thread's CPU to the statement until the guard is dropped,
    /// also when the work unwinds. Only the entry that really runs a piece of
    /// planning on its thread calls this. Outside a planning segment, or
    /// without a registered statement, nothing is charged.
    pub fn charge_planning_cpu(&self) -> Option<PlanningCpu> {
        let usage = self.decision()?.planning_usage()?.clone();
        match novarocks_resource_api::thread_cpu_nanos() {
            Ok(began) => Some(PlanningCpu {
                usage,
                began,
                _this_thread: std::marker::PhantomData,
            }),
            Err(error) => {
                tracing::warn!(%error, "Planning CPU was not measured");
                None
            }
        }
    }
}

/// Readings of different threads cannot be subtracted, so this cannot leave
/// the thread it started on.
pub struct PlanningCpu {
    usage: StatementUsageWriter,
    began: u64,
    _this_thread: std::marker::PhantomData<*const ()>,
}

impl Drop for PlanningCpu {
    fn drop(&mut self) {
        // A clock failure must not replace the result of the planning work.
        match novarocks_resource_api::thread_cpu_nanos().map(|now| now.checked_sub(self.began)) {
            Ok(Some(spent)) => self.usage.add_planning_cpu(spent),
            Ok(None) => tracing::warn!("Thread CPU clock moved backwards during planning"),
            Err(error) => tracing::warn!(%error, "Planning CPU was not measured"),
        }
    }
}

/// The statement decision keeps the typed reason, so planning only has to stop.
fn planning_error(error: AdmissionError) -> SqlCompileError {
    match error {
        AdmissionError::Cancelled(_) => SqlCompileError::Cancelled,
        error => SqlCompileError::InvalidRequest(format!("Planning cannot be timed: {error}")),
    }
}
