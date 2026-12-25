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

//! The one timing rule of every planning flow.
//!
//! Design: ADR-0390 (docs/adr/ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md)

use super::QueryCancellationView;
use novarocks_sql::compiler::SqlCompileError;
use novarocks_workload_control::WorkError;

impl QueryCancellationView {
    /// Run one planning segment of the original statement under its limit.
    ///
    /// The caller has finished binding and access checks, and never nests
    /// segments. Compile checkpoints read the limit from this cancellation, and
    /// the process deadline driver wakes work that waits for I/O. An expired
    /// segment is awaited until it leaves through its cancellation path.
    ///
    /// Work without a registered statement or a frozen limit is not timed.
    pub async fn within_planning_limit<T, E>(
        &self,
        planning: impl Future<Output = Result<T, E>>,
        stopped: impl FnOnce(SqlCompileError) -> E,
    ) -> Result<T, E> {
        let Some((statement, limit)) = self
            .decision()
            .and_then(|statement| Some((&statement.requester, statement.planning_limit.get()?)))
        else {
            return planning.await;
        };
        if let Err(error) = statement.begin_planning(limit.clone()) {
            return Err(stopped(planning_error(error)));
        }
        let result = planning.await;
        match (result, statement.finish_planning()) {
            (Ok(_), Err(error)) => Err(stopped(planning_error(error))),
            (result, _) => result,
        }
    }
}

/// The statement decision keeps the typed reason, so planning only has to stop.
fn planning_error(error: WorkError) -> SqlCompileError {
    match error {
        WorkError::Cancelled(_) | WorkError::Released => SqlCompileError::Cancelled,
        error => SqlCompileError::InvalidRequest(format!("Planning cannot be timed: {error}")),
    }
}
