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

/// The statement decision keeps the typed reason, so planning only has to stop.
fn planning_error(error: AdmissionError) -> SqlCompileError {
    match error {
        AdmissionError::Cancelled(_) => SqlCompileError::Cancelled,
        error => SqlCompileError::InvalidRequest(format!("Planning cannot be timed: {error}")),
    }
}
