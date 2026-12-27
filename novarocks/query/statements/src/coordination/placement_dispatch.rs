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

use crate::cpu::{DispatchExecutor, ExecutorRunError};
use novarocks_coordination_types::QueryExecutionError;

use novarocks_coordination::dispatch::{Dispatch, DispatchJob, DispatchResult, PlacementFailure};
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};

pub(super) struct PlacementDispatch {
    pub(super) executor: DispatchExecutor,
    pub(super) cancellation: crate::cancellation::deadlines::CancellationView,
}

impl Dispatch for PlacementDispatch {
    type Error = PlacementFailure;
    fn submit(&self, job: DispatchJob) -> DispatchResult<'_, Self::Error> {
        Box::pin(async move {
            let view = crate::cancellation::QueryCancellationView::governed(
                self.cancellation.clone(),
                None,
            );
            self.executor
                .governed(view)
                .submit(job)
                .await
                .map_err(|error| match error {
                    ExecutorRunError::Cancelled(_) => PlacementFailure::Cancelled,
                    other => PlacementFailure::Failed(placement_job_error(other)),
                })
        })
    }
}

fn placement_job_error(error: ExecutorRunError) -> QueryExecutionError {
    let fact = match &error {
        ExecutorRunError::Job(_) => QueryFailureReason::ExecutorWorkerPanicked.failure_fact(),
        ExecutorRunError::Cancelled(_) => QueryFailureReason::Cancelled.failure_fact(),
        ExecutorRunError::Submission(refusal) => refusal.failure_fact(),
    };
    tracing::error!(%error, "logical execution placement job failed");
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        fact,
        SafeDetail::truncating("logical execution placement job failed"),
        ExecutionFailureSite::Coordinator,
    ))
}
