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

//! Run blocking command stages under the original statement and delivery window.
use crate::{
    api::CommandError,
    cancellation::{QueryCancellationView, deadlines::StatementContext},
    command_result::{RoutedExecutionError, product_command_error},
    cpu::{DispatchExecutor, ElasticPublishRefusal},
    protocol_delivery::QuerySessionOutput as StatementResult,
    session_control::{ClientQueryTiming, GovernedStatementAction},
    session_error::QueryServiceError,
    session_outcome::cancellation_error,
};
use novarocks_query_results::ResultWindowAlias;
use std::{
    pin::Pin,
    sync::{Arc, Mutex},
};

pub struct WorkerInput {
    pub executor: DispatchExecutor,
    pub cancellation: QueryCancellationView,
    pub owner: StatementContext,
    pub window: Option<ResultWindowAlias>,
    pub timing: Option<ClientQueryTiming>,
}

/// Preparation hands back only the work to run under this statement.
pub enum CommandWork {
    Action(Box<dyn GovernedStatementAction>),
    Worker(Box<dyn FnOnce(WorkerInput) -> TypedCommandWorker + Send>),
}

pub fn dispatch_submission_error(error: ElasticPublishRefusal) -> CommandError {
    CommandError::from_failure_cause(novarocks_failure_types::SharedFailureCause::new(error))
}

/// Execute one synchronous command stage with the original statement owner.
pub async fn execute_synchronous_stage<T, F>(
    executor: DispatchExecutor,
    cancellation: QueryCancellationView,
    execution_owner: StatementContext,
    result_window: Option<ResultWindowAlias>,
    control_timing: Option<ClientQueryTiming>,
    call: F,
) -> Result<
    (
        Result<T, RoutedExecutionError>,
        StatementContext,
        Option<ResultWindowAlias>,
    ),
    QueryServiceError,
>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, RoutedExecutionError> + Send + 'static,
{
    let cancelled = |reason| RoutedExecutionError::Application(cancellation_error(reason));
    if let Some(reason) = cancellation.reason() {
        return Ok((Err(cancelled(reason)), execution_owner, result_window));
    }

    let submitter = executor.submitter();
    let mut claim = match submitter.claim_worker() {
        Ok(claim) => claim,
        Err(error) => {
            let error = product_command_error(dispatch_submission_error(
                ElasticPublishRefusal::Claim(error),
            ));
            return Ok((Err(error), execution_owner, result_window));
        }
    };
    if let Some(reason) = cancellation.reason() {
        return Ok((Err(cancelled(reason)), execution_owner, result_window));
    }

    // Until publication, this receiving slot still belongs to the submitter.
    // The one assigned worker takes its contents after the publication wins.
    let input = Arc::new(Mutex::new(Some((execution_owner, result_window))));
    let decision = cancellation.decision().cloned();
    let worker_input = input.clone();
    let mut receipt = None;
    let work = move || {
        let result = if let Some(reason) = cancellation.reason() {
            Err(cancelled(reason))
        } else {
            if let Some(timing) = control_timing {
                timing.start_control();
            }
            call()
        };
        let (owner, window) = worker_input
            .lock()
            .unwrap()
            .take()
            .expect("one original command input");
        (result, owner, window)
    };
    let mut prepared = Some(
        submitter
            .prepare_cpu_preserving_in(work, &input, &mut receipt)
            .expect("command stage installs its first result receipt"),
    );
    match submitter.publish_claimed_in(&mut claim, &mut prepared) {
        Ok(publication) => publication.notify(),
        Err(error) => {
            drop(prepared);
            let (owner, window) = input
                .lock()
                .unwrap()
                .take()
                .expect("unpublished command input");
            return Ok((
                Err(product_command_error(dispatch_submission_error(error))),
                owner,
                window,
            ));
        }
    }
    let mut receipt = receipt.expect("published command retains its result receipt");
    if let Some(decision) = &decision {
        decision.observe_command_job(&receipt);
    }
    std::future::poll_fn(|cx| receipt.poll_result(cx))
        .await
        .map_err(|error| {
            let error = QueryServiceError::from_failure_cause(
                novarocks_failure_types::SharedFailureCause::new(error),
            );
            if let Some(decision) = decision {
                decision.fail(error.clone());
            }
            let input = input.lock().unwrap().take();
            if let Some((owner, _window)) = input {
                drop(owner);
            }
            error
        })
}

pub type TypedCommandWorker = Pin<
    Box<
        dyn Future<
                Output = Result<
                    (
                        Result<StatementResult, RoutedExecutionError>,
                        StatementContext,
                    ),
                    QueryServiceError,
                >,
            > + Send,
    >,
>;

/// Runs a DML plan and its publication as distinct governed
/// blocking edges. Planning does not start publication, so the
/// second edge independently checks cancellation before it can cross the
/// publication boundary.
pub async fn execute_prepared_dml_statement<P, Prepare, Execute>(
    executor: DispatchExecutor,
    cancellation: QueryCancellationView,
    execution_owner: StatementContext,
    result_window: Option<ResultWindowAlias>,
    control_timing: Option<ClientQueryTiming>,
    prepare: Prepare,
    execute: Execute,
) -> Result<
    (
        Result<StatementResult, RoutedExecutionError>,
        StatementContext,
    ),
    QueryServiceError,
>
where
    P: Send + 'static,
    Prepare: FnOnce() -> Result<P, RoutedExecutionError> + Send + 'static,
    Execute: FnOnce(P) -> Result<StatementResult, RoutedExecutionError> + Send + 'static,
{
    let (prepared, execution_owner, result_window) = execute_synchronous_stage(
        executor.clone(),
        cancellation.clone(),
        execution_owner,
        result_window,
        control_timing,
        prepare,
    )
    .await?;
    match prepared {
        Ok(prepared) => execute_synchronous_stage(
            executor,
            cancellation,
            execution_owner,
            result_window,
            None,
            move || execute(prepared),
        )
        .await
        .map(|(result, owner, _window)| (result, owner)),
        Err(error) => Ok((Err(error), execution_owner)),
    }
}
