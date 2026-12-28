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

//! Keep the original command scope and window through dispatch and worker exit.
use crate::{
    admitted_query_context::RequestContext,
    api::{CommandContext, CommandError, CommandErrorKind, CommandFuture},
    command_result::RoutedExecutionError,
    cpu::{DispatchExecutor, ElasticPublishRefusal},
    protocol_delivery::QuerySessionOutput as StatementResult,
    session_error::QueryServiceError,
};
fn command_error(kind: CommandErrorKind, error: impl Into<String>) -> CommandError {
    CommandError::new(kind, error.into())
}

pub enum SynchronousCommandFailure {
    Command(Box<CommandError>),
    Executor(novarocks_failure_types::SharedFailureCause),
}

impl From<CommandError> for SynchronousCommandFailure {
    fn from(error: CommandError) -> Self {
        Self::Command(Box::new(error))
    }
}

impl SynchronousCommandFailure {
    pub fn into_command_error(self) -> CommandError {
        match self {
            Self::Command(error) => *error,
            Self::Executor(cause) => CommandError::from_failure_cause(cause),
        }
    }

    pub fn into_specialized_call_error(self) -> RoutedExecutionError {
        match self {
            Self::Command(error) => RoutedExecutionError::Engine(error.to_string()),
            Self::Executor(cause) => {
                RoutedExecutionError::Application(QueryServiceError::from_failure_cause(cause))
            }
        }
    }
}

pub async fn run_product_command<T, F, E>(
    executor: DispatchExecutor,
    request_context: RequestContext,
    command_context: CommandContext,
    call: F,
) -> Result<T, SynchronousCommandFailure>
where
    T: Send + 'static,
    F: FnOnce(&RequestContext, &CommandContext) -> Result<T, E> + Send + 'static,
    E: Into<CommandError> + 'static,
{
    let cancellation = request_context.execution().cancellation().clone();
    let decision = cancellation.decision().cloned();
    let scope = command_context.scope().clone();
    let check_source = move || {
        if cancellation.is_cancelled() {
            return Err(command_error(
                CommandErrorKind::Cancelled,
                "product command was cancelled before synchronous execution began",
            ));
        }
        scope.check().map_err(|error| {
            command_error(
                CommandErrorKind::Cancelled,
                format!("product command scope is no longer active: {error}"),
            )
        })
    };

    check_source()?;
    let submitter = executor.submitter();
    let claim = submitter.claim_worker().map_err(|error| {
        SynchronousCommandFailure::Executor(novarocks_failure_types::SharedFailureCause::new(
            ElasticPublishRefusal::Claim(error),
        ))
    })?;
    check_source()?;
    let mut receipt = submitter
        .start_claimed_job(claim, move || {
            let window = command_context.result_window_alias();
            let result = check_source()
                .and_then(|()| call(&request_context, &command_context).map_err(Into::into));
            // Preserve the original alias when the receiver leaves before the call.
            (result, window)
        })
        .map_err(|error| {
            SynchronousCommandFailure::Executor(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        })?;
    if let Some(decision) = &decision {
        decision.observe_command_job(&receipt);
    }
    let (result, _window) = std::future::poll_fn(|cx| receipt.poll_result(cx))
        .await
        .map_err(|error| {
            SynchronousCommandFailure::Executor(novarocks_failure_types::SharedFailureCause::new(
                error,
            ))
        })?;
    result.map_err(SynchronousCommandFailure::from)
}

pub fn execute_product_command_edge<F, E>(
    executor: DispatchExecutor,
    request_context: RequestContext,
    command_context: CommandContext,
    call: F,
) -> CommandFuture
where
    F: FnOnce(&RequestContext, &CommandContext) -> Result<StatementResult, E> + Send + 'static,
    E: Into<CommandError> + 'static,
{
    Box::pin(async move {
        run_product_command(executor, request_context, command_context, call)
            .await
            .map_err(SynchronousCommandFailure::into_command_error)
    })
}
