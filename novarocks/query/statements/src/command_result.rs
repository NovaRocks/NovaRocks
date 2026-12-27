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

//! Project the original product result, execution cause and observed effects.
use crate::admitted_query_context::RequestContext;
use crate::api::{CommandError, CommandErrorKind};
use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
use novarocks_user_error::UserError;

pub fn local_command_producer(
    request: &RequestContext,
) -> Result<crate::api::LocalResultProducer, QueryServiceError> {
    let family = request
        .session()
        .presentation()
        .copied()
        .ok_or_else(|| internal_error("Local command has no client presentation"))?;
    let capacity = request
        .execution()
        .result_capacity()
        .ok_or_else(|| internal_error("Local command has no admitted result window"))?;
    crate::api::LocalResultProducer::try_new_with_error(
        capacity.scope(),
        capacity.window_alias().clone(),
        family,
    )
}

pub enum RoutedExecutionError {
    Application(QueryServiceError),
    Execution {
        input: Box<crate::execution_error::ExecutionFailureInput>,
        terminal: Option<novarocks_connector_types::LakePublicationTerminal>,
        compile_control: Option<novarocks_scalar_types::CompileControlError>,
        external_effect_disposition: Option<crate::api::StatementExternalEffectDisposition>,
    },
    ExternalEffect {
        message: String,
        disposition: crate::api::StatementExternalEffectDisposition,
        compile_control: Option<novarocks_scalar_types::CompileControlError>,
    },
    Engine(String),
    Control(novarocks_scalar_types::CompileControlError),
    User(UserError),
    Publication {
        message: String,
        terminal: novarocks_connector_types::LakePublicationTerminal,
        compile_control: Option<novarocks_scalar_types::CompileControlError>,
    },
}

pub fn procedure_command_error(error: QueryServiceError) -> CommandError {
    let control = error.compile_control_error();
    let command = match (error.user_error(), error.failure_cause()) {
        (Some(user), Some(cause)) => {
            CommandError::from_user_error_with_cause(user.clone(), cause.clone())
        }
        (Some(user), None) => CommandError::from_user_error(user.clone()),
        (None, Some(cause)) => CommandError::from_failure_cause(cause.clone()),
        (None, None) => match control.clone() {
            Some(control) => CommandError::from_compile_control(control),
            None if error.kind() == QueryServiceErrorKind::Unsupported => {
                CommandError::new(CommandErrorKind::Unsupported, error.message())
            }
            None => CommandError::from(error.message().to_owned()),
        },
    };
    command.with_compile_control(control)
}

pub fn routed_execution_service_error(error: RoutedExecutionError) -> QueryServiceError {
    match error {
        RoutedExecutionError::Application(error) => error,
        RoutedExecutionError::Execution {
            input,
            terminal,
            compile_control,
            external_effect_disposition,
        } => {
            let mut service = QueryServiceError::from_execution_failure(*input)
                .with_compile_control(compile_control);
            if let Some(disposition) = external_effect_disposition {
                service = service.attach_external_effect_disposition(disposition);
            }
            if let Some(terminal) = terminal {
                service = service.attach_publication_terminal(terminal);
            }
            service
        }
        RoutedExecutionError::ExternalEffect {
            message,
            disposition,
            compile_control,
        } => {
            let service = match compile_control.clone() {
                Some(control) => QueryServiceError::from_compile_control(control),
                None => internal_error(message),
            };
            service
                .with_compile_control(compile_control)
                .attach_external_effect_disposition(disposition)
        }
        RoutedExecutionError::Control(error) => QueryServiceError::from_compile_control(error),
        RoutedExecutionError::Engine(error) => internal_error(error),
        RoutedExecutionError::User(error) => QueryServiceError::from_user_error(error),
        RoutedExecutionError::Publication {
            message,
            terminal,
            compile_control,
        } => QueryServiceError::with_publication_terminal(message, terminal)
            .with_compile_control(compile_control),
    }
}

pub fn product_command_service_error(error: CommandError) -> QueryServiceError {
    routed_execution_service_error(product_command_error(error))
}

pub fn product_command_error(error: CommandError) -> RoutedExecutionError {
    let disposition = error.external_effect_disposition();
    if let Some(cause) = error.failure_cause() {
        // A selected cause and compiler control are independent facts. Keep
        // both in the complete service error across routing and late fallback.
        let service = match error.user_error() {
            Some(user) => {
                QueryServiceError::from_user_error_with_cause(user.clone(), cause.clone())
            }
            None => QueryServiceError::from_failure_cause(cause.clone()),
        };
        let mut service = service.with_compile_control(error.compile_control_error());
        if let Some(disposition) = disposition {
            service = service.attach_external_effect_disposition(disposition);
        }
        return RoutedExecutionError::Application(service);
    }
    let control = error.compile_control_error();
    if let Some(original) = error.user_error() {
        let mut service =
            QueryServiceError::from_user_error(original.clone()).with_compile_control(control);
        if let Some(disposition) = disposition {
            service = service.attach_external_effect_disposition(disposition);
        }
        return RoutedExecutionError::Application(service);
    }
    let input = error.execution_failure().cloned().or_else(|| {
        // An original Source is already owner-selected, unlike a local caller
        // control fallback. Keep that existing projector and its same fact.
        match (&disposition, &control) {
            (Some(_), Some(control @ novarocks_scalar_types::CompileControlError::Source(_))) => {
                QueryServiceError::from_compile_control(control.clone())
                    .execution_failure()
                    .cloned()
            }
            _ => None,
        }
    });
    if let Some(input) = input {
        return RoutedExecutionError::Execution {
            input: Box::new(input),
            terminal: None,
            compile_control: control,
            external_effect_disposition: disposition,
        };
    }
    if let Some(disposition) = disposition {
        return RoutedExecutionError::ExternalEffect {
            message: error.to_string(),
            disposition,
            compile_control: control,
        };
    }
    match control {
        Some(control) => RoutedExecutionError::Control(control),
        None => RoutedExecutionError::Engine(error.to_string()),
    }
}

pub fn internal_error(message: impl Into<String>) -> QueryServiceError {
    QueryServiceError::new(QueryServiceErrorKind::Internal, message)
}

use crate::protocol_delivery::QuerySessionOutput as StatementResult;
/// The worker may have selected an execution failure before cleanup outlived
/// the caller deadline. A local timeout cannot replace that accepted input.
/// Publication and rich control facts remain independent sidecars when the
/// original caller cancellation is selected as the fallback.
pub fn selected_execution_or_worker_fallback(
    result: Result<StatementResult, RoutedExecutionError>,
    fallback: QueryServiceError,
) -> QueryServiceError {
    match result {
        Err(
            error @ (RoutedExecutionError::Application(_) | RoutedExecutionError::Execution { .. }),
        ) => routed_execution_service_error(error),
        Err(RoutedExecutionError::ExternalEffect {
            disposition,
            compile_control,
            ..
        }) => fallback
            .with_compile_control(compile_control)
            .attach_external_effect_disposition(disposition),
        Err(RoutedExecutionError::Publication {
            terminal,
            compile_control,
            ..
        }) => fallback
            .with_compile_control(compile_control)
            .attach_publication_terminal(terminal),
        Err(RoutedExecutionError::Control(control)) => fallback.with_compile_control(Some(control)),
        Ok(StatementResult::Local(_, Some(effect))) => {
            fallback.attach_external_effect_disposition(effect)
        }
        _ => fallback,
    }
}

pub fn routed_distributed_query_failure(
    error: crate::preparation::contract::DistributedQueryError,
) -> RoutedExecutionError {
    let compile_control = error.compile_control_error();
    RoutedExecutionError::Execution {
        input: Box::new(error.into_execution_failure_input()),
        terminal: None,
        compile_control,
        external_effect_disposition: None,
    }
}

use novarocks_sql::compiler::ExplainLevel;
pub fn explain_detail_mode(detail: crate::sql::session::ExplainDetail) -> (ExplainLevel, bool) {
    use crate::sql::session::ExplainDetail;
    match detail {
        ExplainDetail::Normal => (ExplainLevel::Normal, false),
        ExplainDetail::Verbose => (ExplainLevel::Verbose, false),
        ExplainDetail::Contract => (ExplainLevel::Contract, false),
        ExplainDetail::Logical => (ExplainLevel::Normal, true),
        ExplainDetail::LogicalVerbose => (ExplainLevel::Verbose, true),
    }
}
