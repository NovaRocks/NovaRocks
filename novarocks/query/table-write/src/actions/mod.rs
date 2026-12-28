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

use crate::statement_publication;
use novarocks_execution_types::query_options::QueryOptions;

#[cfg(test)]
use novarocks_query::cancellation::QueryCancellationReason;
use novarocks_query::{
    admitted_query_context::RequestContext,
    cancellation::QueryCancellationView,
    command_result::{
        RoutedExecutionError, internal_error, product_command_service_error,
        routed_execution_service_error,
    },
    logical_execution::LogicalExecutionLauncher,
    preparation::{property_cpu_context, request::external_effect_from_lake},
    session_error::QueryServiceError,
    session_outcome::{cancellation_error, governed_query_execution_error},
    statement_computation,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};
pub mod ctas_action;
pub mod delete_action;
pub mod insert_action;
pub mod mutation_action;
pub mod write_action;

pub fn dml_result<T>(result: Result<T, crate::dml::DmlError>) -> Result<T, RoutedExecutionError> {
    result.map_err(|error| {
        if let Some(original) = error.application_error() {
            let original = match error.publication_terminal() {
                Some(terminal) => original
                    .clone()
                    .attach_publication_terminal(terminal.clone()),
                None => original.clone(),
            };
            return RoutedExecutionError::Application(original);
        }
        if let Some(input) = error.execution_failure().cloned() {
            return RoutedExecutionError::Execution {
                input: Box::new(input),
                terminal: error.publication_terminal().cloned(),
                compile_control: error.compile_control_error(),
                external_effect_disposition: None,
            };
        }
        if let Some(control) = error.compile_control_error() {
            if let Some(terminal) = error.publication_terminal().cloned() {
                return RoutedExecutionError::Publication {
                    message: error.to_string(),
                    terminal,
                    compile_control: Some(control),
                };
            }
            RoutedExecutionError::Control(control)
        } else if let Some(user_error) = error.user_error().cloned() {
            RoutedExecutionError::User(user_error)
        } else {
            let message = match error.engine_error_code() {
                Some(code) => format!("[{}] {error}", code.as_str()),
                None => error.to_string(),
            };
            match error.publication_terminal().cloned() {
                Some(terminal) => RoutedExecutionError::Publication {
                    message,
                    terminal,
                    compile_control: None,
                },
                None => RoutedExecutionError::Engine(message),
            }
        }
    })
}
