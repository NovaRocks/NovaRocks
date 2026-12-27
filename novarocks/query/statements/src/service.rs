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

//! Prepare SQL statements within their admitted session and resource scope.
use crate::{
    command_result::{RoutedExecutionError, internal_error, routed_execution_service_error},
    preparation::{property_cpu_context, property_cpu_context::poisoned_state},
    session_error::QueryServiceError,
    statement_computation,
};
use compiler::CoordinatorQueryCompilerError;
use novarocks_query_results::ResultWindowClass;
use novarocks_scalar_types::CompileControlError;
use novarocks_sql_parser::ast;
pub mod compiler;
pub mod session_property_computation;
pub enum QueryFamily {
    Read(Box<ast::Query>),
    Show(crate::sql::trino_admission::TrinoShowAction),
    Explain(compiler::ExplainInput),
}

impl QueryFamily {
    pub fn query(&self) -> &ast::Query {
        match self {
            Self::Read(query) => query,
            Self::Show(_) => unreachable!("SHOW has no original Query AST"),
            Self::Explain(input) => &input.query,
        }
    }

    pub fn from_trino(action: crate::sql::trino_admission::TrinoQueryAction) -> Self {
        use crate::sql::trino_admission::TrinoQueryAction;
        match action {
            TrinoQueryAction::Read(query) => Self::Read(Box::new(query)),
            TrinoQueryAction::Show(show) => Self::Show(show),
            TrinoQueryAction::Explain(query) => {
                Self::Explain(compiler::ExplainInput::plan(Box::new(query)))
            }
            TrinoQueryAction::ExplainAnalyze { query, verbose } => {
                Self::Explain(compiler::ExplainInput::analyze(Box::new(query), verbose))
            }
        }
    }

    pub fn window_class(&self) -> ResultWindowClass {
        match self {
            Self::Read(_) | Self::Show(_) => ResultWindowClass::Client,
            Self::Explain(input) if input.is_analyze() => ResultWindowClass::Internal,
            Self::Explain(_) => ResultWindowClass::Local,
        }
    }
}

pub fn routed_compiler_failure(
    error: CoordinatorQueryCompilerError,
    sql: &str,
) -> RoutedExecutionError {
    match error {
        CoordinatorQueryCompilerError::Engine(error) => RoutedExecutionError::Engine(error),
        CoordinatorQueryCompilerError::Application(error) => {
            RoutedExecutionError::Application(error)
        }
        CoordinatorQueryCompilerError::Control(error) => RoutedExecutionError::Control(error),
        CoordinatorQueryCompilerError::Source(source) => {
            RoutedExecutionError::Control(CompileControlError::Source(source))
        }
        CoordinatorQueryCompilerError::Analyze(error) => {
            let user = error.to_user_error(Some(sql));
            match error.expression_source_arc() {
                Some(source) => RoutedExecutionError::Application(
                    QueryServiceError::from_user_error(user).with_trino_statement_source(
                        crate::sql::trino_admission::TrinoStatementSource::request(source.clone()),
                    ),
                ),
                None => RoutedExecutionError::User(user),
            }
        }
    }
}

#[cfg(novarocks_dev_controls)]
pub mod rewrite;

pub mod command_worker;
pub mod table_operation;
