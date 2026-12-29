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

//! The original statement supplies its bindings, worker and execution launcher.
use super::{
    CommandContextInput,
    command_worker::{TypedCommandWorker, WorkerInput},
    compiler::CoordinatorQueryCompiler,
    prepared_description::{WriteDescriptions, WriteSyntax},
    query_session_action::QueryActionEnvironment,
};
use crate::{
    logical_execution::LogicalExecutionLauncher,
    preparation::required_constant_eval::RequiredConstantInterpreter,
    session_control::{ClientQueryTiming, GovernedStatementAction},
    session_error::QueryServiceError,
};
use novarocks_sql_parser::ast;
use std::sync::Arc;
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TruncateCommand {
    pub target_parts: Vec<String>,
}

pub struct WriteInput<'a> {
    pub source: Arc<str>,
    pub command: WriteSyntax,
    pub input: CommandContextInput,
    pub launcher: Arc<dyn LogicalExecutionLauncher>,
    pub compiler: &'a CoordinatorQueryCompiler,
    pub interpreter: &'a Arc<RequiredConstantInterpreter>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExplainInsertMode {
    Validate,
    Io,
}

pub struct ExplainInsertInput {
    pub mode: ExplainInsertMode,
    pub source: Arc<str>,
    pub node: ast::TrinoInsert,
    pub input: CommandContextInput,
    pub family: novarocks_result_types::ClientPresentationFamily,
    pub environment: QueryActionEnvironment,
}

pub struct ExplainDeleteInput {
    pub source: Arc<str>,
    pub node: ast::TrinoDelete,
    pub input: CommandContextInput,
    pub family: novarocks_result_types::ClientPresentationFamily,
    pub timing: ClientQueryTiming,
    pub environment: QueryActionEnvironment,
}
pub trait WriteStatements: WriteDescriptions {
    fn prepare(
        &self,
        write: WriteInput<'_>,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError>;
    fn explain_insert(
        &self,
        explain: ExplainInsertInput,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError>;
    fn explain_delete(
        &self,
        explain: ExplainDeleteInput,
    ) -> Result<Box<dyn GovernedStatementAction>, QueryServiceError>;
    fn truncate(
        &self,
        command: TruncateCommand,
        input: CommandContextInput,
        worker: WorkerInput,
    ) -> TypedCommandWorker;
}
