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

//! Property syntax, control and original context supplied by Query at admission.
use super::compiler::CoordinatorQueryCompiler;
use crate::{
    admitted_query_context::RequestContext, api::CommandContext,
    cancellation::QueryCancellationView,
    preparation::required_constant_eval::RequiredConstantInterpreter,
};
use novarocks_sql_parser::ast::{
    AstVec, ObjectName as ParsedObjectName, StatementProperty, TrinoCreateTable,
};
use std::{sync::Arc, time::Instant};

pub struct PropertyStatement<'a> {
    pub compiler: &'a CoordinatorQueryCompiler,
    pub interpreter: Arc<RequiredConstantInterpreter>,
    pub context: RequestContext,
    pub command: CommandContext,
    pub cancellation: QueryCancellationView,
    pub source: Arc<str>,
    pub deadline: Option<Instant>,
}
pub enum TablePropertyInput {
    TrinoCreate(TrinoCreateTable),
    TrinoSet {
        name: ParsedObjectName,
        properties: AstVec<StatementProperty>,
    },
}
