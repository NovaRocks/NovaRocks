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

//! The original constant evaluator environment shared by Catalog and Table DDL.

use crate::cancellation::deadlines::StatementContext;
use crate::sql::property_evaluation::{DdlPropertyConstantError, DdlPropertyConstantPort};
use novarocks_functions::ConstantValue;
use novarocks_query_results::ResultWindowAlias;
use novarocks_sql::{
    compiler::{
        RequiredConstantInput, RequiredConstantTarget, SqlCompileControl, SqlFunctionCatalog,
        SqlPlannerTableSnapshot, SqlPreparedParameters,
    },
    sql_mode::SqlSemanticSettings,
};
use novarocks_sql_parser::ast::Expr;
use std::sync::{Arc, RwLock};

pub struct PropertyCpuContext {
    pub current_database: String,
    pub sql_semantics: SqlSemanticSettings,
    pub interpreter: Arc<crate::preparation::required_constant_eval::RequiredConstantInterpreter>,
    pub control: SqlCompileControl,
    pub scope: StatementContext,
    pub window: ResultWindowAlias,
    pub catalog: Arc<RwLock<novarocks_sql::planning::catalog::PlannerMemoryCatalog>>,
    pub functions: Arc<dyn SqlFunctionCatalog>,
    pub policy: novarocks_functions::ConstantValidation,
}
impl PropertyCpuContext {
    pub fn constant_port(&self) -> PropertyConstantPort<'_> {
        self.constant_port_with_parameters(None)
    }

    pub fn constant_port_with_parameters<'a>(
        &'a self,
        parameters: Option<&'a SqlPreparedParameters>,
    ) -> PropertyConstantPort<'a> {
        PropertyConstantPort {
            context: self,
            parameters,
        }
    }
}
pub struct PropertyConstantPort<'a> {
    context: &'a PropertyCpuContext,
    parameters: Option<&'a SqlPreparedParameters>,
}
impl DdlPropertyConstantPort for PropertyConstantPort<'_> {
    fn evaluate(
        &mut self,
        expression: &Expr,
        target: RequiredConstantTarget,
    ) -> Result<ConstantValue, DdlPropertyConstantError> {
        let input = self.context;
        let prepared = {
            let catalog = input.catalog.read().map_err(poisoned_state)?;
            let evaluator = crate::preparation::ddl_properties::DdlPropertyConstantEvaluator {
                catalog: &SqlPlannerTableSnapshot::new(&*catalog),
                current_database: &input.current_database,
                functions: input.functions.clone(),
                sql_semantics: &input.sql_semantics,
                constant_policy: input.policy,
                control: &input.control,
                interpreter: &input.interpreter,
                scope: &input.scope,
                window: &input.window,
            };
            match self.parameters {
                Some(parameters) => evaluator.prepare_input(
                    RequiredConstantInput::PreparedExpression {
                        expression,
                        parameters,
                    },
                    target,
                ),
                None => evaluator.prepare(expression, target),
            }
        }?;
        // Release the catalog read guard before the original interpreter runs.
        input
            .interpreter
            .evaluate(prepared, &input.scope, &input.window)
            .map_err(crate::preparation::ddl_properties::evaluation_error)
    }
}

use crate::session_error::{QueryServiceError, QueryServiceErrorKind};
pub fn poisoned_state<T>(_error: std::sync::PoisonError<T>) -> QueryServiceError {
    QueryServiceError::new(
        QueryServiceErrorKind::Internal,
        "coordinator query session state lock poisoned",
    )
}
