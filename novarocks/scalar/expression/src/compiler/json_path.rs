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

use super::ExprCompileError;
use novarocks_constant_types::ConstantReference;
use novarocks_function_types::json_path::{JsonPathCall, JsonPathContractError};
use novarocks_functions::json_path::{PathAuthorError, PreparedJsonPath};
use novarocks_functions::{
    AggregateStateAllocator, KernelFailure, UnaccountedAggregateStateAllocator,
};
use novarocks_scalar_types::{CompileCheckpoints, SemanticParameterValue};
use std::sync::Arc;

pub(super) fn prepare(
    path: &JsonPathCall<ConstantReference>,
    environment: crate::EvaluationEnvironment<'_>,
    allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PreparedJsonPath<ConstantReference>, ExprCompileError> {
    let allocator = allocator
        .cloned()
        .unwrap_or_else(|| Arc::new(UnaccountedAggregateStateAllocator));
    let mut start = None;
    let mut zone = None;
    for reference in path.environment_observed(work)?.into_iter().flatten() {
        match environment.parameters.require(reference).map_err(|_| {
            ExprCompileError::Invalid("SQL/JSON path is missing its frozen semantic parameter")
        })? {
            SemanticParameterValue::StatementStartUtc(value) => start = Some(*value),
            SemanticParameterValue::TimeZone(value) => zone = Some(*value),
            SemanticParameterValue::Locale(_) => {
                return Err(JsonPathContractError::Environment.into());
            }
        }
    }
    PreparedJsonPath::prepare_with_literals(
        path.clone(),
        start,
        zone,
        allocator,
        work,
        |reference, ty, work| {
            Ok(environment
                .constants
                .resolve_observed(*reference, ty, work)?)
        },
    )
}

impl From<PathAuthorError> for ExprCompileError {
    fn from(error: PathAuthorError) -> Self {
        match error {
            PathAuthorError::Invalid(_) => Self::Invalid("invalid installed SQL/JSON path"),
            PathAuthorError::Control(cause)
            | PathAuthorError::Host(KernelFailure::CompileControl(cause)) => Self::Control(cause),
            PathAuthorError::Host(cause) => Self::JsonPath(cause),
        }
    }
}

impl From<JsonPathContractError> for ExprCompileError {
    fn from(error: JsonPathContractError) -> Self {
        match error {
            JsonPathContractError::Control(cause) => Self::Control(cause),
            _ => Self::Invalid("invalid frozen SQL/JSON path"),
        }
    }
}
