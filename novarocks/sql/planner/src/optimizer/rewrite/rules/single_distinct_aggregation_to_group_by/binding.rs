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

use novarocks_functions::FunctionBindingRequest;
use novarocks_scalar_types::{
    AggregateStateInterpretation, CompileCheckpoints, CompileControlError, CompilePhase,
};

use crate::binding::{AggregateArgumentSource, SqlFunctionBinding};
use crate::compiler::SqlCompileError;
use crate::functions::{aggregate_result_type, finish_sql_aggregate, select_sql_aggregate};
use crate::optimizer::BINDING_AUTHORITY;
use crate::optimizer::operator::ScalarAggregateSpec;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::scalar::{ScalarArena, ScalarId, function_argument};

/// The lower grouping supplies values to a new update. Resolve the public
/// name again because the DISTINCT overload and its state can be private.
pub(super) fn ordinary_call(
    call: &ScalarAggregateSpec,
    arguments: Vec<ScalarId>,
    arena: &ScalarArena,
    ctx: &RewriteContext<'_>,
) -> Result<ScalarAggregateSpec, SqlCompileError> {
    let control = ctx.control_view();
    let catalog = ctx.function_catalog();
    let original = call.source.binding();
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization)?;
    let mut inputs = Vec::new();
    inputs
        .try_reserve_exact(arguments.len())
        .map_err(|_| CompileControlError::ResourceExhausted)?;
    for &argument in &arguments {
        inputs.push(function_argument(arena, argument, &control)?);
        work.step()?;
    }
    work.flush()?;
    let selected = select_sql_aggregate(
        catalog,
        &call.name,
        false,
        false,
        FunctionBindingRequest {
            arguments: &inputs,
            logical_argument_count: arguments.len(),
            expected_result_type: None,
        },
        &control,
    )?;
    let resolved = finish_sql_aggregate(catalog, selected, false, false, &inputs, &control)?;
    let same_result = aggregate_result_type(&resolved)
        .exactly_equals_checked_observed(aggregate_result_type(original), || work.step())?;
    work.finish()?;
    if !same_result {
        return Err(SqlCompileError::Compilation(format!(
            "removing DISTINCT changes the result type of aggregate `{}`",
            call.name
        )));
    }

    let binding = SqlFunctionBinding::from_plan(
        BINDING_AUTHORITY,
        resolved,
        original.decimal_overflow_policy(),
    )
    .with_aggregate_state_source(AggregateStateInterpretation {
        distinct: false,
        order_keys: Default::default(),
    });
    Ok(ScalarAggregateSpec {
        output_column_id: call.output_column_id,
        name: call.name.clone(),
        distinct: false,
        source: AggregateArgumentSource::logical_update(arguments, Vec::new(), binding),
    })
}
