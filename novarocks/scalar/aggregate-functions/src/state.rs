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

//! Metadata-only aggregate state signatures.
use super::registration::{Aggregate, install};
use novarocks_functions::authoring::Implementation;
use novarocks_functions::*;
use std::sync::Arc;
const REDUCTIONS: &[&str] = &[
    "count_distinct_state",
    "count_distinct_state_merge",
    "approx_count_distinct_state_merge",
    "avg_state_merge",
    "bool_and_state_merge",
    "bool_or_state_merge",
    "count_state_merge",
    "max_state_merge",
    "min_state_merge",
    "sum_state_merge",
];

const STATE_ONE_ARG_AGGREGATES: &[&str] = &[
    "approx_count_distinct_state",
    "avg_state",
    "bool_and_state",
    "bool_or_state",
    "count_state",
    "max_state",
    "min_state",
    "sum_state",
];

const SIGNED_STATE_ONE_ARG_AGGREGATES: &[&str] = &[
    "approx_count_distinct_state_signed",
    "avg_state_signed",
    "bool_and_state_signed",
    "bool_or_state_signed",
    "count_distinct_state_signed",
    "count_state_signed",
    "max_state_signed",
    "min_state_signed",
    "sum_state_signed",
];

pub(super) fn register(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    for &(names, signature) in &[
        (REDUCTIONS, "(any)->derived"),
        (STATE_ONE_ARG_AGGREGATES, "(any)->binary"),
        (
            SIGNED_STATE_ONE_ARG_AGGREGATES,
            "(row(value,change_op))->binary",
        ),
    ] {
        for &name in names {
            let mut aggregate = Aggregate::exact(name, 1, signature);
            if matches!(
                name,
                "count_state_signed"
                    | "sum_state_signed"
                    | "avg_state_signed"
                    | "min_state_signed"
                    | "max_state_signed"
                    | "bool_or_state_signed"
                    | "bool_and_state_signed"
            ) {
                aggregate = aggregate.required();
            }
            let entry = aggregate.entry(Implementation::SemanticsOnly(FunctionSemantics {
                volatility: FunctionVolatility::Immutable,
                argument_evaluation: FunctionArgumentEvaluation::Eager,
                failure_behavior: FunctionFailureBehavior::Propagate,
                intrinsic_row_error:
                    novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
            }))?;
            install(builder, [entry], |name, declaration, resolver| {
                FunctionDefinition::bound_with_owner(
                    name,
                    FunctionVisibility::Public,
                    declaration,
                    novarocks_functions::FunctionBindingResolverOwner::borrowed(Arc::clone(
                        &resolver,
                    )),
                    Some(resolver),
                )
            })?;
        }
    }
    Ok(())
}
