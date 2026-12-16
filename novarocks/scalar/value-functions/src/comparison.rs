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

use novarocks_functions::{
    CompositeComparisonResult, EngineFunctionCatalogBuilder, FunctionArgumentType,
    FunctionBindingError, FunctionBindingRequest, FunctionBindingSelection, FunctionCatalogError,
    FunctionIntrinsicRowError, FunctionVisibility, KernelFailure,
    PreparedCompositeComparisonRecipe, PreparedOperatorComparison, PureImplementationId,
    ScalarCallContract,
    authoring::{
        ComparisonDomain, CompileCheckpoints, FunctionNullBehavior, OperationRequirement,
        PureCompileControl, ResultTypeHook, ScalarImplementation, ScalarOverload, ScalarResultType,
        Signature,
        row::{
            Boolean, ComparisonPair, RowFailure, RowFunction, RowKernelFactory, RowResult, RowWork,
        },
    },
};
use novarocks_scalar_types::OperatorFunction;

pub(super) fn contribute(
    builder: &mut EngineFunctionCatalogBuilder,
) -> Result<(), FunctionCatalogError> {
    // The two type hooks are function pointers. Keep the operator constant
    // in each hook as well as in the prepared row body.
    macro_rules! predicate {
        ($operator:ident) => {{
            const OP: OperatorFunction = OperatorFunction::$operator;
            register_predicate(
                builder,
                OP,
                OP.comparison_domain()
                    .expect("declared comparison operator"),
                |arguments, _, work| {
                    let [left, right] = arguments else {
                        return Err(FunctionBindingError::NoMatchingOverload);
                    };
                    PreparedOperatorComparison::try_new(OP, [left, right], work.control())?;
                    Ok(())
                },
                |arguments, _, work| {
                    let [left, right] = arguments else {
                        return Err(FunctionBindingError::NoMatchingOverload);
                    };
                    Ok(ScalarResultType::Declared {
                        nullable: PreparedOperatorComparison::result_nullable_observed(
                            OP,
                            [left, right],
                            work,
                        )?,
                    })
                },
            )?;
        }};
    }
    predicate!(Equal);
    predicate!(SubqueryFloatEqual);
    predicate!(NotEqual);
    predicate!(LessThan);
    predicate!(LessThanOrEqual);
    predicate!(GreaterThan);
    predicate!(GreaterThanOrEqual);
    predicate!(Identical);
    predicate!(Distinct);
    Ok(())
}

fn register_predicate(
    builder: &mut EngineFunctionCatalogBuilder,
    operator: OperatorFunction,
    domain: ComparisonDomain,
    requirement: OperationRequirement,
    result_type: ResultTypeHook,
) -> Result<(), FunctionCatalogError> {
    let name = operator.catalog_name();
    let equality = matches!(
        operator,
        OperatorFunction::Equal | OperatorFunction::NotEqual
    );
    let null_behavior = if operator.is_null_safe_comparison() {
        FunctionNullBehavior::CalledOnNull
    } else {
        FunctionNullBehavior::Strict
    };
    let error = if equality {
        FunctionIntrinsicRowError::MayRaise
    } else {
        FunctionIntrinsicRowError::NoRowError
    };
    super::register(
        builder,
        name,
        FunctionVisibility::Hidden,
        vec![ScalarOverload {
            dependencies: Vec::new(),
            may_raise_invocation_data: false,
            signature: Signature::comparison(domain).with_requirement(requirement),
            effects: super::effects(null_behavior, error),
            implementation_id: PureImplementationId::try_new(format!(
                "builtin.scalar/{name}/selected-v1"
            ))?,
            support_version: "binary-operator-profile-v1",
            result_type: Some(result_type),
            static_row_error: if equality { Some(equality_error) } else { None },
            refine_effects: None,
            implementation: ScalarImplementation::Row(RowKernelFactory::comparison(Predicate(
                operator,
            ))),
        }],
    )
}

fn equality_error(
    selected: &FunctionBindingSelection,
    work: &mut CompileCheckpoints<'_>,
) -> Result<FunctionIntrinsicRowError, FunctionBindingError> {
    let [
        FunctionArgumentType::Value(left),
        FunctionArgumentType::Value(right),
    ] = selected.argument_types.as_ref()
    else {
        return Err(FunctionBindingError::NoMatchingOverload);
    };
    for side in [left, right] {
        if PreparedCompositeComparisonRecipe::equal_may_raise_row_error_observed(side, work)? {
            return Ok(FunctionIntrinsicRowError::MayRaise);
        }
    }
    Ok(FunctionIntrinsicRowError::NoRowError)
}

struct Predicate(OperatorFunction);

impl RowFunction for Predicate {
    type Inputs = ComparisonPair;
    type Output = Boolean;
    type State = PreparedOperatorComparison;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        let [
            FunctionArgumentType::Value(left),
            FunctionArgumentType::Value(right),
        ] = contract.selected().argument_types.as_ref()
        else {
            return Err(super::invalid("Comparison requires two value arguments"));
        };
        PreparedOperatorComparison::try_new(self.0, [left, right], control).map_err(|error| {
            match error {
                FunctionBindingError::Control(error) => KernelFailure::CompileControl(error),
                _ => super::invalid("Invalid prepared comparison domain"),
            }
        })
    }

    fn permits_selected_row_reuse(&self, state: &Self::State) -> bool {
        // Preparing a JSON key can fail the original invocation.
        !state.has_json_leaves()
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &Self::State,
        outcome: CompositeComparisonResult,
        _: &mut (),
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<bool>, RowFailure> {
        match outcome {
            CompositeComparisonResult::Value(value) => {
                Ok(value.map_or(RowResult::Null, RowResult::Value))
            }
            CompositeComparisonResult::Indeterminate => {
                Err(RowFailure::Data(outcome.row_error(0).ok_or_else(|| {
                    super::invalid("Indeterminate comparison is missing its diagnostic")
                })?))
            }
        }
    }
}
