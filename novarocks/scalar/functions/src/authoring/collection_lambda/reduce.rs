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

//! The state is shared by the update and result lambdas. The seed can be
//! converted to S. Neither callback receives an implicit return conversion.
use super::*;

pub(crate) fn refine_state(
    seed: &mut FunctionValueType,
    parameters: &mut FunctionParameterTypes,
    result_parameters: &mut FunctionParameterTypes,
    update: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    let state = &parameters[0];
    let common = novarocks_scalar_types::trino_common_type_with_construction(
        state,
        update,
        ValueTypeStorageLifetime::pure(),
        Some(&mut |r| observe_construction(r, work)),
    )
    .map_err(construction_error)?
    .ok_or(FunctionBindingError::NoMatchingOverload)?;
    if common.exactly_equals_checked_observed(state, || work.step())? {
        if !state
            .same_physical_binding_ignoring_root_nullability_observed(update, || work.step())?
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        return Ok(false);
    }
    *seed = common
        .with_nullable_with_construction(
            seed.nullable(),
            ValueTypeStorageLifetime::pure(),
            Some(&mut |r| observe_construction(r, work)),
        )
        .map_err(construction_error)?;
    *result_parameters = [common.clone_observed(|| work.step())?].into();
    *parameters = [common, parameters[1].clone_observed(|| work.step())?].into();
    Ok(true)
}

struct ReduceArguments<'a> {
    array: &'a FunctionValueType,
    seed: &'a FunctionValueType,
    inputs: &'a FunctionParameterTypes,
    update: &'a FunctionValueType,
    final_inputs: &'a FunctionParameterTypes,
    result: &'a FunctionValueType,
}

impl<'a> ReduceArguments<'a> {
    fn checked(
        request: FunctionBindingRequest<'a>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, FunctionBindingError> {
        let [
            array,
            seed,
            FunctionArgument::Lambda {
                parameter_types: inputs,
                result_type: update,
            },
            FunctionArgument::Lambda {
                parameter_types: final_inputs,
                result_type: result,
            },
        ] = request.arguments
        else {
            return Err(FunctionBindingError::NoMatchingOverload);
        };
        let array = value_type(array)?;
        let seed = value_type(seed)?;
        let mut step = || work.step().map_err(FunctionBindingError::from);
        if request.logical_argument_count != 4
            || !matches!(array.data_type(), DataType::List(_))
            || array.logical_type() != ValueLogicalType::Physical
            || inputs.len() != 2
            || final_inputs.len() != 1
            || !required_child(array.typed_binding().borrowed(), 0)?
                .exactly_equals_observed(inputs[1].typed_binding().borrowed(), &mut step)?
            || !inputs[0]
                .same_physical_binding_ignoring_root_nullability_observed(seed, &mut step)?
            || !inputs[0]
                .same_physical_binding_ignoring_root_nullability_observed(update, &mut step)?
            || inputs[0].nullable() != (seed.nullable() || update.nullable())
            || !inputs[0].exactly_equals_checked_observed(&final_inputs[0], &mut step)?
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        Ok(Self {
            array,
            seed,
            inputs,
            update,
            final_inputs,
            result,
        })
    }
    fn nullable(&self) -> bool {
        self.array.nullable() || self.result.nullable()
    }
}

impl CollectionLambdaSignature {
    pub(super) fn select_reduce(
        &self,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        let args = ReduceArguments::checked(request, work)?;
        let result = args
            .result
            .with_nullable_with_construction(
                args.nullable(),
                ValueTypeStorageLifetime::pure(),
                Some(&mut |r| observe_construction(r, work)),
            )
            .map_err(construction_error)?;
        Ok(FunctionBindingSelection {
            overload: self.overload(),
            argument_types: vec![
                FunctionArgumentType::Value(args.array.clone_observed(|| work.step())?),
                FunctionArgumentType::Value(args.seed.clone_observed(|| work.step())?),
                FunctionArgumentType::Lambda {
                    parameter_types: args.inputs.clone(),
                    result_type: args.update.clone_observed(|| work.step())?,
                },
                FunctionArgumentType::Lambda {
                    parameter_types: args.final_inputs.clone(),
                    result_type: args.result.clone_observed(|| work.step())?,
                },
            ]
            .into(),
            result_type: FunctionResultType::Scalar(result),
            aggregate: None,
        })
    }
    pub(super) fn validate_reduce(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), FunctionBindingError> {
        let args = ReduceArguments::checked(request, work)?;
        let (
            [
                FunctionArgumentType::Value(array),
                FunctionArgumentType::Value(seed),
                FunctionArgumentType::Lambda {
                    parameter_types: inputs,
                    result_type: update,
                },
                FunctionArgumentType::Lambda {
                    parameter_types: final_inputs,
                    result_type: result,
                },
            ],
            FunctionResultType::Scalar(output),
        ) = (selected.argument_types.as_ref(), &selected.result_type)
        else {
            return Err(binding_error(
                "selected reduce has different argument channels",
            ));
        };
        let mut step = || work.step().map_err(FunctionBindingError::from);
        if selected.aggregate.is_some()
            || inputs.len() != 2
            || final_inputs.len() != 1
            || output.nullable() != args.nullable()
            || !output
                .same_physical_binding_ignoring_root_nullability_observed(args.result, &mut step)?
        {
            return Err(binding_error("selected reduce has a different signature"));
        }
        for (actual, expected) in [
            (array, args.array),
            (seed, args.seed),
            (&inputs[0], &args.inputs[0]),
            (&inputs[1], &args.inputs[1]),
            (update, args.update),
            (&final_inputs[0], &args.final_inputs[0]),
            (result, args.result),
        ] {
            if !actual.exactly_equals_checked_observed(expected, &mut step)? {
                return Err(binding_error(
                    "selected reduce has different argument types",
                ));
            }
        }
        Ok(())
    }
}
