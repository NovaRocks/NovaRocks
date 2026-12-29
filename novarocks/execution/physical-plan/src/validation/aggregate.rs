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

use crate::{AggregatePhase, Fragment, NodeKind};

// This comparison consumes the original owner's state argument contract;
// it is separate from each phase's exact local function signature validation.
#[derive(Debug)]
enum StateSignatureComparisonError {
    WorkExhausted,
    InvalidType,
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<novarocks_scalar_types::ValueTypeError> for StateSignatureComparisonError {
    fn from(_: novarocks_scalar_types::ValueTypeError) -> Self {
        Self::InvalidType
    }
}

fn state_value_types_match(
    left: &crate::ValueType,
    right: &crate::ValueType,
    ignore_root_nullability: bool,
    charge: &mut impl FnMut(usize) -> Result<(), StateSignatureComparisonError>,
) -> Result<bool, StateSignatureComparisonError> {
    left.state_signature_matches_observed(right, ignore_root_nullability, || charge(1))
}

fn aggregate_bindings_match_with(
    expected: &crate::AggregateBinding,
    actual: &crate::AggregateBinding,
    charge: &mut impl FnMut(usize) -> Result<(), StateSignatureComparisonError>,
) -> Result<bool, StateSignatureComparisonError> {
    use novarocks_scalar_types::{AggregateStateArgumentContract, FunctionArgumentType};
    let (Some(expected_state), Some(actual_state)) = (&expected.merge_state, &actual.merge_state)
    else {
        return Ok(false);
    };
    let left = &expected.function;
    let right = &actual.function;
    let identity_work = [
        left.function_id.as_str().len(),
        right.function_id.as_str().len(),
        left.overload.as_str().len(),
        right.overload.as_str().len(),
        expected_state.state_format.as_str().len(),
        actual_state.state_format.as_str().len(),
    ]
    .into_iter()
    .try_fold(8usize, usize::checked_add);
    charge(identity_work.ok_or(StateSignatureComparisonError::WorkExhausted)?)?;
    if left.function_id != right.function_id
        || left.overload != right.overload
        || left.kind != right.kind
        || left.argument_types.len() != right.argument_types.len()
        || expected.logical_argument_count != actual.logical_argument_count
        || expected_state.state_argument_contract != actual_state.state_argument_contract
        || expected_state.state_format != actual_state.state_format
        || usize::try_from(expected.logical_argument_count)
            .map_or(true, |count| count > left.argument_types.len())
    {
        return Ok(false);
    }
    let same_state = match (
        &expected_state.state_interpretation,
        &actual_state.state_interpretation,
    ) {
        (None, None) => true,
        (Some(a), Some(b)) => a.matches_observed(b, || charge(1))?,
        _ => false,
    };
    if !same_state {
        return Ok(false);
    }
    for (ordinal, (a, b)) in left
        .argument_types
        .iter()
        .zip(&right.argument_types)
        .enumerate()
    {
        let ignore_root = expected_state.state_argument_contract
            == AggregateStateArgumentContract::ValueRootNullabilityIndependent
            && ordinal < expected.logical_argument_count as usize;
        let matches = match (a, b) {
            (FunctionArgumentType::Value(a), FunctionArgumentType::Value(b)) => {
                state_value_types_match(a, b, ignore_root, charge)?
            }
            (
                FunctionArgumentType::Lambda {
                    parameter_types: ap,
                    result_type: ar,
                },
                FunctionArgumentType::Lambda {
                    parameter_types: bp,
                    result_type: br,
                },
            ) => {
                charge(1)?;
                if ap.len() != bp.len() {
                    return Ok(false);
                }
                for (a, b) in ap.iter().zip(bp) {
                    if !state_value_types_match(a, b, false, charge)? {
                        return Ok(false);
                    }
                }
                state_value_types_match(ar, br, false, charge)?
            }
            _ => false,
        };
        if !matches {
            return Ok(false);
        }
    }
    Ok(
        state_value_types_match(&left.result_type, &right.result_type, false, charge)?
            && state_value_types_match(
                &expected_state.intermediate_type,
                &actual_state.intermediate_type,
                false,
                charge,
            )?,
    )
}

/// Borrow the original cross-phase state comparison with the caller's exact
/// control meter. Installed declarations and source provenance remain separate
/// mandatory gates; a matching signature alone supplies neither proof.
pub fn aggregate_bindings_match_observed(
    expected: &crate::AggregateBinding,
    actual: &crate::AggregateBinding,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<bool, novarocks_scalar_types::CompileControlError> {
    work.flush()?;
    let result = aggregate_bindings_match_with(expected, actual, &mut |units| {
        for _ in 0..units {
            work.step()
                .map_err(StateSignatureComparisonError::Control)?;
        }
        Ok(())
    });
    match result {
        Ok(matches) => {
            work.flush()?;
            Ok(matches)
        }
        Err(StateSignatureComparisonError::Control(cause)) => Err(cause),
        Err(StateSignatureComparisonError::WorkExhausted) => {
            Err(novarocks_scalar_types::CompileControlError::ResourceExhausted)
        }
        Err(StateSignatureComparisonError::InvalidType) => {
            work.flush()?;
            Ok(false)
        }
    }
}

/// The RF author and validator borrow this exact direct-parent proof. It
/// proves state/key correspondence, not runtime installation or source custody.
fn aggregate_topn_grouped_parent_matches_with(
    fragment: &Fragment,
    aggregate: &crate::PhysicalNode,
    topn: &crate::PhysicalNode,
    charge: &mut impl FnMut(usize) -> Result<(), StateSignatureComparisonError>,
) -> Result<bool, StateSignatureComparisonError> {
    charge(1)?;
    let NodeKind::Aggregate {
        group_by: producer_keys,
        calls: producer_calls,
        grouping: crate::AggregateGrouping::Partial,
        ..
    } = &aggregate.kind
    else {
        return Ok(false);
    };
    let NodeKind::TopN {
        order_by,
        limit,
        offset,
        phase: crate::TopNPhase::Partial,
        reduction:
            crate::TopNReduction::GroupedStates {
                group_by,
                calls,
                comparator,
            },
    } = &topn.kind
    else {
        return Ok(false);
    };
    if aggregate.inputs.len() != 1
        || topn.inputs.as_ref() != [aggregate.id]
        || producer_keys.len() != 1
        || group_by.len() != 1
        || order_by.len() != 1
        || producer_calls.is_empty()
        || calls.len() != producer_calls.len()
        || *limit == 0
        || *offset != 0
        || *comparator != crate::OrderedComparisonAlgorithm::ScalarOrderV1
        || aggregate.output_properties.row_multiplicity != crate::RowMultiplicity::SingleCopy
        || aggregate.output.columns.len().checked_sub(1) != Some(producer_calls.len())
        || topn.output.columns.len().checked_sub(1) != Some(calls.len())
    {
        return Ok(false);
    }
    let (producer_expression, key) = producer_keys[0];
    let Some(expression) = fragment.root_expression(aggregate.id, producer_expression) else {
        return Ok(false);
    };
    let Some(input) = expression.kind.input_value() else {
        return Ok(false);
    };
    let Some(input_definition) = fragment.values().get(&input) else {
        return Ok(false);
    };
    let Some(key_definition) = fragment.values().get(&key) else {
        return Ok(false);
    };
    if group_by[0].1 != key
        || crate::expression_value(fragment, topn.id, group_by[0].0) != Some(key)
        || crate::expression_value(fragment, topn.id, order_by[0].expr) != Some(key)
        || aggregate.output.columns[0] != key
        || topn.output.columns[0] != key
        || !state_value_types_match(&expression.ty, &input_definition.ty, false, charge)?
        || !state_value_types_match(&expression.ty, &key_definition.ty, false, charge)?
        || !comparator.supports_grouped_state_key(&key_definition.ty)
    {
        return Ok(false);
    }
    for expression_id in [group_by[0].0, order_by[0].expr] {
        let Some(expression) = fragment.root_expression(topn.id, expression_id) else {
            return Ok(false);
        };
        if !state_value_types_match(&expression.ty, &key_definition.ty, false, charge)? {
            return Ok(false);
        }
    }
    for (ordinal, (producer, consumer)) in producer_calls.iter().zip(calls).enumerate() {
        charge(1)?;
        let AggregatePhase::Partial = producer.binding.phase else {
            return Ok(false);
        };
        if consumer.binding.phase != (AggregatePhase::Intermediate)
            || consumer.distinct
            || !consumer.order_by.is_empty()
            || consumer.arguments.len() != 1
            || crate::expression_value(fragment, topn.id, consumer.arguments[0])
                != Some(producer.output)
            || producer.output == consumer.output
            || aggregate.output.columns[ordinal + 1] != producer.output
            || topn.output.columns[ordinal + 1] != consumer.output
            || !aggregate_bindings_match_with(&producer.binding, &consumer.binding, charge)?
        {
            return Ok(false);
        }
        let Some(intermediate) = producer.binding.intermediate_type() else {
            return Ok(false);
        };
        for call in [producer, consumer] {
            let Some(definition) = fragment.values().get(&call.output) else {
                return Ok(false);
            };
            if definition.origin
                != (crate::ValueOrigin::AggregateState {
                    call: call.id,
                    phase: call.binding.phase,
                })
                || !state_value_types_match(&definition.ty, intermediate, false, charge)?
            {
                return Ok(false);
            }
        }
        let Some(argument) = fragment.root_expression(topn.id, consumer.arguments[0]) else {
            return Ok(false);
        };
        if !state_value_types_match(&argument.ty, intermediate, false, charge)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Use the original state/type comparison and the SQL author's control. The
/// rest of plan validation and authenticated call sources remain mandatory.
pub fn aggregate_topn_grouped_parent_matches_observed(
    fragment: &Fragment,
    aggregate: &crate::PhysicalNode,
    topn: &crate::PhysicalNode,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<bool, novarocks_scalar_types::CompileControlError> {
    work.flush()?;
    let result =
        aggregate_topn_grouped_parent_matches_with(fragment, aggregate, topn, &mut |units| {
            for _ in 0..units {
                work.step()
                    .map_err(StateSignatureComparisonError::Control)?;
            }
            Ok(())
        });
    match result {
        Ok(matches) => {
            work.flush()?;
            Ok(matches)
        }
        Err(StateSignatureComparisonError::Control(cause)) => Err(cause),
        Err(StateSignatureComparisonError::WorkExhausted) => {
            Err(novarocks_scalar_types::CompileControlError::ResourceExhausted)
        }
        Err(StateSignatureComparisonError::InvalidType) => {
            work.flush()?;
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests;
