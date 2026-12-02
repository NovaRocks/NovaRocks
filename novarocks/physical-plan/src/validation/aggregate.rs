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

use super::*;

use novarocks_type_contract::{CompileCheckpoints, CompileControlError};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};

use crate::{
    AggregatePhase, Distribution, Fragment, FragmentId, NodeId, NodeKind, PhysicalPlan,
    RootOrdinal, ValueId,
};
use novarocks_type_contract::{JSON_GROUP_REPRESENTATIVE_ID, ValueKind, ValueLogicalType};

fn json_group_representative_update_matches(
    plan: &PhysicalPlan,
    fragment: &Fragment,
    node: NodeId,
    group_by: &[(RootOrdinal, ValueId)],
    call: &crate::AggregateCall,
    observe: &mut impl FnMut() -> Result<(), CompileControlError>,
) -> Result<bool, CompileControlError> {
    let [tuple_root] = call.arguments.as_ref() else {
        return Ok(false);
    };
    let Some(tuple_input) = crate::expression_value(fragment, node, *tuple_root) else {
        return Ok(false);
    };
    let Some((tuple_fragment, tuple_value)) =
        exact_stream_value_origin_in(plan, fragment, tuple_input, observe)?
    else {
        return Ok(false);
    };
    let Some((unit, function, fields)) =
        crate::join_condition::projected_call_observed(tuple_fragment, tuple_value, observe)?
    else {
        return Ok(false);
    };
    let Some(tuple) = tuple_fragment.values().get(&tuple_value) else {
        return Ok(false);
    };
    let ValueKind::Struct(tuple_fields) = tuple.ty.value_type().kind() else {
        return Ok(false);
    };
    if tuple.ty.nullable()
        || function.function_id.as_str() != "builtin.scalar/row/v1"
        || fields.len() != group_by.len()
        || fields.len() != tuple_fields.len()
    {
        return Ok(false);
    }
    let mut has_json = false;
    for ((&field, field_type), &(group_root, _)) in fields.iter().zip(tuple_fields).zip(group_by) {
        observe()?;
        let Some(field_value) = unit
            .definition(field)
            .and_then(|expr| expr.kind.input_value())
        else {
            return Ok(false);
        };
        let Some((original_fragment, original_value)) =
            exact_stream_value_origin_in(plan, tuple_fragment, field_value, observe)?
        else {
            return Ok(false);
        };
        let Some(group_input) = crate::expression_value(fragment, node, group_root) else {
            return Ok(false);
        };
        let Some((mut key_fragment, mut key_value)) =
            exact_stream_value_origin_in(plan, fragment, group_input, observe)?
        else {
            return Ok(false);
        };
        let field_type = field_type.value_type();
        if matches!(
            field_type.kind(),
            ValueKind::Nominal(ValueLogicalType::Json)
        ) {
            has_json = true;
            let Some(crate::JsonJoinKeySource::Project { input }) =
                crate::join_condition::json_join_key_source_observed(
                    key_fragment,
                    key_value,
                    observe,
                )?
            else {
                return Ok(false);
            };
            let Some(origin) = exact_stream_value_origin_in(plan, key_fragment, input, observe)?
            else {
                return Ok(false);
            };
            (key_fragment, key_value) = origin;
        } else if contains_json_leaf_observed(field_type, observe)? {
            return Ok(false);
        }
        if (key_fragment.id(), key_value) != (original_fragment.id(), original_value) {
            return Ok(false);
        }
    }
    Ok(has_json)
}

fn contains_json_leaf_observed(
    value: &novarocks_type_contract::ValueTypeRef,
    observe: &mut impl FnMut() -> Result<(), CompileControlError>,
) -> Result<bool, CompileControlError> {
    observe()?;
    if matches!(value.kind(), ValueKind::Nominal(ValueLogicalType::Json)) {
        return Ok(true);
    }
    for ordinal in 0..value.child_count() {
        if let Some(child) = value.child_type_at(ordinal)
            && contains_json_leaf_observed(child, observe)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Visit each final's proof only after the containing graph is checked. Each
/// explored path either consumes a distinct Partial or terminates the proof
/// at its first refusal. A DAG path has at most the original number of node
/// and edge occurrences, limiting the visited prefix even under reconvergence.
pub(crate) fn validate_aggregate_sequences_in(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    type CallRef = (FragmentId, NodeId, crate::AggregateCallId);

    #[derive(Default)]
    struct SequenceMembers {
        partials: BTreeSet<CallRef>,
        intermediates: BTreeSet<CallRef>,
        finals: Vec<CallRef>,
    }

    let mut sequences: BTreeMap<crate::AggregateSequenceId, SequenceMembers> = BTreeMap::new();
    let mut calls_by_ref = BTreeMap::new();
    let mut trace_budget = SemanticTraceWorkBudget::unbounded(work);
    for fragment in plan.fragments().values() {
        trace_budget.visit()?;
        for node in fragment.nodes().values() {
            trace_budget.visit()?;
            let Some((group_by, calls)) = node.kind.aggregate_contract() else {
                continue;
            };
            for call in calls {
                trace_budget.visit()?;
                if call.binding.function.function_id.as_str() == JSON_GROUP_REPRESENTATIVE_ID
                    && call.binding.phase.consumes_logical_arguments()
                {
                    let matches = json_group_representative_update_matches(
                        plan,
                        fragment,
                        node.id,
                        group_by,
                        call,
                        &mut || trace_budget.visit(),
                    )?;
                    trace_budget.flush()?;
                    if !matches {
                        errors.push(ValidationError::new(
                            format!("fragments[{}].nodes[{}]", fragment.id().get(), node.id.get()),
                            "JSON group representative must use the exact original fields of its ordered grouping keys",
                        ));
                    }
                }
                let call_ref = (fragment.id(), node.id, call.id);
                calls_by_ref.insert(call_ref, (fragment, node, call));
                let Some(sequence) = call.binding.phase.sequence() else {
                    continue;
                };
                let members = sequences.entry(sequence).or_default();
                match call.binding.phase {
                    AggregatePhase::Single => unreachable!("single phase has no sequence"),
                    AggregatePhase::Partial { .. } => {
                        members.partials.insert(call_ref);
                    }
                    AggregatePhase::Intermediate { .. } => {
                        members.intermediates.insert(call_ref);
                    }
                    AggregatePhase::Final { .. } => members.finals.push(call_ref),
                }
            }
        }
    }

    let mut trace_indexes = SemanticTraceIndexes::default();
    for (sequence, members) in sequences {
        trace_budget.visit()?;
        let path = format!("aggregate_sequences[{}]", sequence.get());
        if members.finals.len() != 1 {
            errors.push(ValidationError::new(
                &path,
                "aggregate sequence must have exactly one final call",
            ));
            continue;
        }
        if members.partials.is_empty() {
            errors.push(ValidationError::new(
                &path,
                "aggregate sequence final has no partial producer",
            ));
            continue;
        }
        let final_ref = members.finals[0];
        let Some(&(final_fragment, final_node, final_call)) = calls_by_ref.get(&final_ref) else {
            continue;
        };
        let NodeKind::Aggregate { group_by, .. } = &final_node.kind else {
            continue;
        };
        let Some(values) = aggregate_state_inputs_in(
            final_fragment,
            final_node.id,
            group_by,
            final_call,
            &mut trace_budget,
        )?
        else {
            errors.push(ValidationError::new(
                &path,
                "aggregate final inputs are not direct grouping/state values",
            ));
            continue;
        };
        let Some(input) = final_node.inputs.first().copied() else {
            continue;
        };
        let Some((_, _, partial)) = members
            .partials
            .iter()
            .find_map(|reference| calls_by_ref.get(reference))
        else {
            continue;
        };
        let partial_shape = (
            partial.distinct,
            trace_collect(partial.order_by.iter(), &mut trace_budget, |item| {
                (item.direction, item.null_ordering)
            })?,
        );
        let mut matched_partials = BTreeSet::new();
        let mut matched_intermediates = BTreeSet::new();
        let valid = trace_aggregate_sequence_inputs(
            plan,
            sequence,
            (final_fragment.id(), input),
            values,
            &final_call.binding,
            &partial_shape,
            &mut matched_partials,
            &mut matched_intermediates,
            &mut trace_budget,
            &mut trace_indexes,
        )?;
        let complete = valid
            && trace_members_match(&matched_partials, &members.partials, &mut trace_budget)?
            && trace_members_match(
                &matched_intermediates,
                &members.intermediates,
                &mut trace_budget,
            )?;
        trace_budget.flush()?;
        if !complete {
            errors.push(ValidationError::new(
                &path,
                "aggregate state paths do not reduce exactly into their matching final",
            ));
        }
    }
    trace_budget.flush()
}

fn trace_members_match<T: Ord>(
    matched: &BTreeSet<T>,
    declared: &BTreeSet<T>,
    trace: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<bool, CompileControlError> {
    if matched.len() != declared.len() {
        return Ok(false);
    }
    for (matched, declared) in matched.iter().zip(declared) {
        trace.visit()?;
        if matched != declared {
            return Ok(false);
        }
    }
    Ok(true)
}

fn aggregate_state_inputs_in(
    fragment: &Fragment,
    node: NodeId,
    group_by: &[(RootOrdinal, ValueId)],
    call: &crate::AggregateCall,
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<Option<Vec<ValueId>>, CompileControlError> {
    if call.arguments.len() != 1 || !call.order_by.is_empty() {
        return Ok(None);
    }
    let mut values = Vec::new();
    let count = group_by
        .len()
        .checked_add(1)
        .ok_or(CompileControlError::ResourceExhausted)?;
    values
        .try_reserve_exact(count)
        .map_err(|_| CompileControlError::ResourceExhausted)?;
    let inputs = group_by
        .iter()
        .map(|(expression, _)| *expression)
        .chain(call.arguments.iter().copied());
    for expression in inputs {
        budget.visit()?;
        let Some(value) = crate::expression_value(fragment, node, expression) else {
            return Ok(None);
        };
        values.push(value);
    }
    Ok(Some(values))
}

fn trace_collect<I: ExactSizeIterator, T>(
    items: I,
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
    mut project: impl FnMut(I::Item) -> T,
) -> Result<Vec<T>, CompileControlError> {
    let mut result = Vec::new();
    result
        .try_reserve_exact(items.len())
        .map_err(|_| CompileControlError::ResourceExhausted)?;
    for item in items {
        budget.visit()?;
        result.push(project(item));
    }
    Ok(result)
}

fn push_trace<T>(pending: &mut Vec<T>, state: T) -> Result<(), CompileControlError> {
    pending
        .try_reserve(1)
        .map_err(|_| CompileControlError::ResourceExhausted)?;
    pending.push(state);
    Ok(())
}

type TraceStates<T> = BTreeMap<(FragmentId, NodeId, usize, u64), Vec<Vec<T>>>;

fn record_trace_state<T: Copy + Eq + Hash>(
    visited: &mut TraceStates<T>,
    (fragment, node): (FragmentId, NodeId),
    values: &[T],
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<bool, CompileControlError> {
    // Keep tree comparisons fixed-width. A matching digest selects candidates
    // only. Compare each exact ordered key cooperatively, including collisions.
    let mut hasher = DefaultHasher::new();
    for value in values {
        budget.visit()?;
        value.hash(&mut hasher);
    }
    let candidates = visited
        .entry((fragment, node, values.len(), hasher.finish()))
        .or_default();
    'candidates: for candidate in candidates.iter() {
        budget.visit()?;
        for (actual, expected) in candidate.iter().zip(values) {
            budget.visit()?;
            if actual != expected {
                continue 'candidates;
            }
        }
        return Ok(false);
    }
    let key = trace_collect(values.iter().copied(), budget, |value| value)?;
    push_trace(candidates, key)?;
    Ok(true)
}

#[test]
fn colliding_row_prefixes_compare_the_complete_key_under_original_control() {
    use novarocks_type_contract::{CompilePhase, MAX_UNOBSERVED_COMPILE_WORK, PureCompileControl};

    #[derive(Clone, Copy, Eq, PartialEq)]
    struct CollidingKey(crate::OrderingKey);
    impl Hash for CollidingKey {
        fn hash<H: Hasher>(&self, _: &mut H) {}
    }

    struct Refusal(CompileControlError);
    impl PureCompileControl for Refusal {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            assert_eq!(phase, CompilePhase::Validate);
            match units {
                0 => Ok(()),
                MAX_UNOBSERVED_COMPILE_WORK => Err(self.0.clone()),
                _ => panic!("unexpected control prefix"),
            }
        }
    }

    let width = (MAX_UNOBSERVED_COMPILE_WORK - 2) / 2;
    let original: Vec<_> = (0..width)
        .map(|ordinal| {
            CollidingKey(crate::OrderingKey {
                value: ValueId::new(ordinal),
                direction: crate::SortDirection::Ascending,
                null_ordering: crate::NullOrdering::First,
            })
        })
        .collect();
    let node = (FragmentId::new(2), NodeId::new(3));
    let mut visited = TraceStates::new();
    let mut baseline = SemanticTraceWorkBudget::with_remaining(1);
    assert!(record_trace_state(&mut visited, node, &original, &mut baseline).unwrap());
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
        CompileControlError::from_domain(CompileControlError::Cancelled),
    ] {
        let control = Refusal(cause.clone());
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let mut trace = SemanticTraceWorkBudget::unbounded(&mut work);
        // Include the visit that entered this prefix. Hashing, the bucket
        // visit, and the complete equality comparison end at one checkpoint.
        trace.visit().unwrap();
        assert_eq!(
            record_trace_state(&mut visited, node, &original, &mut trace),
            Err(cause)
        );
    }
    let mut retry_work =
        CompileCheckpoints::try_new(&super::PlainValidationControl, CompilePhase::Validate)
            .unwrap();
    let mut retry = SemanticTraceWorkBudget::unbounded(&mut retry_work);
    assert!(!record_trace_state(&mut visited, node, &original, &mut retry).unwrap());
    let mut changed = original;
    changed.last_mut().unwrap().0.null_ordering = crate::NullOrdering::Last;
    assert!(record_trace_state(&mut visited, node, &changed, &mut retry).unwrap());
    assert!(!record_trace_state(&mut visited, node, &changed, &mut retry).unwrap());
    retry.flush().unwrap();
}

/// Whether the groups a producing phase emits reduce into the groups the
/// phase above it reads.
///
/// Both lists are an aggregate's group keys followed by its one state. The
/// state has to be the same value, and every key the reader still groups by
/// has to be one the producer already grouped by -- its groups may be finer,
/// never coarser. A phase that groups by more is what a DISTINCT chain is
/// made of: the dedup below groups by the distinct column too, and the
/// rollup above combines those groups once the column has done its work.
fn aggregate_outputs_reduce_into(
    produced: &[ValueId],
    expected: &[ValueId],
    exact_representative: bool,
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<bool, CompileControlError> {
    if exact_representative {
        if produced.len() != expected.len() {
            return Ok(false);
        }
        for (actual, required) in produced.iter().zip(expected) {
            budget.visit()?;
            if actual != required {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    let (Some((produced_state, produced_keys)), Some((expected_state, expected_keys))) =
        (produced.split_last(), expected.split_last())
    else {
        return Ok(false);
    };
    if produced_state != expected_state {
        return Ok(false);
    }
    let mut keys = BTreeSet::new();
    for key in produced_keys {
        budget.visit()?;
        keys.insert(*key);
    }
    for key in expected_keys {
        budget.visit()?;
        if !keys.contains(key) {
            return Ok(false);
        }
    }
    Ok(true)
}

#[test]
fn json_group_representative_requires_every_ordered_state_key() {
    let [first, second, state, wrong_state] = [1, 2, 3, 4].map(ValueId::new);
    let produced = [first, second, state];
    let mut budget = SemanticTraceWorkBudget::with_remaining(1024);
    let mut matches = |expected: &[ValueId], exact| {
        aggregate_outputs_reduce_into(&produced, expected, exact, &mut budget).unwrap()
    };
    assert!(matches(&produced, true));
    assert!(!matches(&[second, first, state], true));
    assert!(!matches(&[first, state], true));
    assert!(!matches(&[first, second, wrong_state], true));
    assert!(matches(&[first, state], false));
}

// This comparison consumes the original owner's state argument contract;
// it is separate from each phase's exact local function signature validation.
#[derive(Debug)]
enum StateSignatureComparisonError {
    WorkExhausted,
    InvalidType,
    Control(novarocks_type_contract::CompileControlError),
}
impl From<novarocks_type_contract::ValueTypeError> for StateSignatureComparisonError {
    fn from(_: novarocks_type_contract::ValueTypeError) -> Self {
        Self::InvalidType
    }
}

fn state_value_types_match(
    left: &crate::ValueType,
    right: &crate::ValueType,
    ignore_root_nullability: bool,
    charge: &mut impl FnMut(usize) -> Result<(), StateSignatureComparisonError>,
) -> Result<bool, StateSignatureComparisonError> {
    if ignore_root_nullability {
        if !left.same_value_domain_observed(right, || charge(1))? {
            return Ok(false);
        }
        novarocks_type_contract::arrow_data_types_exact_observed::<StateSignatureComparisonError>(
            left.data_type(),
            right.data_type(),
            || charge(1),
        )
    } else {
        left.exactly_equals_observed(right, || charge(1))
    }
}

fn aggregate_bindings_match_with(
    expected: &crate::AggregateBinding,
    actual: &crate::AggregateBinding,
    charge: &mut impl FnMut(usize) -> Result<(), StateSignatureComparisonError>,
) -> Result<bool, StateSignatureComparisonError> {
    use novarocks_type_contract::{AggregateStateArgumentContract, FunctionArgumentType};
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
        || expected.phase.sequence() != actual.phase.sequence()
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

#[cfg(test)]
pub(crate) fn aggregate_bindings_match(
    expected: &crate::AggregateBinding,
    actual: &crate::AggregateBinding,
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> bool {
    aggregate_bindings_match_with(expected, actual, &mut |units| {
        if budget.charge(units) {
            Ok(())
        } else {
            Err(StateSignatureComparisonError::WorkExhausted)
        }
    })
    .unwrap_or(false)
}

/// Borrow the original cross-phase state comparison with the caller's exact
/// control meter. Installed declarations and source provenance remain separate
/// mandatory gates; a matching signature alone supplies neither proof.
pub fn aggregate_bindings_match_observed(
    expected: &crate::AggregateBinding,
    actual: &crate::AggregateBinding,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<bool, novarocks_type_contract::CompileControlError> {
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
            Err(novarocks_type_contract::CompileControlError::ResourceExhausted)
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
    } = &aggregate.kind
    else {
        return Ok(false);
    };
    let NodeKind::TopN {
        order_by,
        limit,
        offset,
        phase: crate::TopNPhase::Partial { .. },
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
        || *comparator != crate::OrderedComparisonAlgorithm::NativeScalarOrderV1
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
        || !comparator.supports_value_type(&key_definition.ty)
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
        let AggregatePhase::Partial { sequence } = producer.binding.phase else {
            return Ok(false);
        };
        if consumer.binding.phase != (AggregatePhase::Intermediate { sequence })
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

#[cfg(test)]
pub(crate) fn aggregate_topn_grouped_parent_matches(
    fragment: &Fragment,
    aggregate: &crate::PhysicalNode,
    topn: &crate::PhysicalNode,
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> bool {
    aggregate_topn_grouped_parent_matches_with(fragment, aggregate, topn, &mut |units| {
        if budget.charge(units) {
            Ok(())
        } else {
            Err(StateSignatureComparisonError::WorkExhausted)
        }
    })
    .unwrap_or(false)
}

pub(crate) fn aggregate_topn_grouped_parent_matches_in(
    fragment: &Fragment,
    aggregate: &crate::PhysicalNode,
    topn: &crate::PhysicalNode,
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<bool, CompileControlError> {
    let result =
        aggregate_topn_grouped_parent_matches_with(fragment, aggregate, topn, &mut |units| {
            if !budget.charge(units) {
                return Err(StateSignatureComparisonError::WorkExhausted);
            }
            for _ in 0..units {
                budget
                    .visit()
                    .map_err(StateSignatureComparisonError::Control)?;
            }
            Ok(())
        });
    budget.flush()?;
    match result {
        Ok(matches) => Ok(matches),
        Err(StateSignatureComparisonError::Control(cause)) => Err(cause),
        Err(
            StateSignatureComparisonError::WorkExhausted
            | StateSignatureComparisonError::InvalidType,
        ) => Ok(false),
    }
}

/// Use the original state/type comparison and the SQL author's control. The
/// rest of plan validation and authenticated call sources remain mandatory.
pub fn aggregate_topn_grouped_parent_matches_observed(
    fragment: &Fragment,
    aggregate: &crate::PhysicalNode,
    topn: &crate::PhysicalNode,
    work: &mut novarocks_type_contract::CompileCheckpoints<'_>,
) -> Result<bool, novarocks_type_contract::CompileControlError> {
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
            Err(novarocks_type_contract::CompileControlError::ResourceExhausted)
        }
        Err(StateSignatureComparisonError::InvalidType) => {
            work.flush()?;
            Ok(false)
        }
    }
}

fn trace_aggregate_sequence_inputs(
    plan: &PhysicalPlan,
    sequence: crate::AggregateSequenceId,
    start: (FragmentId, NodeId),
    initial_values: Vec<ValueId>,
    expected_binding: &crate::AggregateBinding,
    partial_shape: &(bool, Vec<(crate::SortDirection, crate::NullOrdering)>),
    matched_partials: &mut BTreeSet<(FragmentId, NodeId, crate::AggregateCallId)>,
    matched_intermediates: &mut BTreeSet<(FragmentId, NodeId, crate::AggregateCallId)>,
    trace_budget: &mut SemanticTraceWorkBudget<'_, '_>,
    trace_indexes: &mut SemanticTraceIndexes,
) -> Result<bool, CompileControlError> {
    // Both graph owners have verified acyclicity. Depth-first traversal can
    // finish at most one path per declared partial before the first mismatch
    // or duplicate. Every popped path prefix belongs to one of those paths
    // or to the final failing path. Keep all exact state keys so a repeated
    // contribution still rejects, including a repeated intermediate.
    let mut pending = vec![(start, initial_values)];
    let mut visited = TraceStates::new();
    while let Some((node_ref, expected_values)) = pending.pop() {
        trace_budget.visit()?;
        if !record_trace_state(&mut visited, node_ref, &expected_values, trace_budget)? {
            return Ok(false);
        }
        let Some(fragment) = plan.fragments().get(&node_ref.0) else {
            return Ok(false);
        };
        let Some(node) = fragment.nodes().get(&node_ref.1) else {
            return Ok(false);
        };
        match &node.kind {
            NodeKind::Aggregate {
                group_by, calls, ..
            }
            | NodeKind::TopN {
                reduction:
                    crate::TopNReduction::GroupedStates {
                        group_by, calls, ..
                    },
                ..
            } => {
                if matches!(
                    node.kind,
                    NodeKind::TopN {
                        reduction: crate::TopNReduction::GroupedStates { .. },
                        ..
                    }
                ) && partial_shape.0
                {
                    return Ok(false);
                }
                let Some(call) = trace_indexes.aggregate_sequence_call(
                    fragment.id(),
                    node.id,
                    calls,
                    sequence,
                    trace_budget,
                )?
                else {
                    return Ok(false);
                };
                let same_binding =
                    aggregate_bindings_match_with(expected_binding, &call.binding, &mut |units| {
                        for _ in 0..units {
                            trace_budget
                                .visit()
                                .map_err(StateSignatureComparisonError::Control)?;
                        }
                        Ok(())
                    });
                let same_binding = match same_binding {
                    Ok(matches) => matches,
                    Err(StateSignatureComparisonError::Control(cause)) => return Err(cause),
                    Err(StateSignatureComparisonError::WorkExhausted) => {
                        return Err(CompileControlError::ResourceExhausted);
                    }
                    Err(StateSignatureComparisonError::InvalidType) => false,
                };
                if !same_binding {
                    return Ok(false);
                }
                let mut outputs =
                    trace_collect(group_by.iter(), trace_budget, |(_, output)| *output)?;
                outputs
                    .try_reserve(1)
                    .map_err(|_| CompileControlError::ResourceExhausted)?;
                outputs.push(call.output);
                if !aggregate_outputs_reduce_into(
                    &outputs,
                    &expected_values,
                    expected_binding.function.function_id.as_str() == JSON_GROUP_REPRESENTATIVE_ID,
                    trace_budget,
                )? {
                    return Ok(false);
                }
                let call_ref = (fragment.id(), node.id, call.id);
                match call.binding.phase {
                    AggregatePhase::Partial { .. } => {
                        if call.distinct != partial_shape.0
                            || call.order_by.len() != partial_shape.1.len()
                        {
                            return Ok(false);
                        }
                        for (item, shape) in call.order_by.iter().zip(&partial_shape.1) {
                            trace_budget.visit()?;
                            if (item.direction, item.null_ordering) != *shape {
                                return Ok(false);
                            }
                        }
                        if !matched_partials.insert(call_ref) {
                            return Ok(false);
                        }
                    }
                    AggregatePhase::Intermediate { .. } => {
                        if !matched_intermediates.insert(call_ref) {
                            return Ok(false);
                        }
                        let Some(values) = aggregate_state_inputs_in(
                            fragment,
                            node.id,
                            group_by,
                            call,
                            trace_budget,
                        )?
                        else {
                            return Ok(false);
                        };
                        let Some(input) = node.inputs.first().copied() else {
                            return Ok(false);
                        };
                        push_trace(&mut pending, ((fragment.id(), input), values))?;
                    }
                    AggregatePhase::Single | AggregatePhase::Final { .. } => return Ok(false),
                }
            }
            NodeKind::ExchangeSource { edge, .. } => {
                let Some(edge) = plan.edges().get(edge) else {
                    return Ok(false);
                };
                if edge.kind != crate::EdgeKind::Stream
                    || edge.destination.fragment != node_ref.0
                    || edge.destination.node != node_ref.1
                {
                    return Ok(false);
                }
                let Some(values) = trace_indexes.map_edge_values(
                    edge.id,
                    &edge.destination.receive_mapping,
                    &expected_values,
                    false,
                    trace_budget,
                )?
                else {
                    return Ok(false);
                };
                let Some(source) = plan.fragments().get(&edge.source.fragment) else {
                    return Ok(false);
                };
                push_trace(&mut pending, ((source.id(), source.root()), values))?;
            }
            NodeKind::Project { expressions } => {
                let Some(input) = node.inputs.first().copied() else {
                    return Ok(false);
                };
                let Some(child) = fragment.nodes().get(&input) else {
                    return Ok(false);
                };
                let Some(values) = trace_indexes.map_project_values(
                    fragment,
                    node,
                    child,
                    expressions,
                    &expected_values,
                    trace_budget,
                )?
                else {
                    return Ok(false);
                };
                push_trace(&mut pending, ((fragment.id(), input), values))?;
            }
            // Only Rows preserves state identity. The separate TopN sequence
            // proves Complete input whenever this row budget ranks groups.
            // GroupedStates above instead follows its exact Intermediate call.
            NodeKind::TopN {
                phase: crate::TopNPhase::Partial { .. },
                reduction: crate::TopNReduction::Rows,
                ..
            } => {
                let Some(input) = node.inputs.first().copied() else {
                    return Ok(false);
                };
                push_trace(&mut pending, ((fragment.id(), input), expected_values))?;
            }
            NodeKind::SetOp {
                kind: crate::SetOperationKind::UnionAll,
                input_mappings,
            } => {
                if node.inputs.len() != input_mappings.len() || node.inputs.is_empty() {
                    return Ok(false);
                }
                for (input_ordinal, (input, mapping)) in
                    node.inputs.iter().zip(input_mappings).enumerate()
                {
                    trace_budget.visit()?;
                    let Some(mapped) = trace_indexes.map_union_values(
                        fragment.id(),
                        node.id,
                        input_ordinal,
                        &node.output.columns,
                        mapping,
                        &expected_values,
                        false,
                        trace_budget,
                    )?
                    else {
                        return Ok(false);
                    };
                    push_trace(&mut pending, ((fragment.id(), *input), mapped))?;
                }
            }
            _ => return Ok(false),
        }
    }
    Ok(true)
}

type TopNNodeRef = (FragmentId, NodeId);

struct TopNTraceParent {
    node: TopNNodeRef,
    sequence: Option<crate::TopNSequenceId>,
    row_data: bool,
    legacy: bool,
    grouped: bool,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum TopNProofRegion {
    Rows,
    Grouped,
    Legacy,
}

#[derive(Default)]
struct TopNMemberRegions {
    // A relevant Aggregate or GroupedStates keeps the complete segment on
    // the legacy proof. Rows reconvergence cannot hide grouped obligations.
    data: BTreeMap<TopNNodeRef, bool>,
    legacy: BTreeSet<TopNNodeRef>,
}

fn topn_trace_parents(
    plan: &PhysicalPlan,
    trace: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<BTreeMap<TopNNodeRef, Vec<TopNTraceParent>>, CompileControlError> {
    let mut parents = BTreeMap::new();
    for fragment in plan.fragments().values() {
        trace.visit()?;
        for node in fragment.nodes().values() {
            trace.visit()?;
            let parent = (fragment.id(), node.id);
            let grouped = matches!(&node.kind, NodeKind::Aggregate { .. });
            let mut add_parent = |child, sequence, row_data, legacy| {
                trace.visit()?;
                push_trace(
                    parents.entry(child).or_default(),
                    TopNTraceParent {
                        node: parent,
                        sequence,
                        row_data,
                        legacy,
                        grouped,
                    },
                )
            };
            for (ordinal, input) in node.inputs.iter().enumerate() {
                let (legacy, sequence) = match &node.kind {
                    NodeKind::Project { .. } | NodeKind::Aggregate { .. } => (ordinal == 0, None),
                    NodeKind::TopN {
                        phase: crate::TopNPhase::Partial { sequence },
                        ..
                    } => (ordinal == 0, Some(*sequence)),
                    NodeKind::SetOp {
                        kind: crate::SetOperationKind::UnionAll,
                        ..
                    } => (true, None),
                    _ => (false, None),
                };
                add_parent((fragment.id(), *input), sequence, true, legacy)?;
            }
            if let NodeKind::ExchangeSource { edge, .. } = &node.kind
                && let Some(edge) = plan.edges().get(edge)
                && edge.destination.fragment == fragment.id()
                && edge.destination.node == node.id
                && let Some(source) = plan.fragments().get(&edge.source.fragment)
            {
                add_parent(
                    (source.id(), source.root()),
                    None,
                    edge.source.port == crate::FragmentOutputPort::Root,
                    edge.kind == crate::EdgeKind::Stream,
                )?;
            }
        }
    }
    trace.flush()?;
    Ok(parents)
}

fn topn_member_regions(
    sequence: crate::TopNSequenceId,
    partials: &BTreeSet<TopNNodeRef>,
    plan: &PhysicalPlan,
    parents: &BTreeMap<TopNNodeRef, Vec<TopNTraceParent>>,
    trace: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<TopNMemberRegions, CompileControlError> {
    let mut pending = Vec::new();
    for &node in partials {
        trace.visit()?;
        let partial = &plan.fragments()[&node.0].nodes()[&node.1];
        let region = if matches!(
            &partial.kind,
            NodeKind::TopN {
                reduction: crate::TopNReduction::GroupedStates { .. },
                ..
            }
        ) {
            TopNProofRegion::Grouped
        } else {
            TopNProofRegion::Rows
        };
        push_trace(&mut pending, (node, region))?;
        push_trace(&mut pending, (node, TopNProofRegion::Legacy))?;
    }
    let mut regions = TopNMemberRegions::default();
    while let Some((node, region)) = pending.pop() {
        trace.visit()?;
        if region == TopNProofRegion::Legacy {
            if !regions.legacy.insert(node) {
                continue;
            }
        } else {
            let grouped = region == TopNProofRegion::Grouped;
            if regions.data.get(&node).is_some_and(|old| *old || !grouped) {
                continue;
            }
            regions.data.insert(node, grouped);
        }
        if let Some(parents) = parents.get(&node) {
            for parent in parents {
                trace.visit()?;
                let parent_region = match region {
                    TopNProofRegion::Legacy
                        if parent.legacy
                            && parent.sequence.is_none_or(|other| other == sequence) =>
                    {
                        TopNProofRegion::Legacy
                    }
                    TopNProofRegion::Rows | TopNProofRegion::Grouped if parent.row_data => {
                        if parent.grouped {
                            TopNProofRegion::Grouped
                        } else {
                            region
                        }
                    }
                    _ => continue,
                };
                push_trace(&mut pending, (parent.node, parent_region))?;
            }
        }
    }
    trace.flush()?;
    Ok(regions)
}

pub(crate) fn validate_topn_reductions_in(
    plan: &PhysicalPlan,
    errors: &mut ValidationContext,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CompileControlError> {
    let mut partials: BTreeMap<crate::TopNSequenceId, BTreeSet<TopNNodeRef>> = BTreeMap::new();
    let mut finals: BTreeMap<crate::TopNSequenceId, Vec<TopNNodeRef>> = BTreeMap::new();
    let mut trace_budget = SemanticTraceWorkBudget::observed(errors.limits(), work);
    for fragment in plan.fragments().values() {
        trace_budget.visit()?;
        for node in fragment.nodes().values() {
            trace_budget.visit()?;
            if let NodeKind::TopN { phase, .. } = &node.kind {
                match *phase {
                    crate::TopNPhase::Single => {}
                    crate::TopNPhase::Partial { sequence } => {
                        partials
                            .entry(sequence)
                            .or_default()
                            .insert((fragment.id(), node.id));
                    }
                    crate::TopNPhase::Final { sequence } => {
                        finals
                            .entry(sequence)
                            .or_default()
                            .push((fragment.id(), node.id));
                    }
                }
            }
        }
    }

    let mut sequences = BTreeSet::new();
    for sequence in partials.keys().chain(finals.keys()) {
        trace_budget.visit()?;
        sequences.insert(*sequence);
    }
    let mut trace_indexes = TopNTraceIndexes::default();
    let mut trace_parents = None;
    let empty_partials = BTreeSet::new();
    for sequence in sequences {
        trace_budget.visit()?;
        let sequence_path = format!("topn_sequences[{}]", sequence.get());
        let expected_partials = partials.get(&sequence).unwrap_or(&empty_partials);
        let sequence_finals = finals.get(&sequence).map(Vec::as_slice).unwrap_or_default();
        if sequence_finals.len() != 1 {
            errors.push(ValidationError::new(
                &sequence_path,
                "TopN sequence must have exactly one final node",
            ));
            continue;
        }
        if expected_partials.is_empty() {
            errors.push(ValidationError::new(
                &sequence_path,
                "TopN sequence final has no partial producer",
            ));
            continue;
        }
        let (final_fragment_id, final_node_id) = sequence_finals[0];
        let Some(final_fragment) = plan.fragments().get(&final_fragment_id) else {
            continue;
        };
        let Some(final_node) = final_fragment.nodes().get(&final_node_id) else {
            continue;
        };
        let NodeKind::TopN {
            order_by,
            limit,
            offset,
            phase: crate::TopNPhase::Final { .. },
            ..
        } = &final_node.kind
        else {
            continue;
        };
        let Some(required_partial_limit) = limit.checked_add(*offset) else {
            continue;
        };
        let Some(expected_ordering) = derive_ordering(final_fragment, final_node.id, &[], order_by)
        else {
            continue;
        };
        let Some(input) = final_node.inputs.first().copied() else {
            continue;
        };
        // Structural reachability classifies the first path even when the
        // sequence declares only one member. The forward trace checks each
        // candidate's exact path and keys.
        if trace_parents.is_none() {
            trace_parents = Some(topn_trace_parents(plan, &mut trace_budget)?);
        }
        let member_regions = topn_member_regions(
            sequence,
            expected_partials,
            plan,
            trace_parents.as_ref().expect("parent index checked above"),
            &mut trace_budget,
        )?;
        let mut matched = BTreeSet::new();
        let all_paths_match = trace_topn_reduction_inputs(
            plan,
            sequence,
            (final_fragment_id, input),
            expected_ordering,
            required_partial_limit,
            &member_regions,
            &mut matched,
            &mut trace_budget,
            &mut trace_indexes,
        )?;
        let complete =
            all_paths_match && trace_members_match(&matched, expected_partials, &mut trace_budget)?;
        trace_budget.flush()?;
        if !complete {
            errors.push(ValidationError::new(
                &sequence_path,
                "TopN partial paths do not reduce exactly into their matching final",
            ));
        }
    }
    trace_budget.flush()
}

/// What one path of a TopN reduction trace has established so far.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
struct Traced {
    /// A partial carrying this sequence has already been matched on this path.
    reduced: bool,
    /// The order being pruned by is an aggregate's own grouping.
    by_grouping: bool,
    /// A downstream grouped merge or Complete aggregate covers duplicates.
    duplicate_states_covered: bool,
    /// A grouped reduction must reach and check its full producing grouping.
    key_contract_pending: bool,
    /// A grouped sequence's ordinary row budget needs Complete input.
    row_unique_pending: bool,
    comparator: Option<crate::OrderedComparisonAlgorithm>,
}

impl Traced {
    fn has_grouping_obligations(self) -> bool {
        self.by_grouping
            || self.duplicate_states_covered
            || self.key_contract_pending
            || self.row_unique_pending
            || self.comparator.is_some()
    }
}

fn trace_orderings_match(
    actual: &[crate::OrderingKey],
    expected: &[crate::OrderingKey],
    budget: &mut SemanticTraceWorkBudget<'_, '_>,
) -> Result<bool, CompileControlError> {
    if actual.len() != expected.len() {
        return Ok(false);
    }
    for (left, right) in actual.iter().zip(expected) {
        budget.visit()?;
        if left != right {
            return Ok(false);
        }
    }
    Ok(true)
}

enum TopNTraceStep {
    Visit(
        TopNNodeRef,
        Vec<crate::OrderingKey>,
        Traced,
        Option<TopNNodeRef>,
    ),
    CompleteRows(TopNNodeRef, TopNNodeRef),
}

struct RowProof {
    ordering: Vec<crate::OrderingKey>,
    complete: bool,
}

#[derive(Default)]
struct TopNTraceIndexes {
    rows: SemanticTraceIndexes,
    // Grouped work owns and charges its own first index builds.
    grouped: SemanticTraceIndexes,
}

fn trace_topn_reduction_inputs(
    plan: &PhysicalPlan,
    sequence: crate::TopNSequenceId,
    start: (FragmentId, NodeId),
    initial_ordering: Vec<crate::OrderingKey>,
    required_partial_limit: u64,
    member_regions: &TopNMemberRegions,
    matched: &mut BTreeSet<(FragmentId, NodeId)>,
    trace_budget: &mut SemanticTraceWorkBudget<'_, '_>,
    indexes: &mut TopNTraceIndexes,
) -> Result<bool, CompileControlError> {
    // A matched member does not discharge its input obligations. Grouped
    // reductions must reach the full producing grouping; ordinary row budgets
    // in a grouping sequence require Complete before encountering another
    // grouped reduction. Exact aliases and cuts preserve these obligations.
    // Only a fully discharged ordinary raw-row path may stop below a partial.
    let mut pending = vec![TopNTraceStep::Visit(
        start,
        initial_ordering,
        Traced::default(),
        None,
    )];
    let mut visited = BTreeSet::new();
    let mut row_prefixes = TraceStates::new();
    let mut row_proofs = BTreeMap::<(TopNNodeRef, TopNNodeRef), RowProof>::new();
    let ordinary_prefix = member_regions.data.get(&start) == Some(&false);
    while let Some(step) = pending.pop() {
        trace_budget.visit()?;
        let (node_ref, expected_ordering, traced, row_segment) = match step {
            TopNTraceStep::Visit(node_ref, ordering, traced, row_segment) => {
                (node_ref, ordering, traced, row_segment)
            }
            TopNTraceStep::CompleteRows(segment, node_ref) => {
                trace_budget.flush()?;
                row_proofs
                    .get_mut(&(segment, node_ref))
                    .expect("entered row proof")
                    .complete = true;
                continue;
            }
        };
        macro_rules! dead_end {
            () => {{
                if row_segment.is_some() || traced.key_contract_pending {
                    return Ok(false);
                }
                if traced.reduced {
                    continue;
                } else {
                    return Ok(false);
                }
            }};
        }
        let Some(fragment) = plan.fragments().get(&node_ref.0) else {
            dead_end!();
        };
        let Some(node) = fragment.nodes().get(&node_ref.1) else {
            dead_end!();
        };
        let grouped = traced.has_grouping_obligations()
            || matches!(
                &node.kind,
                NodeKind::Aggregate { .. }
                    | NodeKind::TopN {
                        reduction: crate::TopNReduction::GroupedStates { .. },
                        ..
                    }
            )
            || row_segment.is_none() && (traced.reduced || !ordinary_prefix);
        trace_budget.set_topn_grouped_charging(grouped);
        let trace_indexes = if grouped {
            &mut indexes.grouped
        } else {
            &mut indexes.rows
        };
        if !trace_budget.charge(expected_ordering.len().saturating_add(1)) {
            return Ok(false);
        }
        if let Some(segment) = row_segment {
            if let Some(proof) = row_proofs.get(&(segment, node_ref)) {
                if !proof.complete
                    || !trace_orderings_match(&proof.ordering, &expected_ordering, trace_budget)?
                {
                    return Ok(false);
                }
                continue;
            }
            row_proofs.insert(
                (segment, node_ref),
                RowProof {
                    ordering: trace_collect(expected_ordering.iter(), trace_budget, |key| *key)?,
                    complete: false,
                },
            );
            // Finish after the input proofs. A second route compares its own
            // mapped key and reuses only a completed proof at this position.
            push_trace(&mut pending, TopNTraceStep::CompleteRows(segment, node_ref))?;
        } else if grouped {
            let proof_key = trace_collect(expected_ordering.iter(), trace_budget, |key| *key)?;
            if !visited.insert((node_ref.0, node_ref.1, proof_key, traced)) {
                return Ok(false);
            }
        } else if !record_trace_state(
            &mut row_prefixes,
            node_ref,
            &expected_ordering,
            trace_budget,
        )? {
            return Ok(false);
        }
        match &node.kind {
            NodeKind::TopN {
                limit,
                offset,
                phase:
                    crate::TopNPhase::Partial {
                        sequence: partial_sequence,
                    },
                reduction,
                ..
            } => {
                let grouped_comparator =
                    if let crate::TopNReduction::GroupedStates { comparator, .. } = reduction {
                        Some(*comparator)
                    } else {
                        None
                    };
                if grouped_comparator.is_some() && traced.row_unique_pending {
                    return Ok(false);
                }
                if traced
                    .comparator
                    .zip(grouped_comparator)
                    .is_some_and(|(a, b)| a != b)
                {
                    return Ok(false);
                }
                if *partial_sequence != sequence
                    || *offset != 0
                    || *limit != required_partial_limit
                    || !trace_orderings_match(
                        &node.output_properties.ordering,
                        &expected_ordering,
                        trace_budget,
                    )?
                {
                    dead_end!();
                }
                if !matched.insert(node_ref) && row_segment.is_none() {
                    dead_end!();
                }
                if let Some(input) = node.inputs.first().copied() {
                    let input = (fragment.id(), input);
                    let next = Traced {
                        reduced: true,
                        duplicate_states_covered: grouped_comparator.is_some(),
                        row_unique_pending: grouped_comparator.is_none() && traced.by_grouping,
                        comparator: grouped_comparator.or(traced.comparator),
                        key_contract_pending: traced.by_grouping || grouped_comparator.is_some(),
                        ..traced
                    };
                    // Only a settled ordinary Partial starts a Rows segment.
                    // Grouped regions keep the original path obligations.
                    let segment = if grouped_comparator.is_none()
                        && !traced.key_contract_pending
                        && !traced.row_unique_pending
                        && !next.key_contract_pending
                        && !next.row_unique_pending
                    {
                        match member_regions.data.get(&input) {
                            None => continue,
                            Some(false) => Some(node_ref),
                            Some(true) if member_regions.legacy.contains(&input) => None,
                            Some(true) => continue,
                        }
                    } else {
                        None
                    };
                    push_trace(
                        &mut pending,
                        TopNTraceStep::Visit(input, expected_ordering, next, segment),
                    )?;
                }
            }
            NodeKind::ExchangeSource { edge, .. } => {
                let Some(edge) = plan.edges().get(edge) else {
                    dead_end!();
                };
                // A gather carries every row, so a reduction crosses it
                // whatever it is pruning by. Any other stream carries a subset
                // to each instance, which only preserves a reduction that
                // prunes by an aggregate's own grouping: each key keeps its top
                // rows wherever it appears, and a key the final publishes has
                // fewer than the limit ahead of it globally, so fewer than the
                // limit ahead of it anywhere.
                let gathered = edge.partitioning.source == Distribution::Singleton
                    && edge.partitioning.destination == Distribution::Singleton;
                if edge.kind != crate::EdgeKind::Stream
                    || edge.destination.fragment != node_ref.0
                    || edge.destination.node != node_ref.1
                    || row_segment.is_some() && edge.source.port != crate::FragmentOutputPort::Root
                    || !(gathered || traced.by_grouping)
                {
                    dead_end!();
                }
                let Some(mapped_values) = trace_indexes.map_edge_values(
                    edge.id,
                    &edge.destination.receive_mapping,
                    &trace_collect(expected_ordering.iter(), trace_budget, |key| key.value)?,
                    true,
                    trace_budget,
                )?
                else {
                    dead_end!();
                };
                let mapped = trace_collect(
                    expected_ordering.iter().zip(mapped_values),
                    trace_budget,
                    |(key, value)| crate::OrderingKey {
                        value,
                        direction: key.direction,
                        null_ordering: key.null_ordering,
                    },
                )?;
                let Some(source) = plan.fragments().get(&edge.source.fragment) else {
                    dead_end!();
                };
                push_trace(
                    &mut pending,
                    TopNTraceStep::Visit((source.id(), source.root()), mapped, traced, row_segment),
                )?;
            }
            NodeKind::Project { expressions } => {
                let Some(input) = node.inputs.first().copied() else {
                    dead_end!();
                };
                let Some(child) = fragment.nodes().get(&input) else {
                    dead_end!();
                };
                let expected_values =
                    trace_collect(expected_ordering.iter(), trace_budget, |key| key.value)?;
                let Some(values) = trace_indexes.map_project_values(
                    fragment,
                    node,
                    child,
                    expressions,
                    &expected_values,
                    trace_budget,
                )?
                else {
                    dead_end!();
                };
                let ordering = trace_collect(
                    expected_ordering.iter().zip(values),
                    trace_budget,
                    |(key, value)| crate::OrderingKey {
                        value,
                        direction: key.direction,
                        null_ordering: key.null_ordering,
                    },
                )?;
                push_trace(
                    &mut pending,
                    TopNTraceStep::Visit((fragment.id(), input), ordering, traced, row_segment),
                )?;
            }
            // A Partial may repeat a group at any local DOP. Only a key
            // budget consumer can retain/merge all such contributions. A
            // complete grouping can also make an ordinary row budget sound.
            NodeKind::Aggregate {
                group_by, grouping, ..
            } => {
                if traced.row_unique_pending && *grouping != crate::AggregateGrouping::Complete {
                    return Ok(false);
                }
                if *grouping == crate::AggregateGrouping::Partial
                    && !traced.duplicate_states_covered
                {
                    return Ok(false);
                }
                if group_by.len() != expected_ordering.len() {
                    if traced.key_contract_pending {
                        return Ok(false);
                    }
                    dead_end!();
                }
                let Some(input) = node.inputs.first().copied() else {
                    dead_end!();
                };
                let mut mapped = Vec::new();
                mapped
                    .try_reserve_exact(expected_ordering.len())
                    .map_err(|_| CompileControlError::ResourceExhausted)?;
                for key in &expected_ordering {
                    trace_budget.visit()?;
                    let mut group = None;
                    for (expression, output) in group_by {
                        trace_budget.visit()?;
                        if *output == key.value {
                            group = Some(expression);
                            break;
                        }
                    }
                    let Some(expression) = group else {
                        if traced.key_contract_pending {
                            return Ok(false);
                        }
                        dead_end!();
                    };
                    let Some(source) = fragment
                        .root_expression(node.id, *expression)
                        .and_then(|expression| expression.kind.input_value())
                    else {
                        if traced.key_contract_pending {
                            return Ok(false);
                        }
                        dead_end!();
                    };
                    mapped.push(crate::OrderingKey {
                        value: source,
                        direction: key.direction,
                        null_ordering: key.null_ordering,
                    });
                }
                if !trace_budget.charge(mapped.len().saturating_add(1)) {
                    dead_end!();
                }
                if traced.key_contract_pending || traced.row_unique_pending {
                    // Distinct aliases or UNION positions can map to the
                    // same output. Equal widths and forward membership do
                    // not cover a grouping key omitted by this mapping.
                    for (_, output) in group_by {
                        let mut covered = false;
                        for key in &expected_ordering {
                            trace_budget.visit()?;
                            if key.value == *output {
                                covered = true;
                                break;
                            }
                        }
                        if !covered {
                            return Ok(false);
                        }
                    }
                }
                push_trace(
                    &mut pending,
                    TopNTraceStep::Visit(
                        (fragment.id(), input),
                        mapped,
                        Traced {
                            by_grouping: true,
                            duplicate_states_covered: traced.duplicate_states_covered
                                || *grouping == crate::AggregateGrouping::Complete,
                            key_contract_pending: false,
                            row_unique_pending: false,
                            ..traced
                        },
                        None,
                    ),
                )?;
            }
            NodeKind::SetOp {
                kind: crate::SetOperationKind::UnionAll,
                input_mappings,
            } => {
                // Branch-local uniqueness does not prove disjoint union keys.
                if traced.row_unique_pending {
                    return Ok(false);
                }
                if node.inputs.len() != input_mappings.len() || node.inputs.is_empty() {
                    dead_end!();
                }
                let expected_values =
                    trace_collect(expected_ordering.iter(), trace_budget, |key| key.value)?;
                for (input_ordinal, (input, mapping)) in
                    node.inputs.iter().zip(input_mappings).enumerate()
                {
                    trace_budget.visit()?;
                    let input = (fragment.id(), *input);
                    if row_segment.is_some() && !member_regions.data.contains_key(&input) {
                        continue;
                    }
                    let mapped_values = trace_indexes.map_union_values(
                        fragment.id(),
                        node.id,
                        input_ordinal,
                        &node.output.columns,
                        mapping,
                        &expected_values,
                        true,
                        trace_budget,
                    )?;
                    let Some(mapped_values) = mapped_values else {
                        dead_end!();
                    };
                    let mapped = trace_collect(
                        expected_ordering.iter().zip(mapped_values),
                        trace_budget,
                        |(key, value)| crate::OrderingKey {
                            value,
                            direction: key.direction,
                            null_ordering: key.null_ordering,
                        },
                    )?;
                    push_trace(
                        &mut pending,
                        TopNTraceStep::Visit(input, mapped, traced, row_segment),
                    )?;
                }
            }
            _ => dead_end!(),
        }
    }
    Ok(true)
}

#[cfg(test)]
#[path = "aggregate_state_argument_tests.rs"]
mod aggregate_state_argument_tests;
