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

//! Exact correspondence of rooted control, call claims and original requests.
use crate::unit_creation::{UnitMessage, UnitValidationCreation, ValidationFailure};
use crate::{ConstantReference, ExprKind, ExprNode, RootOrdinal, UnitError, UnitParts, ValueType};
use novarocks_function_types::FunctionArgument;
use novarocks_function_types::json_path::JsonPathPolicy;
use novarocks_scalar_types::{
    CallProofScope, CompileCheckpoints, ControlShape, EffectContractError,
    ExpressionControlFlowError, FunctionKind, MAX_CONTROL_DEPTH, OperatorFunction,
};
use std::collections::BTreeSet;

pub(crate) fn validate_core<'a, H>(
    parts: &'a UnitParts,
    creation: &mut UnitValidationCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ValidationFailure<'a, H>> {
    if parts.roots.len() != parts.root_uses.len() {
        return Err(ValidationFailure::invalid(
            None,
            None,
            "root-use count differs from roots",
        ));
    }
    if parts.control.physical_use_depth() > MAX_CONTROL_DEPTH {
        check_expanded_depth(parts, creation, work)?;
    }
    let mut roots = BTreeSet::new();
    for (ordinal, (root, &id)) in parts.roots.iter().zip(&parts.root_uses).enumerate() {
        let root_ordinal = RootOrdinal::new(ordinal as u32);
        let invocation = parts.control.uses().get(&id).ok_or_else(|| {
            ValidationFailure::invalid(
                Some(root.definition),
                Some(root_ordinal),
                "root use is absent",
            )
        })?;
        work.flush()?;
        let fresh = creation.set_insert(&mut roots, id, work)?;
        work.step()?;
        work.flush()?;
        if !fresh
            || parts.control.root_use_ids().binary_search(&id).is_err()
            || invocation.definition != root.definition
            || invocation.context.demand != root.demand
        {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                Some(root_ordinal),
                "root does not bind one exact independent invocation",
            ));
        }
        let region = &parts.control.regions()[&invocation.context.region];
        if region.parent.is_some() || region.guard.is_some() {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                Some(root_ordinal),
                "root invocation belongs to a guarded region",
            ));
        }
    }
    if roots.len() != parts.control.root_use_ids().len() {
        return Err(ValidationFailure::invalid(
            None,
            None,
            "control flow contains an unbound root",
        ));
    }
    let mut call_count = 0usize;
    let mut used_regions = BTreeSet::new();
    for (&use_id, invocation) in parts.control.uses() {
        work.step()?;
        let node = parts
            .definitions
            .get(invocation.definition.get() as usize)
            .ok_or_else(|| {
                ValidationFailure::invalid(
                    Some(invocation.definition),
                    None,
                    "invocation definition is absent",
                )
            })?;
        if invocation.context.demand == novarocks_scalar_types::EvaluationDemand::TruthOnly
            && (*node.ty.data_type() != arrow_schema::DataType::Boolean
                || node.ty.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical)
        {
            return Err(ValidationFailure::invalid(
                Some(node.id),
                None,
                "TruthOnly invocation is not a physical Boolean",
            ));
        }
        work.flush()?;
        creation.set_insert(&mut used_regions, invocation.context.region, work)?;
        work.step()?;
        work.flush()?;
        let mut expected = Vec::new();
        if let Some(shape) = node.kind.intrinsic_control_shape()? {
            if shape != invocation.control {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "intrinsic control differs from its definition",
                ));
            }
            node.kind.invocation_references_observed(|id| {
                creation.reserve(&mut expected, 1, work)?;
                expected.push(id);
                work.step()?;
                Ok::<_, ValidationFailure<'a, H>>(())
            })?;
        } else {
            let ExprKind::FunctionCall { function, args } = &node.kind else {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "control names an unknown scalar definition",
                ));
            };
            let is_in_list =
                function.function_id.as_str() == OperatorFunction::InList.function_id_text();
            if (invocation.control == ControlShape::CandidateGroup) != is_in_list {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "candidate group control differs from the installed scalar identity",
                ));
            }
            let path_shape = parts
                .requests
                .get(&node.id)
                .and_then(|request| request.json_path.as_ref())
                .map(|path| ControlShape::JsonPath(path.control()));
            let invocation_path_shape = match invocation.control {
                ControlShape::JsonPath(_) => Some(invocation.control),
                _ => None,
            };
            if path_shape != invocation_path_shape {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "JSON path request differs from its invocation control",
                ));
            }
            let claim = parts.claims.get(&use_id).ok_or_else(|| {
                ValidationFailure::invalid(Some(node.id), None, UnitMessage::MissingClaim(use_id))
            })?;
            call_count += 1;
            work.step()?;
            if claim.context != invocation.context
                || !claim
                    .effects
                    .argument_control
                    .matches_scalar_shape(invocation.control)
            {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "call claim context/control differs from its invocation",
                ));
            }
            if claim.effects.proof_scope != CallProofScope::Unconditional
                && claim.effects.proof_scope != CallProofScope::Region(claim.context.region)
            {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "call proof scope names a foreign region",
                ));
            }
            let mut references = BTreeSet::new();
            let mut keys = BTreeSet::new();
            for reference in &claim.effects.environment {
                work.flush()?;
                if !creation.set_insert(&mut references, *reference, work)?
                    || !creation.set_insert(&mut keys, reference.expected_key, work)?
                {
                    return Err(EffectContractError::InvalidEnvironmentReference.into());
                }
                work.step()?;
                work.flush()?;
            }
            work.flush()?;
            claim.effects.validate_control(FunctionKind::Scalar)?;
            claim.effects.null_behavior.validate_arity(args.len())?;
            claim
                .effects
                .null_behavior
                .validate_positions_observed::<ValidationFailure<'a, H>>(|| Ok(work.step()?))?;
            work.step()?;
            work.flush()?;
            match (invocation.control, &claim.temporal_source) {
                (ControlShape::TemporalSource(shape), Some(plan)) => {
                    let actual = crate::temporal_source::temporal_source_definitions_for_unit(
                        shape.kind(),
                        &parts.definitions,
                        args,
                        creation,
                        work,
                    )?;
                    if actual.facts.shape() != shape {
                        return Err(ValidationFailure::invalid(
                            Some(node.id),
                            None,
                            "temporal invocation shape differs from actual emitted source",
                        ));
                    }
                    plan.validate(&actual).map_err(|_| {
                        ValidationFailure::invalid(
                            Some(node.id),
                            None,
                            "temporal source claim differs from actual definitions",
                        )
                    })?;
                    creation.reserve(&mut expected, actual.definitions.len(), work)?;
                    for &definition in &actual.definitions {
                        expected.push(definition);
                        work.step()?;
                    }
                    if plan.sources.len() != invocation.arguments.len() {
                        return Err(ValidationFailure::invalid(
                            Some(node.id),
                            None,
                            "temporal source use count differs from invocation",
                        ));
                    }
                    for (source, &argument) in plan.sources.iter().zip(&invocation.arguments) {
                        if source.use_id != argument {
                            return Err(ValidationFailure::invalid(
                                Some(node.id),
                                None,
                                "temporal source claims a foreign argument use",
                            ));
                        }
                        work.step()?;
                    }
                }
                (ControlShape::TemporalSource(_), None) | (_, Some(_)) => {
                    return Err(ValidationFailure::invalid(
                        Some(node.id),
                        None,
                        "temporal source claim does not match invocation control",
                    ));
                }
                (ControlShape::TypeOnly | ControlShape::NoArguments, None) => {}
                (_, None) => node.kind.invocation_references_observed(|id| {
                    creation.reserve(&mut expected, 1, work)?;
                    expected.push(id);
                    work.step()?;
                    Ok::<_, ValidationFailure<'a, H>>(())
                })?,
            }
        }
        if expected.len() != invocation.arguments.len() {
            return Err(ValidationFailure::invalid(
                Some(node.id),
                None,
                "invocation child count differs from ordered definition occurrences",
            ));
        }
        let ordered_nulls = (invocation.control == ControlShape::OrderedNull
            && !node.ty.nullable())
        .then(|| &parts.claims[&use_id].effects.null_behavior);
        for (position, (&definition, argument)) in
            expected.iter().zip(&invocation.arguments).enumerate()
        {
            let child = parts.control.uses().get(argument).ok_or_else(|| {
                ValidationFailure::invalid(Some(node.id), None, "invocation child use is absent")
            })?;
            if ordered_nulls.is_some_and(|policy| policy.rejects_null_at(position))
                && parts
                    .definitions
                    .get(definition.get() as usize)
                    .is_some_and(|argument| argument.ty.nullable())
            {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "ordered NULL propagation requires a nullable result",
                ));
            }
            if child.definition != definition {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "invocation child names a different definition occurrence",
                ));
            }
            work.step()?;
        }
        if let (ExprKind::FunctionCall { args, .. }, ControlShape::HigherOrder { layout }) =
            (&node.kind, invocation.control)
            && args.iter().enumerate().any(|(ordinal, id)| {
                layout.demand(ordinal).is_some()
                    != parts
                        .definitions
                        .get(id.get() as usize)
                        .is_some_and(|body| matches!(body.kind, ExprKind::Lambda { .. }))
            })
        {
            return Err(ValidationFailure::invalid(
                Some(node.id),
                None,
                "higher-order control does not name an actual lambda argument",
            ));
        }
        work.step()?;
    }
    if call_count != parts.claims.len() {
        return Err(ValidationFailure::invalid(
            None,
            None,
            "call claims include a foreign or non-call use",
        ));
    }
    if used_regions.len() != parts.control.regions().len() {
        return Err(ValidationFailure::invalid(
            None,
            None,
            "unit control contains an unused region",
        ));
    }
    let mut requests = 0usize;
    for node in &parts.definitions {
        work.step()?;
        let ExprKind::FunctionCall { function, args } = &node.kind else {
            continue;
        };
        requests += 1;
        let request = parts.requests.get(&node.id).ok_or_else(|| {
            ValidationFailure::invalid(
                Some(node.id),
                None,
                "function definition lacks its original request",
            )
        })?;
        if request.arguments.len() != function.argument_types.len()
            || request.logical_argument_count != function.argument_types.len()
        {
            return Err(ValidationFailure::invalid(
                Some(node.id),
                None,
                "original request argument counts differ from the scalar signature",
            ));
        }
        for (actual, selected) in request.arguments.iter().zip(function.argument_types.iter()) {
            if !actual.matches_type_observed(selected, work)? {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "original request argument type differs from the scalar signature",
                ));
            }
            work.step()?;
        }
        let id = function.function_id.as_str();
        if let Some(path) = &request.json_path {
            let facts = path.parts();
            if id != facts.policy.function_id_text()
                || request.logical_argument_count != path.control().argument_count()
                || !facts
                    .result_type
                    .exactly_equals_observed(&function.result_type, || {
                        work.step().map_err(ValidationFailure::from)
                    })?
            {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "JSON path request differs from its function definition",
                ));
            }
            for (ordinal, argument) in request.arguments.iter().enumerate() {
                let FunctionArgument::Value { value_type, .. } = argument else {
                    return Err(ValidationFailure::invalid(
                        Some(node.id),
                        None,
                        "JSON path request requires scalar value arguments",
                    ));
                };
                let matches = if let Some(input) = facts.inputs.get(ordinal) {
                    value_type.exactly_equals_observed(&input.value_type, || {
                        work.step().map_err(ValidationFailure::from)
                    })?
                } else {
                    value_type.fits_physical_binding_observed(&facts.result_type, || {
                        work.step().map_err(ValidationFailure::from)
                    })?
                };
                if !matches {
                    return Err(ValidationFailure::invalid(
                        Some(node.id),
                        None,
                        "JSON path argument differs from its input or default type",
                    ));
                }
            }
        } else if JsonPathPolicy::is_function_id(id) {
            return Err(ValidationFailure::invalid(
                Some(node.id),
                None,
                "JSON path function definition lacks its original request",
            ));
        }
        if function.function_id.as_str() == OperatorFunction::InList.function_id_text() {
            let (
                [
                    FunctionArgument::Value {
                        value_type,
                        constant,
                    },
                    FunctionArgument::CandidateGroup { members, .. },
                ],
                [probe, candidates @ ..],
            ) = (&*request.arguments, &**args)
            else {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "IN request requires a probe and an ordered candidate group",
                ));
            };
            if !matches_value_source(
                parts.definitions.get(probe.get() as usize),
                value_type,
                *constant,
                work,
            )? {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "IN request probe differs from its source occurrence",
                ));
            }
            if members.is_empty() || members.len() != candidates.len() {
                return Err(ValidationFailure::invalid(
                    Some(node.id),
                    None,
                    "candidate group member count differs from source occurrences",
                ));
            }
            for (member, candidate) in members.iter().zip(candidates) {
                if !matches_value_source(
                    parts.definitions.get(candidate.get() as usize),
                    &member.value_type,
                    member.constant,
                    work,
                )? {
                    return Err(ValidationFailure::invalid(
                        Some(node.id),
                        None,
                        "candidate group member differs from its source occurrence",
                    ));
                }
                work.step()?;
            }
        }
    }
    if requests != parts.requests.len() {
        return Err(ValidationFailure::invalid(
            None,
            None,
            "original requests include a foreign or non-call definition",
        ));
    }
    Ok(())
}

fn check_expanded_depth<'a, H>(
    parts: &'a UnitParts,
    creation: &mut UnitValidationCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ValidationFailure<'a, H>> {
    if parts.expansions.records().is_empty() {
        return Err(ExpressionControlFlowError::TooDeep.into());
    }
    let uses = parts.control.uses();
    let mut stack = Vec::new();
    creation.reserve(&mut stack, parts.control.physical_use_depth(), work)?;
    for &root in &parts.root_uses {
        let invocation = uses
            .get(&root)
            .ok_or(ExpressionControlFlowError::InvalidReference)?;
        stack.push((invocation, 0usize, 1usize));
        while let Some((parent, next, depth)) = stack.last_mut() {
            work.step()?;
            let Some(child) = parent.arguments.get(*next) else {
                stack.pop();
                continue;
            };
            *next += 1;
            let child = &uses[child];
            let advance = usize::from(
                !parts
                    .expansions
                    .shares_source_position(parent.definition, child.definition),
            );
            let depth = *depth + advance;
            if depth > MAX_CONTROL_DEPTH {
                return Err(ExpressionControlFlowError::TooDeep.into());
            }
            stack.push((child, 0, depth));
        }
    }
    Ok(())
}

fn matches_value_source<'a, H>(
    source: Option<&ExprNode>,
    value_type: &ValueType,
    constant: Option<ConstantReference>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, ValidationFailure<'a, H>> {
    let Some(source) = source else {
        return Ok(false);
    };
    Ok(
        constant.is_none_or(|reference| source.kind == ExprKind::Constant(reference))
            && value_type.exactly_equals_observed(&source.ty, || {
                work.step().map_err(ValidationFailure::from)
            })?,
    )
}

pub(crate) fn validate(
    parts: &UnitParts,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), UnitError> {
    let mut creation = UnitValidationCreation::<std::convert::Infallible>::pure();
    validate_core(parts, &mut creation, work)
        .map_err(|error| crate::unit_creation::pure_error(creation.finish_error(error, work)))
}
