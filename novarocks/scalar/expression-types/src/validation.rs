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

//! Unit-local structure, lexical scope, full types and root visibility.
use crate::unit_creation::{UnitMessage, UnitValidationCreation, ValidationFailure};
use crate::validation_types::{self, ExpressionParentReference, TypeChecks};
use crate::{
    ControlExpansions, ExprId, ExprKind, ExprNode, ExprPort, ExprRoot, RootOrdinal, RootScope,
    UnitError, UnitLimits, ValueAddress,
};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, EvaluationDemand, MAX_CONTROL_DEFINITIONS,
};
use std::collections::{BTreeMap, BTreeSet};

fn filled<'a, H, T>(
    count: usize,
    mut make: impl FnMut() -> T,
    creation: &mut UnitValidationCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Vec<T>, ValidationFailure<'a, H>> {
    let mut result = Vec::new();
    creation.reserve(&mut result, count, work)?;
    for _ in 0..count {
        result.push(make());
        work.step()?;
    }
    Ok(result)
}
fn node<'a, H>(
    definitions: &'a [ExprNode],
    id: ExprId,
) -> Result<&'a ExprNode, ValidationFailure<'a, H>> {
    definitions.get(id.get() as usize).ok_or_else(|| {
        ValidationFailure::invalid(Some(id), None, "expression definition is absent")
    })
}

pub(crate) fn validate_core<'a, H>(
    ports: &'a [ExprPort],
    definitions: &'a [ExprNode],
    roots: &'a [ExprRoot],
    expansions: &ControlExpansions,
    limits: UnitLimits,
    creation: &mut UnitValidationCreation<'_, H>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), ValidationFailure<'a, H>> {
    if definitions.len() > MAX_CONTROL_DEFINITIONS {
        return Err(novarocks_scalar_types::ExpressionControlFlowError::TooManyItems.into());
    }
    let mut has_local_values = false;
    for (ordinal, expression) in definitions.iter().enumerate() {
        work.step()?;
        if expression.id.get() as usize != ordinal {
            return Err(ValidationFailure::invalid(
                Some(expression.id),
                None,
                "definition IDs must be dense and match their ordinal",
            ));
        }
        if let Some(scope) = expression.lambda_scope
            && !matches!(node(definitions, scope)?.kind, ExprKind::Lambda { .. })
        {
            return Err(ValidationFailure::invalid(
                Some(expression.id),
                None,
                "lexical scope is not a lambda definition",
            ));
        }
        has_local_values |= matches!(expression.kind, ExprKind::Value(ValueAddress::Local(_)));
    }
    expansions.validate_definitions(definitions, work)?;
    for port in ports {
        let mut seen = BTreeSet::new();
        for (id, _) in &port.values {
            work.flush()?;
            let fresh = creation.set_insert(&mut seen, *id, work)?;
            work.step()?;
            work.flush()?;
            if !fresh {
                return Err(ValidationFailure::invalid(
                    None,
                    None,
                    "input port declares a duplicate value",
                ));
            }
        }
    }
    let mut parents: Vec<Vec<ExpressionParentReference>> =
        filled(definitions.len(), Vec::new, creation, work)?;
    let mut children: Vec<Vec<ExprId>> = filled(definitions.len(), Vec::new, creation, work)?;
    for expression in definitions {
        let mut ordered = Vec::new();
        expression
            .kind
            .expression_references_observed(|reference| {
                work.step()?;
                let child = node(definitions, reference)?;
                if !validation_types::expression_reference_scope_allowed(
                    definitions,
                    expression,
                    reference,
                    child,
                    creation,
                    work,
                )? {
                    return Err(ValidationFailure::invalid(
                        Some(expression.id),
                        None,
                        "dependency crosses a lambda lexical scope",
                    ));
                }
                creation.reserve_push(&mut ordered, work)?;
                ordered.push(reference);
                work.step()?;
                Ok::<_, ValidationFailure<'a, H>>(())
            })?;
        let mut references = Vec::new();
        creation.reserve(&mut references, ordered.len(), work)?;
        validation_types::expression_parent_references(expression, &mut references);
        for (reference, role) in references {
            let target = &mut parents[reference.get() as usize];
            creation.reserve_push(target, work)?;
            target.push(ExpressionParentReference {
                parent: expression.id,
                role,
            });
            work.step()?;
        }
        children[expression.id.get() as usize] = ordered;
    }
    // The lexical owner graph is distinct from the expression dependency DAG.
    let mut completed = BTreeSet::new();
    for expression in definitions {
        if completed.contains(&expression.id) {
            continue;
        }
        let mut local = BTreeSet::new();
        let mut current = Some(expression.id);
        while let Some(id) = current {
            work.step()?;
            if completed.contains(&id) {
                break;
            }
            work.flush()?;
            let fresh = creation.set_insert(&mut local, id, work)?;
            work.step()?;
            work.flush()?;
            if !fresh {
                return Err(ValidationFailure::invalid(
                    Some(id),
                    None,
                    "lambda lexical-scope graph contains a cycle",
                ));
            }
            current = node(definitions, id)?.lambda_scope;
        }
        for id in local {
            work.flush()?;
            creation.set_insert(&mut completed, id, work)?;
            work.step()?;
            work.flush()?;
        }
    }
    let mut remaining = filled(definitions.len(), || 0usize, creation, work)?;
    let mut depths = filled(definitions.len(), || 1usize, creation, work)?;
    let mut dependents: Vec<Vec<ExprId>> = filled(definitions.len(), Vec::new, creation, work)?;
    let mut ready = Vec::new();
    creation.reserve(&mut ready, definitions.len(), work)?;
    for expression in definitions {
        let mut unique = BTreeSet::new();
        for &child in &children[expression.id.get() as usize] {
            work.flush()?;
            let fresh = creation.set_insert(&mut unique, child, work)?;
            work.step()?;
            work.flush()?;
            if fresh {
                remaining[expression.id.get() as usize] += 1;
                let users = &mut dependents[child.get() as usize];
                creation.reserve_push(users, work)?;
                users.push(expression.id);
                work.step()?;
            }
        }
        if unique.is_empty() {
            ready.push(expression.id);
        }
        work.step()?;
    }
    // Each definition summarizes addresses that would be unbound if it
    // were entered directly. Removing a binder only at its body edge
    // preserves obligations from every other incoming path to a shared
    // definition, including its use as that same Let initializer.
    let mut local_needs = if has_local_values {
        Some(filled(definitions.len(), BTreeSet::new, creation, work)?)
    } else {
        None
    };
    let mut processed = 0usize;
    while let Some(id) = ready.pop() {
        processed += 1;
        let index = id.get() as usize;
        let depth = depths[index];
        work.step()?;
        if depth > limits.expression_semantic_depth {
            return Err(
                UnitError::Resource("expression semantic depth exceeds the caller limit").into(),
            );
        }
        if let Some(needs) = &mut local_needs
            && let ExprKind::Value(ValueAddress::Local(binding)) = definitions[index].kind
        {
            creation.set_insert(&mut needs[index], binding, work)?;
        }
        for &user in &dependents[index] {
            let ordinal = user.get() as usize;
            if let Some(needs) = &mut local_needs {
                let (through_user, from_value) = if ordinal < index {
                    let (before, after) = needs.split_at_mut(index);
                    (&mut before[ordinal], &after[0])
                } else {
                    let (before, after) = needs.split_at_mut(ordinal);
                    (&mut after[0], &before[index])
                };
                let body_edge_only = matches!(
                    definitions[ordinal].kind,
                    ExprKind::Let { value, body } if id == body && id != value
                );
                for &binding in from_value {
                    if !(body_edge_only && binding == user) {
                        creation.set_insert(through_user, binding, work)?;
                    }
                    work.step()?;
                }
            }
            let advance = usize::from(!expansions.shares_source_position(user, id));
            depths[ordinal] = depths[ordinal].max(depth.saturating_add(advance));
            remaining[ordinal] -= 1;
            if remaining[ordinal] == 0 {
                ready.push(user);
            }
            work.step()?;
        }
    }
    if processed != definitions.len() {
        let id = remaining
            .iter()
            .position(|&n| n != 0)
            .map(|n| ExprId::new(n as u32));
        return Err(ValidationFailure::invalid(
            id,
            None,
            "expression graph contains a cycle",
        ));
    }
    let mut root_definitions = BTreeSet::new();
    let mut globally_reachable = BTreeSet::new();
    let mut visible_by_scope = BTreeMap::new();
    for (ordinal, root) in roots.iter().enumerate() {
        let root_id = RootOrdinal::new(
            u32::try_from(ordinal).map_err(|_| CompileControlError::ResourceExhausted)?,
        );
        let expression = node(definitions, root.definition)?;
        work.step()?;
        if expansions
            .source_position(root.definition)
            .is_some_and(|source| source != root.definition)
        {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                Some(root_id),
                "root enters an expanded control position through an internal definition",
            ));
        }
        if local_needs
            .as_ref()
            .is_some_and(|needs| !needs[root.definition.get() as usize].is_empty())
        {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                Some(root_id),
                "local value is outside its Let body",
            ));
        }
        if matches!(root.scope, RootScope::AggregateCallback(_)) {
            if !matches!(expression.kind, ExprKind::Lambda { .. })
                || root.demand != EvaluationDemand::Value
            {
                return Err(ValidationFailure::invalid(
                    Some(root.definition),
                    Some(root_id),
                    "callback root requires a lambda with value demand",
                ));
            }
        } else if matches!(expression.kind, ExprKind::Lambda { .. }) {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                None,
                UnitMessage::Type(validation_types::TypeIssue::new(
                    root.definition,
                    validation_types::TypeIssueMessage::LambdaPlacement(None),
                )),
            ));
        }
        if expression.lambda_scope.is_some() {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                Some(root_id),
                "root is inside a lambda scope",
            ));
        }
        if root.demand == EvaluationDemand::TruthOnly
            && *expression.ty.data_type() != arrow_schema::DataType::Boolean
        {
            return Err(ValidationFailure::invalid(
                Some(root.definition),
                Some(root_id),
                "TruthOnly root is not Boolean",
            ));
        }
        let scope = root.scope;
        let selected = match scope {
            RootScope::Port(index) => {
                let port = ports.get(index as usize).ok_or_else(|| {
                    ValidationFailure::invalid(
                        Some(root.definition),
                        Some(root_id),
                        "root input port is absent",
                    )
                })?;
                std::slice::from_ref(port)
            }
            // No original row is transported to a merging stage.
            RootScope::AggregateCallback(_) => &[][..],
            RootScope::AllPorts => ports,
        };
        // Build each borrowed index at its first root so an ambiguous scope
        // still reports that root's original definition and ordinal.
        if !visible_by_scope.contains_key(&scope) {
            let mut visible = BTreeMap::new();
            for port in selected {
                for (value, ty) in &port.values {
                    work.flush()?;
                    let previous = creation.map_insert(&mut visible, *value, ty, work)?;
                    work.step()?;
                    work.flush()?;
                    if previous.is_some() {
                        return Err(ValidationFailure::invalid(
                            Some(root.definition),
                            Some(root_id),
                            "root scope contains an ambiguous value",
                        ));
                    }
                }
            }
            creation.map_insert(&mut visible_by_scope, scope, visible, work)?;
            work.step()?;
        }
        let visible = &visible_by_scope[&scope];
        work.flush()?;
        creation.set_insert(&mut root_definitions, root.definition, work)?;
        work.step()?;
        work.flush()?;
        let mut visited = BTreeSet::new();
        let mut pending = Vec::new();
        creation.reserve_push(&mut pending, work)?;
        pending.push(root.definition);
        while let Some(id) = pending.pop() {
            work.flush()?;
            let fresh = creation.set_insert(&mut visited, id, work)?;
            work.step()?;
            work.flush()?;
            if !fresh {
                continue;
            }
            work.flush()?;
            creation.set_insert(&mut globally_reachable, id, work)?;
            work.step()?;
            work.flush()?;
            let expression = node(definitions, id)?;
            if let Some(value) = expression.kind.input_value() {
                let ty = visible.get(&value).ok_or_else(|| {
                    ValidationFailure::invalid(
                        Some(id),
                        Some(root_id),
                        "value is outside its root input scope",
                    )
                })?;
                if !expression
                    .ty
                    .exactly_equals_observed(ty, || work.step().map_err(ValidationFailure::from))?
                {
                    return Err(ValidationFailure::invalid(
                        Some(id),
                        Some(root_id),
                        "value type differs from its complete port declaration",
                    ));
                }
            }
            for &child in &children[id.get() as usize] {
                creation.reserve_push(&mut pending, work)?;
                pending.push(child);
                work.step()?;
            }
        }
    }
    if globally_reachable.len() != definitions.len() {
        let id = definitions
            .iter()
            .find(|n| !globally_reachable.contains(&n.id))
            .map(|n| n.id);
        return Err(ValidationFailure::invalid(
            id,
            None,
            "definition is unreachable from all roots",
        ));
    }
    for expression in definitions {
        let mut checks = TypeChecks::default();
        validation_types::validate_expression_types(
            definitions,
            expression,
            &root_definitions,
            &parents[expression.id.get() as usize],
            &mut checks,
            creation,
            work,
        )?;
        work.step()?;
        if let Some(issue) = checks.issue {
            return Err(ValidationFailure::invalid(
                Some(expression.id),
                None,
                UnitMessage::Type(issue),
            ));
        }
    }
    Ok(())
}

/// Pure construction uses the same validation core without a funding port.
pub(crate) fn validate(
    ports: &[ExprPort],
    definitions: &[ExprNode],
    roots: &[ExprRoot],
    expansions: &ControlExpansions,
    limits: UnitLimits,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), UnitError> {
    let mut creation = UnitValidationCreation::<std::convert::Infallible>::pure();
    validate_core(
        ports,
        definitions,
        roots,
        expansions,
        limits,
        &mut creation,
        work,
    )
    .map_err(|error| crate::unit_creation::pure_error(creation.finish_error(error, work)))
}
