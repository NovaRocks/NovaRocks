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

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::DataType;
use novarocks_connector_contract::{
    ConnectorCodecCategory, ConnectorEncodedPayload, MAX_CONNECTOR_WRITE_TARGETS,
};

use crate::{
    AggregatePhase, Distribution, ExprKind, Fragment, FrozenCallError, FunctionKind, NodeId,
    NodeKind, PhysicalNode, ProviderColumnReference, ProviderReadReference, Relation, RootOrdinal,
    RowMultiplicity, ValueDef, ValueId, ValueOrigin,
};

pub(crate) fn writer_result_proof_matches_finish(
    proof: &crate::WriterResultCut,
    finish: &crate::WriterRelationSchema,
    expected_values: &[ValueId],
) -> bool {
    proof.schema_revision == finish.revision
        && proof.fields.len() == finish.fields.len()
        && proof
            .fields
            .iter()
            .zip(&finish.fields)
            .zip(expected_values)
            .all(|((proof, finish), expected)| {
                proof.destination == *expected
                    && proof.name == finish.name
                    && proof.ty == finish.ty
                    && proof.role == finish.role
            })
}

pub(crate) fn writer_schema_matches_finish_values(
    writer: &crate::WriterRelationSchema,
    finish: &crate::WriterRelationSchema,
    expected_values: &[ValueId],
) -> bool {
    writer_schema_shapes_match(writer, finish)
        && writer.fields.len() == expected_values.len()
        && writer
            .fields
            .iter()
            .zip(expected_values)
            .all(|(field, expected)| field.value == *expected)
}

pub(crate) fn change_event_source(
    fragment: &Fragment,
    effect: ValueId,
) -> Option<&[crate::ChangeEventSpec]> {
    let value = fragment.values().get(&effect)?;
    if *value.ty.data_type() != DataType::Int8 || value.ty.nullable() {
        return None;
    }
    let ValueOrigin::NodeOutput {
        node,
        output_ordinal,
    } = value.origin
    else {
        return None;
    };
    let source = fragment.nodes().get(&node)?;
    let ordinal = usize::try_from(output_ordinal).ok()?;
    if source.output.columns.get(ordinal) != Some(&effect) {
        return None;
    }
    match &source.kind {
        NodeKind::ChangeEventExpand {
            events,
            effect_output,
        } if *effect_output == effect => Some(events),
        _ => None,
    }
}

pub(crate) fn validate_value(
    fragment: &Fragment,
    value: &ValueDef,
    aggregate_calls: &BTreeMap<crate::AggregateCallId, AggregatePhase>,
    errors: &mut ValidationContext,
) {
    let path = || {
        format!(
            "fragments[{}].values[{}]",
            fragment.id().get(),
            value.id.get()
        )
    };
    match &value.origin {
        ValueOrigin::JoinMark { node } => {
            if !matches!(
                fragment.nodes().get(node).map(|owner| &owner.kind),
                Some(
                    NodeKind::HashJoin {
                        kind: crate::JoinKind::LeftMark,
                        ..
                    } | NodeKind::NestLoopJoin {
                        kind: crate::JoinKind::LeftMark,
                        ..
                    }
                )
            ) || *value.ty.data_type() != DataType::Boolean
                || !value.ty.nullable()
            {
                errors.push(ValidationError::new(
                    path(),
                    "join mark must be a nullable Boolean owned by a left mark join",
                ));
            }
        }

        ValueOrigin::ProviderField { scan_node, field } => {
            match fragment.nodes().get(scan_node) {
                Some(node) if matches!(node.kind, NodeKind::Scan { .. }) => {}
                Some(_) => errors.push(ValidationError::new(
                    path(),
                    "provider field origin does not reference a scan node",
                )),
                None => errors.push(ValidationError::new(
                    path(),
                    format!("scan node {} is not defined", scan_node.get()),
                )),
            }
            validate_column_reference(None, field, &path(), errors);
        }
        ValueOrigin::Expr { node, root } => {
            if !fragment.nodes().contains_key(node) {
                errors.push(ValidationError::new(
                    path(),
                    format!("node {} is not defined", node.get()),
                ));
            }
            if let Some(expression) = fragment.root_expression(*node, *root) {
                // The value names what the expression produces, and may admit
                // null where the expression does not: an exact value standing
                // where null is admitted is sound. The reverse is not.
                if !super::value_bindings_match_ignoring_root_nullability(&expression.ty, &value.ty)
                    || (expression.ty.nullable() && !value.ty.nullable())
                {
                    errors.push(ValidationError::new(
                        path(),
                        "expression origin type differs from value type, or the value stops admitting null the expression admits",
                    ));
                }
            } else {
                errors.push(ValidationError::new(
                    path(),
                    format!("expression {} is not defined", root.get()),
                ));
            }
        }
        ValueOrigin::NullExtended { node, of } => {
            match fragment.nodes().get(node) {
                Some(owner)
                    if matches!(
                        owner.kind,
                        NodeKind::HashJoin { .. }
                            | NodeKind::NestLoopJoin { .. }
                            | NodeKind::Repeat { .. }
                    ) => {}
                Some(_) => errors.push(ValidationError::new(
                    path(),
                    "NULL-extended value owner cannot produce NULL extensions",
                )),
                None => require_node(fragment, *node, &path(), errors),
            }
            if let Some(source) = fragment.values().get(of) {
                if !super::value_bindings_match_ignoring_root_nullability(&source.ty, &value.ty)
                    || !value.ty.nullable()
                {
                    errors.push(ValidationError::new(
                        path(),
                        "null-extended value must preserve the data type and be nullable",
                    ));
                }
            } else {
                errors.push(ValidationError::new(
                    path(),
                    format!("source value {} is not defined", of.get()),
                ));
            }
        }
        ValueOrigin::AggregateState { call, phase } => match aggregate_calls.get(call) {
            Some(actual)
                if actual == phase
                    && matches!(
                        phase,
                        AggregatePhase::Partial { .. } | AggregatePhase::Intermediate { .. }
                    ) => {}
            Some(_) => errors.push(ValidationError::new(
                path(),
                "aggregate state origin differs from the call phase",
            )),
            None => errors.push(ValidationError::new(
                path(),
                format!("aggregate call {} is not defined", call.get()),
            )),
        },
        ValueOrigin::AggregateResult { call } => match aggregate_calls.get(call) {
            Some(AggregatePhase::Single | AggregatePhase::Final { .. }) => {}
            Some(_) => errors.push(ValidationError::new(
                path(),
                "aggregate result origin references an intermediate-state call",
            )),
            None => errors.push(ValidationError::new(
                path(),
                format!("aggregate call {} is not defined", call.get()),
            )),
        },
        ValueOrigin::NodeOutput {
            node,
            output_ordinal,
        } => match fragment.nodes().get(node) {
            Some(owner)
                if usize::try_from(*output_ordinal)
                    .ok()
                    .and_then(|ordinal| owner.output.columns.get(ordinal))
                    == Some(&value.id) => {}
            Some(_) => errors.push(ValidationError::new(
                path(),
                "node-output origin does not match the declared output ordinal",
            )),
            None => require_node(fragment, *node, &path(), errors),
        },
        ValueOrigin::Summary { field } => {
            validate_summary_value(fragment, value, *field, errors);
        }
        ValueOrigin::ExchangeImport { .. } | ValueOrigin::CteImport { .. } => {
            // Cross-fragment definitions are checked with the complete graph.
        }
        ValueOrigin::WriterDerived {
            writer_node,
            kind: crate::WriterDerivedKind::ProjectedInput,
        } => {
            if !matches!(
                fragment.nodes().get(writer_node).map(|node| &node.kind),
                Some(NodeKind::TableWriter { .. })
            ) {
                errors.push(ValidationError::new(
                    path(),
                    "writer projected value must belong to an exact table writer",
                ));
            }
        }
        ValueOrigin::WriterDerived { writer_node, .. } => match fragment.nodes().get(writer_node) {
            Some(node)
                if matches!(
                    node.kind,
                    NodeKind::TableWriter { .. } | NodeKind::TableFinish(_)
                ) => {}
            Some(_) => errors.push(ValidationError::new(
                path(),
                "writer-derived value does not reference a writer node",
            )),
            None => errors.push(ValidationError::new(
                path(),
                format!("writer node {} is not defined", writer_node.get()),
            )),
        },
    }
}

pub(super) fn validate_node<S: FragmentStructureScratch>(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    let path = format!(
        "fragments[{}].nodes[{}]",
        fragment.id().get(),
        node.id.get()
    );
    for value in &node.output.columns {
        if fragment.values().get(value).is_some_and(|value| {
            matches!(
                value.origin,
                ValueOrigin::WriterDerived {
                    kind: crate::WriterDerivedKind::ProjectedInput,
                    ..
                }
            )
        }) {
            errors.push(ValidationError::new(
                &path,
                "writer projected value cannot be a relational node output",
            ));
        }
    }
    if node.output.node != node.id {
        errors.push(ValidationError::new(
            &path,
            "output port belongs to a different node",
        ));
    }
    for input in &node.inputs {
        require_node(fragment, *input, &path, errors);
    }
    if node.inputs.len() != node.required_inputs.len() {
        errors.push(ValidationError::new(
            &path,
            "required input properties must have one entry per input",
        ));
    }
    for (ordinal, properties) in node.required_inputs.iter().enumerate() {
        validate_distribution(
            fragment,
            &properties.distribution,
            "node.required_input",
            errors,
        );
        for key in &properties.ordering {
            require_value(fragment, key.value, &path, errors);
        }
        if let Some(input) = node
            .inputs
            .get(ordinal)
            .and_then(|input| fragment.nodes().get(input))
        {
            if let Some(input_values) = indexes.output(input.id) {
                validate_property_keys_on_port(
                    fragment,
                    properties,
                    input_values,
                    &format!("{path}.required_inputs[{ordinal}]"),
                    errors,
                );
            }
            if !properties_satisfy(&input.output_properties, properties) {
                errors.push(ValidationError::new(
                    &path,
                    format!("input {ordinal} does not provide its required physical properties"),
                ));
            }
        }
    }
    validate_distribution(
        fragment,
        &node.output_properties.distribution,
        "node.output",
        errors,
    );
    for key in &node.output_properties.ordering {
        require_value(fragment, key.value, &path, errors);
    }
    for value in &node.output.columns {
        require_value(fragment, *value, &path, errors);
    }
    if let Some(output_values) = indexes.output(node.id) {
        validate_property_keys_on_port(
            fragment,
            &node.output_properties,
            output_values,
            &format!("{path}.output_properties"),
            errors,
        );
    }
    if errors.checks_output_and_effect_proofs() {
        validate_node_output_properties(fragment, node, &path, errors);
    }
    validate_node_arity(node, &path, errors);
    validate_node_semantics(fragment, node, indexes, &path, errors, scratch)?;
    validate_node_output_closure(fragment, node, indexes, &path, errors, scratch)
}

fn validate_node_output_closure<S: FragmentStructureScratch>(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    path: &str,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    let input_columns = node
        .inputs
        .first()
        .and_then(|input| fragment.nodes().get(input))
        .map(PhysicalNode::data_output_columns)
        .unwrap_or_default();
    let input_values = indexes
        .visible_input(node.id)
        .expect("every fragment node has one indexed visible-input port");
    let aggregate_call_ids = node
        .kind
        .aggregate_contract()
        .map(|(_, calls)| calls.iter().map(|call| call.id).collect::<BTreeSet<_>>())
        .unwrap_or_default();
    let repeat_grouping_values = match &node.kind {
        NodeKind::Repeat {
            grouping_values, ..
        } => grouping_values.iter().copied().collect::<BTreeSet<_>>(),
        _ => BTreeSet::new(),
    };
    if matches!(
        node.kind,
        NodeKind::HashJoin { .. } | NodeKind::NestLoopJoin { .. }
    ) {
        validate_join_output_closure(fragment, node, indexes, path, errors);
        return Ok(());
    }
    let output = node.output.columns.as_ref();
    let exact = match &node.kind {
        NodeKind::Scan {
            provider_outputs, ..
        } => {
            validate_scan_output_coverage(node, provider_outputs, indexes, path, errors, scratch)?;
            true
        }
        NodeKind::Filter { .. }
        | NodeKind::Sort { .. }
        | NodeKind::TopN {
            reduction: crate::TopNReduction::Rows,
            ..
        }
        | NodeKind::Limit { .. }
        | NodeKind::AssertOneRow(_) => {
            exact_output_matches(output, input_columns.iter().copied(), scratch)?
        }
        NodeKind::Project { expressions } => {
            exact_output_matches(output, expressions.iter().map(|(_, value)| *value), scratch)?
        }
        NodeKind::Aggregate {
            group_by, calls, ..
        }
        | NodeKind::TopN {
            reduction:
                crate::TopNReduction::GroupedStates {
                    group_by, calls, ..
                },
            ..
        } => exact_output_matches(
            output,
            group_by
                .iter()
                .map(|(_, value)| *value)
                .chain(calls.iter().map(|call| call.output)),
            scratch,
        )?,
        NodeKind::Window(spec) => exact_output_matches(
            output,
            input_columns
                .iter()
                .copied()
                .chain(spec.calls.iter().map(|expression| expression.output)),
            scratch,
        )?,
        NodeKind::Repeat {
            grouping_values,
            grouping_outputs,
            ..
        } => {
            let replacements = grouping_values.iter().copied().collect::<BTreeMap<_, _>>();
            exact_output_matches(
                output,
                input_columns
                    .iter()
                    .map(|value| replacements.get(value).copied().unwrap_or(*value))
                    .chain(grouping_outputs.iter().map(|output| output.output)),
                scratch,
            )?
        }
        // The explicit output port orders Unpivot's independently assigned
        // roles. validate_unpivot proves exact, distinct role coverage; the
        // value-origin checks below still bind every produced port ordinal.
        NodeKind::Unpivot { .. } => true,
        NodeKind::TableFunction { outputs, .. } => {
            exact_output_matches(output, outputs.iter().map(|output| output.value()), scratch)?
        }
        NodeKind::ExchangeSource { .. } => true,
        NodeKind::TableWriter { target } => exact_output_matches(
            output,
            target.output_schema.fields.iter().map(|field| field.value),
            scratch,
        )?,
        NodeKind::TableFinish(spec) => exact_output_matches(
            output,
            spec.output_schema.fields.iter().map(|field| field.value),
            scratch,
        )?,
        NodeKind::HashJoin { .. }
        | NodeKind::NestLoopJoin { .. }
        | NodeKind::SetOp { .. }
        | NodeKind::Values { .. }
        | NodeKind::SystemRelation { .. }
        | NodeKind::GenerateSeries { .. }
        | NodeKind::ChangeEventExpand { .. }
        | NodeKind::PositionShard(_)
        | NodeKind::ContentApply(_)
        | NodeKind::PersistentGroupingHash { .. }
        | NodeKind::WriteLayoutKey { .. } => true,
    };
    if !exact {
        errors.push(ValidationError::new(
            path,
            "node output port differs from its exact produced/pass-through sequence",
        ));
    }
    for (ordinal, value) in node.output.columns.iter().enumerate() {
        if let Some(ValueDef {
            origin: ValueOrigin::Summary { field },
            ..
        }) = fragment.values().get(value)
        {
            if ordinal < node.data_output_columns().len()
                || !fragment.summaries().iter().any(|summary| {
                    summary.author == crate::SummaryAuthor::Node(node.id)
                        && summary
                            .columns
                            .fields()
                            .any(|(role, id)| role == *field && id == *value)
                })
            {
                errors.push(ValidationError::new(
                    path,
                    "summary field is outside its exact node author projection",
                ));
            }
            continue;
        }
        if input_values.contains(value) {
            continue;
        }
        let owned = fragment.values().get(value).is_some_and(|definition| {
            value_origin_allowed(
                node,
                definition,
                ordinal,
                input_values,
                &aggregate_call_ids,
                &repeat_grouping_values,
            )
        });
        if !owned {
            errors.push(ValidationError::new(
                path,
                format!("output value {} is not produced by this node", value.get()),
            ));
        }
    }
    Ok(())
}

fn exact_output_matches<S: FragmentStructureScratch>(
    actual: &[ValueId],
    mut expected: impl Iterator<Item = ValueId>,
    scratch: &mut S,
) -> Result<bool, S::Error> {
    for &value in actual {
        let same = expected.next() == Some(value);
        scratch.step()?;
        if !same {
            return Ok(false);
        }
    }
    let exhausted = expected.next().is_none();
    scratch.step()?;
    Ok(exhausted)
}

fn validate_scan_output_coverage<S: FragmentStructureScratch>(
    node: &PhysicalNode,
    provider_outputs: &[(ProviderColumnReference, ValueId)],
    indexes: &FragmentValidationIndexes,
    path: &str,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    let values = provider_outputs.iter().map(|(_, value)| *value);
    if !scratch.scan_output_matches(node, indexes, values)? {
        errors.push(ValidationError::new(
            path,
            "scan output port does not exactly cover its provider value occurrences",
        ));
    }
    Ok(())
}

pub(crate) fn validate_join_output_closure(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    path: &str,
    errors: &mut ValidationContext,
) {
    let Some(left) = node.inputs.first().and_then(|id| fragment.nodes().get(id)) else {
        return;
    };
    let Some(right) = node.inputs.get(1).and_then(|id| fragment.nodes().get(id)) else {
        return;
    };
    let (kind, declared_nulls) = match &node.kind {
        NodeKind::HashJoin {
            kind,
            null_extended,
            ..
        }
        | NodeKind::NestLoopJoin {
            kind,
            null_extended,
            ..
        } => (*kind, null_extended.as_ref()),
        _ => return,
    };
    let left_values = indexes
        .output(left.id)
        .expect("every fragment node has one indexed output port");
    let right_values = indexes
        .output(right.id)
        .expect("every fragment node has one indexed output port");
    let declared = declared_nulls.iter().copied().collect::<BTreeSet<_>>();
    if declared.len() != declared_nulls.len() {
        errors.push(ValidationError::new(
            path,
            "join NULL-extended value identities are duplicated",
        ));
    }
    let output_nulls = node
        .output
        .columns
        .iter()
        .filter_map(|value| {
            fragment.values().get(value).and_then(|definition| {
                matches!(
                    definition.origin,
                    ValueOrigin::NullExtended { node: owner, .. } if owner == node.id
                )
                .then_some(*value)
            })
        })
        .collect::<BTreeSet<_>>();
    if output_nulls != declared {
        errors.push(ValidationError::new(
            path,
            "join NULL-extended declarations differ from its output values",
        ));
    }
    if kind == crate::JoinKind::LeftMark {
        let marks = node.output.columns.iter().filter(|value| fragment.values().get(value).is_some_and(|definition| matches!(definition.origin, ValueOrigin::JoinMark { node: owner } if owner == node.id))).count();
        if marks != 1
            || !declared_nulls.is_empty()
            || left
                .data_output_columns()
                .iter()
                .any(|value| !node.output.columns.contains(value))
        {
            errors.push(ValidationError::new(
                path,
                "left mark join must preserve every probe column and produce exactly one mark",
            ));
        }
    }
    for value in &node.output.columns {
        let allowed_original = match kind {
            crate::JoinKind::Cross | crate::JoinKind::Inner => {
                left_values.contains(value) || right_values.contains(value)
            }
            crate::JoinKind::LeftOuter
            | crate::JoinKind::LeftSemi
            | crate::JoinKind::LeftAnti
            | crate::JoinKind::NullAwareLeftAnti
            | crate::JoinKind::LeftMark => left_values.contains(value),
            crate::JoinKind::RightOuter
            | crate::JoinKind::RightSemi
            | crate::JoinKind::RightAnti => right_values.contains(value),
            crate::JoinKind::FullOuter => false,
        };
        let valid_mark = kind == crate::JoinKind::LeftMark
            && fragment.values().get(value).is_some_and(|definition| matches!(definition.origin, ValueOrigin::JoinMark { node: owner } if owner == node.id));
        if allowed_original || valid_mark {
            continue;
        }
        let valid_null_extension = declared.contains(value)
            && fragment.values().get(value).is_some_and(|definition| {
                matches!(
                    definition.origin,
                    ValueOrigin::NullExtended { node: owner, of }
                        if owner == node.id
                            && match kind {
                                crate::JoinKind::LeftOuter => right_values.contains(&of),
                                crate::JoinKind::RightOuter => left_values.contains(&of),
                                crate::JoinKind::FullOuter => {
                                    left_values.contains(&of) || right_values.contains(&of)
                                }
                                crate::JoinKind::Cross
                                | crate::JoinKind::Inner
                                | crate::JoinKind::LeftSemi
                                | crate::JoinKind::LeftAnti
                                | crate::JoinKind::NullAwareLeftAnti
                                | crate::JoinKind::LeftMark
                                | crate::JoinKind::RightSemi
                                | crate::JoinKind::RightAnti => false,
                            }
                )
            });
        if !valid_null_extension {
            errors.push(ValidationError::new(
                path,
                format!(
                    "join output value {} is not valid for its join kind",
                    value.get()
                ),
            ));
        }
    }
}

pub(crate) fn value_origin_allowed(
    node: &PhysicalNode,
    definition: &ValueDef,
    ordinal: usize,
    input_values: &VisibleInputIndex,
    aggregate_call_ids: &BTreeSet<crate::AggregateCallId>,
    repeat_grouping_values: &BTreeSet<(ValueId, ValueId)>,
) -> bool {
    match (&node.kind, &definition.origin) {
        (
            NodeKind::HashJoin {
                kind: crate::JoinKind::LeftMark,
                ..
            }
            | NodeKind::NestLoopJoin {
                kind: crate::JoinKind::LeftMark,
                ..
            },
            ValueOrigin::JoinMark { node: owner },
        ) => *owner == node.id,

        (NodeKind::Scan { .. }, ValueOrigin::ProviderField { scan_node, .. }) => {
            *scan_node == node.id
        }
        (
            NodeKind::Scan { .. } | NodeKind::Project { .. },
            ValueOrigin::Expr { node: owner, .. },
        ) => *owner == node.id,
        (
            NodeKind::Aggregate { .. }
            | NodeKind::TopN {
                reduction: crate::TopNReduction::GroupedStates { .. },
                ..
            },
            ValueOrigin::AggregateState { call, .. } | ValueOrigin::AggregateResult { call },
        ) => aggregate_call_ids.contains(call),
        (
            NodeKind::HashJoin { .. } | NodeKind::NestLoopJoin { .. },
            ValueOrigin::NullExtended { node: owner, of },
        ) => *owner == node.id && input_values.contains(of),
        (
            NodeKind::ExchangeSource {
                edge: node_edge, ..
            },
            ValueOrigin::ExchangeImport { edge, .. } | ValueOrigin::CteImport { edge, .. },
        ) => node_edge == edge,
        (
            NodeKind::TableWriter { .. } | NodeKind::TableFinish(_),
            ValueOrigin::WriterDerived { writer_node, kind },
        ) => *writer_node == node.id && *kind != crate::WriterDerivedKind::ProjectedInput,
        (NodeKind::Repeat { .. }, ValueOrigin::NullExtended { node: owner, of }) => {
            *owner == node.id && repeat_grouping_values.contains(&(*of, definition.id))
        }
        (
            NodeKind::SetOp { .. },
            ValueOrigin::NodeOutput {
                node: owner,
                output_ordinal,
            },
        ) => {
            *owner == node.id
                && usize::try_from(*output_ordinal)
                    .ok()
                    .and_then(|ordinal| node.output.columns.get(ordinal))
                    == Some(&definition.id)
        }
        (
            NodeKind::Window(_)
            | NodeKind::Values { .. }
            | NodeKind::SystemRelation { .. }
            | NodeKind::Repeat { .. }
            | NodeKind::Unpivot { .. }
            | NodeKind::GenerateSeries { .. }
            | NodeKind::TableFunction { .. }
            | NodeKind::ChangeEventExpand { .. }
            | NodeKind::PositionShard(_)
            | NodeKind::ContentApply(_)
            | NodeKind::PersistentGroupingHash { .. }
            | NodeKind::WriteLayoutKey { .. },
            ValueOrigin::NodeOutput {
                node: owner,
                output_ordinal,
            },
        ) => *owner == node.id && usize::try_from(*output_ordinal).ok() == Some(ordinal),
        _ => false,
    }
}

pub(crate) fn validate_node_arity(node: &PhysicalNode, path: &str, errors: &mut ValidationContext) {
    let valid = match &node.kind {
        NodeKind::Scan { .. }
        | NodeKind::Values { .. }
        | NodeKind::SystemRelation { .. }
        | NodeKind::GenerateSeries { .. }
        | NodeKind::ExchangeSource { .. } => node.inputs.is_empty(),
        NodeKind::HashJoin { .. } | NodeKind::NestLoopJoin { .. } | NodeKind::ContentApply(_) => {
            node.inputs.len() == 2
        }
        NodeKind::SetOp { .. } => node.inputs.len() >= 2,
        NodeKind::PositionShard(spec) => {
            !spec.inputs.is_empty() && node.inputs.len() == spec.inputs.len()
        }
        NodeKind::TableFinish(spec) => {
            let logical = matches!(spec.count_mode, crate::FinishCountMode::LogicalChanges);
            node.inputs.len() == 1 + spec.inputs.summaries.iter().count()
                && usize::try_from(spec.inputs.writer_results).is_ok_and(|i| i < node.inputs.len())
                && (spec.inputs.summaries.write_counts.is_none()
                    || spec.inputs.summaries.write_counts
                        != spec.inputs.summaries.delete_verification)
                && logical == spec.inputs.summaries.write_counts.is_some()
                && crate::SummaryKind::ALL.into_iter().all(|kind| {
                    let input = spec.inputs.summaries.get(kind);
                    let columns = spec.summaries.get(kind);
                    input.is_some() == columns.is_some()
                        && columns.is_none_or(|columns| columns.kind() == kind)
                        && input.is_none_or(|input| {
                            *input != spec.inputs.writer_results
                                && usize::try_from(*input).is_ok_and(|i| i < node.inputs.len())
                        })
                })
        }
        NodeKind::TableFunction { .. } => node.inputs.len() <= 1,
        _ => node.inputs.len() == 1,
    };
    if !valid {
        errors.push(ValidationError::new(path, "node has invalid input arity"));
    }
}

fn validate_node_semantics<S: FragmentStructureScratch>(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    path: &str,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    match &node.kind {
        NodeKind::Scan {
            relation,
            provider_outputs,
            residuals,
            ..
        } => {
            validate_relation(fragment, node, relation, path, errors);
            if provider_outputs.len() != relation.schema().len() {
                errors.push(ValidationError::new(
                    path,
                    "provider output mapping does not cover the exact relation schema",
                ));
            }
            for ((column, value), field) in provider_outputs.iter().zip(relation.schema()) {
                if column != &field.column {
                    errors.push(ValidationError::new(
                        path,
                        "provider output column differs from the relation schema ordinal",
                    ));
                }
                match fragment.values().get(value) {
                    Some(definition)
                        if definition.ty == field.ty
                            && matches!(
                                &definition.origin,
                                ValueOrigin::ProviderField { scan_node, field: origin }
                                    if *scan_node == node.id && origin == column
                            ) => {}
                    Some(_) => errors.push(ValidationError::new(
                        path,
                        "provider output value has inconsistent type or origin",
                    )),
                    None => require_value(fragment, *value, path, errors),
                }
            }
            for residual in residuals {
                require_boolean_expression(fragment, node, *residual, path, errors);
            }
            validate_scan_predicate_contract(fragment, node.id, relation, residuals, path, errors);
        }
        NodeKind::Filter { predicates } => {
            if predicates.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "filter requires at least one predicate",
                ));
            }
            for predicate in predicates {
                require_boolean_expression(fragment, node, *predicate, path, errors);
            }
            require_passthrough_output(fragment, node, path, errors);
        }
        NodeKind::Project { expressions } => {
            let input = node.inputs.first().and_then(|id| fragment.nodes().get(id));
            let input_values = input.and_then(|input| indexes.output(input.id));
            for (expression, value) in expressions {
                match (
                    fragment.root_expression(node.id, *expression),
                    fragment.values().get(value),
                ) {
                    (Some(expression_node), Some(value_def))
                        if expression_node.ty == value_def.ty
                            && (matches!(
                                value_def.origin,
                                ValueOrigin::Expr { node: owner, root: source }
                                    if owner == node.id
                                        && fragment.root_expression(owner, source)
                                            .is_some_and(|canonical| canonical.id == expression_node.id)
                            ) || expression_node.kind.input_value().is_some_and(
                                |source| {
                                    source == *value
                                        && input_values
                                            .as_ref()
                                            .is_some_and(|input| input.contains(&source))
                                },
                            )) => {}
                    (Some(_), Some(_)) => errors.push(ValidationError::new(
                        path,
                        "project output has inconsistent expression, type or owner",
                    )),
                    _ => {}
                }
            }
        }
        NodeKind::Aggregate {
            group_by,
            calls,
            grouping,
        } => {
            validate_aggregate_contract(fragment, node, group_by, calls, *grouping, path, errors);
        }
        NodeKind::HashJoin {
            kind,
            condition,
            build_side,
            distribution,
            null_extended,
            ..
        } => {
            if *kind == crate::JoinKind::LeftMark {
                let supported = *build_side == crate::JoinSide::Right
                    && matches!(
                        distribution,
                        crate::JoinDistribution::Singleton
                            | crate::JoinDistribution::BroadcastBuild
                    )
                    && matches!(condition, crate::HashJoinCondition::NullAwareEqual { value_equal_keys, scope_keys, eligibility } if value_equal_keys.len() == 1 && scope_keys.is_empty() && eligibility.is_none())
                    && condition.keys().iter().all(|key| {
                        !key.null_safe
                            && [key.left, key.right].iter().all(|id| {
                                fragment
                                    .root_expression(node.id, *id)
                                    .is_some_and(|expression| {
                                        key.match_relation.supports_hash_mark(&expression.ty)
                                    })
                            })
                    });
                if !supported {
                    errors.push(ValidationError::new(path, "left mark hash join requires one supported null-aware key, a right build and singleton or broadcast placement"));
                }
            }
            let keys = condition.keys();
            let residual = condition.residual();
            if matches!(
                kind,
                crate::JoinKind::NullAwareLeftAnti | crate::JoinKind::LeftMark
            ) != condition.is_null_aware()
            {
                errors.push(ValidationError::new(
                    path,
                    "hash join kind and condition variant disagree",
                ));
            }
            if *kind == crate::JoinKind::Cross {
                errors.push(ValidationError::new(
                    path,
                    "cross join cannot use the hash-join node contract",
                ));
            }
            let broadcast_build_is_safe = match kind {
                crate::JoinKind::Inner => true,
                crate::JoinKind::LeftOuter
                | crate::JoinKind::LeftSemi
                | crate::JoinKind::LeftAnti
                | crate::JoinKind::NullAwareLeftAnti
                | crate::JoinKind::LeftMark => *build_side == crate::JoinSide::Right,
                crate::JoinKind::RightOuter
                | crate::JoinKind::RightSemi
                | crate::JoinKind::RightAnti => *build_side == crate::JoinSide::Left,
                crate::JoinKind::FullOuter | crate::JoinKind::Cross => false,
            };
            if *distribution == crate::JoinDistribution::BroadcastBuild && !broadcast_build_is_safe
            {
                errors.push(ValidationError::new(
                    path,
                    "broadcast-build join cannot publish build-side rows from replicated workers",
                ));
            }
            if keys.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "hash join must have at least one key",
                ));
            }
            if condition.is_null_aware()
                && keys
                    .iter()
                    .any(|key| !key.match_relation.supports_null_aware())
            {
                errors.push(ValidationError::new(
                    path,
                    "NULL-aware membership value keys require a supported match relation",
                ));
            }
            let mut json_key_positions = [BTreeSet::new(), BTreeSet::new()];
            for key in keys
                .iter()
                .chain(condition.scope_keys().into_iter().flatten())
            {
                if let (Some(left), Some(right)) = (
                    fragment.root_expression(node.id, key.left),
                    fragment.root_expression(node.id, key.right),
                ) {
                    if !super::value_bindings_match_ignoring_root_nullability(&left.ty, &right.ty) {
                        errors.push(ValidationError::new(
                            path,
                            "hash join key pair does not have one exact execution data type",
                        ));
                    }
                    if !key.match_relation.supports_typed(&left.ty, key.null_safe) {
                        errors.push(ValidationError::new(
                            path,
                            "hash join key match relation does not admit its frozen type or NULL mode",
                        ));
                    }
                    if key.match_relation == novarocks_type_contract::JoinKeyMatch::JsonCanonical
                        && (condition.is_null_aware()
                            || [left, right].into_iter().zip(&mut json_key_positions).any(
                                |(root, positions)| {
                                    root.kind.input_value().is_none_or(|value| {
                                        !positions.insert(value)
                                            || crate::json_join_key_source(fragment, value).is_none()
                                            || node.output.columns.contains(&value)
                                            || null_extended.iter().any(|extended| {
                                                matches!(fragment.values().get(extended).map(|value| &value.origin),
                                                    Some(ValueOrigin::NullExtended { of, .. }) if *of == value)
                                            })
                                    })
                                },
                            ))
                    {
                        errors.push(ValidationError::new(
                            path,
                            "ordinary JSON hash matching requires two private prepared key positions",
                        ));
                    }
                }
            }
            if let Some(residual) = residual {
                require_boolean_expression(fragment, node, *residual, path, errors);
            }
            // Each key's exact side is checked by its unit root's Port scope.
            validate_null_extended(fragment, node.id, null_extended, path, errors);
            if node.required_inputs.len() == 2 {
                let left_keys = keys
                    .iter()
                    .map(|key| crate::join_key_source_value(fragment, node.id, key.left))
                    .collect::<Option<Vec<_>>>();
                let right_keys = keys
                    .iter()
                    .map(|key| crate::join_key_source_value(fragment, node.id, key.right))
                    .collect::<Option<Vec<_>>>();
                let has_variant_key = keys.iter().any(|key| {
                    key.match_relation == novarocks_type_contract::JoinKeyMatch::VariantV1
                });
                let compatible = match (
                    distribution,
                    &node.required_inputs[0],
                    &node.required_inputs[1],
                ) {
                    (
                        crate::JoinDistribution::Partitioned,
                        crate::PhysicalProperties {
                            distribution:
                                Distribution::Hash {
                                    keys: left,
                                    scheme: left_scheme,
                                },
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ..
                        },
                        crate::PhysicalProperties {
                            distribution:
                                Distribution::Hash {
                                    keys: right,
                                    scheme: right_scheme,
                                },
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ..
                        },
                    ) => {
                        let algorithm = left_scheme.definition.algorithm;
                        let signed = if has_variant_key {
                            algorithm
                                == novarocks_type_contract::PartitionHashAlgorithm::NativeVariantV1
                        } else {
                            !algorithm.is_variant()
                        };
                        signed
                            && left_scheme == right_scheme
                            && left_keys.as_deref() == Some(left.as_ref())
                            && right_keys.as_deref() == Some(right.as_ref())
                    }
                    (
                        crate::JoinDistribution::Colocated,
                        crate::PhysicalProperties {
                            distribution:
                                Distribution::BucketShuffle {
                                    keys: left,
                                    scheme: left_scheme,
                                },
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ..
                        },
                        crate::PhysicalProperties {
                            distribution:
                                Distribution::BucketShuffle {
                                    keys: right,
                                    scheme: right_scheme,
                                },
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ..
                        },
                    ) => {
                        !has_variant_key
                            && left_scheme == right_scheme
                            && left_keys.as_deref() == Some(left.as_ref())
                            && right_keys.as_deref() == Some(right.as_ref())
                    }
                    (crate::JoinDistribution::BroadcastBuild, left, right) => match build_side {
                        crate::JoinSide::Left => {
                            left.distribution == Distribution::Broadcast
                                && left.row_multiplicity == RowMultiplicity::Replicated
                                && right.row_multiplicity == RowMultiplicity::SingleCopy
                        }
                        crate::JoinSide::Right => {
                            right.distribution == Distribution::Broadcast
                                && right.row_multiplicity == RowMultiplicity::Replicated
                                && left.row_multiplicity == RowMultiplicity::SingleCopy
                        }
                    },
                    (
                        crate::JoinDistribution::Singleton,
                        crate::PhysicalProperties {
                            distribution: Distribution::Singleton,
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ..
                        },
                        crate::PhysicalProperties {
                            distribution: Distribution::Singleton,
                            row_multiplicity: RowMultiplicity::SingleCopy,
                            ..
                        },
                    ) => true,
                    _ => false,
                };
                if !compatible {
                    errors.push(ValidationError::new(
                        path,
                        "hash join lacks the exact partition-space proof required by its distribution mode",
                    ));
                }
            }
        }
        NodeKind::NestLoopJoin {
            kind,
            distribution,
            predicate,
            null_extended,
        } => {
            if matches!(
                kind,
                crate::JoinKind::NullAwareLeftAnti | crate::JoinKind::LeftMark
            ) && predicate.is_none()
            {
                errors.push(ValidationError::new(
                    path,
                    "null-aware or mark nested-loop join requires its complete predicate",
                ));
            }
            if *kind == crate::JoinKind::Cross && (predicate.is_some() || !null_extended.is_empty())
            {
                errors.push(ValidationError::new(
                    path,
                    "cross join cannot carry a predicate or NULL-extension outputs",
                ));
            }
            if let Some(predicate) = predicate {
                require_boolean_expression(fragment, node, *predicate, path, errors);
            }
            validate_null_extended(fragment, node.id, null_extended, path, errors);
            if nest_loop_join_placement_distribution(fragment, node, *kind, *distribution).is_none()
            {
                errors.push(ValidationError::new(
                    path,
                    "nested-loop join lacks a complete singleton or right-broadcast placement proof",
                ));
            }
        }
        NodeKind::Limit {
            limit: None,
            offset: 0,
        } => errors.push(ValidationError::new(
            path,
            "limit node has neither a limit nor an offset",
        )),
        NodeKind::Sort { order_by, mode } => {
            require_passthrough_output(fragment, node, path, errors);
            validate_ordering_expressions(
                fragment, node, indexes, order_by, path, errors, scratch,
            )?;
            // A sort orders by its partition keys and then within them, so it
            // has keys as long as one of the two does: a window with
            // `PARTITION BY` and no `ORDER BY` still needs its partitions
            // grouped.
            let partition_keys = match mode {
                crate::SortMode::Global => 0,
                crate::SortMode::Analytic { partition_by }
                | crate::SortMode::PartitionTopN { partition_by, .. } => partition_by.len(),
            };
            if order_by.is_empty() && partition_keys == 0 {
                errors.push(ValidationError::new(path, "sort order is empty"));
            }
            match mode {
                crate::SortMode::Global => {}
                crate::SortMode::Analytic { partition_by } => {
                    validate_partition_ordering(
                        fragment,
                        node,
                        indexes,
                        partition_by,
                        path,
                        errors,
                        scratch,
                    )?;
                }
                crate::SortMode::PartitionTopN {
                    partition_by,
                    limit,
                    ..
                } => {
                    validate_partition_ordering(
                        fragment,
                        node,
                        indexes,
                        partition_by,
                        path,
                        errors,
                        scratch,
                    )?;
                    if *limit == 0 {
                        errors.push(ValidationError::new(
                            path,
                            "partition TopN sort requires a non-zero limit",
                        ));
                    }
                }
            }
        }
        NodeKind::TopN {
            order_by,
            limit,
            offset,
            phase,
            reduction,
        } => {
            match reduction {
                crate::TopNReduction::Rows => {
                    require_passthrough_output(fragment, node, path, errors)
                }
                crate::TopNReduction::GroupedStates {
                    group_by,
                    calls,
                    comparator,
                } => {
                    validate_aggregate_contract(
                        fragment,
                        node,
                        group_by,
                        calls,
                        crate::AggregateGrouping::Partial,
                        path,
                        errors,
                    );
                    validate_grouped_topn(
                        fragment,
                        node,
                        order_by,
                        *offset,
                        *phase,
                        group_by,
                        calls,
                        *comparator,
                        path,
                        errors,
                    );
                }
            }
            validate_ordering_expressions(
                fragment, node, indexes, order_by, path, errors, scratch,
            )?;
            if order_by.is_empty() {
                errors.push(ValidationError::new(path, "TopN order is empty"));
            }
            if limit.checked_add(*offset).is_none() {
                errors.push(ValidationError::new(
                    path,
                    "TopN limit and offset overflow the row-count domain",
                ));
            }
            if matches!(phase, crate::TopNPhase::Partial { .. }) && *offset != 0 {
                errors.push(ValidationError::new(
                    path,
                    "partial TopN cannot apply an offset before global completion",
                ));
            }
        }
        NodeKind::Limit { .. } => {
            require_passthrough_output(fragment, node, path, errors);
            let singleton = node
                .required_inputs
                .first()
                .is_some_and(|required| required.distribution == Distribution::Singleton)
                && node
                    .inputs
                    .first()
                    .and_then(|input| fragment.nodes().get(input))
                    .is_some_and(|input| {
                        input.output_properties.distribution == Distribution::Singleton
                    });
            if !singleton {
                errors.push(ValidationError::new(
                    path,
                    "global limit requires a singleton input",
                ));
            }
        }
        NodeKind::SetOp {
            kind,
            input_mappings,
        } => {
            if *kind != crate::SetOperationKind::UnionAll {
                for (ordinal, output) in node.output.columns.iter().enumerate() {
                    if fragment
                        .values()
                        .get(output)
                        .is_some_and(|value| value.ty.value_type().contains_json_leaf())
                    {
                        errors.push(ValidationError::new(
                            path,
                            format!(
                                "{kind:?} output column {} has an unsupported JSON key type",
                                ordinal + 1
                            ),
                        ));
                    }
                }
            }
            if input_mappings.len() != node.inputs.len()
                || input_mappings
                    .iter()
                    .any(|mapping| mapping.len() != node.output.columns.len())
            {
                errors.push(ValidationError::new(
                    path,
                    "set operation mappings must match every input and output ordinal",
                ));
            }
            for (input_ordinal, mapping) in input_mappings.iter().enumerate() {
                let Some(input_values) = node
                    .inputs
                    .get(input_ordinal)
                    .and_then(|input| indexes.output(*input))
                else {
                    continue;
                };
                for (output_ordinal, input_value) in mapping.iter().enumerate() {
                    if !input_values.contains(input_value) {
                        errors.push(ValidationError::new(
                            path,
                            "set operation mapping references a value outside its input port",
                        ));
                    }
                    if let Some(output_value) = node.output.columns.get(output_ordinal)
                        && let (Some(input_value), Some(output_value)) = (
                            fragment.values().get(input_value),
                            fragment.values().get(output_value),
                        )
                        && (!super::value_bindings_match_ignoring_root_nullability(
                            &input_value.ty,
                            &output_value.ty,
                        ) || (input_value.ty.nullable() && !output_value.ty.nullable()))
                    {
                        // A set operation's column admits null when any branch
                        // it reads does, so a branch that never writes null
                        // still belongs in it; one that admits null the column
                        // does not is the mismatch.
                        errors.push(ValidationError::new(
                            path,
                            "set operation input type differs from its output ordinal",
                        ));
                    }
                }
            }
            if *kind != crate::SetOperationKind::UnionAll
                && set_operation_output_distribution(fragment, node, *kind).is_none()
            {
                errors.push(ValidationError::new(
                    path,
                    "INTERSECT and EXCEPT require singleton inputs or one exact shared partition space over every comparison ordinal",
                ));
            }
        }
        NodeKind::SystemRelation {
            output_fields,
            data,
        } => {
            if output_fields.len() != node.output.columns.len() {
                errors.push(ValidationError::new(
                    path,
                    "system relation output width differs",
                ));
            }
            for (field, value) in output_fields.iter().zip(node.output.columns.iter()) {
                if let Some(value) = fragment.values().get(value)
                    && (value.ty.data_type() != field.data_type()
                        || value.ty.nullable() != field.is_nullable())
                {
                    errors.push(ValidationError::new(
                        path,
                        "system relation field differs from its complete output type",
                    ));
                }
            }
            if let Err(message) = data.validate_schema(output_fields) {
                errors.push(ValidationError::new(path, message));
            }
        }
        NodeKind::Values { rows } => {
            for row in rows {
                scratch.step()?;
                if row.len() != node.output.columns.len() {
                    errors.push(ValidationError::new(
                        path,
                        "VALUES row width differs from output width",
                    ));
                    break;
                }
            }
            if node.output.columns.is_empty() {
                return Ok(());
            }
            for row in rows {
                scratch.step()?;
                for (ordinal, expression) in row.iter().enumerate() {
                    scratch.step()?;
                    if let Some(output) = node.output.columns.get(ordinal)
                        && let (Some(expression), Some(output)) = (
                            fragment.root_expression(node.id, *expression),
                            fragment.values().get(output),
                        )
                        && expression.ty != output.ty
                    {
                        errors.push(ValidationError::new(
                            path,
                            "VALUES expression type differs from its output ordinal",
                        ));
                    }
                }
            }
        }
        NodeKind::ExchangeSource { edge, imports } => {
            for (source, destination) in imports {
                match fragment.values().get(destination) {
                    Some(value)
                        if matches!(
                            value.origin,
                            ValueOrigin::ExchangeImport {
                                edge: value_edge,
                                source_value
                            } if value_edge == *edge && source_value == *source
                        ) || matches!(
                            value.origin,
                            ValueOrigin::CteImport {
                                edge: value_edge,
                                producer_value,
                                ..
                            } if value_edge == *edge && producer_value == *source
                        ) => {}
                    Some(_) => errors.push(ValidationError::new(
                        path,
                        "exchange import mapping differs from destination value origin",
                    )),
                    None => require_value(fragment, *destination, path, errors),
                }
            }
            if !imports
                .iter()
                .map(|(_, destination)| destination)
                .eq(node.output.columns.iter())
            {
                errors.push(ValidationError::new(
                    path,
                    "exchange output occurrences differ from its exact import sequence",
                ));
            }
        }
        NodeKind::TableWriter { target } => {
            let child = node
                .inputs
                .first()
                .and_then(|child| fragment.nodes().get(child));
            let child_output = child
                .map(|child| child.output.columns.as_ref())
                .unwrap_or_default();
            let child_values = indexes
                .visible_input(node.id)
                .expect("every fragment node has one indexed visible-input port");
            if target.input.as_ref() != child_output {
                errors.push(ValidationError::new(
                    path,
                    "table writer input differs from its exact child output",
                ));
            }
            for value in &target.input {
                require_value(fragment, *value, path, errors);
            }
            validate_distribution(fragment, &target.required_distribution, "writer", errors);
            if target.required_distribution == Distribution::Broadcast
                || child.is_none_or(|child| {
                    child.output_properties.row_multiplicity != RowMultiplicity::SingleCopy
                })
                || node
                    .required_inputs
                    .first()
                    .is_none_or(|required| required.row_multiplicity != RowMultiplicity::SingleCopy)
            {
                errors.push(ValidationError::new(
                    path,
                    "table writer requires a non-replicated owned input distribution",
                ));
            }
            if node
                .required_inputs
                .first()
                .is_none_or(|required| required.distribution != target.required_distribution)
            {
                errors.push(ValidationError::new(
                    path,
                    "table writer has two different input distribution contracts",
                ));
            }
            validate_encoded_payload(
                None,
                &target.handle,
                &[ConnectorCodecCategory::WriteHandle],
                path,
                errors,
            );
            validate_writer_schema(
                fragment,
                &target.output_schema,
                WriterRelationContract::Multiplex,
                Some(node.id),
                path,
                errors,
            );
            let mut target_tokens = BTreeSet::new();
            let mut projected_values = BTreeSet::new();
            for field in &target.target_fields {
                if !projected_values.insert(field.projected) {
                    errors.push(ValidationError::new(
                        path,
                        "table writer fields repeat a projected value",
                    ));
                }
                if !fragment
                    .values()
                    .get(&field.projected)
                    .is_some_and(|value| {
                        value.ty == field.ty
                            && value.origin
                                == (ValueOrigin::WriterDerived {
                                    writer_node: node.id,
                                    kind: crate::WriterDerivedKind::ProjectedInput,
                                })
                    })
                {
                    errors.push(ValidationError::new(
                        path,
                        "table writer projected value differs from its exact owner or output type",
                    ));
                }
                if field.provider_name.is_empty() {
                    errors.push(ValidationError::new(
                        path,
                        "table writer target field has an empty provider name",
                    ));
                }
                if !target_tokens.insert(&field.token) {
                    errors.push(ValidationError::new(
                        path,
                        "table writer repeats a target field token",
                    ));
                }
                match fragment.values().get(&field.input) {
                    // A field states the type its target accepts, and the
                    // value it reads must have the same complete shape. NULL
                    // differences are row obligations of the constructing
                    // writer projection, before Provider I/O.
                    Some(value)
                        if !super::write_assignment_projection_matches(
                            &value.ty,
                            &field.ty,
                            field.storage_type.as_ref(),
                        ) =>
                    {
                        errors.push(ValidationError::new(
                            path,
                            format!(
                                "writer target field states {:?} but reads {:?}",
                                field.ty, value.ty
                            ),
                        ));
                    }
                    Some(_) => {}
                    None => require_value(fragment, field.input, path, errors),
                }
                if !child_values.contains(&field.input) {
                    errors.push(ValidationError::new(
                        path,
                        "table writer target field is absent from its exact child output",
                    ));
                }
            }
            validate_writer_aggregates(fragment, &target.partial_aggregates, path, errors);
            validate_writer_aggregate_ports(
                fragment,
                &target.partial_aggregates,
                node.id,
                &|value| projected_values.contains(value),
                path,
                errors,
            );
        }
        NodeKind::TableFinish(spec) => {
            if spec.expected_target_ordinals.is_empty()
                || spec
                    .expected_target_ordinals
                    .windows(2)
                    .any(|pair| pair[0] >= pair[1])
            {
                errors.push(ValidationError::new(
                    path,
                    "table finish target ordinals must be non-empty and strictly increasing",
                ));
            }
            if spec.expected_target_ordinals.len() > MAX_CONNECTOR_WRITE_TARGETS {
                errors.push(ValidationError::resource_limit(
                    path,
                    "table finish target count exceeds the connector contract bound",
                ));
            }
            validate_writer_schema(
                fragment,
                &spec.input_schema,
                WriterRelationContract::Multiplex,
                None,
                path,
                errors,
            );
            validate_writer_schema(
                fragment,
                &spec.output_schema,
                WriterRelationContract::RootResult,
                Some(node.id),
                path,
                errors,
            );
            validate_writer_aggregates(fragment, &spec.final_aggregates, path, errors);
            let child_output = node
                .inputs
                .get(spec.inputs.writer_results as usize)
                .and_then(|child| fragment.nodes().get(child))
                .map(|child| child.output.columns.as_ref())
                .unwrap_or_default();
            let finish_input_is_single_copy = node
                .inputs
                .get(spec.inputs.writer_results as usize)
                .and_then(|child| fragment.nodes().get(child))
                .is_some_and(|child| {
                    child.output_properties.distribution == Distribution::Singleton
                        && child.output_properties.row_multiplicity == RowMultiplicity::SingleCopy
                })
                && node
                    .required_inputs
                    .get(spec.inputs.writer_results as usize)
                    .is_some_and(|required| {
                        required.distribution == Distribution::Singleton
                            && required.row_multiplicity == RowMultiplicity::SingleCopy
                    });
            if !finish_input_is_single_copy {
                errors.push(ValidationError::new(
                    path,
                    "table finish requires singleton writer results with single-copy ownership",
                ));
            }
            let input_schema_values = spec
                .input_schema
                .fields
                .iter()
                .map(|field| field.value)
                .collect::<Vec<_>>();
            if input_schema_values.as_slice() != child_output {
                errors.push(ValidationError::new(
                    path,
                    "table finish input schema differs from its exact child output",
                ));
            }
            for (kind, input) in spec.inputs.summaries.iter() {
                let Some(columns) = spec.summaries.get(kind) else {
                    continue;
                };
                let summary = node
                    .inputs
                    .get(*input as usize)
                    .and_then(|id| fragment.nodes().get(id));
                if summary.is_none_or(|child| {
                    child.output.columns.as_ref() != columns.values()
                        || child.output_properties.distribution != Distribution::Singleton
                        || child.output_properties.row_multiplicity != RowMultiplicity::SingleCopy
                }) || node
                    .required_inputs
                    .get(*input as usize)
                    .is_none_or(|required| {
                        required.distribution != Distribution::Singleton
                            || required.row_multiplicity != RowMultiplicity::SingleCopy
                    })
                {
                    errors.push(ValidationError::new(
                        path,
                        format!("{kind} summary input differs from its declared exact port"),
                    ));
                }
                if columns.values().iter().collect::<BTreeSet<_>>().len() != columns.values().len()
                {
                    errors.push(ValidationError::new(
                        path,
                        "summary columns must be distinct",
                    ));
                }
                for (field, id) in columns.fields() {
                    if fragment
                        .values()
                        .get(&id)
                        .is_none_or(|value| !summary::field_type_matches(&value.ty, field))
                    {
                        errors.push(ValidationError::new(
                            path,
                            format!("{kind} summary requires its exact non-null field types"),
                        ));
                    }
                }
            }
            let child_values = node
                .inputs
                .get(spec.inputs.writer_results as usize)
                .and_then(|id| indexes.output_ports.get(id))
                .map(|port| VisibleInputIndex::One(std::sync::Arc::clone(port)))
                .unwrap_or(VisibleInputIndex::Empty);
            if spec
                .final_aggregates
                .iter()
                .any(|call| !child_values.contains(&call.input))
            {
                errors.push(ValidationError::new(
                    path,
                    "table finish aggregate input is absent from its exact child output",
                ));
            }
            validate_writer_aggregate_ports(
                fragment,
                &spec.final_aggregates,
                node.id,
                &|value| child_values.contains(value),
                path,
                errors,
            );
            if spec.final_aggregates.is_empty() != spec.grouped_unpivot.is_none() {
                errors.push(ValidationError::new(
                    path,
                    "table finish final aggregates and grouped Unpivot must be both absent or both present",
                ));
            }
            if let Some(unpivot) = &spec.grouped_unpivot {
                validate_writer_grouped_unpivot(fragment, node.id, spec, unpivot, path, errors);
            }
        }
        NodeKind::TableFunction {
            function,
            arguments,
            outputs,
            left_outer,
        } => {
            if function.result_types.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "table function has an empty relation result schema",
                ));
            }
            validate_function_arguments(
                fragment,
                node.id,
                &function.function_id,
                &function.argument_types,
                arguments,
                path,
                errors,
            );
            if *left_outer && node.inputs.len() != 1 {
                errors.push(ValidationError::new(
                    path,
                    "left-outer table function requires one outer input",
                ));
            }
            let input_values = indexes
                .visible_input(node.id)
                .expect("every fragment node has one indexed visible-input port");
            let mut seen_results = BTreeSet::new();
            for (output_ordinal, output) in outputs.iter().enumerate() {
                match *output {
                    crate::TableFunctionOutput::PassThrough(value) => {
                        if !input_values.contains(&value) {
                            errors.push(ValidationError::new(
                                path,
                                "table function pass-through value is absent from its outer input",
                            ));
                        }
                    }
                    crate::TableFunctionOutput::FunctionResult {
                        result_ordinal,
                        value,
                    } => {
                        let Ok(result_ordinal) = usize::try_from(result_ordinal) else {
                            errors.push(ValidationError::new(
                                path,
                                "table function result ordinal is outside the host range",
                            ));
                            continue;
                        };
                        if !seen_results.insert(result_ordinal) {
                            errors.push(ValidationError::new(
                                path,
                                "table function result ordinal is duplicated",
                            ));
                        }
                        let Some(expected) = function.result_types.get(result_ordinal) else {
                            errors.push(ValidationError::new(
                                path,
                                "table function result ordinal is outside its bound schema",
                            ));
                            continue;
                        };
                        if let Some(definition) = fragment.values().get(&value) {
                            let expected = expected
                                .with_nullable(expected.nullable() || *left_outer)
                                .expect(
                                    "nullable widening preserves a valid table-function result",
                                );
                            if definition.ty != expected {
                                errors.push(ValidationError::new(
                                    path,
                                    "table function result type differs from its bound schema",
                                ));
                            }
                            if !matches!(
                                definition.origin,
                                ValueOrigin::NodeOutput { node: owner, output_ordinal: origin_ordinal }
                                    if owner == node.id
                                        && usize::try_from(origin_ordinal).ok() == Some(output_ordinal)
                            ) {
                                errors.push(ValidationError::new(
                                    path,
                                    "table function result value is not owned by its output occurrence",
                                ));
                            }
                        }
                    }
                }
            }
            if seen_results.len() != function.result_types.len()
                || !(0..function.result_types.len()).all(|ordinal| seen_results.contains(&ordinal))
            {
                errors.push(ValidationError::new(
                    path,
                    "table function outputs do not cover its bound relation result schema exactly",
                ));
            }
            if outputs.len() != node.output.columns.len() {
                errors.push(ValidationError::new(
                    path,
                    "table function output mapping differs from its output port",
                ));
            } else {
                for (mapped, value) in outputs.iter().zip(&node.output.columns) {
                    if mapped.value() != *value {
                        errors.push(ValidationError::new(
                            path,
                            "table function output mapping differs from its output port",
                        ));
                    }
                }
            }
            for value in &node.output.columns {
                if fragment.values().get(value).is_none() {
                    errors.push(ValidationError::new(
                        path,
                        "table function output value is not defined",
                    ));
                }
            }
        }
        NodeKind::AssertOneRow(spec) => {
            require_passthrough_output(fragment, node, path, errors);
            match spec {
                crate::RowCountAssertionSpec::Global { subject, .. } => {
                    if subject.is_empty() {
                        errors.push(ValidationError::new(
                            path,
                            "global row-count assertion subject is empty",
                        ));
                    }
                }
                crate::RowCountAssertionSpec::PerKeyAtMostOne {
                    keys,
                    labels,
                    message,
                    applicability,
                    declared_violation,
                } => {
                    if declared_violation.is_some_and(|reason| {
                        !novarocks_failure_contract::sql_reason::is_row_match_violation(reason)
                    }) {
                        errors.push(ValidationError::new(
                            path,
                            "keyed assertion declared violation is not registered",
                        ));
                    }
                    if keys.is_empty() || keys.len() != labels.len() {
                        errors.push(ValidationError::new(
                            path,
                            "keyed row-count assertion requires matching non-empty keys and labels",
                        ));
                    }
                    if labels.iter().any(|label| label.is_empty()) || message.is_empty() {
                        errors.push(ValidationError::new(
                            path,
                            "keyed row-count assertion labels and message must be non-empty",
                        ));
                    }
                    let input_values = indexes
                        .visible_input(node.id)
                        .expect("every fragment node has one indexed visible-input port");
                    if let crate::AssertionApplicability::WhenTrue(value) = applicability {
                        require_value(fragment, *value, path, errors);
                        if !input_values.contains(value)
                            || fragment
                                .values()
                                .get(value)
                                .is_none_or(|value| *value.ty.data_type() != DataType::Boolean)
                        {
                            errors.push(ValidationError::new(path, "keyed assertion applicability must be a Boolean from its exact child port"));
                        }
                    }
                    for value in keys {
                        require_value(fragment, *value, path, errors);
                        if !input_values.contains(value) {
                            errors.push(ValidationError::new(
                                path,
                                "keyed row-count assertion key is absent from its exact child port",
                            ));
                        }
                    }
                }
            }
        }
        NodeKind::Window(spec) => {
            if !spec.partition_by.is_empty() {
                validate_partition_ordering(
                    fragment,
                    node,
                    indexes,
                    &spec.partition_by,
                    path,
                    errors,
                    scratch,
                )?;
            }
            validate_ordering_expressions(
                fragment,
                node,
                indexes,
                &spec.order_by,
                path,
                errors,
                scratch,
            )?;
            if spec.calls.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "window node has no function calls",
                ));
            }
            for item in &spec.calls {
                validate_window_call(fragment, node, spec, item, path, errors);
            }
        }

        NodeKind::Repeat {
            rollup_keys,
            grouping_sets,
            grouping_values,
            grouping_outputs,
        } => {
            let input = node.inputs.first().and_then(|id| fragment.nodes().get(id));
            let input_values = indexes
                .visible_input(node.id)
                .expect("every fragment node has one indexed visible-input port");
            for value in rollup_keys
                .iter()
                .chain(grouping_sets.iter().flatten())
                .chain(
                    grouping_outputs
                        .iter()
                        .flat_map(|output| output.arguments.iter()),
                )
            {
                if input.is_some() && !input_values.contains(value) {
                    errors.push(ValidationError::new(
                        path,
                        "repeat grouping value is absent from its input port",
                    ));
                }
            }
            // The keys are the domain every set is read against, so each one
            // stands exactly once and no set names a key outside it.
            let keys = rollup_keys.iter().copied().collect::<BTreeSet<_>>();
            if keys.len() != rollup_keys.len()
                || grouping_sets
                    .iter()
                    .flatten()
                    .any(|value| !keys.contains(value))
            {
                errors.push(ValidationError::new(
                    path,
                    "repeat grouping set names a key outside the rollup keys",
                ));
            }
            let nullable_inputs = keys
                .iter()
                .copied()
                .filter(|value| {
                    grouping_sets
                        .iter()
                        .any(|grouping_set| !grouping_set.contains(value))
                })
                .collect::<BTreeSet<_>>();
            let mappings = grouping_values
                .iter()
                .map(|(input, output)| (*input, *output))
                .collect::<BTreeMap<_, _>>();
            if mappings.len() != grouping_values.len()
                || mappings.keys().copied().collect::<BTreeSet<_>>() != nullable_inputs
            {
                errors.push(ValidationError::new(
                    path,
                    "repeat nullable grouping mappings do not cover the exact nullable inputs",
                ));
            }
            for (input, output) in grouping_values {
                match fragment.values().get(output) {
                    Some(definition)
                        if matches!(
                            definition.origin,
                            ValueOrigin::NullExtended { node: owner, of }
                                if owner == node.id && of == *input
                        ) => {}
                    Some(_) => errors.push(ValidationError::new(
                        path,
                        "repeat grouping output is not the declared NULL extension",
                    )),
                    None => require_value(fragment, *output, path, errors),
                }
            }
        }
        NodeKind::GenerateSeries { start, stop, step } => {
            if node.output.columns.len() != 1 {
                errors.push(ValidationError::new(
                    path,
                    "generate-series requires exactly one output value",
                ));
            }
            let output_type = node
                .output
                .columns
                .first()
                .and_then(|value| fragment.values().get(value))
                .map(|value| &value.ty);
            for argument in [Some(*start), Some(*stop), *step].into_iter().flatten() {
                if let (Some(output_type), Some(argument)) =
                    (output_type, fragment.root_expression(node.id, argument))
                    && &argument.ty != output_type
                {
                    errors.push(ValidationError::new(
                        path,
                        "generate-series argument type differs from its output",
                    ));
                }
            }
        }
        NodeKind::WriteLayoutKey {
            key_inputs,
            output_key,
        } => {
            let child = node.inputs.first().and_then(|id| fragment.nodes().get(id));
            let visible = indexes
                .visible_input(node.id)
                .expect("node input is indexed");
            let output_valid = child.is_some_and(|child| {
                node.output.columns.iter().eq(child
                    .output
                    .columns
                    .iter()
                    .chain(std::iter::once(output_key)))
                    && !child.output.columns.contains(output_key)
            }) && fragment
                .values()
                .get(output_key)
                .is_some_and(|value| value.ty == crate::ValueType::new(DataType::Int64, false));
            let inputs_valid =
                !key_inputs.is_empty() && key_inputs.iter().all(|key| visible.contains(key));
            if fragment.root() != node.id
                || !matches!(
                    fragment.sink(),
                    crate::FragmentSink::Stream { .. } | crate::FragmentSink::Router { .. }
                )
                || !output_valid
                || !inputs_valid
            {
                errors.push(ValidationError::new(
                    path,
                    "write layout key must append one non-null BIGINT at the sending fragment root",
                ));
            }
        }
        NodeKind::ContentApply(spec) => {
            super::content_apply::validate_content_apply(
                fragment, node, spec, indexes, path, errors,
            );
        }
        NodeKind::PersistentGroupingHash {
            key_inputs,
            output_key,
            algorithm,
        } => {
            use novarocks_type_contract::PartitionHashAlgorithm;
            let input = node.inputs.first().and_then(|id| fragment.nodes().get(id));
            let keys = key_inputs.iter().map(|key| fragment.values().get(key));
            let valid = input.is_some_and(|input| {
                let values = input.data_output_columns();
                let output = node.data_output_columns();
                output.starts_with(values)
                    && output.get(values.len()..) == Some(std::slice::from_ref(output_key))
                    && !values.contains(output_key)
                    && key_inputs.iter().all(|key| values.contains(key))
            }) && keys.clone().all(|definition| {
                definition.is_some_and(|definition| algorithm.supports_partition_value_type(&definition.ty))
            }) && *algorithm == PartitionHashAlgorithm::for_grouping_keys(
                keys.flatten().map(|definition| definition.ty.data_type())
            ) && fragment.values().get(output_key).is_some_and(|definition| {
                definition.ty == crate::ValueType::new(DataType::Int64, false)
                    && matches!(definition.origin, ValueOrigin::NodeOutput { node: owner, .. } if owner == node.id)
            });
            if !valid {
                errors.push(ValidationError::new(path, "persistent grouping hash must append one non-null BIGINT with its exact ordinary hash contract"));
            }
        }
        NodeKind::PositionShard(spec) => {
            let output = spec.output;
            let required = |id, data_type| {
                fragment
                    .values()
                    .get(&id)
                    .is_some_and(|value| *value.ty.data_type() == data_type && !value.ty.nullable())
            };
            let partition_type = fragment
                .values()
                .get(&output.partition)
                .map(|value| &value.ty);
            let partition_is_row = partition_type
                .is_some_and(|ty| ty.nullable() && matches!(ty.data_type(), DataType::Struct(_)));
            let output_columns = output.columns();
            let unique_outputs = output_columns.into_iter().collect::<BTreeSet<_>>().len();
            if fragment.root() != node.id
                || !matches!(fragment.sink(), crate::FragmentSink::Stream { .. })
                || spec.group.to_bytes() == [0; 32]
                || node.output.columns.as_ref() != output_columns
                || unique_outputs != output_columns.len()
                || !required(output.file, DataType::Utf8)
                || !required(output.spec_id, DataType::Int32)
                || !partition_is_row
                || !required(output.driver_ordinal, DataType::Int64)
                || !required(output.high32, DataType::Int32)
                || !required(output.container_key, DataType::Int32)
                || !required(output.index, DataType::Int64)
                || !required(output.count, DataType::Int64)
                || !required(output.bitmap, DataType::Binary)
            {
                errors.push(ValidationError::new(
                    path,
                    "position shard output does not match its declared group and layout",
                ));
            }
            let mut routes = BTreeSet::new();
            // The producer may emit a nullable envelope for other effects.
            // PositionShard checks the required values on selected rows.
            let raw_type = |id, expected| {
                fragment
                    .values()
                    .get(&id)
                    .is_some_and(|value| value.ty.data_type() == &expected)
            };
            for (input, &child) in spec.inputs.iter().zip(node.inputs.iter()) {
                let columns = input.columns();
                let exact_input = fragment
                    .nodes()
                    .get(&child)
                    .is_some_and(|node| node.output.columns.as_ref() == columns);
                if input.route.to_bytes() == [0; 32]
                    || !routes.insert(input.route)
                    || !exact_input
                    || columns.into_iter().collect::<BTreeSet<_>>().len() != columns.len()
                    || !raw_type(input.file, DataType::Utf8)
                    || !raw_type(input.position, DataType::Int64)
                    || !raw_type(input.spec_id, DataType::Int32)
                    || fragment
                        .values()
                        .get(&input.partition)
                        .map(|value| &value.ty)
                        != partition_type
                {
                    errors.push(ValidationError::new(
                        path,
                        "position contribution input does not match its declared route and layout",
                    ));
                }
            }
        }
        NodeKind::ChangeEventExpand {
            events,
            effect_output,
        } => {
            require_value(fragment, *effect_output, path, errors);
            let effect_is_exact = fragment.values().get(effect_output).is_some_and(|value| {
                *value.ty.data_type() == DataType::Int8
                    && !value.ty.nullable()
                    && matches!(
                        value.origin,
                        ValueOrigin::NodeOutput {
                            node: owner,
                            output_ordinal,
                        } if owner == node.id
                            && usize::try_from(output_ordinal)
                                .ok()
                                .and_then(|ordinal| node.output.columns.get(ordinal))
                                == Some(effect_output)
                    )
            });
            if !effect_is_exact {
                errors.push(ValidationError::new(
                    path,
                    "change-event effect output must be an exact non-null Int8 node output",
                ));
            }
            if events.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "change-event expansion has no events",
                ));
            }
            let output_values = indexes
                .output(node.id)
                .expect("every fragment node has one indexed output port");
            for event in events {
                if let Some(predicate) = event.predicate {
                    require_boolean_expression(fragment, node, predicate, path, errors);
                }
                let mut assigned_outputs = BTreeMap::new();
                for assignment in &event.assignments {
                    let (output, expression) = (&assignment.output, &assignment.expression);
                    require_value(fragment, *output, path, errors);
                    if *output == *effect_output {
                        errors.push(ValidationError::new(
                            path,
                            "change-event assignment targets the generated effect output",
                        ));
                    }
                    if !output_values.contains(output) {
                        errors.push(ValidationError::new(
                            path,
                            "change-event assignment output is absent from the node output port",
                        ));
                    }
                    if assigned_outputs
                        .insert(*output, expression.is_some())
                        .is_some()
                    {
                        errors.push(ValidationError::new(
                            path,
                            "change-event event contains a duplicate assignment output",
                        ));
                    }
                    match (&assignment.write_input, expression) {
                        (Some(declaration), Some(expression)) => {
                            if let (Some(output), Some(expression)) = (
                                fragment.values().get(output),
                                fragment.root_expression(node.id, *expression),
                            ) && (!super::value_bindings_match_ignoring_root_nullability(
                                &output.ty,
                                &declaration.input,
                            ) || !super::write_assignment_projection_matches(
                                &expression.ty,
                                &declaration.input,
                                declaration.storage.as_ref(),
                            )) {
                                errors.push(ValidationError::new(path, "change-event write input differs from its complete assignment or output"));
                            }
                        }
                        (Some(_), None) => errors.push(ValidationError::new(
                            path,
                            "unassigned change-event placeholder cannot carry a write input",
                        )),
                        (None, Some(expression)) => {
                            if let (Some(output), Some(expression)) = (
                                fragment.values().get(output),
                                fragment.root_expression(node.id, *expression),
                            ) && !super::write_assignment_bindings_match(
                                &output.ty,
                                &expression.ty,
                            ) {
                                errors.push(ValidationError::new(path, format!(
                                    "change-event assignment type differs from its output: output {:?}, expression {:?}", output.ty, expression.ty)));
                            }
                        }
                        (None, None) => {}
                    }
                }
                for output in node
                    .output
                    .columns
                    .iter()
                    .copied()
                    .filter(|output| output != effect_output)
                {
                    let assigned_non_null = assigned_outputs.get(&output).copied().unwrap_or(false);
                    if !assigned_non_null
                        && fragment
                            .values()
                            .get(&output)
                            .is_some_and(|value| !value.ty.nullable())
                    {
                        errors.push(ValidationError::new(
                            path,
                            "change-event event leaves a non-null output without an expression",
                        ));
                    }
                }
            }
        }
        NodeKind::Unpivot { spec } => validate_unpivot(fragment, node, indexes, spec, path, errors),
    }
    Ok(())
}

pub(crate) fn validate_aggregate_value_inputs(
    fragment: &Fragment,
    node: &PhysicalNode,
    binding: &crate::AggregateBinding,
    args: &[RootOrdinal],
    order_by: &[crate::SortExpr],
    path: &str,
    errors: &mut ValidationContext,
) {
    validate_aggregate_arguments(fragment, node.id, binding, args, order_by, path, errors);
}

/// An ordering key reads the rows the node receives.
///
/// A key written as a column names one of them directly, and that value has
/// to be on the child's port. A key written as an expression -- `ORDER BY
/// coalesce(a, b)`, or the merged column a FULL OUTER `USING` produces -- is
/// evaluated here over the same rows, and the values it reaches are checked
/// with every other expression this node owns. What such a node cannot do is
/// claim an ordering, because there is no value to name it by; that is
/// decided where its properties are.
fn validate_ordering_expressions<S: FragmentStructureScratch>(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    ordering: &[crate::SortExpr],
    path: &str,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    let input_values = node.inputs.first().and_then(|input| indexes.output(*input));
    for key in ordering {
        scratch.step()?;
        let Some(value) = crate::expression_value(fragment, node.id, key.expr) else {
            continue;
        };
        if !input_values.is_some_and(|input| input.contains(&value)) {
            errors.push(ValidationError::new(
                path,
                "physical ordering key must be a direct value from the exact child port",
            ));
        }
    }
    Ok(())
}

fn validate_partition_ordering<S: FragmentStructureScratch>(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    partition_by: &[crate::SortExpr],
    path: &str,
    errors: &mut ValidationContext,
    scratch: &mut S,
) -> Result<(), S::Error> {
    if partition_by.is_empty() {
        errors.push(ValidationError::new(
            path,
            "partitioned ordering requires at least one partition key",
        ));
    }
    for (ordinal, key) in partition_by.iter().enumerate() {
        scratch.step()?;
        if fragment
            .root_expression(node.id, key.expr)
            .is_some_and(|expression| expression.ty.value_type().contains_json_leaf())
        {
            errors.push(ValidationError::new(
                path,
                format!(
                    "Partition ordering key {} contains a JSON value",
                    ordinal + 1
                ),
            ));
        }
    }
    validate_ordering_expressions(fragment, node, indexes, partition_by, path, errors, scratch)
}

#[derive(Clone, Copy)]
pub(crate) enum WriterRelationContract {
    Multiplex,
    RootResult,
}

pub(crate) fn validate_writer_schema(
    fragment: &Fragment,
    schema: &crate::WriterRelationSchema,
    contract: WriterRelationContract,
    owner: Option<NodeId>,
    path: &str,
    errors: &mut ValidationContext,
) {
    let expected_revision = match contract {
        WriterRelationContract::Multiplex => crate::WRITER_MULTIPLEX_SCHEMA_REVISION,
        WriterRelationContract::RootResult => crate::ROOT_WRITE_RESULT_SCHEMA_REVISION,
    };
    let valid_width = match contract {
        WriterRelationContract::Multiplex => schema.fields.len() >= 4,
        WriterRelationContract::RootResult => schema.fields.len() == 12,
    };
    if schema.revision != expected_revision || !valid_width {
        errors.push(ValidationError::new(
            path,
            "writer relation schema has an unsupported revision or width",
        ));
    }
    let mut names = BTreeSet::new();
    let mut values = BTreeSet::new();
    for (ordinal, field) in schema.fields.iter().enumerate() {
        if field.name.is_empty()
            || !names.insert(field.name.as_ref())
            || !values.insert(field.value)
        {
            errors.push(ValidationError::new(
                path,
                "writer relation schema contains an empty/duplicate field or value",
            ));
        }
        match fragment.values().get(&field.value) {
            Some(value) if value.ty != field.ty => errors.push(ValidationError::new(
                path,
                "writer relation field type differs from its value",
            )),
            Some(_) => {}
            None => require_value(fragment, field.value, path, errors),
        }
        if !writer_relation_field_matches(contract, ordinal, field, schema.fields.len()) {
            errors.push(ValidationError::new(
                path,
                "writer relation field differs from its closed role contract",
            ));
        }
        if let Some(owner) = owner {
            let expected = match (field.role, contract) {
                (crate::WriterRelationFieldRole::Kind, _) => crate::WriterDerivedKind::RelationKind,
                (crate::WriterRelationFieldRole::TargetOrdinal, _) => {
                    crate::WriterDerivedKind::WriteTargetOrdinal
                }
                (crate::WriterRelationFieldRole::RowCount, _) => {
                    crate::WriterDerivedKind::AffectedRows
                }
                (crate::WriterRelationFieldRole::CommitFragment, _) => {
                    crate::WriterDerivedKind::CommitFragment
                }
                (crate::WriterRelationFieldRole::Auxiliary, _) => {
                    crate::WriterDerivedKind::RelationAuxiliary
                }
            };
            if !fragment.values().get(&field.value).is_some_and(|value| {
                matches!(
                    value.origin,
                    ValueOrigin::WriterDerived { writer_node, kind }
                        if writer_node == owner && kind == expected
                )
            }) {
                errors.push(ValidationError::new(
                    path,
                    "writer relation field origin differs from its role and owner",
                ));
            }
        }
    }
}

pub(crate) fn writer_relation_field_matches(
    contract: WriterRelationContract,
    actual_ordinal: usize,
    field: &crate::WriterRelationField,
    field_count: usize,
) -> bool {
    let ordinal = match contract {
        WriterRelationContract::Multiplex => match field.role {
            crate::WriterRelationFieldRole::Kind => 0,
            crate::WriterRelationFieldRole::TargetOrdinal => 1,
            crate::WriterRelationFieldRole::RowCount => 2,
            crate::WriterRelationFieldRole::CommitFragment => 3,
            crate::WriterRelationFieldRole::Auxiliary => {
                return actual_ordinal >= 4
                    && field_count > 4
                    && field.ty.nullable()
                    && *field.ty.data_type() != DataType::Null;
            }
        },
        WriterRelationContract::RootResult => match field.role {
            crate::WriterRelationFieldRole::Kind => 0,
            crate::WriterRelationFieldRole::TargetOrdinal => 1,
            crate::WriterRelationFieldRole::RowCount => 2,
            crate::WriterRelationFieldRole::CommitFragment => 3,
            crate::WriterRelationFieldRole::Auxiliary => match field.name.as_ref() {
                "input_fields" => 4,
                "blob_type" => 5,
                "body" => 6,
                "properties" => 7,
                "requested" => 8,
                "matched" => 9,
                "insufficient_keys" => 10,
                "insufficient_fingerprint" => 11,
                _ => return false,
            },
        },
    };
    if actual_ordinal != ordinal {
        return false;
    }
    match (contract, ordinal) {
        (_, 0) => {
            field.name.as_ref() == "kind"
                && field.role == crate::WriterRelationFieldRole::Kind
                && super::value_binding_is_primitive(&field.ty, &DataType::Int8, false)
        }
        (WriterRelationContract::Multiplex, 1) => {
            field.name.as_ref() == "write_target_ordinal"
                && field.role == crate::WriterRelationFieldRole::TargetOrdinal
                && super::value_binding_is_primitive(&field.ty, &DataType::Int32, false)
        }
        (WriterRelationContract::RootResult, 1) => {
            field.name.as_ref() == "write_target_ordinal"
                && field.role == crate::WriterRelationFieldRole::TargetOrdinal
                && super::value_binding_is_primitive(&field.ty, &DataType::Int32, true)
        }
        (_, 2) => {
            field.name.as_ref() == "row_count"
                && field.role == crate::WriterRelationFieldRole::RowCount
                && super::value_binding_is_primitive(&field.ty, &DataType::Int64, true)
        }
        (_, 3) => {
            field.name.as_ref() == "commit_fragment"
                && field.role == crate::WriterRelationFieldRole::CommitFragment
                && super::value_binding_is_primitive(&field.ty, &DataType::Binary, true)
        }
        (WriterRelationContract::RootResult, 4) => {
            matches!(
                &field.ty.data_type(),
                DataType::List(item)
                    if item.name() == "item"
                        && item.data_type() == &DataType::Int32
                        && !item.is_nullable()
                        && item.metadata().is_empty()
            ) && field.ty.nullable()
        }
        (WriterRelationContract::RootResult, 5) => {
            super::value_binding_is_primitive(&field.ty, &DataType::Utf8, true)
        }
        (WriterRelationContract::RootResult, 6) => {
            super::value_binding_is_primitive(&field.ty, &DataType::Binary, true)
        }
        (WriterRelationContract::RootResult, 8..=10) => {
            super::value_binding_is_primitive(&field.ty, &DataType::Int64, true)
        }
        (WriterRelationContract::RootResult, 11) => {
            super::value_binding_is_primitive(&field.ty, &DataType::FixedSizeBinary(16), true)
        }
        (WriterRelationContract::RootResult, 7) => {
            matches!(
                &field.ty.data_type(),
                DataType::Map(entries, false)
                    if entries.name() == "entries"
                        && !entries.is_nullable()
                        && entries.metadata().is_empty()
                        && matches!(entries.data_type(), DataType::Struct(fields)
                            if fields.len() == 2
                                && fields[0].name() == "key"
                                && fields[0].data_type() == &DataType::Utf8
                                && !fields[0].is_nullable()
                                && fields[0].metadata().is_empty()
                                && fields[1].name() == "value"
                                && fields[1].data_type() == &DataType::Utf8
                                && !fields[1].is_nullable()
                                && fields[1].metadata().is_empty())
            ) && field.ty.nullable()
                && super::value_has_plain_string_map_semantics(&field.ty)
        }
        _ => false,
    }
}

pub(crate) fn validate_writer_aggregates(
    fragment: &Fragment,
    calls: &[crate::WriterAggregateCall],
    path: &str,
    errors: &mut ValidationContext,
) {
    for call in calls {
        if call.binding.function.kind != FunctionKind::Aggregate {
            errors.push(ValidationError::new(
                path,
                "writer aggregate has non-aggregate binding",
            ));
        }
        if call.binding.logical_argument_count != 1
            || call.binding.function.argument_types.len() != 1
        {
            errors.push(ValidationError::new(
                path,
                "writer aggregate carrier supports exactly one logical argument",
            ));
        }
        require_value(fragment, call.input, path, errors);
        require_value(fragment, call.output, path, errors);
        if !call.binding.has_valid_phase_contract() {
            errors.push(ValidationError::new(
                path,
                "writer aggregate has no merge contract",
            ));
            continue;
        }
        let expected_input = match call.binding.phase {
            AggregatePhase::Single | AggregatePhase::Partial { .. } => {
                match call.binding.function.argument_types.first() {
                    Some(crate::FunctionArgumentType::Value(value)) => Some(value),
                    Some(
                        crate::FunctionArgumentType::Lambda { .. }
                        | crate::FunctionArgumentType::CandidateGroup { .. },
                    )
                    | None => {
                        errors.push(ValidationError::new(
                            path,
                            "writer aggregate requires one scalar value argument",
                        ));
                        None
                    }
                }
            }
            AggregatePhase::Intermediate { .. } | AggregatePhase::Final { .. } => {
                call.binding.intermediate_type()
            }
        };
        // Everything a writer aggregate reads is a column of the write
        // relation: the row being written, or the state a merging phase was
        // handed. Either may admit a null the declaration does not -- the row
        // because the statement's value may be null where the target is not,
        // the state because a row which is not an aggregate row carries
        // nothing in it. What the aggregate is, is its type; whether a given
        // row may be written is the target's own answer.
        if let (Some(expected), Some(actual)) = (expected_input, fragment.values().get(&call.input))
            && !super::value_bindings_match_ignoring_root_nullability(expected, &actual.ty)
        {
            errors.push(ValidationError::new(
                path,
                format!(
                    "writer aggregate reads {:?} where its phase accepts {:?}",
                    actual.ty, expected
                ),
            ));
        }
        let Some(expected_output) = call.binding.output_type() else {
            continue;
        };
        // A writer aggregate's output is a column of the write relation, and
        // that relation admits null there because a row which is not an
        // aggregate row carries nothing in it. So the column may be wider than
        // the phase produces. It may not be narrower: a column that claimed
        // non-null while the phase can produce a null would be read as a value
        // that was never written.
        if let Some(actual) = fragment.values().get(&call.output)
            && (!super::value_bindings_match_ignoring_root_nullability(&actual.ty, expected_output)
                || (expected_output.nullable() && !actual.ty.nullable()))
        {
            errors.push(ValidationError::new(
                path,
                "writer aggregate output type differs from its phase contract",
            ));
        }
    }
}

pub(crate) fn validate_writer_aggregate_ports(
    fragment: &Fragment,
    calls: &[crate::WriterAggregateCall],
    owner: NodeId,
    input_contains: &impl Fn(&ValueId) -> bool,
    path: &str,
    errors: &mut ValidationContext,
) {
    let mut outputs = BTreeSet::new();
    for call in calls {
        if !input_contains(&call.input) {
            errors.push(ValidationError::new(
                path,
                "writer aggregate input is absent from its exact input port",
            ));
        }
        if !outputs.insert(call.output) {
            errors.push(ValidationError::new(
                path,
                "writer aggregate output is duplicated",
            ));
        }
        if !fragment.values().get(&call.output).is_some_and(|value| {
            matches!(
                value.origin,
                ValueOrigin::WriterDerived { writer_node, .. } if writer_node == owner
            )
        }) {
            errors.push(ValidationError::new(
                path,
                "writer aggregate output is not owned by this writer node",
            ));
        }
    }
}

pub(crate) fn validate_unpivot(
    fragment: &Fragment,
    node: &PhysicalNode,
    indexes: &FragmentValidationIndexes,
    spec: &crate::UnpivotSpec,
    path: &str,
    errors: &mut ValidationContext,
) {
    if spec.mappings.is_empty() {
        errors.push(ValidationError::new(path, "unpivot requires mappings"));
    }
    if !validate_unpivot_batch_bounds(spec.max_output_rows, spec.max_output_bytes, path, errors) {
        return;
    }
    let child_values = indexes
        .visible_input(node.id)
        .expect("every fragment node has one indexed visible-input port");
    let mut output_roles = BTreeSet::new();
    for (input, output) in &spec.passthrough {
        require_value(fragment, *input, path, errors);
        require_value(fragment, *output, path, errors);
        if !child_values.contains(input) {
            errors.push(ValidationError::new(
                path,
                "unpivot passthrough input is absent from its exact child output",
            ));
        }
        if !output_roles.insert(*output) {
            errors.push(ValidationError::new(
                path,
                "unpivot output roles contain a duplicate value",
            ));
        }
        if let (Some(input), Some(output)) =
            (fragment.values().get(input), fragment.values().get(output))
            && input.ty != output.ty
        {
            errors.push(ValidationError::new(
                path,
                "unpivot passthrough changes the value type",
            ));
        }
    }
    require_value(fragment, spec.value_output, path, errors);
    if !output_roles.insert(spec.value_output) {
        errors.push(ValidationError::new(
            path,
            "unpivot output roles contain a duplicate value",
        ));
    }
    for value in &spec.literal_outputs {
        require_value(fragment, *value, path, errors);
        if !output_roles.insert(*value) {
            errors.push(ValidationError::new(
                path,
                "unpivot output roles contain a duplicate value",
            ));
        }
    }
    let port_values = node.output.columns.iter().copied().collect::<BTreeSet<_>>();
    if port_values.len() != node.output.columns.len() || port_values != output_roles {
        errors.push(ValidationError::new(
            path,
            "unpivot output roles do not exactly cover the node output port",
        ));
    }
    let mut value_nullable = false;
    let mut literal_nullable = vec![false; spec.literal_outputs.len()];
    for mapping in &spec.mappings {
        require_value(fragment, mapping.input, path, errors);
        if !child_values.contains(&mapping.input) {
            errors.push(ValidationError::new(
                path,
                "unpivot mapping input is absent from its exact child output",
            ));
        }
        if let (Some(input), Some(output)) = (
            fragment.values().get(&mapping.input),
            fragment.values().get(&spec.value_output),
        ) {
            if !super::value_bindings_match_ignoring_root_nullability(&input.ty, &output.ty) {
                errors.push(ValidationError::new(
                    path,
                    "unpivot mapping input type differs from its value output",
                ));
            }
            value_nullable |= input.ty.nullable();
        }
        if mapping.constants.len() != spec.literal_outputs.len() {
            errors.push(ValidationError::new(
                path,
                "unpivot constant width differs from literal output width",
            ));
        }
        for (index, (constant, output)) in mapping
            .constants
            .iter()
            .zip(&spec.literal_outputs)
            .enumerate()
        {
            if let Some(nullable) = validate_unpivot_constant(
                fragment, node, constant, *output, "unpivot", path, errors,
            ) {
                literal_nullable[index] |= nullable;
            }
        }
    }
    if fragment
        .values()
        .get(&spec.value_output)
        .is_some_and(|output| output.ty.nullable() != value_nullable)
    {
        errors.push(ValidationError::new(
            path,
            "unpivot value output nullability differs from its mapping inputs",
        ));
    }
    for (output, nullable) in spec.literal_outputs.iter().zip(literal_nullable) {
        if fragment
            .values()
            .get(output)
            .is_some_and(|output| output.ty.nullable() != nullable)
        {
            errors.push(ValidationError::new(
                path,
                "unpivot literal output nullability differs from its constants",
            ));
        }
    }
}

pub(crate) fn validate_writer_grouped_unpivot(
    fragment: &Fragment,
    owner: NodeId,
    finish: &crate::WriterFinishSpec,
    spec: &crate::WriterGroupedUnpivotSpec,
    path: &str,
    errors: &mut ValidationContext,
) {
    if finish.final_aggregates.is_empty() || spec.mappings.is_empty() {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot requires final aggregates and mappings",
        ));
    }
    if !validate_unpivot_batch_bounds(spec.max_output_rows, spec.max_output_bytes, path, errors) {
        return;
    }

    let input_values = finish
        .input_schema
        .fields
        .iter()
        .map(|field| field.value)
        .collect::<BTreeSet<_>>();
    let output_fields = finish
        .output_schema
        .fields
        .iter()
        .map(|field| (field.value, field.role))
        .collect::<BTreeMap<_, _>>();
    let aggregate_outputs = finish
        .final_aggregates
        .iter()
        .map(|call| call.output)
        .collect::<BTreeSet<_>>();
    let write_targets = finish
        .expected_target_ordinals
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    let statistics_targets = spec
        .statistics_target_ordinals
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    if spec.statistics_target_ordinals.is_empty()
        || statistics_targets.len() != spec.statistics_target_ordinals.len()
        || spec
            .statistics_target_ordinals
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot statistics target ordinals must be non-empty and strictly increasing",
        ));
    }
    if !statistics_targets.is_subset(&write_targets) {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot statistics targets are not write targets",
        ));
    }

    if !input_values.contains(&spec.grouping_input) {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot grouping input is absent from the finish input schema",
        ));
    }
    if finish
        .input_schema
        .fields
        .iter()
        .find(|field| field.value == spec.grouping_input)
        .is_none_or(|field| field.role != crate::WriterRelationFieldRole::TargetOrdinal)
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot grouping input is not the finish target ordinal field",
        ));
    }
    for (label, value) in [
        ("grouping input", spec.grouping_input),
        ("grouping output", spec.grouping_output),
    ] {
        match fragment.values().get(&value) {
            Some(definition)
                if super::value_binding_is_primitive(&definition.ty, &DataType::Int32, false) => {}
            Some(_) => errors.push(ValidationError::new(
                path,
                format!("writer grouped Unpivot {label} must be non-null Int32"),
            )),
            None => require_value(fragment, value, path, errors),
        }
    }
    match fragment.values().get(&spec.passthrough_output) {
        Some(definition) if *definition.ty.data_type() == DataType::Int32 => {}
        Some(_) => errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot passthrough output must be Int32",
        )),
        None => require_value(fragment, spec.passthrough_output, path, errors),
    }
    if !fragment
        .values()
        .get(&spec.grouping_output)
        .is_some_and(|value| {
            matches!(
                value.origin,
                ValueOrigin::WriterDerived {
                    writer_node,
                    kind: crate::WriterDerivedKind::GroupingKey,
                } if writer_node == owner
            )
        })
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot grouping output is not owned by this finish node",
        ));
    }
    if output_fields.get(&spec.passthrough_output)
        != Some(&crate::WriterRelationFieldRole::TargetOrdinal)
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot passthrough output is not the finish target ordinal field",
        ));
    }
    if !fragment
        .values()
        .get(&spec.passthrough_output)
        .is_some_and(|value| {
            matches!(
                value.origin,
                ValueOrigin::WriterDerived {
                    writer_node,
                    kind: crate::WriterDerivedKind::WriteTargetOrdinal,
                } if writer_node == owner
            )
        })
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot passthrough output is not this finish node's target ordinal",
        ));
    }
    if output_fields.get(&spec.value_output) != Some(&crate::WriterRelationFieldRole::Auxiliary)
        || spec.literal_outputs.iter().any(|value| {
            output_fields.get(value) != Some(&crate::WriterRelationFieldRole::Auxiliary)
        })
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot value and literal outputs are not auxiliary finish fields",
        ));
    }
    let unpivot_auxiliary_outputs = std::iter::once(spec.value_output)
        .chain(spec.literal_outputs.iter().copied())
        .collect::<BTreeSet<_>>();
    // Grouped Unpivot authors only the four ArtifactDraft payload fields.
    // The verification tail is owned by a separate Root record.
    let schema_auxiliary_outputs = finish
        .output_schema
        .fields
        .get(4..8)
        .unwrap_or_default()
        .iter()
        .filter_map(|field| {
            (field.role == crate::WriterRelationFieldRole::Auxiliary).then_some(field.value)
        })
        .collect::<BTreeSet<_>>();
    if unpivot_auxiliary_outputs.len() != spec.literal_outputs.len() + 1
        || unpivot_auxiliary_outputs != schema_auxiliary_outputs
    {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot roles do not exactly cover distinct auxiliary finish fields",
        ));
    }

    let mut mapped_targets = BTreeSet::new();
    let mut mapped_inputs = BTreeSet::new();
    let mut mapping_keys = BTreeSet::new();
    let mut previous_target = None;
    for mapping in &spec.mappings {
        if previous_target.is_some_and(|previous| previous > mapping.write_target_ordinal) {
            errors.push(ValidationError::new(
                path,
                "writer grouped Unpivot mappings are not ordered by target ordinal",
            ));
        }
        previous_target = Some(mapping.write_target_ordinal);
        if !statistics_targets.contains(&mapping.write_target_ordinal) {
            errors.push(ValidationError::new(
                path,
                "writer grouped Unpivot mapping names an unexpected write target",
            ));
        }
        mapped_targets.insert(mapping.write_target_ordinal);
        if !mapping_keys.insert((mapping.write_target_ordinal, mapping.input)) {
            errors.push(ValidationError::new(
                path,
                "writer grouped Unpivot repeats a target and aggregate output mapping",
            ));
        }
        if !aggregate_outputs.contains(&mapping.input) {
            errors.push(ValidationError::new(
                path,
                "writer grouped Unpivot mapping input is not a final aggregate output",
            ));
        }
        if let (Some(input), Some(output)) = (
            fragment.values().get(&mapping.input),
            fragment.values().get(&spec.value_output),
        ) && !super::value_bindings_match_ignoring_root_nullability(&input.ty, &output.ty)
        {
            errors.push(ValidationError::new(
                path,
                "writer grouped Unpivot aggregate type differs from its value output",
            ));
        }
        mapped_inputs.insert(mapping.input);
        if mapping.constants.len() != spec.literal_outputs.len() {
            errors.push(ValidationError::new(
                path,
                "writer grouped Unpivot constant width differs from its literal output width",
            ));
        }
        for (constant, output) in mapping.constants.iter().zip(&spec.literal_outputs) {
            validate_unpivot_constant(
                fragment,
                fragment
                    .nodes()
                    .get(&owner)
                    .expect("finish owner was checked"),
                constant,
                *output,
                "writer grouped Unpivot",
                path,
                errors,
            );
        }
    }
    if mapped_targets != statistics_targets {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot mappings do not cover every statistics target",
        ));
    }
    if mapped_inputs != aggregate_outputs {
        errors.push(ValidationError::new(
            path,
            "writer grouped Unpivot mappings do not cover every final aggregate output",
        ));
    }
}

fn validate_unpivot_batch_bounds(
    max_output_rows: u64,
    max_output_bytes: u64,
    path: &str,
    errors: &mut ValidationContext,
) -> bool {
    if max_output_rows == 0 || max_output_bytes == 0 {
        errors.push(ValidationError::new(
            path,
            "unpivot row/byte bounds are zero",
        ));
        return false;
    }
    true
}

pub(crate) fn unpivot_collection_binding_matches(
    constant: &crate::UnpivotConstant,
    value: &crate::ValueType,
) -> bool {
    use novarocks_type_contract::ValueKind;
    unpivot_collection_carrier_matches(constant, value.data_type())
        && match constant {
            crate::UnpivotConstant::Int32List(_) => {
                matches!(value.value_type().kind(),ValueKind::List(item)
            if matches!(item.kind(),ValueKind::Scalar(DataType::Int32)))
            }
            crate::UnpivotConstant::Utf8Map(_) => {
                super::value_has_plain_string_map_semantics(value)
            }
            crate::UnpivotConstant::Scalar(_) => false,
        }
}

pub(crate) fn unpivot_collection_carrier_matches(
    constant: &crate::UnpivotConstant,
    data_type: &DataType,
) -> bool {
    match constant {
        crate::UnpivotConstant::Int32List(_) => matches!(
            data_type,
            DataType::List(field)
                if field.name() == "item"
                    && field.data_type() == &DataType::Int32
                    && !field.is_nullable()
                    && field.metadata().is_empty()
        ),
        crate::UnpivotConstant::Utf8Map(_) => matches!(
            data_type,
            DataType::Map(entries, false)
                if entries.name() == "entries"
                    && !entries.is_nullable()
                    && entries.metadata().is_empty()
                    && matches!(entries.data_type(), DataType::Struct(fields)
                        if fields.len() == 2
                            && fields[0].name() == "key"
                            && fields[0].data_type() == &DataType::Utf8
                            && !fields[0].is_nullable()
                            && fields[0].metadata().is_empty()
                            && fields[1].name() == "value"
                            && fields[1].data_type() == &DataType::Utf8
                            && !fields[1].is_nullable()
                            && fields[1].metadata().is_empty())
        ),
        crate::UnpivotConstant::Scalar(_) => false,
    }
}

pub(crate) fn validate_unpivot_constant(
    fragment: &Fragment,
    node: &PhysicalNode,
    constant: &crate::UnpivotConstant,
    output: ValueId,
    context: &str,
    path: &str,
    errors: &mut ValidationContext,
) -> Option<bool> {
    let output_type = fragment.values().get(&output).map(|value| &value.ty)?;
    let (matches, nullable) = match constant {
        crate::UnpivotConstant::Scalar(expression) => {
            match fragment.root_expression(node.id, *expression) {
                Some(expression) => (
                    matches!(expression.kind, ExprKind::Constant(_))
                        && super::value_bindings_match_ignoring_root_nullability(
                            &expression.ty,
                            output_type,
                        ),
                    expression.ty.nullable(),
                ),
                None => {
                    errors.push(ValidationError::new(
                        path,
                        format!("{context} scalar constant expression is not defined"),
                    ));
                    return None;
                }
            }
        }
        crate::UnpivotConstant::Int32List(_) | crate::UnpivotConstant::Utf8Map(_) => (
            unpivot_collection_binding_matches(constant, output_type),
            false,
        ),
    };
    if !matches {
        errors.push(ValidationError::new(
            path,
            format!("{context} constant type differs from its literal output"),
        ));
    }
    Some(nullable)
}

pub(crate) fn validate_relation(
    fragment: &Fragment,
    node: &PhysicalNode,
    relation: &Relation,
    path: &str,
    errors: &mut ValidationContext,
) {
    validate_read_reference(relation.read(), path, errors);
    if relation.selection_digest() == [0; 32] {
        errors.push(ValidationError::new(
            path,
            "relation selection digest is zero",
        ));
    }
    if relation.schema().is_empty() {
        errors.push(ValidationError::new(path, "relation schema is empty"));
    }
    for field in relation.schema() {
        validate_column_reference(Some(relation.read()), &field.column, path, errors);
    }
    for guarantee in relation.predicate_guarantees() {
        require_boolean_expression(fragment, node, guarantee.predicate, path, errors);
    }
    validate_distribution(
        fragment,
        &relation.provided_properties().distribution,
        "relation.provided_properties",
        errors,
    );
    for key in &relation.provided_properties().ordering {
        require_value(fragment, key.value, path, errors);
    }
    if let Relation::Metadata(metadata) = relation
        && (metadata.coverage_evidence.is_empty()
            || metadata.coverage_evidence.len() > MAX_METADATA_COVERAGE_EVIDENCE_BYTES)
    {
        errors.push(ValidationError::new(
            path,
            "metadata relation coverage evidence must be bounded and non-empty",
        ));
    }
}

pub(crate) fn validate_scan_predicate_contract(
    fragment: &Fragment,
    scan: NodeId,
    relation: &Relation,
    residuals: &[RootOrdinal],
    path: &str,
    errors: &mut ValidationContext,
) {
    let mut guarantees = BTreeMap::new();
    for guarantee in relation.predicate_guarantees() {
        match guarantees.entry(guarantee.predicate) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(guarantee.kind);
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                let message = if *entry.get() == guarantee.kind {
                    "relation contains a duplicate guarantee for one predicate"
                } else {
                    "relation contains conflicting guarantees for one predicate"
                };
                errors.push(ValidationError::new(path, message));
            }
        }
        if fragment
            .root_expression(scan, guarantee.predicate)
            .is_none()
        {
            errors.push(ValidationError::new(
                path,
                "relation predicate guarantee is not a root of its scan",
            ));
        }
        if errors.checks_output_and_effect_proofs() {
            let deterministic = fragment
                .unit(scan)
                .ok_or(FrozenCallError::InvalidSite)
                .and_then(|unit| {
                    crate::frozen_calls::replica::root_calls_are_replica_equivalent(
                        unit,
                        guarantee.predicate,
                    )
                });
            match deterministic {
                Ok(true) => {}
                Ok(false) => errors.push(ValidationError::new(
                    path,
                    "relation predicate guarantee must be replica deterministic",
                )),
                Err(_) => errors.push(ValidationError::unsupported_capability(
                    path,
                    "legacy predicate guarantee requires original binding metadata",
                )),
            }
        }
    }

    let mut residual_set = BTreeSet::new();
    for residual in residuals {
        if !residual_set.insert(*residual) {
            errors.push(ValidationError::new(
                path,
                "scan contains a duplicate residual predicate",
            ));
        }
        if fragment.root_expression(scan, *residual).is_none() {
            errors.push(ValidationError::new(
                path,
                "scan residual predicate is not a root of its scan",
            ));
        }
    }

    for (predicate, kind) in guarantees {
        if kind == crate::PredicateGuaranteeKind::PruningOnly && !residual_set.contains(&predicate)
        {
            errors.push(ValidationError::new(
                path,
                "pruning-only relation predicate must be evaluated by the scan residual",
            ));
        }
    }
}

pub(crate) fn validate_read_reference(
    reference: &ProviderReadReference,
    path: &str,
    errors: &mut ValidationContext,
) {
    let descriptor = reference.binding.descriptor();
    let catalog = reference.binding.catalog_handle();
    if &descriptor.instance_id != catalog.catalog_name() {
        errors.push(ValidationError::new(
            path,
            "provider instance and catalog handle identify different bindings",
        ));
    }
    validate_encoded_payload(
        Some(reference),
        reference.relation.table(),
        &[ConnectorCodecCategory::ReadTable],
        path,
        errors,
    );
    validate_encoded_payload(
        Some(reference),
        reference.relation.view(),
        &[ConnectorCodecCategory::ReadView],
        path,
        errors,
    );
}

pub(crate) fn validate_column_reference(
    relation: Option<&ProviderReadReference>,
    column: &ProviderColumnReference,
    path: &str,
    errors: &mut ValidationContext,
) {
    validate_encoded_payload(
        relation,
        &column.column_payload,
        &[ConnectorCodecCategory::ReadColumn],
        path,
        errors,
    );
}

pub(crate) fn validate_encoded_payload(
    relation: Option<&ProviderReadReference>,
    payload: &ConnectorEncodedPayload,
    allowed_categories: &[ConnectorCodecCategory],
    path: &str,
    errors: &mut ValidationContext,
) {
    if payload.payload().is_empty() || payload.payload().len() > MAX_PROVIDER_PRIVATE_PAYLOAD_BYTES
    {
        errors.push(ValidationError::new(
            path,
            "provider-private payload must be bounded and non-empty",
        ));
    }
    if !allowed_categories.contains(&payload.header().category()) {
        errors.push(ValidationError::new(
            path,
            "provider-private payload has the wrong category",
        ));
    }
    if let Some(relation) = relation
        && (payload.header().provider_id() != &relation.binding.descriptor().provider_id
            || payload.header().catalog() != relation.binding.catalog_handle())
    {
        errors.push(ValidationError::new(
            path,
            "provider-private payload header differs from the exact relation binding",
        ));
    }
}

pub(crate) fn validate_null_extended(
    fragment: &Fragment,
    owner: NodeId,
    values: &[ValueId],
    path: &str,
    errors: &mut ValidationContext,
) {
    for value in values {
        match fragment.values().get(value) {
            Some(value) if matches!(value.origin, ValueOrigin::NullExtended { node, .. } if node == owner) =>
                {}
            Some(_) => errors.push(ValidationError::new(
                path,
                "join null-extension list contains a value with another origin",
            )),
            None => require_value(fragment, *value, path, errors),
        }
    }
}

pub(crate) fn require_passthrough_output(
    fragment: &Fragment,
    node: &PhysicalNode,
    path: &str,
    errors: &mut ValidationContext,
) {
    if let Some(input) = node.inputs.first().and_then(|id| fragment.nodes().get(id))
        && input.output.columns != node.output.columns
    {
        errors.push(ValidationError::new(
            path,
            "pass-through node changed value identities or output order",
        ));
    }
}

pub(crate) fn require_boolean_expression(
    fragment: &Fragment,
    node: &PhysicalNode,
    expression: RootOrdinal,
    path: &str,
    errors: &mut ValidationContext,
) {
    match fragment.root_expression(node.id, expression) {
        Some(expression) if *expression.ty.data_type() == DataType::Boolean => {}
        Some(_) => errors.push(ValidationError::new(
            path,
            "predicate expression is not Boolean",
        )),
        None => errors.push(ValidationError::new(
            path,
            format!("expression {} is not defined", expression.get()),
        )),
    }
}

pub(crate) fn writer_schema_shapes_match(
    writer: &crate::WriterRelationSchema,
    finish: &crate::WriterRelationSchema,
) -> bool {
    writer.revision == finish.revision
        && writer.fields.len() == finish.fields.len()
        && writer
            .fields
            .iter()
            .zip(&finish.fields)
            .all(|(writer, finish)| {
                writer.name == finish.name && writer.ty == finish.ty && writer.role == finish.role
            })
}

fn validate_aggregate_contract(
    fragment: &Fragment,
    node: &PhysicalNode,
    group_by: &[(RootOrdinal, ValueId)],
    calls: &[crate::AggregateCall],
    grouping: crate::AggregateGrouping,
    path: &str,
    errors: &mut ValidationContext,
) {
    // A call that finalizes has read every row of its group, so a
    // node carrying one states its groups are complete.  The reverse
    // does not follow: a node can finish its groups and still hand on
    // state, which is what the phase between a dedup and the rollup
    // that reads it does.  Whether a node that claims complete groups
    // has global group co-location is checked from the input distribution.
    // Task-wide uniqueness under the actual DOP remains a compiler obligation.
    if calls.iter().any(|call| {
        matches!(
            call.binding.phase,
            crate::AggregatePhase::Single | crate::AggregatePhase::Final { .. }
        )
    }) && grouping != crate::AggregateGrouping::Complete
    {
        errors.push(ValidationError::new(
            path,
            "aggregate finalizes a call on groups it does not state are complete",
        ));
    }
    for (expression_id, output) in group_by {
        if fragment
            .root_expression(node.id, *expression_id)
            .is_some_and(|expression| expression.ty.value_type().contains_json_leaf())
        {
            errors.push(ValidationError::new(
                path,
                "Aggregate grouping requires prepared keys for JSON values",
            ));
        }
        match (
            fragment.root_expression(node.id, *expression_id),
            fragment.values().get(output),
        ) {
            (Some(expression_node), Some(value))
                if expression_node.ty == value.ty
                    && (expression_node.kind.input_value() == Some(*output)
                        || matches!(
                            value.origin,
                            ValueOrigin::Expr { node: owner, root:expr }
                                if owner == node.id && expr == *expression_id
                        )) => {}
            (Some(_), Some(_)) => errors.push(ValidationError::new(
                path,
                "aggregate grouping output has inconsistent expression, type or origin",
            )),
            _ => {}
        }
    }
    let mut ids = BTreeSet::new();
    // Every call either finalizes a value or emits an exact state. Partial
    // permits repeated group states, but the engine
    // finalizes a node, not a call. Which side of that a call is on
    // is the only phase fact the calls must share: `count(distinct x),
    // sum(y)` finishing together reads values for one and a state for
    // the other, and the dedup below it starts one state while
    // merging the other.
    let finalizes = calls
        .first()
        .map(|call| call.binding.phase.produces_final_result());
    for call in calls {
        if call.binding.function.function_id.as_str()
            == novarocks_type_contract::JSON_GROUP_REPRESENTATIVE_ID
            && (group_by.is_empty()
                || call.filter_root.is_some()
                || call.distinct
                || !call.order_by.is_empty()
                || !matches!(call.arguments.as_ref(), [tuple]
                if fragment.root_expression(node.id, *tuple).is_some_and(|input| {
                    input.kind.input_value().is_some()
                        && matches!(input.ty.value_type().kind(),
                            novarocks_type_contract::ValueKind::Struct(fields)
                                if fields.len() == group_by.len())
                        && (!call.binding.phase.consumes_logical_arguments() || !input.ty.nullable())
                })))
        {
            errors.push(ValidationError::new(
                path,
                "Group representative requires a nonempty grouping key and its original unfiltered row tuple",
            ));
        }
        if !ids.insert(call.id) {
            errors.push(ValidationError::new(
                path,
                "aggregate call identity is duplicated",
            ));
        }
        if call.binding.function.kind != FunctionKind::Aggregate {
            errors.push(ValidationError::new(
                path,
                "aggregate node has non-aggregate binding",
            ));
        }
        if finalizes.is_some_and(|expected| expected != call.binding.phase.produces_final_result())
        {
            errors.push(ValidationError::new(
                path,
                "aggregate node finishes some calls and hands others on",
            ));
        }
        validate_aggregate_value_inputs(
            fragment,
            node,
            &call.binding,
            &call.arguments,
            &call.order_by,
            path,
            errors,
        );
        if let Some(root) = call.filter_root {
            if !call.binding.phase.consumes_logical_arguments() {
                errors.push(ValidationError::new(
                    path,
                    "state-consuming aggregate phase cannot apply FILTER",
                ));
            }
            if !fragment
                .root_expression(node.id, root)
                .is_some_and(|expression| {
                    expression.kind.input_value().is_some()
                        && expression.ty.data_type() == &arrow_schema::DataType::Boolean
                })
            {
                errors.push(ValidationError::new(
                    path,
                    "aggregate FILTER must directly reference a BOOLEAN input value",
                ));
            }
        }
        if !call.binding.phase.consumes_logical_arguments() && call.distinct {
            errors.push(ValidationError::new(
                path,
                "state-consuming aggregate phase cannot apply DISTINCT again",
            ));
        }
        if let Some(output) = fragment.values().get(&call.output) {
            if call.binding.output_type() != Some(&output.ty) {
                errors.push(ValidationError::new(
                    path,
                    "aggregate output type differs from phase output",
                ));
            }
            let expected_origin = match call.binding.phase {
                AggregatePhase::Single | AggregatePhase::Final { .. } => matches!(
                    output.origin,
                    ValueOrigin::AggregateResult { call: id } if id == call.id
                ),
                AggregatePhase::Partial { .. } | AggregatePhase::Intermediate { .. } => {
                    matches!(
                        output.origin,
                        ValueOrigin::AggregateState { call: id, phase }
                            if id == call.id && phase == call.binding.phase
                    )
                }
            };
            if !expected_origin {
                errors.push(ValidationError::new(
                    path,
                    "aggregate output origin differs from the call phase",
                ));
            }
        }
    }
}

fn validate_grouped_topn(
    fragment: &Fragment,
    node: &PhysicalNode,
    order_by: &[crate::SortExpr],
    offset: u64,
    phase: crate::TopNPhase,
    group_by: &[(RootOrdinal, ValueId)],
    calls: &[crate::AggregateCall],
    comparator: crate::OrderedComparisonAlgorithm,
    path: &str,
    errors: &mut ValidationContext,
) {
    if offset != 0 || !matches!(phase, crate::TopNPhase::Partial { .. }) || group_by.is_empty() {
        errors.push(ValidationError::new(
            path,
            "grouped TopN requires nonempty complete keys, partial phase and zero offset",
        ));
    }
    let mut keys = BTreeSet::new();
    for (expression, output) in group_by {
        let valid = fragment
            .root_expression(node.id, *expression)
            .is_some_and(|expr| {
                expr.kind.input_value() == Some(*output)
                    && crate::grouped_state_topn_key_supported(comparator, &expr.ty)
            });
        if !valid || !keys.insert(*output) {
            errors.push(ValidationError::new(
                path,
                "grouped TopN key lacks exact direct grouping/comparison equivalence",
            ));
        }
    }
    let ordered = order_by
        .iter()
        .filter_map(|key| crate::expression_value(fragment, node.id, key.expr))
        .collect::<BTreeSet<_>>();
    if ordered != keys || order_by.len() != keys.len() {
        errors.push(ValidationError::new(
            path,
            "grouped TopN order must cover every complete key exactly once",
        ));
    }
    let mut consumed = keys;
    for call in calls {
        if !matches!(call.binding.phase, AggregatePhase::Intermediate { .. })
            || call.distinct
            || call.filter_root.is_some()
            || !call.order_by.is_empty()
            || call.arguments.len() != 1
        {
            errors.push(ValidationError::new(path, "grouped TopN must merge exact intermediate states without DISTINCT or state ranking"));
            continue;
        }
        let input = crate::expression_value(fragment, node.id, call.arguments[0]);
        if input.is_none_or(|input| input == call.output || !consumed.insert(input)) {
            errors.push(ValidationError::new(
                path,
                "grouped TopN state input must be direct, distinct and produce a new identity",
            ));
        }
    }
    let input_values = node
        .inputs
        .first()
        .and_then(|input| fragment.nodes().get(input))
        .map(|input| {
            input
                .output
                .columns
                .iter()
                .copied()
                .collect::<BTreeSet<_>>()
        })
        .unwrap_or_default();
    let single_copy = node
        .inputs
        .first()
        .and_then(|input| fragment.nodes().get(input))
        .is_some_and(|input| {
            input.output_properties.row_multiplicity == RowMultiplicity::SingleCopy
        });
    if !single_copy {
        errors.push(ValidationError::new(
            path,
            "grouped TopN cannot merge replicated input contributions",
        ));
    }
    let input_occurrences = node
        .inputs
        .first()
        .and_then(|input| fragment.nodes().get(input))
        .map(|input| input.output.columns.len())
        .unwrap_or(0);
    if consumed != input_values || input_values.len() != input_occurrences {
        errors.push(ValidationError::new(path, "grouped TopN must merge every input state channel and retain exactly the complete keys"));
    }
}

fn validate_window_call(
    fragment: &Fragment,
    node: &PhysicalNode,
    spec: &crate::WindowSpec,
    item: &crate::WindowCallSpec,
    path: &str,
    errors: &mut ValidationContext,
) {
    let function = &item.binding;
    match function.kind {
        FunctionKind::Window => {
            if item.aggregate_binding.is_some() || item.distinct || !item.order_by.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "window function carries aggregate-only semantics",
                ));
            }
            validate_function_arguments(
                fragment,
                node.id,
                &function.function_id,
                &function.argument_types,
                &item.arguments,
                path,
                errors,
            );
        }
        FunctionKind::Aggregate => match &item.aggregate_binding {
            Some(binding)
                if binding.function.signature_matches(function)
                    && binding.phase == AggregatePhase::Single =>
            {
                validate_aggregate_arguments(
                    fragment,
                    node.id,
                    binding,
                    &item.arguments,
                    &item.order_by,
                    path,
                    errors,
                )
            }
            _ => errors.push(ValidationError::new(
                path,
                "aggregate window requires the exact single-phase aggregate binding",
            )),
        },
        _ => errors.push(ValidationError::new(
            path,
            "window call has invalid function kind",
        )),
    }
    if let Some(frame) = &item.frame {
        validate_window_frame(fragment, frame, path, errors);
        if frame_has_offset(frame) {
            if frame.units == crate::WindowFrameUnits::Range && spec.order_by.len() != 1 {
                errors.push(ValidationError::new(
                    path,
                    "RANGE window frame with an offset requires exactly one order key",
                ));
            }
            if frame.units == crate::WindowFrameUnits::Groups && spec.order_by.is_empty() {
                errors.push(ValidationError::new(
                    path,
                    "GROUPS window frame with an offset requires an order key",
                ));
            }
        }
    }
    match fragment.values().get(&item.output) {
        Some(output)
            if output.ty == function.result_type
                && matches!(output.origin,ValueOrigin::NodeOutput {node:owner,output_ordinal} if owner==node.id&&node.output.columns.get(output_ordinal as usize)==Some(&item.output)) =>
            {}
        Some(_) => errors.push(ValidationError::new(
            path,
            "window output has inconsistent signature, type or call origin",
        )),
        None => errors.push(ValidationError::new(path, "window output is not defined")),
    }
}
