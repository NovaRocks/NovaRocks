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

//! Pattern labels, declared reads and conditions of one row pattern node.

use super::*;
use crate::{
    AggregateCall, AggregatePhase, Fragment, FunctionKind, NodeKind, PhysicalNode, RowPatternSpec,
    ValueId, ValueOrigin,
};
use novarocks_scalar_types::{
    RowPatternLabel, RowPatternRead, RowPatternSkip, RowPatternSource, RowPatternTerm,
};
use std::collections::BTreeSet;

pub(super) fn validate(
    fragment: &Fragment,
    node: &PhysicalNode,
    spec: &RowPatternSpec,
    indexes: &FragmentValidationIndexes,
    path: &str,
    errors: &mut ValidationContext,
) {
    debug_assert!(matches!(node.kind, NodeKind::RowPattern(_)));
    let mut fail = |message: &'static str| errors.push(ValidationError::new(path, message));
    let input = node.inputs.first().and_then(|input| indexes.output(*input));
    let visible = |value: ValueId| input.is_some_and(|input| input.contains(&value));
    let keys = spec
        .partition_by
        .iter()
        .copied()
        .chain(spec.order_by.iter().map(|key| key.value));
    for key in keys {
        if !visible(key) {
            fail("row pattern key is absent from its exact child port");
        }
        if !fragment.values().get(&key).is_some_and(|value| {
            crate::OrderedComparisonAlgorithm::ScalarOrderV1.supports_value_type(&value.ty)
        }) {
            fail("row pattern key type is not orderable");
        }
    }

    let known = |label: RowPatternLabel| label.index() < spec.labels.len();
    let names = spec.labels.iter().collect::<BTreeSet<_>>();
    if spec.labels.is_empty() || names.len() != spec.labels.len() {
        fail("row pattern labels must be present and distinct");
    }
    if !spec.pattern.labels().all(known) {
        fail("row pattern uses an undeclared label");
    }
    if spec.output.shows_unmatched() && spec.pattern.terms().contains(&RowPatternTerm::Excluded) {
        fail("row pattern excludes rows while it returns unmatched ones");
    }
    let ascending = |labels: &[RowPatternLabel]| {
        labels.iter().all(|label| known(*label)) && labels.is_sorted_by(|left, right| left < right)
    };
    if let RowPatternSkip::ToFirst(labels) | RowPatternSkip::ToLast(labels) = &spec.skip
        && (labels.is_empty() || !ascending(labels))
    {
        fail("row pattern skip must name ascending declared labels");
    }
    let defined = spec
        .definitions
        .iter()
        .map(|(label, _)| *label)
        .collect::<BTreeSet<_>>();
    if defined.len() != spec.definitions.len() || !defined.iter().all(|label| known(*label)) {
        fail("row pattern definitions must name distinct declared labels");
    }
    if spec.definitions.is_empty() && spec.condition_values().next().is_some() {
        fail("row pattern reads have no condition that uses them");
    }

    let input_width = node
        .output
        .columns
        .len()
        .saturating_sub(spec.measure_values().count());
    let origins = [
        (&spec.rows, 0, false),
        (&spec.reads, spec.rows.len(), false),
        (&spec.measures, input_width, true),
    ];
    for (reads, start, is_output) in origins {
        for (ordinal, read) in reads.iter().enumerate() {
            let expected = u32::try_from(start + ordinal).ok().map(|ordinal| {
                if is_output {
                    ValueOrigin::NodeOutput {
                        node: node.id,
                        output_ordinal: ordinal,
                    }
                } else {
                    ValueOrigin::RowPatternRead {
                        node: node.id,
                        ordinal,
                    }
                }
            });
            if !read.source.input().is_none_or(visible)
                || !valid_read(fragment, read, expected.as_ref())
            {
                fail("row pattern read has an invalid source, type or origin");
            }
            if !ascending(&read.navigation.labels) {
                fail("row pattern read must name ascending declared labels");
            }
            if read.source == RowPatternSource::MatchNumber && !read.navigation.is_current() {
                fail("row pattern match number selects no row");
            }
            if !is_output && read.navigation.whole_match {
                fail("row pattern condition runs before its match is complete");
            }
        }
    }
    if !spec.rows.iter().all(|read| read.navigation.is_current()) {
        fail("row pattern aggregate argument reads another row");
    }
    if spec.calls.len() != spec.folds.len() {
        fail("row pattern aggregates and their rows differ in number");
    }
    for (call, fold) in spec.calls.iter().zip(&spec.folds) {
        if !ascending(&fold.labels) {
            fail("row pattern aggregate must name ascending declared labels");
        }
        if !valid_call(fragment, call) {
            fail("row pattern aggregate has an unsupported form, type or origin");
        }
    }
    for call in &spec.calls {
        validate_aggregate_value_inputs(
            fragment,
            node,
            &call.binding,
            &call.arguments,
            &call.order_by,
            path,
            errors,
        );
    }
    for (_, predicate) in &spec.definitions {
        require_boolean_expression(fragment, node, *predicate, path, errors);
    }
}

/// A call takes plain rows and finishes at once.
fn valid_call(fragment: &Fragment, call: &AggregateCall) -> bool {
    call.binding.function.kind == FunctionKind::Aggregate
        && call.binding.phase == AggregatePhase::Single
        && call.binding.callbacks().is_empty()
        && !call.distinct
        && call.order_by.is_empty()
        && call.filter_root.is_none()
        && fragment.values().get(&call.output).is_some_and(|output| {
            output.ty.nullable()
                && output.origin == ValueOrigin::AggregateResult { call: call.id }
                && call.binding.output_type().is_some_and(|ty| {
                    super::value_bindings_match_ignoring_root_nullability(ty, &output.ty)
                })
        })
}

/// A row can be missing, so every read admits NULL.
fn valid_read(
    fragment: &Fragment,
    read: &RowPatternRead<ValueId, ValueId>,
    origin: Option<&ValueOrigin>,
) -> bool {
    let Some(output) = fragment.values().get(&read.output) else {
        return false;
    };
    let matches = |source: &crate::ValueType| {
        super::value_bindings_match_ignoring_root_nullability(source, &output.ty)
    };
    let same_type = match read.source.input() {
        Some(source) => fragment
            .values()
            .get(&source)
            .is_some_and(|source| matches(&source.ty)),
        None => read.source.match_type().is_some_and(|ty| matches(&ty)),
    };
    same_type && output.ty.nullable() && Some(&output.origin) == origin
}
