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

//! Relational bindings, ordering and window-frame specifications.
// Design: ADR-0238-self-contained-expression-units-and-explicit-environments.md
use crate::ValueType;
use novarocks_expression_types::{
    BoundFunction, LegacyBindingMetadata, MissingLegacyBindingMetadata, RootOrdinal,
};
use novarocks_scalar_types::{
    AggregateStateFormatId, FunctionArgumentTypes, FunctionId, FunctionOverloadId, TypedFactSlice,
};

/// Exact binding for a function whose result is a relation rather than a
/// scalar value. Keeping this separate prevents outer-input pass-through
/// columns from being mistaken for function result columns.
#[derive(Clone, Debug, PartialEq)]
pub struct BoundTableFunction {
    pub function_id: FunctionId,
    pub overload: FunctionOverloadId,
    pub argument_types: FunctionArgumentTypes,
    pub result_types: TypedFactSlice<ValueType>,
    /// Original legacy producer provenance, absent on a V2 exact signature.
    pub legacy_metadata: Option<LegacyBindingMetadata>,
}
impl BoundTableFunction {
    /// Relation signature only; pass-through columns and actual occurrence
    /// effects are separate facts, never inferred from these result types.
    pub fn from_exact_signature(
        function_id: FunctionId,
        overload: FunctionOverloadId,
        argument_types: FunctionArgumentTypes,
        result_types: TypedFactSlice<ValueType>,
    ) -> Self {
        Self {
            function_id,
            overload,
            argument_types,
            result_types,
            legacy_metadata: None,
        }
    }

    pub fn require_legacy_metadata(
        &self,
    ) -> Result<&LegacyBindingMetadata, MissingLegacyBindingMetadata> {
        self.legacy_metadata
            .as_ref()
            .ok_or(MissingLegacyBindingMetadata)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AggregatePhase {
    Single,
    Partial,
    Intermediate,
    Final,
}

impl AggregatePhase {
    pub const fn consumes_logical_arguments(self) -> bool {
        matches!(self, Self::Single | Self::Partial)
    }

    pub const fn produces_final_result(self) -> bool {
        matches!(self, Self::Single | Self::Final)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggregateBinding {
    pub function: BoundFunction,
    pub phase: AggregatePhase,
    /// Number of logical SQL arguments at the front of `argument_types`.
    /// Remaining channels are aggregate-owned ORDER BY inputs.
    pub logical_argument_count: u32,
    /// Present only for calls that can emit or consume a merge state.
    pub merge_state: Option<AggregateMergeBinding>,
}

impl AggregateBinding {
    // Design: ADR-0376 (docs/adr/ADR-0376-bind-aggregate-callbacks-by-logical-position.md)
    /// Callbacks follow the value parameters and retain their original SQL
    /// ordinals even when a merge reads a single intermediate column.
    pub fn callbacks(&self) -> &[crate::FunctionArgumentType] {
        let args = &self.function.argument_types;
        let first = args
            .iter()
            .position(|arg| matches!(arg, crate::FunctionArgumentType::Lambda { .. }))
            .unwrap_or(args.len());
        &args[first..]
    }

    pub fn argument_scope(&self, index: usize) -> novarocks_expression_types::RootScope {
        use novarocks_expression_types::RootScope;
        let ordinal = if self.phase.consumes_logical_arguments() {
            index
        } else if index == 0 {
            return RootScope::Port(0);
        } else {
            self.function.argument_types.len() - self.callbacks().len() + index - 1
        };
        match self.function.argument_types.get(ordinal) {
            Some(crate::FunctionArgumentType::Lambda { .. }) => {
                RootScope::AggregateCallback(ordinal as u32)
            }
            _ => RootScope::Port(0),
        }
    }

    pub fn state_interpretation(
        &self,
    ) -> Option<&novarocks_scalar_types::AggregateStateInterpretation> {
        self.merge_state
            .as_ref()
            .and_then(|state| state.state_interpretation.as_ref())
    }

    pub fn intermediate_type(&self) -> Option<&ValueType> {
        self.merge_state
            .as_ref()
            .map(|state| &state.intermediate_type)
    }

    pub fn output_type(&self) -> Option<&ValueType> {
        if self.phase.produces_final_result() {
            Some(&self.function.result_type)
        } else {
            self.intermediate_type()
        }
    }

    pub fn has_valid_phase_contract(&self) -> bool {
        let logical = self.logical_argument_count as usize;
        let channels = self.function.argument_types.len();
        if logical == channels {
            self.merge_state.is_some()
        } else {
            logical < channels && self.phase == AggregatePhase::Single && self.merge_state.is_none()
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggregateMergeBinding {
    /// Original state-row policy, independent of this phase's input channels.
    pub state_interpretation: Option<novarocks_scalar_types::AggregateStateInterpretation>,
    pub state_argument_contract: novarocks_scalar_types::AggregateStateArgumentContract,
    pub intermediate_type: ValueType,
    pub state_format: AggregateStateFormatId,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum SortDirection {
    Ascending,
    Descending,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum NullOrdering {
    First,
    Last,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SortExpr {
    pub expr: RootOrdinal,
    pub direction: SortDirection,
    pub null_ordering: NullOrdering,
}

pub use novarocks_scalar_types::{WindowFrameExclusion, WindowFrameUnits};
pub type WindowFrameOffset = novarocks_scalar_types::WindowFrameOffset<RootOrdinal>;
pub type WindowBound = novarocks_scalar_types::WindowBound<WindowFrameOffset>;
pub type WindowFrame = novarocks_scalar_types::WindowFrame<WindowFrameOffset>;

/// Window roots follow the call's arguments and aggregate ordering. Each
/// RANGE bound consumes its own boundary first, then its comparison key.
pub fn window_frame_roots(frame: &WindowFrame) -> impl Iterator<Item = RootOrdinal> {
    [frame.start, frame.end]
        .into_iter()
        .flat_map(|bound| match bound {
            WindowBound::Preceding(offset) | WindowBound::Following(offset) => match offset {
                WindowFrameOffset::Count(count) => [Some(count), None],
                WindowFrameOffset::Range {
                    boundary,
                    comparison_key,
                } => [Some(boundary), Some(comparison_key)],
            },
            _ => [None, None],
        })
        .flatten()
}

/// Read one direct input value through this node's exact root.
pub fn expression_value(
    fragment: &crate::Fragment,
    node: crate::NodeId,
    root: RootOrdinal,
) -> Option<crate::ValueId> {
    fragment.root_expression(node, root)?.kind.input_value()
}
/// Recover the original slot through conversions that preserve its key semantics.
pub fn join_key_source_value(
    fragment: &crate::Fragment,
    node: crate::NodeId,
    root: RootOrdinal,
) -> Option<crate::ValueId> {
    #[recursive::recursive]
    fn read(unit: &crate::BoundExprSet, id: crate::ExprId) -> Option<crate::ValueId> {
        let definition = unit.definition(id)?;
        if let Some(value) = definition.kind.input_value() {
            return Some(value);
        }
        match &definition.kind {
            crate::ExprKind::Cast { expr, target, .. } => {
                use novarocks_scalar_types::{CharacterKind, ValueKind};
                let from = &unit.definition(*expr)?.ty;
                let to = &definition.ty;
                fn width(ty: &arrow_schema::DataType) -> Option<u8> {
                    use arrow_schema::DataType::*;
                    match ty {
                        Int8 => Some(1),
                        Int16 => Some(2),
                        Int32 => Some(4),
                        Int64 => Some(8),
                        _ => None,
                    }
                }
                let same_kind = from.value_type().kind() == to.value_type().kind()
                    && from.data_type() == target;
                let signed_widening = matches!(
                    (from.value_type().kind(), to.value_type().kind()),
                    (ValueKind::Scalar(source), ValueKind::Scalar(destination))
                        if matches!((width(source), width(destination)), (Some(a), Some(b)) if b >= a)
                );
                // Dropping the length declaration of an existing VARCHAR
                // preserves the UTF-8 bytes used by equality and hashing.
                let unbounded_varchar = matches!(
                    (from.value_type().kind(), to.value_type().kind()),
                    (ValueKind::BoundedCharacter(source), ValueKind::String)
                        if source.kind() == CharacterKind::Varchar
                ) && from.data_type() == target
                    && matches!(
                        target,
                        arrow_schema::DataType::Utf8 | arrow_schema::DataType::Utf8View
                    );
                if same_kind || signed_widening || unbounded_varchar {
                    read(unit, *expr)
                } else {
                    None
                }
            }
            _ => None,
        }
    }
    let unit = fragment.unit(node)?;
    read(unit, unit.root(root)?.definition)
}
pub fn ordering_keys(
    fragment: &crate::Fragment,
    node: crate::NodeId,
    partition: &[SortExpr],
    order: &[SortExpr],
) -> Option<Vec<crate::OrderingKey>> {
    partition
        .iter()
        .chain(order)
        .map(|item| {
            expression_value(fragment, node, item.expr).map(|value| crate::OrderingKey {
                value,
                direction: item.direction,
                null_ordering: item.null_ordering,
            })
        })
        .collect()
}
/// Definition closure is independent of occurrence effect authentication.
pub(crate) fn expressions_have_closed_value_scope(
    unit: &crate::BoundExprSet,
    roots: impl IntoIterator<Item = RootOrdinal>,
) -> bool {
    let mut pending = Vec::new();
    for ordinal in roots {
        let Some(root) = unit.root(ordinal) else {
            return false;
        };
        pending.push(root.definition);
    }
    let mut visited = std::collections::BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !visited.insert(id) {
            continue;
        }
        let Some(definition) = unit.definition(id) else {
            return false;
        };
        if definition.kind.input_value().is_some() {
            return false;
        }
        definition
            .kind
            .expression_references_observed::<std::convert::Infallible>(|id| {
                pending.push(id);
                Ok(())
            })
            .unwrap_or_else(|never| match never {});
    }
    true
}
