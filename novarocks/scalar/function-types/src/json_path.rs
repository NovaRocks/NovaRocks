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
//! Definition facts shared by SQL path analysis and preparation.
//!
//! The checked program establishes only shape and references. The installed
//! Functions owner separately authenticates types, recipes and environment.

use novarocks_constant_types::ConstantValue;
use novarocks_scalar_types::owned_resources::layout::{LayoutResourceError, arc_layout};
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, FunctionId, FunctionOverloadId, FunctionValueType,
    JsonPathControl, SemanticParameterRef, ValueTypeStorageLifetime,
};
use std::{alloc::Layout, sync::Arc};

mod wire_facts;
pub use wire_facts::JsonPathSourceFact;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathMode {
    Lax,
    Strict,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathEncoding {
    Utf8,
    Utf16,
    Utf32,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathInputFormat {
    JsonValue,
    Text,
    Binary(JsonPathEncoding),
    SqlValue,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathInput {
    pub value_type: FunctionValueType,
    pub format: JsonPathInputFormat,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathExistsError {
    False,
    True,
    Unknown,
    Error,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathValueBehavior {
    Null,
    Error,
    Default,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathQueryBehavior {
    Null,
    Error,
    EmptyArray,
    EmptyObject,
}

/// JSON_TABLE's root error behavior. An empty root always yields no items.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathItemsError {
    Empty,
    Error,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathWrapper {
    None,
    Conditional,
    Unconditional,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathOutput {
    JsonValue,
    Text {
        omit_quotes: bool,
    },
    Binary {
        encoding: JsonPathEncoding,
        omit_quotes: bool,
    },
}

/// Input slot zero is the context. Slots starting at one are PASSING inputs,
/// in their original SQL order. DEFAULT arguments are outside this slot space.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathPolicy {
    Exists {
        on_error: JsonPathExistsError,
    },
    Value {
        on_empty: JsonPathValueBehavior,
        on_error: JsonPathValueBehavior,
        conversion: JsonPathDispatch,
    },
    Query {
        on_empty: JsonPathQueryBehavior,
        on_error: JsonPathQueryBehavior,
        wrapper: JsonPathWrapper,
        output: JsonPathOutput,
    },
    /// Return every selected item in path order with its position, followed by
    /// the rows its child paths select.
    Items {
        on_error: JsonPathItemsError,
        /// How the child paths combine. Absent without child paths.
        nested: Option<JsonPathNesting>,
    },
}

/// The combination of all paths nested in one item.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathNesting {
    /// Whether an item stays when the combination yields no rows.
    pub outer: bool,
    pub rows: JsonPathRows,
}

/// Combined rows of sibling paths. Each `Path` stands for the next child path.
/// Groups hold at least two members and none of their own kind.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathRows {
    Path,
    /// The rows of every member, one member after another.
    Union(Box<[JsonPathRows]>),
    /// Every combination of the members' rows. The first member varies slowest.
    Cross(Box<[JsonPathRows]>),
}

impl JsonPathRows {
    /// The number of child paths this combination reads.
    pub fn paths(&self) -> usize {
        match self {
            Self::Path => 1,
            Self::Union(members) | Self::Cross(members) => members.iter().map(Self::paths).sum(),
        }
    }

    /// The members whose rows share one array.
    pub fn branches(&self) -> &[Self] {
        match self {
            Self::Union(members) => members,
            Self::Path | Self::Cross(_) => std::slice::from_ref(self),
        }
    }

    fn validate(&self, work: &mut CompileCheckpoints<'_>) -> Result<(), JsonPathContractError> {
        work.step()?;
        let (Self::Union(members) | Self::Cross(members)) = self else {
            return Ok(());
        };
        if members.len() < 2 {
            return Err(JsonPathContractError::ChildPath);
        }
        for member in members {
            if !matches!(member, Self::Path)
                && std::mem::discriminant(member) == std::mem::discriminant(self)
            {
                return Err(JsonPathContractError::ChildPath);
            }
            member.validate(work)?;
        }
        Ok(())
    }
}

impl JsonPathPolicy {
    pub fn may_raise_own_row_error(&self) -> bool {
        match self {
            Self::Exists { on_error } => *on_error == JsonPathExistsError::Error,
            Self::Value {
                on_empty, on_error, ..
            } => {
                *on_empty == JsonPathValueBehavior::Error
                    || *on_error == JsonPathValueBehavior::Error
            }
            Self::Query {
                on_empty, on_error, ..
            } => {
                *on_empty == JsonPathQueryBehavior::Error
                    || *on_error == JsonPathQueryBehavior::Error
            }
            Self::Items { on_error, .. } => *on_error == JsonPathItemsError::Error,
        }
    }

    pub const fn function_id_text(&self) -> &'static str {
        match self {
            Self::Exists { .. } => "builtin.scalar/__json_path_exists/v1",
            Self::Value { .. } => "builtin.scalar/__json_path_value/v1",
            Self::Query { .. } => "builtin.scalar/__json_path_query/v1",
            Self::Items { .. } => "builtin.scalar/__json_path_items/v1",
        }
    }

    pub const fn is_function_id(id: &str) -> bool {
        // This is a closed identity list, independent of the visible SQL names.
        matches!(
            id.as_bytes(),
            b"builtin.scalar/__json_path_exists/v1"
                | b"builtin.scalar/__json_path_value/v1"
                | b"builtin.scalar/__json_path_query/v1"
                | b"builtin.scalar/__json_path_items/v1"
        )
    }

    fn control(&self, inputs: u32) -> Result<JsonPathControl, JsonPathContractError> {
        let (empty, error) = match self {
            Self::Value {
                on_empty, on_error, ..
            } => (
                *on_empty == JsonPathValueBehavior::Default,
                *on_error == JsonPathValueBehavior::Default,
            ),
            _ => (false, false),
        };
        JsonPathControl::try_new(inputs, empty, error)
            .map_err(|_| JsonPathContractError::ArgumentCount)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathNodeId(u32);

impl JsonPathNodeId {
    pub const fn new(ordinal: u32) -> Self {
        Self(ordinal)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathUnary {
    Plus,
    Minus,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathBinary {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathComparison {
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathScalarRecipe {
    pub function: FunctionId,
    pub overload: FunctionOverloadId,
    pub arguments: Box<[FunctionValueType]>,
    pub result: FunctionValueType,
}

/// One accurately typed operation plus any conversions at its operand uses.
/// The installer checks their identities and the whole coercion chain.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathStaticRecipe {
    pub operation: JsonPathScalarRecipe,
    pub conversions: Box<[Option<JsonPathScalarRecipe>]>,
    pub environment: Box<[SemanticParameterRef]>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathTypeDomain {
    Numeric,
    Comparable,
    TextOrNumeric,
    Text,
    ScalarResult,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathDispatchRules {
    Arithmetic,
    Comparison,
    ItemConversion,
    ValueConversion,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathDataFailure {
    Path,
    UnknownPredicate,
    ScalarResult,
}

/// An operation-specific permission, not a function name for row-time lookup.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathDynamicDispatch {
    pub domain: JsonPathTypeDomain,
    pub rules: JsonPathDispatchRules,
    pub failure: JsonPathDataFailure,
    pub environment: Box<[SemanticParameterRef]>,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum JsonPathDispatch {
    Static(Box<JsonPathStaticRecipe>),
    Dynamic(JsonPathDynamicDispatch),
}

impl JsonPathDispatch {
    pub fn environment(&self) -> &[SemanticParameterRef] {
        match self {
            Self::Static(recipe) => &recipe.environment,
            Self::Dynamic(recipe) => &recipe.environment,
        }
    }

    fn validate_arity(
        &self,
        arity: usize,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), JsonPathContractError> {
        let environment = match self {
            Self::Static(recipe) => {
                if recipe.operation.arguments.len() != arity || recipe.conversions.len() != arity {
                    return Err(JsonPathContractError::RecipeArity);
                }
                for conversion in recipe.conversions.iter().flatten() {
                    work.step()?;
                    if conversion.arguments.len() != 1 {
                        return Err(JsonPathContractError::RecipeArity);
                    }
                }
                &recipe.environment
            }
            Self::Dynamic(recipe) => &recipe.environment,
        };
        for pair in environment.windows(2) {
            work.step()?;
            if pair[0] >= pair[1] {
                return Err(JsonPathContractError::Environment);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JsonPathMethod {
    Type,
    Size,
    Double(JsonPathDispatch),
    Ceiling(JsonPathDispatch),
    Floor(JsonPathDispatch),
    Abs(JsonPathDispatch),
    Datetime {
        template: Option<Box<str>>,
        dispatch: JsonPathDispatch,
    },
    KeyValue,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct JsonPathSubscript {
    pub start: JsonPathNodeId,
    pub end: Option<JsonPathNodeId>,
}

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct JsonPathRegexFlags {
    pub case_insensitive: bool,
    pub multi_line: bool,
    pub dot_all: bool,
    pub extended: bool,
}

/// Occurrence nodes in postorder, including predicate nodes. The payload
/// of a literal remains in the original constant namespace.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JsonPathStep<C = ConstantValue> {
    Context,
    Parameter(u32),
    Current,
    Last,
    Null,
    Literal {
        value: C,
        value_type: FunctionValueType,
    },
    Member {
        base: JsonPathNodeId,
        key: Option<Box<str>>,
    },
    Descendant {
        base: JsonPathNodeId,
        key: Box<str>,
    },
    Array {
        base: JsonPathNodeId,
        /// Empty is the wildcard. A singleton subscript has no end.
        subscripts: Box<[JsonPathSubscript]>,
    },
    Filter {
        base: JsonPathNodeId,
        predicate: JsonPathNodeId,
    },
    Unary {
        operand: JsonPathNodeId,
        op: JsonPathUnary,
        dispatch: JsonPathDispatch,
    },
    Binary {
        left: JsonPathNodeId,
        right: JsonPathNodeId,
        op: JsonPathBinary,
        dispatch: JsonPathDispatch,
    },
    Method {
        base: JsonPathNodeId,
        method: JsonPathMethod,
    },
    Comparison {
        left: JsonPathNodeId,
        right: JsonPathNodeId,
        op: JsonPathComparison,
        dispatch: JsonPathDispatch,
    },
    And(JsonPathNodeId, JsonPathNodeId),
    Or(JsonPathNodeId, JsonPathNodeId),
    Not(JsonPathNodeId),
    Exists(JsonPathNodeId),
    IsUnknown(JsonPathNodeId),
    StartsWith {
        value: JsonPathNodeId,
        prefix: JsonPathNodeId,
    },
    LikeRegex {
        value: JsonPathNodeId,
        pattern: Box<str>,
        flags: JsonPathRegexFlags,
    },
}

impl<C> JsonPathStep<C> {
    pub const fn is_predicate(&self) -> bool {
        matches!(
            self,
            Self::Comparison { .. }
                | Self::And(..)
                | Self::Or(..)
                | Self::Not(_)
                | Self::Exists(_)
                | Self::IsUnknown(_)
                | Self::StartsWith { .. }
                | Self::LikeRegex { .. }
        )
    }

    fn map_literal<D, E>(
        self,
        map: impl FnOnce(&C, &FunctionValueType) -> Result<D, E>,
    ) -> Result<JsonPathStep<D>, E> {
        use JsonPathStep::*;
        Ok(match self {
            Context => Context,
            Parameter(slot) => Parameter(slot),
            Current => Current,
            Last => Last,
            Null => Null,
            Literal { value, value_type } => Literal {
                value: map(&value, &value_type)?,
                value_type,
            },
            Member { base, key } => Member { base, key },
            Descendant { base, key } => Descendant { base, key },
            Array { base, subscripts } => Array { base, subscripts },
            Filter { base, predicate } => Filter { base, predicate },
            Unary {
                operand,
                op,
                dispatch,
            } => Unary {
                operand,
                op,
                dispatch,
            },
            Binary {
                left,
                right,
                op,
                dispatch,
            } => Binary {
                left,
                right,
                op,
                dispatch,
            },
            Method { base, method } => Method { base, method },
            Comparison {
                left,
                right,
                op,
                dispatch,
            } => Comparison {
                left,
                right,
                op,
                dispatch,
            },
            And(left, right) => And(left, right),
            Or(left, right) => Or(left, right),
            Not(predicate) => Not(predicate),
            Exists(predicate) => Exists(predicate),
            IsUnknown(predicate) => IsUnknown(predicate),
            StartsWith { value, prefix } => StartsWith { value, prefix },
            LikeRegex {
                value,
                pattern,
                flags,
            } => LikeRegex {
                value,
                pattern,
                flags,
            },
        })
    }

    fn visit_children<E>(
        &self,
        mut visit: impl FnMut(JsonPathNodeId, bool) -> Result<(), E>,
    ) -> Result<(), E> {
        use JsonPathStep::*;
        match self {
            Context | Parameter(_) | Current | Last | Null | Literal { .. } => {}
            Member { base, .. } | Descendant { base, .. } | Method { base, .. } => {
                visit(*base, false)?;
            }
            Array { base, subscripts } => {
                visit(*base, false)?;
                for subscript in subscripts {
                    visit(subscript.start, false)?;
                    if let Some(end) = subscript.end {
                        visit(end, false)?;
                    }
                }
            }
            Filter { base, predicate } => {
                visit(*base, false)?;
                visit(*predicate, true)?;
            }
            Unary { operand, .. } | LikeRegex { value: operand, .. } | Exists(operand) => {
                visit(*operand, false)?;
            }
            Binary { left, right, .. } | Comparison { left, right, .. } => {
                visit(*left, false)?;
                visit(*right, false)?;
            }
            StartsWith { value, prefix } => {
                visit(*value, false)?;
                visit(*prefix, false)?;
            }
            And(left, right) | Or(left, right) => {
                visit(*left, true)?;
                visit(*right, true)?;
            }
            Not(predicate) | IsUnknown(predicate) => visit(*predicate, true)?,
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JsonPathNode<C = ConstantValue> {
    /// First ordinal in this subtree, inclusive. Used to prove ordered,
    /// unique occurrences without allocating a second node traversal.
    pub subtree_start: u32,
    pub step: JsonPathStep<C>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JsonPathCallParts<C = ConstantValue> {
    pub mode: JsonPathMode,
    pub inputs: Box<[JsonPathInput]>,
    pub nodes: Box<[JsonPathNode<C>]>,
    pub result_type: FunctionValueType,
    pub policy: JsonPathPolicy,
    /// Paths evaluated over each selected item, in the order the `Items`
    /// policy names them. Every child repeats its parent's error behavior.
    pub children: Box<[JsonPathCall<C>]>,
}

type MapLiteral<'a, C, D, E> =
    dyn FnMut(&C, &FunctionValueType, &mut CompileCheckpoints<'_>) -> Result<D, E> + 'a;

struct CallBacking<C> {
    parts: JsonPathCallParts<C>,
    control: JsonPathControl,
    _storage: ValueTypeStorageLifetime,
}

pub struct JsonPathCall<C = ConstantValue>(Arc<CallBacking<C>>);

impl<C> Clone for JsonPathCall<C> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<C: std::fmt::Debug> std::fmt::Debug for JsonPathCall<C> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.parts.fmt(out)
    }
}

impl<C: PartialEq> PartialEq for JsonPathCall<C> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.parts == other.0.parts
    }
}

impl<C: Eq> Eq for JsonPathCall<C> {}

impl<C> JsonPathCall<C> {
    pub fn backing_layout() -> Result<Layout, LayoutResourceError> {
        arc_layout(Layout::new::<CallBacking<C>>())
    }

    /// The caller covers the already-built parts and the shared allocation.
    /// The value retains the backing's original creation lifetime.
    pub fn try_new(
        parts: JsonPathCallParts<C>,
        storage: ValueTypeStorageLifetime,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, JsonPathContractError> {
        let inputs =
            u32::try_from(parts.inputs.len()).map_err(|_| JsonPathContractError::ArgumentCount)?;
        let control = parts.policy.control(inputs)?;
        if parts.inputs[0].format == JsonPathInputFormat::SqlValue {
            return Err(JsonPathContractError::InputFormat);
        }
        if let JsonPathPolicy::Value { conversion, .. } = &parts.policy {
            conversion.validate_arity(1, work)?;
        }
        validate_nodes(&parts.nodes, inputs, work)?;
        let nested = match &parts.policy {
            JsonPathPolicy::Items { nested, .. } => nested.as_ref(),
            _ => None,
        };
        if let Some(nested) = nested {
            nested.rows.validate(work)?;
        }
        if nested.map_or(0, |nested| nested.rows.paths()) != parts.children.len() {
            return Err(JsonPathContractError::ChildPath);
        }
        for child in &parts.children {
            work.step()?;
            let child = child.parts();
            match (&child.policy, &parts.policy) {
                (
                    JsonPathPolicy::Items { on_error, .. },
                    JsonPathPolicy::Items {
                        on_error: parent, ..
                    },
                ) if on_error == parent => {}
                _ => return Err(JsonPathContractError::ChildPath),
            }
            let [input] = child.inputs.as_ref() else {
                return Err(JsonPathContractError::ChildPath);
            };
            if input.format != JsonPathInputFormat::JsonValue {
                return Err(JsonPathContractError::ChildPath);
            }
        }
        work.flush()?;
        Ok(Self(Arc::new(CallBacking {
            parts,
            control,
            _storage: storage,
        })))
    }

    /// Translate only the original literal occurrence carrier. Static recipe,
    /// type and control facts retain their original authors.
    pub fn try_map_literals<D, E>(
        &self,
        storage: ValueTypeStorageLifetime,
        work: &mut CompileCheckpoints<'_>,
        mut map: impl FnMut(&C, &FunctionValueType, &mut CompileCheckpoints<'_>) -> Result<D, E>,
    ) -> Result<JsonPathCall<D>, E>
    where
        C: Clone,
        E: From<JsonPathContractError>,
    {
        self.map_literals(&storage, work, &mut map)
    }

    fn map_literals<D, E>(
        &self,
        storage: &ValueTypeStorageLifetime,
        work: &mut CompileCheckpoints<'_>,
        map: &mut MapLiteral<'_, C, D, E>,
    ) -> Result<JsonPathCall<D>, E>
    where
        C: Clone,
        E: From<JsonPathContractError>,
    {
        let parts = self.parts();
        let mut nodes = Vec::new();
        work.flush().map_err(JsonPathContractError::from)?;
        nodes
            .try_reserve_exact(parts.nodes.len())
            .map_err(|_| JsonPathContractError::Control(CompileControlError::ResourceExhausted))?;
        for node in &parts.nodes {
            work.step().map_err(JsonPathContractError::from)?;
            nodes.push(JsonPathNode {
                subtree_start: node.subtree_start,
                step: node
                    .step
                    .clone()
                    .map_literal(|value, ty| map(value, ty, work))?,
            });
        }
        let mut children = Vec::new();
        work.flush().map_err(JsonPathContractError::from)?;
        children
            .try_reserve_exact(parts.children.len())
            .map_err(|_| JsonPathContractError::Control(CompileControlError::ResourceExhausted))?;
        for child in &parts.children {
            children.push(child.map_literals(storage, work, map)?);
        }
        JsonPathCall::try_new(
            JsonPathCallParts {
                mode: parts.mode,
                inputs: parts.inputs.clone(),
                nodes: nodes.into_boxed_slice(),
                result_type: parts.result_type.clone(),
                policy: parts.policy.clone(),
                children: children.into_boxed_slice(),
            },
            storage.clone(),
            work,
        )
        .map_err(Into::into)
    }

    pub fn parts(&self) -> &JsonPathCallParts<C> {
        &self.0.parts
    }

    pub fn node(&self, id: JsonPathNodeId) -> Option<&JsonPathNode<C>> {
        self.0.parts.nodes.get(id.get() as usize)
    }

    pub fn root(&self) -> JsonPathNodeId {
        JsonPathNodeId::new((self.0.parts.nodes.len() - 1) as u32)
    }

    pub fn control(&self) -> JsonPathControl {
        self.0.control
    }

    /// The parameters this path and its children read.
    pub fn environment_observed(
        &self,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<[Option<SemanticParameterRef>; 2], JsonPathContractError> {
        let mut result = [None; 2];
        self.collect_environment(&mut result, work)?;
        Ok(result)
    }

    fn collect_environment(
        &self,
        result: &mut [Option<SemanticParameterRef>; 2],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<(), JsonPathContractError> {
        use novarocks_scalar_types::SemanticParameterKey;
        let mut visit = |dispatch: &JsonPathDispatch, work: &mut CompileCheckpoints<'_>| {
            for &reference in dispatch.environment() {
                work.step()?;
                let slot = match reference.expected_key {
                    SemanticParameterKey::StatementStartUtc => 0,
                    SemanticParameterKey::TimeZone => 1,
                    SemanticParameterKey::Locale => return Err(JsonPathContractError::Environment),
                };
                if let Some(prior) = result[slot]
                    && prior != reference
                {
                    return Err(JsonPathContractError::Environment);
                }
                result[slot] = Some(reference);
            }
            Ok(())
        };
        for node in &self.parts().nodes {
            work.step()?;
            match &node.step {
                JsonPathStep::Unary { dispatch, .. }
                | JsonPathStep::Binary { dispatch, .. }
                | JsonPathStep::Comparison { dispatch, .. }
                | JsonPathStep::Method {
                    method:
                        JsonPathMethod::Double(dispatch)
                        | JsonPathMethod::Ceiling(dispatch)
                        | JsonPathMethod::Floor(dispatch)
                        | JsonPathMethod::Abs(dispatch)
                        | JsonPathMethod::Datetime { dispatch, .. },
                    ..
                } => visit(dispatch, work)?,
                _ => {}
            }
        }
        if let JsonPathPolicy::Value { conversion, .. } = &self.parts().policy {
            visit(conversion, work)?;
        }
        for child in &self.parts().children {
            child.collect_environment(result, work)?;
        }
        Ok(())
    }
}

fn validate_nodes<C>(
    nodes: &[JsonPathNode<C>],
    inputs: u32,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), JsonPathContractError> {
    use JsonPathContractError::*;
    let root = nodes.last().ok_or(InvalidRoot)?;
    if root.subtree_start != 0 || root.step.is_predicate() {
        return Err(InvalidRoot);
    }
    for (ordinal, node) in nodes.iter().enumerate() {
        let ordinal_u32 = u32::try_from(ordinal).map_err(|_| NodeReference)?;
        let mut next = node.subtree_start;
        work.step()?;
        node.step.visit_children(|child_id, predicate| {
            let child = child_id.get();
            let definition = nodes
                .get(child as usize)
                .filter(|definition| child < ordinal_u32 && definition.subtree_start == next)
                .ok_or(NodeReference)?;
            if definition.step.is_predicate() != predicate {
                return Err(NodeDomain);
            }
            next = child + 1;
            work.step()?;
            Ok::<(), JsonPathContractError>(())
        })?;
        if next != ordinal_u32 {
            return Err(NodeReference);
        }
        match &node.step {
            JsonPathStep::Parameter(slot) if *slot == 0 || *slot >= inputs => {
                return Err(ParameterReference);
            }
            JsonPathStep::StartsWith { prefix, .. }
                if !matches!(
                    nodes[prefix.get() as usize].step,
                    JsonPathStep::Literal { .. } | JsonPathStep::Parameter(_)
                ) =>
            {
                return Err(NodeDomain);
            }
            JsonPathStep::Binary { dispatch, .. } | JsonPathStep::Comparison { dispatch, .. } => {
                dispatch.validate_arity(2, work)?;
            }
            JsonPathStep::Unary { dispatch, .. }
            | JsonPathStep::Method {
                method:
                    JsonPathMethod::Double(dispatch)
                    | JsonPathMethod::Ceiling(dispatch)
                    | JsonPathMethod::Floor(dispatch)
                    | JsonPathMethod::Abs(dispatch)
                    | JsonPathMethod::Datetime { dispatch, .. },
                ..
            } => dispatch.validate_arity(1, work)?,
            _ => {}
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JsonPathContractError {
    Control(CompileControlError),
    ArgumentCount,
    InputFormat,
    InvalidRoot,
    NodeReference,
    NodeDomain,
    ParameterReference,
    RecipeArity,
    Environment,
    ChildPath,
}

impl From<CompileControlError> for JsonPathContractError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}

impl std::fmt::Display for JsonPathContractError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Control(error) => error.fmt(out),
            other => write!(out, "invalid SQL/JSON path definition: {other:?}"),
        }
    }
}

impl std::error::Error for JsonPathContractError {}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_scalar_types::{CompilePhase, PureCompileControl};

    struct Control;

    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    fn parts(nodes: Vec<JsonPathNode<()>>) -> JsonPathCallParts<()> {
        JsonPathCallParts {
            mode: JsonPathMode::Strict,
            inputs: Box::new([JsonPathInput {
                value_type: FunctionValueType::new(arrow_schema::DataType::Utf8View, true),
                format: JsonPathInputFormat::Text,
            }]),
            nodes: nodes.into_boxed_slice(),
            result_type: FunctionValueType::new(arrow_schema::DataType::Boolean, true),
            policy: JsonPathPolicy::Exists {
                on_error: JsonPathExistsError::False,
            },
            children: Box::default(),
        }
    }

    fn call(parts: JsonPathCallParts<()>) -> Result<JsonPathCall<()>, JsonPathContractError> {
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate)?;
        JsonPathCall::try_new(parts, ValueTypeStorageLifetime::pure(), &mut work)
    }

    #[test]
    fn json_path_checked_program_preserves_order_and_parameter_identity() {
        let context = JsonPathNode {
            subtree_start: 0,
            step: JsonPathStep::Context,
        };
        let result = call(parts(vec![
            context.clone(),
            JsonPathNode {
                subtree_start: 0,
                step: JsonPathStep::Member {
                    base: JsonPathNodeId::new(0),
                    key: Some("A".into()),
                },
            },
        ]))
        .unwrap();
        assert_eq!(result.root(), JsonPathNodeId::new(1));
        assert_eq!(result.node(JsonPathNodeId::new(0)), Some(&context));
        assert_eq!(result.control().argument_count(), 1);

        let mut parameter_parts = parts(vec![JsonPathNode {
            subtree_start: 0,
            step: JsonPathStep::Parameter(1),
        }]);
        assert_eq!(
            call(parameter_parts.clone()),
            Err(JsonPathContractError::ParameterReference)
        );
        let input = parameter_parts.inputs[0].clone();
        let mut inputs = parameter_parts.inputs.into_vec();
        inputs.push(input);
        parameter_parts.inputs = inputs.into_boxed_slice();
        assert_eq!(call(parameter_parts).unwrap().control().inputs(), 2);
    }

    #[test]
    fn json_path_structure_refuses_unrooted_nodes_and_wrong_predicate_children() {
        let nodes = vec![
            JsonPathNode {
                subtree_start: 0,
                step: JsonPathStep::Context,
            },
            JsonPathNode {
                subtree_start: 1,
                step: JsonPathStep::Null,
            },
            JsonPathNode {
                subtree_start: 0,
                step: JsonPathStep::Filter {
                    base: JsonPathNodeId::new(0),
                    predicate: JsonPathNodeId::new(1),
                },
            },
        ];
        assert_eq!(
            call(parts(nodes.clone())),
            Err(JsonPathContractError::NodeDomain)
        );
        assert_eq!(
            call(parts(nodes[..2].to_vec())),
            Err(JsonPathContractError::InvalidRoot)
        );
        let mut bad_reference = nodes;
        bad_reference[1].subtree_start = 0;
        assert_eq!(
            call(parts(bad_reference)),
            Err(JsonPathContractError::NodeReference)
        );
    }

    #[test]
    fn json_path_recipe_arity_checks_static_shape_and_accepts_dynamic_claim() {
        let source = JsonPathNode {
            subtree_start: 0,
            step: JsonPathStep::Context,
        };
        let dynamic = JsonPathDispatch::Dynamic(JsonPathDynamicDispatch {
            domain: JsonPathTypeDomain::Numeric,
            rules: JsonPathDispatchRules::Arithmetic,
            failure: JsonPathDataFailure::Path,
            environment: Box::new([]),
        });
        let nodes = |dispatch| {
            vec![
                source.clone(),
                JsonPathNode {
                    subtree_start: 0,
                    step: JsonPathStep::Unary {
                        operand: JsonPathNodeId::new(0),
                        op: JsonPathUnary::Minus,
                        dispatch,
                    },
                },
            ]
        };
        assert!(call(parts(nodes(dynamic))).is_ok());

        let foreign = JsonPathDispatch::Dynamic(JsonPathDynamicDispatch {
            domain: JsonPathTypeDomain::Numeric,
            rules: JsonPathDispatchRules::Arithmetic,
            failure: JsonPathDataFailure::Path,
            environment: Box::new([SemanticParameterRef::STATEMENT_LOCALE]),
        });
        let path = call(parts(nodes(foreign))).unwrap();
        let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
        assert_eq!(
            path.environment_observed(&mut work),
            Err(JsonPathContractError::Environment)
        );

        let value_type = FunctionValueType::new(arrow_schema::DataType::Int64, false);
        let operation = JsonPathScalarRecipe {
            function: FunctionId::try_new("builtin.scalar/negate/v1").unwrap(),
            overload: FunctionOverloadId::try_new("bigint").unwrap(),
            arguments: Box::new([value_type.clone()]),
            result: value_type,
        };
        let mut recipe = JsonPathStaticRecipe {
            operation,
            conversions: Box::new([]),
            environment: Box::new([]),
        };
        assert_eq!(
            call(parts(nodes(JsonPathDispatch::Static(Box::new(
                recipe.clone()
            ))))),
            Err(JsonPathContractError::RecipeArity),
        );
        recipe.conversions = Box::new([None]);
        assert!(call(parts(nodes(JsonPathDispatch::Static(Box::new(recipe))))).is_ok());
    }
}
