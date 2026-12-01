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

//! Immutable expression facts shared by local-program instances.
use arrow::datatypes::DataType;
use novarocks_type_contract::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl, ValueTypeRef,
};
use std::{fmt, sync::Arc};

/// Previous static arena ceiling, retained by consumers that still name this
/// boundary in their compatibility fixtures.
pub const MAX_STATIC_EXPRESSIONS: usize = novarocks_type_contract::MAX_CONTROL_DEFINITIONS;
pub const MAX_STATIC_EXPRESSION_DEPTH: usize = novarocks_type_contract::MAX_CONTROL_DEPTH;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CompiledExprId(usize);

impl CompiledExprId {
    pub const fn new(index: usize) -> Self {
        Self(index)
    }

    pub const fn index(self) -> usize {
        self.0
    }
}

#[derive(Clone, Debug)]
pub enum StaticExprKind {
    /// A checked value retaining its complete field/type and pool ordinal.
    Constant(novarocks_functions::ConstantValue),
    Input,
    LocalValue {
        binder: novarocks_expression_contract::ExprId,
    },
    Let {
        binder: novarocks_expression_contract::ExprId,
        value: CompiledExprId,
        body: CompiledExprId,
    },
    /// A syntax-only wrapper. Its use identifies the guarded body edge.
    Lambda {
        body: CompiledExprId,
    },
    /// Parameter identity retains the original lexical binder even when its
    /// definition was lowered after the parameter's own definition.
    LambdaParameter {
        lambda: novarocks_expression_contract::ExprId,
        ordinal: u32,
    },
    /// Cast retaining its exact operation and failure mode.
    PreparedCast {
        operation: novarocks_functions::CastOperation,
        child: CompiledExprId,
        cast_mode: novarocks_type_contract::TrinoCastMode,
    },
    /// Ordered physical Boolean occurrences, without introducing binary
    /// intermediate definitions or changing the checked invocation graph.
    NaryAnd {
        args: Vec<CompiledExprId>,
    },
    NaryOr {
        args: Vec<CompiledExprId>,
    },
    IsNull(CompiledExprId),
    IsNotNull(CompiledExprId),
    Case {
        ieee_float_equality: bool,
        has_case_expr: bool,
        has_else_expr: bool,
        children: Vec<CompiledExprId>,
    },
    /// Compiled call shape. Its exact contract, implementation and control
    /// belong to the mandatory per-use ProgramResolvedCalls table.
    BoundCall {
        args: Vec<CompiledExprId>,
    },
}

impl StaticExprKind {
    fn try_for_each_reference<E>(
        &self,
        mut visit: impl FnMut(CompiledExprId) -> Result<(), E>,
    ) -> Result<(), E> {
        match self {
            Self::Constant(_)
            | Self::Input
            | Self::LocalValue { .. }
            | Self::LambdaParameter { .. } => {}
            Self::Lambda { body: child }
            | Self::PreparedCast { child, .. }
            | Self::IsNull(child)
            | Self::IsNotNull(child) => visit(*child)?,
            Self::Let {
                value: a, body: b, ..
            } => {
                visit(*a)?;
                visit(*b)?;
            }
            Self::NaryAnd { args: children }
            | Self::NaryOr { args: children }
            | Self::Case { children, .. }
            | Self::BoundCall { args: children } => {
                for id in children {
                    visit(*id)?;
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug)]
pub struct StaticExprNode {
    kind: StaticExprKind,
    value_type: novarocks_functions::FunctionValueType,
}
impl StaticExprNode {
    /// Save the exact semantic and physical author with both original holds.
    pub fn new_value_typed(
        kind: StaticExprKind,
        value_type: novarocks_functions::FunctionValueType,
    ) -> Self {
        Self { kind, value_type }
    }
    pub fn value_type(&self) -> Option<&novarocks_functions::FunctionValueType> {
        Some(&self.value_type)
    }
    pub const fn kind(&self) -> &StaticExprKind {
        &self.kind
    }
    pub fn data_type(&self) -> &DataType {
        self.value_type.data_type()
    }
    pub fn field_schema(&self) -> Option<&ValueTypeRef> {
        Some(self.value_type.value_type())
    }
}
#[derive(Clone, Debug)]
pub struct ImmutableExpressions {
    nodes: Arc<[StaticExprNode]>,
    storage: novarocks_type_contract::ValueTypeStorageLifetime,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaticExpressionError {
    RuntimeBoundArena,
    TooManyNodes,
    InvalidReference,
    TooDeep,
    InvalidMetadataArity,
    ConstantTypeMismatch,
}
impl fmt::Display for StaticExpressionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid static expression graph: {self:?}")
    }
}
impl std::error::Error for StaticExpressionError {}
/// Original expression failures and original request-control interruptions stay
/// distinct at pure compilation. The result owns no control capability.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ExpressionsCompileError {
    Expression(StaticExpressionError),
    Control(CompileControlError),
}
impl From<StaticExpressionError> for ExpressionsCompileError {
    fn from(error: StaticExpressionError) -> Self {
        Self::Expression(error)
    }
}
impl From<CompileControlError> for ExpressionsCompileError {
    fn from(error: CompileControlError) -> Self {
        Self::Control(error)
    }
}
impl fmt::Display for ExpressionsCompileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Expression(error) => error.fmt(formatter),
            Self::Control(error) => error.fmt(formatter),
        }
    }
}
impl std::error::Error for ExpressionsCompileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Expression(error) => error,
            Self::Control(error) => error,
        })
    }
}

#[derive(Clone, Copy)]
enum ExpressionObservation {
    Step,
    OpaqueBoundary,
}
impl ImmutableExpressions {
    /// Pure compilation uses the original request control and preserves its first refusal.
    pub fn try_new_for_compile(
        nodes: Vec<StaticExprNode>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ExpressionsCompileError> {
        Self::try_new_for_lowering(nodes, None, control)
    }
    pub(crate) fn try_new_for_lowering(
        nodes: Vec<StaticExprNode>,
        reentry_source_positions: Option<&[Option<u32>]>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ExpressionsCompileError> {
        if reentry_source_positions
            .is_some_and(|positions| !positions.is_empty() && positions.len() != nodes.len())
        {
            return Err(StaticExpressionError::InvalidReference.into());
        }
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let result = Self::try_new_core(
            nodes,
            reentry_source_positions,
            |operation| match operation {
                ExpressionObservation::Step => {
                    work.step().map_err(ExpressionsCompileError::Control)
                }
                ExpressionObservation::OpaqueBoundary => {
                    work.flush().map_err(ExpressionsCompileError::Control)
                }
            },
        );
        if matches!(&result, Err(ExpressionsCompileError::Control(_))) {
            return result;
        }
        work.finish()?;
        result
    }
    fn try_new_core(
        nodes: Vec<StaticExprNode>,
        reentry_source_positions: Option<&[Option<u32>]>,
        mut observe: impl FnMut(ExpressionObservation) -> Result<(), ExpressionsCompileError>,
    ) -> Result<Self, ExpressionsCompileError> {
        let mut depths = Vec::new();
        if reentry_source_positions.is_some() {
            depths
                .try_reserve_exact(nodes.len())
                .map_err(|_| CompileControlError::ResourceExhausted)?;
        }
        for (index, node) in nodes.iter().enumerate() {
            if let StaticExprKind::NaryAnd { args } | StaticExprKind::NaryOr { args } = &node.kind {
                let empty = args.is_empty();
                observe(ExpressionObservation::Step)?;
                if empty {
                    return Err(StaticExpressionError::InvalidMetadataArity.into());
                }
            }
            let mut depth = 1usize;
            node.kind
                .try_for_each_reference(|child| -> Result<(), ExpressionsCompileError> {
                    observe(ExpressionObservation::Step)?;
                    if child.index() >= index {
                        return Err(StaticExpressionError::InvalidReference.into());
                    }
                    if let Some(source_positions) = reentry_source_positions {
                        let shared_position =
                            source_positions.get(index).copied().flatten().is_some_and(
                                |position| {
                                    source_positions.get(child.index()) == Some(&Some(position))
                                },
                            );
                        depth = depth.max(depths[child.index()] + usize::from(!shared_position));
                    }
                    Ok(())
                })?;
            if reentry_source_positions.is_some() {
                if depth > MAX_STATIC_EXPRESSION_DEPTH {
                    return Err(StaticExpressionError::TooDeep.into());
                }
                depths.push(depth);
            }
            observe(ExpressionObservation::Step)?;
            if let StaticExprKind::Constant(value) = &node.kind {
                observe(ExpressionObservation::OpaqueBoundary)?;
                let same = novarocks_type_contract::arrow_data_types_exact(
                    node.data_type(),
                    value.value_type().data_type(),
                );
                observe(ExpressionObservation::OpaqueBoundary)?;
                if !same {
                    return Err(StaticExpressionError::ConstantTypeMismatch.into());
                }
            }
        }
        observe(ExpressionObservation::OpaqueBoundary)?;
        let result = Self {
            nodes: Arc::from(nodes),
            storage: novarocks_type_contract::ValueTypeStorageLifetime::pure(),
        };
        observe(ExpressionObservation::OpaqueBoundary)?;
        Ok(result)
    }
    pub(crate) fn with_storage_lifetime(
        mut self,
        storage: novarocks_type_contract::ValueTypeStorageLifetime,
    ) -> Self {
        self.storage = storage;
        self
    }
    pub fn nodes(&self) -> &[StaticExprNode] {
        &self.nodes
    }
    pub fn node(&self, id: CompiledExprId) -> Option<&StaticExprNode> {
        self.nodes.get(id.index())
    }
}
