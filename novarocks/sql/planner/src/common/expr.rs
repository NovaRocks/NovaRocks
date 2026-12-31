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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    Cross,
    LeftSemi,
    RightSemi,
    LeftAnti,
    RightAnti,
    NullAwareLeftAnti,
    /// Preserves each probe row and adds its membership or existence result.
    LeftMark {
        mark: crate::column_id::ColumnId,
        nullable: bool,
    },
}

impl JoinKind {
    /// The kind a physical plan records, and the one its legality rules read.
    pub(crate) const fn physical(self) -> novarocks_physical_plan::JoinKind {
        use novarocks_physical_plan::JoinKind as Physical;
        match self {
            Self::LeftMark { .. } => Physical::LeftMark,
            Self::Cross => Physical::Cross,
            Self::Inner => Physical::Inner,
            Self::LeftOuter => Physical::LeftOuter,
            Self::RightOuter => Physical::RightOuter,
            Self::FullOuter => Physical::FullOuter,
            Self::LeftSemi => Physical::LeftSemi,
            Self::RightSemi => Physical::RightSemi,
            Self::LeftAnti => Physical::LeftAnti,
            Self::RightAnti => Physical::RightAnti,
            Self::NullAwareLeftAnti => Physical::NullAwareLeftAnti,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct LambdaParam {
    pub name: String,
    pub slot_id: i32,
    pub value_type: novarocks_scalar_types::FunctionValueType,
}

pub use novarocks_scalar_types::WindowFrameUnits as WindowFrameType;
use novarocks_scalar_types::{WindowFrameExclusion, WindowFrameOffset};
type FrameInput = novarocks_sql_parser::ast::AstBox<crate::analysis::TypedExpr>;
pub type WindowBound<T = FrameInput> = novarocks_scalar_types::WindowBound<WindowFrameOffset<T>>;

/// An arithmetic operand can be coerced by a selected function as well as
/// an ordinary CAST. Preserve that binding when replacing its input.
pub(crate) fn range_operand_conversion(binding: &crate::binding::SqlFunctionBinding) -> bool {
    use crate::binding::SqlResultConstraintOrigin::*;
    matches!(
        binding.result_constraint_origin(),
        OperatorDecimalFloatCoercion | ValueDomainConversion { .. } | TemporalSelected { .. }
    )
}

/// Local identity of a named frame. Cloning a reference preserves the
/// definition even when its expressions are volatile. Inline frames never share it.
#[derive(Clone, Debug, Default)]
pub(crate) struct WindowFrameSource(std::sync::Arc<()>);

impl WindowFrameSource {
    pub(crate) fn identity(&self) -> usize {
        std::sync::Arc::as_ptr(&self.0).addr()
    }
}

impl PartialEq for WindowFrameSource {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for WindowFrameSource {}

impl std::hash::Hash for WindowFrameSource {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.identity(), state);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowFrame<T = FrameInput> {
    pub(crate) source: Option<WindowFrameSource>,
    pub frame_type: WindowFrameType,
    pub start: WindowBound<T>,
    pub end: WindowBound<T>,
    pub exclusion: WindowFrameExclusion,
}

impl<T> WindowFrame<T> {
    pub(crate) fn inputs(&self) -> impl Iterator<Item = &T> {
        [&self.start, &self.end]
            .into_iter()
            .flat_map(|bound| match bound {
                WindowBound::Preceding(offset) | WindowBound::Following(offset) => match offset {
                    WindowFrameOffset::Count(value) => [Some(value), None],
                    WindowFrameOffset::Range {
                        boundary,
                        comparison_key,
                    } => [Some(boundary), Some(comparison_key)],
                },
                _ => [None, None],
            })
            .flatten()
    }
    pub(crate) fn inputs_mut(&mut self) -> impl Iterator<Item = &mut T> {
        [&mut self.start, &mut self.end]
            .into_iter()
            .flat_map(|bound| match bound {
                WindowBound::Preceding(offset) | WindowBound::Following(offset) => match offset {
                    WindowFrameOffset::Count(value) => [Some(value), None],
                    WindowFrameOffset::Range {
                        boundary,
                        comparison_key,
                    } => [Some(boundary), Some(comparison_key)],
                },
                _ => [None, None],
            })
            .flatten()
    }
    pub(crate) fn shape(&self) -> novarocks_scalar_types::WindowFrame<()> {
        novarocks_scalar_types::WindowFrame {
            units: self.frame_type,
            start: self.start.shape(),
            end: self.end.shape(),
            exclusion: self.exclusion,
        }
    }
    pub(crate) fn try_map<R, E>(
        &self,
        mut f: impl FnMut(&T) -> Result<R, E>,
    ) -> Result<WindowFrame<R>, E> {
        let mut offset = |input: &WindowFrameOffset<T>| -> Result<_, E> {
            Ok(match input {
                WindowFrameOffset::Count(value) => WindowFrameOffset::Count(f(value)?),
                WindowFrameOffset::Range {
                    boundary,
                    comparison_key,
                } => WindowFrameOffset::Range {
                    boundary: f(boundary)?,
                    comparison_key: f(comparison_key)?,
                },
            })
        };
        let mut bound = |b: &WindowBound<T>| -> Result<WindowBound<R>, E> {
            Ok(match b {
                WindowBound::Preceding(v) => WindowBound::Preceding(offset(v)?),
                WindowBound::Following(v) => WindowBound::Following(offset(v)?),
                WindowBound::CurrentRow => WindowBound::CurrentRow,
                WindowBound::UnboundedPreceding => WindowBound::UnboundedPreceding,
                WindowBound::UnboundedFollowing => WindowBound::UnboundedFollowing,
            })
        };
        Ok(WindowFrame {
            source: self.source.clone(),
            frame_type: self.frame_type,
            start: bound(&self.start)?,
            end: bound(&self.end)?,
            exclusion: self.exclusion,
        })
    }
}

pub use novarocks_expression::typing::LiteralValue;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    EqForNull,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum BooleanOp {
    And,
    Or,
    /// AND produced by BETWEEN, planned as one predicate.
    ExpandedConjunction,
}

impl BooleanOp {
    pub(crate) const fn sql(self) -> &'static str {
        match self {
            Self::And | Self::ExpandedConjunction => "AND",
            Self::Or => "OR",
        }
    }
}

impl JoinKind {
    pub(crate) fn mark_output(self) -> Option<crate::common::OutputColumn> {
        let Self::LeftMark { mark, nullable } = self else {
            return None;
        };
        Some(crate::common::OutputColumn {
            column_id: mark,
            name: format!("__in_mark_{}", mark.0),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Boolean,
                nullable,
            ),
            is_internal: true,
        })
    }
}
