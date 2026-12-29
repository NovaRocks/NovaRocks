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

use std::cell::RefCell;
use std::sync::Arc;

use novarocks_functions::{ConstantValue, PureEngineFunctionCatalog};
use novarocks_scalar_types::PureCompileControl;
use novarocks_sql_parser::{Span, ast};

use super::{CompileNeedId, PreparedRequiredConstant, SqlCompileControl, SqlCompileError};
use crate::analyze_error::AnalyzeError;

#[derive(Clone, Debug)]
pub struct RelationArgumentNeed {
    id: CompileNeedId,
    prepared: Arc<PreparedRequiredConstant>,
}

impl PartialEq for RelationArgumentNeed {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && Arc::ptr_eq(&self.prepared, &other.prepared)
    }
}

impl RelationArgumentNeed {
    pub const fn id(&self) -> CompileNeedId {
        self.id
    }

    pub fn prepared(&self) -> &PreparedRequiredConstant {
        &self.prepared
    }
}

#[derive(Debug)]
pub struct RelationArgumentFact {
    need: RelationArgumentNeed,
    value: ConstantValue,
}

impl RelationArgumentFact {
    pub fn from_evaluated(
        need: &RelationArgumentNeed,
        value: ConstantValue,
    ) -> Result<Self, SqlCompileError> {
        let control = need.prepared().control();
        control.check()?;
        let expected = need.prepared().value_type();
        if !value
            .value_type()
            .exactly_equals_checked_observed(expected, || {
                control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
            })?
        {
            return Err(SqlCompileError::InvalidRequest(
                "relation argument fact differs from the prepared type".into(),
            ));
        }
        Ok(Self {
            need: need.clone(),
            value,
        })
    }

    pub const fn id(&self) -> CompileNeedId {
        self.need.id
    }

    pub(super) fn matches(&self, need: &RelationArgumentNeed) -> bool {
        self.need == *need
    }
}

/// Each entry is one visit by the original relation analyzer. The order is
/// taken from its real CTE/view expansion, so equal spans and identical
/// expressions in different appearances remain separate computations.
pub(crate) struct RelationArgumentOccurrence {
    syntax: Vec<(usize, ast::Expr)>,
    span: Span,
    arguments: Vec<RelationArgumentNeed>,
}

// Design: ADR-0255 (docs/adr/ADR-0255-collection-calls-and-relational-sequence.md)
pub(crate) enum RelationArgumentPass {
    SchemaOnly(Arc<PureEngineFunctionCatalog>),
    Request(RefCell<RelationArgumentRequestPass>),
    Resume(RefCell<std::vec::IntoIter<(RelationArgumentOccurrence, Vec<ConstantValue>)>>),
}

pub(crate) struct RelationArgumentRequestPass {
    sealed: Arc<PureEngineFunctionCatalog>,
    next_id: u32,
    occurrences: Vec<RelationArgumentOccurrence>,
}

impl RelationArgumentPass {
    pub(crate) fn request(sealed: Arc<PureEngineFunctionCatalog>, first_id: u32) -> Self {
        Self::Request(RefCell::new(RelationArgumentRequestPass {
            sealed,
            next_id: first_id,
            occurrences: Vec::new(),
        }))
    }

    /// The value of each supplied argument, once the statement evaluated them.
    /// `None` while this pass only finds out which schema the query has.
    pub(crate) fn visit(
        &self,
        supplied: Vec<(usize, &ast::Expr)>,
        span: Span,
        mut prepare: impl FnMut(
            &ast::Expr,
            Arc<PureEngineFunctionCatalog>,
        ) -> Result<PreparedRequiredConstant, AnalyzeError>,
    ) -> Result<Option<Vec<ConstantValue>>, AnalyzeError> {
        match self {
            Self::SchemaOnly(sealed) => {
                // A stored definition keeps its original syntax. Its reading
                // statement requests and evaluates the actual arguments.
                for (_, expression) in supplied {
                    prepare(expression, Arc::clone(sealed))?;
                }
                Ok(None)
            }
            Self::Request(request) => {
                let mut request = request.borrow_mut();
                let mut arguments = Vec::with_capacity(supplied.len());
                for (_, expression) in &supplied {
                    let prepared = prepare(expression, Arc::clone(&request.sealed))?;
                    let id = CompileNeedId::new(request.next_id);
                    request.next_id = request.next_id.checked_add(1).ok_or_else(|| {
                        AnalyzeError::internal("relation argument identity overflow")
                    })?;
                    arguments.push(RelationArgumentNeed {
                        id,
                        prepared: Arc::new(prepared),
                    });
                }
                request.occurrences.push(RelationArgumentOccurrence {
                    syntax: supplied
                        .into_iter()
                        .map(|(slot, expr)| (slot, expr.clone()))
                        .collect(),
                    span,
                    arguments,
                });
                Ok(None)
            }
            Self::Resume(resume) => {
                let (occurrence, values) = resume.borrow_mut().next().ok_or_else(|| {
                    AnalyzeError::internal("missing requested relation argument occurrence")
                })?;
                if occurrence.span != span
                    || !occurrence
                        .syntax
                        .iter()
                        .map(|(slot, expr)| (*slot, expr))
                        .eq(supplied.iter().copied())
                {
                    return Err(AnalyzeError::internal(
                        "changed relation argument occurrence",
                    ));
                }
                Ok(Some(values))
            }
        }
    }

    pub(super) fn has_requests(&self) -> bool {
        matches!(self, Self::Request(request) if !request.borrow().occurrences.is_empty())
    }

    pub(super) fn into_requests(self) -> (Vec<RelationArgumentOccurrence>, u32) {
        let Self::Request(state) = self else {
            unreachable!("request pass created by the completion driver")
        };
        let state = state.into_inner();
        (state.occurrences, state.next_id)
    }

    pub(super) fn needs(occurrences: &[RelationArgumentOccurrence]) -> Box<[RelationArgumentNeed]> {
        occurrences
            .iter()
            .flat_map(|occurrence| occurrence.arguments.iter().cloned())
            .collect()
    }

    pub(super) fn resume(
        occurrences: Vec<RelationArgumentOccurrence>,
        facts: Box<[RelationArgumentFact]>,
        control: &SqlCompileControl,
    ) -> Result<Self, SqlCompileError> {
        let mut values: std::collections::BTreeMap<_, _> = facts
            .into_vec()
            .into_iter()
            .map(|fact| (fact.id(), fact.value))
            .collect();
        let mut resolved = Vec::with_capacity(occurrences.len());
        for occurrence in occurrences {
            let mut supplied = Vec::with_capacity(occurrence.arguments.len());
            for need in &occurrence.arguments {
                control.check()?;
                supplied.push(values.remove(&need.id()).ok_or_else(|| {
                    SqlCompileError::InvalidRequest("missing relation argument fact".into())
                })?);
            }
            resolved.push((occurrence, supplied));
        }
        Ok(Self::Resume(RefCell::new(resolved.into_iter())))
    }

    pub(crate) fn check_consumed(&self) -> Result<(), SqlCompileError> {
        if let Self::Resume(results) = self
            && results.borrow().len() != 0
        {
            return Err(SqlCompileError::InvalidRequest(
                "unused relation argument occurrence facts".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn validate_range(
    [start, stop, step]: [i64; 3],
    span: Span,
) -> Result<[i64; 3], AnalyzeError> {
    if start == stop {
        return Ok([start, stop, 1]);
    }
    if step == 0 || (step > 0) != (start < stop) {
        return Err(AnalyzeError::invalid_function_argument(
            "Table function sequence step must advance from start towards stop",
            span,
        ));
    }
    Ok([start, stop, step])
}
