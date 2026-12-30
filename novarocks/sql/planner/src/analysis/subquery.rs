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

//! A query block owns its occurrences. A result symbol can be consumed by
//! several expressions, for example a SELECT item reused as a grouping key.

use super::{AnalyzedOutputField, AnalyzedProjectItem, Lateral, ResolvedQuery, TypedExpr};
use crate::binding::SqlFunctionBinding;
use crate::column_id::ColumnId;
use novarocks_sql_parser::Span;

#[derive(Clone, Debug)]
pub(crate) struct BoundSubquery<Q = ResolvedQuery> {
    pub origin: Span,
    pub update_target: bool,
    pub output_column: AnalyzedOutputField,
    pub inner: Q,
    pub aliases: Vec<(ColumnId, AnalyzedOutputField)>,
    pub outer_columns: Vec<ColumnId>,
    pub bindings: Option<Box<Lateral>>,
    pub operation: SubqueryOperation,
}

#[derive(Clone, Debug)]
pub(crate) enum SubqueryOperation {
    Scalar {
        result: Box<TypedExpr>,
        text: String,
    },
    Exists {
        count: Option<Box<MatchCount>>,
    },
    Compare(Box<SetComparison>),
}

#[derive(Clone, Debug)]
pub(crate) struct SetComparison {
    pub shared: Option<AnalyzedProjectItem>,
    pub probe: TypedExpr,
    pub probe_column: AnalyzedOutputField,
    pub reference: TypedExpr,
    pub reference_column: AnalyzedOutputField,
    pub reduction: Reduction,
}

#[derive(Clone, Debug)]
pub(crate) enum Reduction {
    Membership {
        equality: SqlFunctionBinding,
        identical: SqlFunctionBinding,
        count: Option<Box<MatchCount>>,
        canonical: Option<Box<[SqlFunctionBinding; 2]>>,
    },
    Bounds {
        aggregates: Vec<AnalyzedProjectItem>,
        result: TypedExpr,
    },
}

impl<Q> BoundSubquery<Q> {
    pub(crate) fn probe(&self) -> Option<&TypedExpr> {
        match &self.operation {
            SubqueryOperation::Compare(comparison) => Some(
                comparison
                    .shared
                    .as_ref()
                    .map_or(&comparison.probe, |item| &item.expr),
            ),
            _ => None,
        }
    }

    pub(crate) fn probe_mut(&mut self) -> Option<&mut TypedExpr> {
        match &mut self.operation {
            SubqueryOperation::Compare(comparison) => Some(
                comparison
                    .shared
                    .as_mut()
                    .map_or(&mut comparison.probe, |item| &mut item.expr),
            ),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MatchCount {
    pub count_if: SqlFunctionBinding,
    pub positive: SqlFunctionBinding,
}
