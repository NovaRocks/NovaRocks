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

//! The planning description of one row pattern relation. Analysis and plan
//! nodes carry typed expressions. The optimizer carries interned scalars.

use novarocks_scalar_types::{
    RowPattern, RowPatternFold, RowPatternLabel, RowPatternOutput, RowPatternRead, RowPatternSkip,
};

use std::collections::HashSet;

use crate::analysis::{SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::ScalarAggregateSpec;
use crate::optimizer::scalar::{ScalarArena, ScalarId, SortKey};
use crate::optimizer::scalar_expr::collect_column_ids;
use crate::planner::payload::AggregateCall;

/// Reads a value of a navigated row under its own output column.
pub(crate) type PatternRead = RowPatternRead<ColumnId, ColumnId>;

pub(crate) type TypedRowPattern = RowPatternSpec<TypedExpr, SortItem, AggregateCall>;
pub(crate) type ScalarRowPattern = RowPatternSpec<ScalarId, SortKey, ScalarAggregateSpec>;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RowPatternSpec<Expr, Key, Call> {
    /// Direct references to input columns.
    pub partition_by: Vec<Expr>,
    /// Direct references to input columns.
    pub order_by: Vec<Key>,
    /// Canonical names of the primary pattern variables.
    pub labels: Vec<String>,
    pub pattern: RowPattern,
    pub skip: RowPatternSkip,
    pub output: RowPatternOutput,
    /// Values of the row that an aggregate call takes in. Its arguments can
    /// reference no other column.
    pub rows: Vec<PatternRead>,
    /// `definitions` can reference only these and the calls of the conditions.
    pub reads: Vec<PatternRead>,
    /// Conditions of the defined variables. Other variables match every row.
    pub definitions: Vec<(RowPatternLabel, Expr)>,
    /// Values read for every returned row.
    pub measures: Vec<PatternRead>,
    /// Aggregate calls of the conditions and the measures, with their rows.
    pub aggregates: Vec<(Call, RowPatternFold)>,
}

/// The column that holds the result of a call.
pub(crate) trait PatternCall {
    fn output(&self) -> ColumnId;
}

impl PatternCall for AggregateCall {
    fn output(&self) -> ColumnId {
        self.output_column_id
    }
}

impl PatternCall for ScalarAggregateSpec {
    fn output(&self) -> ColumnId {
        self.output_column_id
    }
}

impl<Expr, Key, Call: PatternCall> RowPatternSpec<Expr, Key, Call> {
    /// Carries the same pattern with another expression representation.
    pub(crate) fn try_map<Context, NewExpr, NewKey, NewCall, Error>(
        &self,
        context: &mut Context,
        expr: impl Fn(&mut Context, &Expr) -> Result<NewExpr, Error>,
        key: impl Fn(&mut Context, &Key) -> Result<NewKey, Error>,
        call: impl Fn(&mut Context, &Call) -> Result<NewCall, Error>,
    ) -> Result<RowPatternSpec<NewExpr, NewKey, NewCall>, Error> {
        Ok(RowPatternSpec {
            partition_by: self
                .partition_by
                .iter()
                .map(|value| expr(context, value))
                .collect::<Result<_, _>>()?,
            order_by: self
                .order_by
                .iter()
                .map(|value| key(context, value))
                .collect::<Result<_, _>>()?,
            labels: self.labels.clone(),
            pattern: self.pattern.clone(),
            skip: self.skip.clone(),
            output: self.output,
            rows: self.rows.clone(),
            reads: self.reads.clone(),
            definitions: self
                .definitions
                .iter()
                .map(|(label, value)| Ok((*label, expr(context, value)?)))
                .collect::<Result<_, Error>>()?,
            measures: self.measures.clone(),
            aggregates: self
                .aggregates
                .iter()
                .map(|(value, fold)| Ok((call(context, value)?, fold.clone())))
                .collect::<Result<_, Error>>()?,
        })
    }

    fn all_reads(&self) -> impl Iterator<Item = &PatternRead> {
        self.rows.iter().chain(&self.reads).chain(&self.measures)
    }

    /// Every column that this relation creates.
    pub(crate) fn created_columns(&self) -> impl Iterator<Item = ColumnId> + '_ {
        let calls = self.aggregates.iter().map(|(call, _)| call.output());
        self.all_reads().map(|read| read.output).chain(calls)
    }

    /// Input columns read for the conditions and the measures.
    pub(crate) fn read_sources(&self) -> impl Iterator<Item = ColumnId> + '_ {
        self.all_reads().filter_map(|read| read.source.input())
    }

    /// The columns that conditions can reference.
    pub(crate) fn condition_columns(&self) -> impl Iterator<Item = ColumnId> + '_ {
        let reads = self.reads.iter().map(|read| read.output);
        reads.chain(self.call_outputs(true))
    }

    /// The columns that follow the input columns in the output.
    pub(crate) fn measure_columns(&self) -> impl Iterator<Item = ColumnId> + '_ {
        let measures = self.measures.iter().map(|measure| measure.output);
        measures.chain(self.call_outputs(false))
    }

    fn call_outputs(&self, of_conditions: bool) -> impl Iterator<Item = ColumnId> + '_ {
        self.aggregates
            .iter()
            .filter(move |(_, fold)| fold.extent.is_condition() == of_conditions)
            .map(|(call, _)| call.output())
    }
}

impl ScalarRowPattern {
    /// The columns that conditions and aggregate calls still need when a parent
    /// reads only `needed`. Folding can leave some without a use.
    pub(crate) fn used_columns(
        &self,
        arena: &ScalarArena,
        needed: Option<&HashSet<ColumnId>>,
    ) -> HashSet<ColumnId> {
        let mut used = HashSet::new();
        for (_, condition) in &self.definitions {
            used.extend(collect_column_ids(arena, *condition));
        }
        for (call, fold) in &self.aggregates {
            let output = call.output_column_id;
            let is_used = if fold.extent.is_condition() {
                used.contains(&output)
            } else {
                needed.is_none_or(|needed| needed.contains(&output))
            };
            if is_used {
                used.insert(output);
                for argument in call.source.arguments() {
                    used.extend(collect_column_ids(arena, *argument));
                }
            }
        }
        used
    }
}
