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
    RowPattern, RowPatternLabel, RowPatternOutput, RowPatternRead, RowPatternSkip,
};

use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarId};

/// Reads a value of a navigated row under its own output column.
pub(crate) type PatternRead = RowPatternRead<ColumnId, ColumnId>;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RowPatternSpec<Expr, Key> {
    /// Direct references to input columns.
    pub partition_by: Vec<Expr>,
    /// Direct references to input columns.
    pub order_by: Vec<Key>,
    /// Canonical names of the primary pattern variables.
    pub labels: Vec<String>,
    pub pattern: RowPattern,
    pub skip: RowPatternSkip,
    pub output: RowPatternOutput,
    /// The only columns that `definitions` can reference.
    pub reads: Vec<PatternRead>,
    /// Conditions of the defined variables. Other variables match every row.
    pub definitions: Vec<(RowPatternLabel, Expr)>,
    /// Values read for every returned row.
    pub measures: Vec<PatternRead>,
}

impl<Expr, Key> RowPatternSpec<Expr, Key> {
    /// Carries the same pattern with another expression representation.
    pub(crate) fn try_map<Context, NewExpr, NewKey, Error>(
        &self,
        context: &mut Context,
        expr: impl Fn(&mut Context, &Expr) -> Result<NewExpr, Error>,
        key: impl Fn(&mut Context, &Key) -> Result<NewKey, Error>,
    ) -> Result<RowPatternSpec<NewExpr, NewKey>, Error> {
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
            reads: self.reads.clone(),
            definitions: self
                .definitions
                .iter()
                .map(|(label, value)| Ok((*label, expr(context, value)?)))
                .collect::<Result<_, Error>>()?,
            measures: self.measures.clone(),
        })
    }

    /// Every column that this relation creates.
    pub(crate) fn created_columns(&self) -> impl Iterator<Item = ColumnId> + '_ {
        self.reads
            .iter()
            .chain(&self.measures)
            .map(|read| read.output)
    }

    /// Input columns read for the conditions and the measures.
    pub(crate) fn read_sources(&self) -> impl Iterator<Item = ColumnId> + '_ {
        self.reads
            .iter()
            .chain(&self.measures)
            .filter_map(|read| read.source.input())
    }
}

impl<Key> RowPatternSpec<ScalarId, Key> {
    /// Read columns that a condition still references. Folding can leave some
    /// without a use.
    pub(crate) fn used_reads(&self, arena: &ScalarArena) -> HashSet<ColumnId> {
        self.definitions
            .iter()
            .flat_map(|(_, condition)| {
                crate::optimizer::scalar_expr::collect_column_ids(arena, *condition)
            })
            .collect()
    }
}
