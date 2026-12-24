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

//! Memo table for the Cascades optimizer.
//!
//! The Memo stores equivalence classes (Groups) of expressions (MExprs).
//! Each MExpr holds an Operator and references its children as GroupIds.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};

use super::operator::{LogicalJoinOp, Operator};
use super::property::{ColumnIdSet, EquivalenceClasses};
use super::rule::NewExpr;
use super::statistics::{ColumnStatistic, Confidence, GroundedRows, Statistics};
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::common::CteId;
use crate::common::OutputColumn;
use crate::compiler::SqlCompileError;
use crate::optimizer::scalar::ScalarArena;
use novarocks_scalar_types::CompileCheckpoints;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Core type aliases
// ---------------------------------------------------------------------------

pub(crate) type GroupId = usize;
pub(crate) type MExprId = usize;
pub(crate) type TotalCost = f64;

/// A candidate join order produced by the reorder enumerator, expressed over
/// existing memo groups (leaves) and new join operators (internal nodes).
/// [`crate::optimizer::stats::copy_in_join_tree`] materializes it
/// bottom-up into the memo.
#[derive(Clone, Debug)]
pub(crate) enum JoinTree {
    /// An existing memo group — an "atom" of the flattened join chain.
    Leaf(GroupId),
    /// A join of two subtrees under the given logical join operator.
    Join {
        left: Box<JoinTree>,
        right: Box<JoinTree>,
        op: LogicalJoinOp,
    },
}

// ---------------------------------------------------------------------------
// Memo
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct Memo {
    pub(crate) groups: Vec<Group>,
    /// Mapping from CTE id to the GroupId of the CTEProduce node.
    /// Populated during plan-to-memo conversion so that CTEConsume
    /// nodes can look up the produce group's row count.
    pub(crate) cte_produce_groups: HashMap<CteId, GroupId>,
    /// Column metadata factory threaded from the analyzer. Used by
    /// optimizer rules and codegen to look up column names, types,
    /// and qualifiers from [`ColumnId`]s in distribution specs,
    /// sort keys, and equivalence classes.
    pub(crate) factory: ColumnRefFactory,
    /// Deduplication index for join groups materialized by
    /// [`crate::optimizer::stats::copy_in_join_tree`]. Maps a structural
    /// key `(op debug string, child group ids)` to the existing group, so that
    /// multiple reorder candidates sharing intermediate sub-joins reuse one
    /// group instead of minting duplicates (StarRocks `Memo.groupExpressions`).
    pub(crate) join_group_index: HashMap<(String, Vec<GroupId>), GroupId>,
    /// Join groups that the in-memo reorder pass took ownership of (chains
    /// larger than the exhaustive threshold, for which it injected
    /// multi-candidate orders). `explore` skips `JoinAssociativity` on these so
    /// it does not redundantly re-enumerate orders the reorder pass already
    /// produced (D2: reorder/associativity mutual exclusion).
    pub(crate) reorder_owned_groups: HashSet<GroupId>,
    /// Owns interned scalar expressions for this optimize() call. After M1,
    /// memo operators store only `ScalarId` handles into this arena instead of
    /// owning deep `TypedExpr` trees.
    pub(crate) scalars: ScalarArena,
    pub(crate) hash_join_enabled: bool,
    pub(crate) function_catalog: Option<Arc<dyn crate::compiler::SqlFunctionCatalog>>,
    /// Next expression id. A `Cell` lets a caller take an id while it builds
    /// the expression it is about to hand to the memo.
    next_expr_id: Cell<MExprId>,
}

impl Memo {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::with_scalar_arena(ScalarArena::new())
    }

    pub(crate) fn with_scalar_arena(scalars: ScalarArena) -> Self {
        Self {
            groups: Vec::new(),
            cte_produce_groups: HashMap::new(),
            factory: ColumnRefFactory::new(),
            join_group_index: HashMap::new(),
            reorder_owned_groups: HashSet::new(),
            scalars,
            hash_join_enabled: true,
            function_catalog: None,
            next_expr_id: Cell::new(0),
        }
    }

    pub(crate) fn function_catalog(&self) -> &dyn crate::compiler::SqlFunctionCatalog {
        self.function_catalog
            .as_deref()
            .expect("function catalog must be installed before optimizer exploration")
    }

    /// Create a new group containing a single expression. Returns the new GroupId.
    pub(crate) fn new_group(&mut self, expr: MExpr) -> GroupId {
        let id = self.groups.len();
        let mut group = Group {
            id,
            logical_exprs: Vec::new(),
            physical_exprs: Vec::new(),
            logical_props: None,
            logical_index: ExprIndex::default(),
            physical_index: ExprIndex::default(),
        };
        group.push(expr);
        self.groups.push(group);
        id
    }

    /// Add an alternative expression to an existing group, unless the group
    /// already holds the same operator over the same children. Returns whether
    /// the expression was added. Equal expressions in other groups are
    /// independent and are never consulted.
    pub(crate) fn add_expr_to_group(
        &mut self,
        group_id: GroupId,
        expr: NewExpr,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, SqlCompileError> {
        if self
            .find_expr(group_id, &expr.op, &expr.children, work)?
            .is_some()
        {
            return Ok(false);
        }
        let expr = MExpr {
            id: self.next_expr_id(),
            op: expr.op,
            children: expr.children,
        };
        self.groups[group_id].push(expr);
        Ok(true)
    }

    /// Position of an expression inside one group, in the logical or physical
    /// list according to `op`. A join is found by its children and its
    /// `LogicalJoinOp`, whose condition is an interned [`ScalarId`].
    ///
    /// [`ScalarId`]: crate::optimizer::scalar::ScalarId
    pub(crate) fn find_expr(
        &mut self,
        group_id: GroupId,
        op: &Operator,
        children: &[GroupId],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<usize>, SqlCompileError> {
        let group = &mut self.groups[group_id];
        if op.is_physical() {
            group
                .physical_index
                .find(&group.physical_exprs, op, children, work)
        } else {
            group
                .logical_index
                .find(&group.logical_exprs, op, children, work)
        }
    }

    /// Replace a logical expression in place, keeping its position and id. The
    /// group forgets its index, so later lookups only see the new content.
    pub(crate) fn replace_logical_expr(
        &mut self,
        group_id: GroupId,
        ordinal: usize,
        replacement: NewExpr,
    ) {
        let group = &mut self.groups[group_id];
        let expr = &mut group.logical_exprs[ordinal];
        expr.op = replacement.op;
        expr.children = replacement.children;
        group.logical_index = ExprIndex::default();
    }

    /// Append an alternative without looking for an equal one. Fixtures use it
    /// to build groups whose member count matters more than their content.
    #[cfg(test)]
    pub(crate) fn push_alternative(&mut self, group_id: GroupId, expr: MExpr) {
        self.groups[group_id].push(expr);
    }

    /// Allocate an expression id. Every call returns a new one.
    pub(crate) fn next_expr_id(&self) -> MExprId {
        let id = self.next_expr_id.get();
        self.next_expr_id.set(id + 1);
        id
    }
}

// ---------------------------------------------------------------------------
// Group
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct Group {
    #[allow(dead_code)]
    pub(crate) id: GroupId,
    pub(crate) logical_exprs: Vec<MExpr>,
    pub(crate) physical_exprs: Vec<MExpr>,
    /// Logical properties derived from the first logical expression.
    pub(crate) logical_props: Option<LogicalProperties>,
    logical_index: ExprIndex,
    physical_index: ExprIndex,
}

impl Group {
    fn push(&mut self, expr: MExpr) {
        if expr.op.is_physical() {
            self.physical_exprs.push(expr);
        } else {
            self.logical_exprs.push(expr);
        }
    }
}

/// Finds an expression in one group's logical or physical list by its children.
///
/// The index is empty until the first lookup and then covers whatever the list
/// has gained since, so building a memo costs nothing here. It stores positions
/// only: the operator is always compared with the live expression. Lists only
/// grow, and the one in-place change of children goes through
/// [`Memo::replace_logical_expr`], which drops the index.
#[derive(Clone, Debug, Default)]
struct ExprIndex {
    by_children: HashMap<Vec<GroupId>, Vec<usize>>,
    /// Length of the list prefix already present in `by_children`.
    indexed: usize,
}

impl ExprIndex {
    fn find(
        &mut self,
        exprs: &[MExpr],
        op: &Operator,
        children: &[GroupId],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Option<usize>, SqlCompileError> {
        while let Some(expr) = exprs.get(self.indexed) {
            work.step()?;
            match self.by_children.get_mut(expr.children.as_slice()) {
                Some(positions) => positions.push(self.indexed),
                None => {
                    self.by_children
                        .insert(expr.children.clone(), vec![self.indexed]);
                }
            }
            self.indexed += 1;
        }
        for &position in self.by_children.get(children).into_iter().flatten() {
            work.step()?;
            if exprs[position].op == *op {
                return Ok(Some(position));
            }
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Logical properties
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct LogicalProperties {
    pub(crate) output_columns: Vec<OutputColumn>,
    pub(crate) grounded_rows: GroundedRows,
    pub(crate) row_layout: Vec<ColumnId>,
    pub(crate) filter: Option<Arc<super::stats::FilterEvidence>>,
    pub(crate) row_count: f64,
    pub(crate) row_count_confidence: Confidence,
    pub(crate) column_statistics: HashMap<ColumnId, ColumnStatistic>,
    pub(crate) equivalence_classes: EquivalenceClasses,
    pub(crate) unique_columns: Vec<ColumnIdSet>,
}

impl LogicalProperties {
    pub(crate) fn statistics(&self) -> Statistics {
        Statistics {
            grounded_rows: self.grounded_rows,
            row_layout: self.row_layout.clone(),
            filter: self.filter.clone(),
            column_statistics: self.column_statistics.clone(),
            output_row_count: self.row_count,
            row_count_confidence: self.row_count_confidence,
        }
    }
    pub(crate) fn from_statistics(output_columns: Vec<OutputColumn>, stats: Statistics) -> Self {
        Self {
            output_columns,
            row_count: stats.output_row_count,
            grounded_rows: stats.grounded_rows,
            row_layout: stats.row_layout,
            filter: stats.filter,
            row_count_confidence: stats.row_count_confidence,
            column_statistics: stats.column_statistics,
            equivalence_classes: Default::default(),
            unique_columns: Vec::new(),
        }
    }
    #[cfg(test)]
    pub(crate) fn new(output_columns: Vec<OutputColumn>, row_count: f64) -> Self {
        Self {
            row_layout: output_columns.iter().map(|c| c.column_id).collect(),
            grounded_rows: GroundedRows::known(row_count),
            filter: None,
            output_columns,
            row_count,
            row_count_confidence: Confidence::Fallback,
            column_statistics: HashMap::new(),
            equivalence_classes: EquivalenceClasses::default(),
            unique_columns: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// MExpr (memo expression)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) struct MExpr {
    #[allow(dead_code)]
    pub(crate) id: MExprId,
    pub(crate) op: Operator,
    pub(crate) children: Vec<GroupId>,
}

#[cfg(test)]
mod tests;
