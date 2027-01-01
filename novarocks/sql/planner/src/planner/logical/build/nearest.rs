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

//! Rank eligible pairs by the original candidate expression. The partition
//! identifies a left occurrence even if a join broadcasts that input.

// Design: ADR-0487 (docs/adr/ADR-0487-rank-nearest-candidates-by-left-occurrence.md)

use std::collections::HashMap;

use novarocks_scalar_types::PureCompileControl;

use crate::analysis::{ExprKind, JoinRelation, NearestSpec, SortItem};
use crate::column_id::ColumnRefFactory;
use crate::compiler::SqlCompileError;
use crate::planner::logical::{LogicalJoinNode, LogicalPlanKind, LogicalPlanNode};
use crate::planner::payload::{PlanLimitNode, PlanProjectNode};

use super::decorrelation::Decorrelator;
use super::output::{column_ref, pass_through, plan_output_columns};
use super::query::LogicalQueryContext;
use super::relation::plan_relation_scoped;
use super::subquery::CandidateJoin;

pub(super) fn plan(
    relation: JoinRelation,
    nearest: NearestSpec,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let left = plan_relation_scoped(relation.left, context, factory, control)?;
    let right = plan_relation_scoped(relation.right, context, factory, control)?;
    let mut payload = plan_output_columns(&left)?;
    payload.extend(crate::analysis::schema::planner_columns(&nearest.output));

    let mut rows = Decorrelator::new(nearest.bindings, factory, control);
    let (left, instance) = rows.number_rows(left)?;
    let mut key = nearest.key;
    let candidates = CandidateJoin {
        join: LogicalJoinNode {
            join_type: relation.join_type,
            condition: relation.condition,
            naa_author: None,
        },
        requests: relation.subqueries.into_inner(),
        where_present: nearest.where_present,
        ordering: &key,
    }
    .plan(left, right, context, rows.factory(), control)?;

    // Bind leaves only. MATCH may have widened its operands for comparison.
    // The ordering retains its own calls and casts, and sees NULL for *all*
    // right columns on a miss, including hidden scalar and mark columns.
    let columns: HashMap<_, _> = plan_output_columns(&candidates)?
        .into_iter()
        .map(|column| (column.column_id, column))
        .collect();
    crate::analysis::walk::rewrite_expression(&mut key, &mut |expr| {
        if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
            && let Some(column) = columns.get(column_id)
        {
            *expr = column_ref(column);
        }
        true
    });
    let winner = rows.limit_rows(
        candidates,
        &[instance],
        vec![SortItem {
            expr: key,
            asc: nearest.ascending,
            nulls_first: false,
        }],
        PlanLimitNode {
            requires_order: true,
            limit: Some(1),
            offset: None,
            with_ties: false,
        },
    )?;
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: pass_through(&payload),
            output_qualifier: None,
        }),
        vec![winner],
        None,
    ))
}
