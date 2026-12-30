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

use super::*;

/// Bind by position before correlation adds any private outputs. A repeated
/// SELECT expression can have distinct output symbols after planning.
pub(super) fn bind_fields(
    expr: &mut TypedExpr,
    plan: &LogicalPlanNode,
) -> Result<(), SqlCompileError> {
    let fields = plan_output_columns(plan)?;
    let mut visible = fields.iter().filter(|field| !field.is_internal);
    let mut missing = false;
    crate::analysis::walk::rewrite_expression(expr, &mut |node| {
        if matches!(node.kind, ExprKind::ColumnRef { .. }) {
            if let Some(field) = visible.next() {
                node.kind = column_ref(field).kind;
            } else {
                missing = true;
            }
            return false;
        }
        true
    });
    if missing || visible.next().is_some() {
        return Err("subquery output degree changed during planning".into());
    }
    Ok(())
}

pub(super) fn plan(
    d: Option<&mut Decorrelator<'_>>,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
    mut result: TypedExpr,
    text: &str,
    output: &AnalyzedOutputField,
) -> ResultPlan {
    bind_fields(&mut result, &right)?;
    let items = pass_through(&plan_output_columns(&left)?);
    let input = match d {
        Some(d) => d.scalar(left, right, text)?,
        None => super::super::decorrelation::independent_scalar(left, right, text)?,
    };
    Ok(project(input, items, output, result))
}
