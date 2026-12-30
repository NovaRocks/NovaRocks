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

use crate::compiler::SqlCompileError;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use crate::common::CteId;
use crate::common::{JoinKind, OutputColumn};
use crate::optimizer::operator::{Operator, ProjectOp, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ColumnDisplay, ScalarArena, ScalarNode};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, Default)]
pub(crate) struct CTEContext {
    pub produces: HashSet<CteId>,
    pub consume_count: HashMap<CteId, usize>,
}

// One counter belongs to the complete invocation, including replacement
// traversal and output adaptation. It observes the caller's policy; it is not
// a separate work allowance or memory wallet.
struct CteWork<'a> {
    control: &'a dyn PureCompileControl,
    checkpoints: CompileCheckpoints<'a>,
}
impl<'a> CteWork<'a> {
    fn try_new(control: &'a dyn PureCompileControl) -> Result<Self, SqlCompileError> {
        Ok(Self {
            control,
            checkpoints: CompileCheckpoints::try_new(control, CompilePhase::Validate)?,
        })
    }
    fn step(&mut self) -> Result<(), SqlCompileError> {
        self.checkpoints.step().map_err(SqlCompileError::from)
    }
    fn finish(self) -> Result<(), SqlCompileError> {
        self.checkpoints.finish().map_err(SqlCompileError::from)
    }
    // Nested Arrow comparisons/operator payload clones remain opaque
    // owner operations. These observations do not prove internal cooperation.
    fn opaque<T>(&mut self, operation: impl FnOnce() -> T) -> Result<T, SqlCompileError> {
        self.control.checkpoint(CompilePhase::Validate, 0)?;
        let value = operation();
        self.control.checkpoint(CompilePhase::Validate, 0)?;
        self.step()?;
        Ok(value)
    }
}

/// Count the references the query can reach. A definition is entered at its
/// first reference, so what an unused definition reads does not count.
pub(crate) fn collect_cte_counts(
    expr: &OptExpr,
    control: &dyn PureCompileControl,
) -> Result<CTEContext, SqlCompileError> {
    let mut work = CteWork::try_new(control)?;
    let mut ctx = CTEContext::default();
    let mut definitions = HashMap::new();
    let mut pending = vec![expr];
    while let Some(expr) = pending.pop() {
        work.step()?;
        match &expr.op {
            Operator::LogicalCTEAnchor(node) => {
                ctx.produces.insert(node.cte_id);
                definitions.insert(node.cte_id, expr.child(0));
                pending.push(expr.child(1));
                continue;
            }
            Operator::LogicalCTEConsume(node) => {
                let count = ctx.consume_count.entry(node.cte_id).or_insert(0);
                *count = count
                    .checked_add(1)
                    .ok_or(SqlCompileError::ResourceExhausted)?;
                pending.extend(definitions.remove(&node.cte_id));
                continue;
            }
            Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => {
                return Err(SqlCompileError::Compilation(
                    "imv marker leaked into non-IMV plan".to_string(),
                ));
            }
            _ => {}
        }
        // Reverse push preserves the original left-to-right visit order.
        for child in expr.children.iter().rev() {
            work.step()?;
            pending.push(child);
        }
    }
    work.finish()?;
    Ok(ctx)
}

pub(crate) fn shared_producer(consume_count: usize) -> bool {
    consume_count > 1
}

pub(crate) fn inline_single_use_ctes(
    expr: OptExpr,
    ctx: &CTEContext,
    scalars: &mut ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<OptExpr, SqlCompileError> {
    let mut work = CteWork::try_new(control)?;
    let output = inline_ctes(expr, ctx, scalars, &mut work)?;
    work.finish()?;
    Ok(output)
}

fn inline_ctes(
    mut expr: OptExpr,
    ctx: &CTEContext,
    scalars: &mut ScalarArena,
    work: &mut CteWork<'_>,
) -> Result<OptExpr, SqlCompileError> {
    work.step()?;
    match &expr.op {
        Operator::LogicalCTEAnchor(node) => {
            let cte_id = node.cte_id;
            let mut children = std::mem::take(&mut expr.children);
            let produce = inline_ctes(children.remove(0), ctx, scalars, work)?;
            let consumer = inline_ctes(children.remove(0), ctx, scalars, work)?;
            let consume_count = ctx.consume_count.get(&cte_id).copied().unwrap_or(0);
            // Preserve the existing single-use versus MultiCast decision.
            if ctx.produces.contains(&cte_id) && !shared_producer(consume_count) {
                let produce_input = if matches!(&produce.op,
                    Operator::LogicalCTEProduce(node) if node.cte_id == cte_id)
                {
                    into_single_child(produce)
                } else {
                    produce
                };
                replace_cte_consume(consumer, cte_id, &produce_input, scalars, work)
            } else {
                expr.children = vec![produce, consumer];
                Ok(expr)
            }
        }
        Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => Err(
            SqlCompileError::Compilation("imv marker leaked into non-IMV plan".to_string()),
        ),
        _ => {
            let mut children = Vec::with_capacity(expr.children.len());
            for child in std::mem::take(&mut expr.children) {
                children.push(inline_ctes(child, ctx, scalars, work)?);
            }
            expr.children = children;
            Ok(expr)
        }
    }
}

fn clone_replacement(expr: &OptExpr, work: &mut CteWork<'_>) -> Result<OptExpr, SqlCompileError> {
    work.step()?;
    let op = work.opaque(|| expr.op.clone())?;
    let required_output_columns = if let Some(columns) = &expr.required_output_columns {
        let mut cloned = HashSet::with_capacity(columns.len());
        for column in columns {
            work.step()?;
            cloned.insert(*column);
        }
        Some(cloned)
    } else {
        None
    };
    let mut children = Vec::with_capacity(expr.children.len());
    for child in &expr.children {
        children.push(clone_replacement(child, work)?);
    }
    Ok(OptExpr {
        op,
        children,
        required_output_columns,
    })
}

fn replace_cte_consume(
    mut expr: OptExpr,
    cte_id: CteId,
    replacement: &OptExpr,
    scalars: &mut ScalarArena,
    work: &mut CteWork<'_>,
) -> Result<OptExpr, SqlCompileError> {
    work.step()?;
    match &expr.op {
        Operator::LogicalCTEConsume(node) if node.cte_id == cte_id => {
            work.opaque(|| node.validate_mapping())?
                .map_err(SqlCompileError::Compilation)?;
            adapt_cte_replacement_output_with_qualifier(
                clone_replacement(replacement, work)?,
                &node.output_columns,
                &node.producer_column_ids,
                Some(&node.alias),
                scalars,
                work,
            )
        }
        Operator::LogicalCTEConsume(_) => Ok(expr),
        Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => Err(
            SqlCompileError::Compilation("imv marker leaked into non-IMV plan".to_string()),
        ),
        _ => {
            let mut children = Vec::with_capacity(expr.children.len());
            for child in std::mem::take(&mut expr.children) {
                children.push(replace_cte_consume(
                    child,
                    cte_id,
                    replacement,
                    scalars,
                    work,
                )?);
            }
            expr.children = children;
            Ok(expr)
        }
    }
}

fn into_single_child(mut expr: OptExpr) -> OptExpr {
    assert_eq!(expr.children.len(), 1, "expected one logical plan child");
    expr.children.remove(0)
}

fn clone_columns(
    columns: &[OutputColumn],
    work: &mut CteWork<'_>,
) -> Result<Vec<OutputColumn>, SqlCompileError> {
    let mut output = Vec::with_capacity(columns.len());
    for column in columns {
        output.push(work.opaque(|| column.clone())?);
    }
    Ok(output)
}

fn opt_expr_output_columns(
    expr: &OptExpr,
    scalars: &ScalarArena,
    work: &mut CteWork<'_>,
) -> Result<Vec<OutputColumn>, SqlCompileError> {
    work.step()?;
    match &expr.op {
        Operator::LogicalScan(node) => clone_columns(&node.columns, work),
        Operator::LogicalFilter(_)
        | Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalRepeat(_)
        | Operator::LogicalAssertOneRow(_) => {
            opt_expr_output_columns(expr.unary_input(), scalars, work)
        }
        Operator::LogicalProject(node) => {
            let mut columns = Vec::with_capacity(node.items.len());
            for item in &node.items {
                columns.push(work.opaque(|| OutputColumn {
                    column_id: item.output_column_id,
                    name: item.output_name.clone(),
                    value_type: scalars.value_type(item.expr).clone(),

                    is_internal: false,
                })?);
            }
            Ok(columns)
        }
        Operator::LogicalAggregate(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalJoin(node) => {
            if let Some(output) = &node.output_columns {
                return clone_columns(output, work);
            }
            let left = opt_expr_output_columns(expr.left(), scalars, work)?;
            let right = opt_expr_output_columns(expr.right(), scalars, work)?;
            join_output_columns(node.join_type, left, right, work)
        }
        Operator::LogicalUnion(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalIntersect(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalExcept(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalValues(node) => clone_columns(&node.columns, work),
        Operator::LogicalSystemTable(node) => clone_columns(&node.columns, work),
        Operator::LogicalGenerateSeries(node) => work.opaque(|| {
            vec![OutputColumn {
                column_id: node.output_column_id,
                name: node.column_name.clone(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),

                is_internal: false,
            }]
        }),
        Operator::LogicalTableFunction(node) => {
            let mut columns = opt_expr_output_columns(expr.unary_input(), scalars, work)?;
            for column in &node.output_columns {
                columns.push(work.opaque(|| column.clone())?);
            }
            Ok(columns)
        }
        Operator::LogicalWindow(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalRowPattern(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalCTEAnchor(_) => opt_expr_output_columns(expr.child(1), scalars, work),
        Operator::LogicalCTEProduce(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalCTEConsume(node) => clone_columns(&node.output_columns, work),
        Operator::LogicalApply(node) => {
            let mut columns = opt_expr_output_columns(expr.left(), scalars, work)?;
            columns.push(work.opaque(|| node.output_column.clone())?);
            Ok(columns)
        }
        Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => {
            Err(SqlCompileError::Compilation(
                "imv marker leaked into non-IMV planner output adaptation".to_string(),
            ))
        }
        other => Err(SqlCompileError::Compilation(format!(
            "physical operator leaked into CTE output adaptation: {other:?}"
        ))),
    }
}

fn join_output_columns(
    join_type: JoinKind,
    mut left: Vec<OutputColumn>,
    mut right: Vec<OutputColumn>,
    work: &mut CteWork<'_>,
) -> Result<Vec<OutputColumn>, SqlCompileError> {
    match join_type {
        JoinKind::LeftMark { .. } => {
            let mut output = left;
            output.push(join_type.mark_output().expect("mark output"));
            return Ok(output);
        }
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::NullAwareLeftAnti => return Ok(left),
        JoinKind::RightSemi | JoinKind::RightAnti => return Ok(right),
        JoinKind::LeftOuter => make_nullable(&mut right, work)?,
        JoinKind::RightOuter => make_nullable(&mut left, work)?,
        JoinKind::FullOuter => {
            make_nullable(&mut left, work)?;
            make_nullable(&mut right, work)?;
        }
        JoinKind::Inner | JoinKind::Cross => {}
    }
    for column in right {
        work.step()?;
        left.push(column);
    }
    Ok(left)
}
fn make_nullable(
    columns: &mut [OutputColumn],
    work: &mut CteWork<'_>,
) -> Result<(), SqlCompileError> {
    for column in columns {
        work.step()?;
        column.value_type = column
            .value_type
            .with_nullable(true)
            .expect("validated root NULL contract");
    }
    Ok(())
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn adapt_opt_expr_output_with_qualifier(
    input: OptExpr,
    target_output_columns: &[OutputColumn],
    output_qualifier: Option<&str>,
    scalars: &mut ScalarArena,
    work: &mut CteWork<'_>,
) -> Result<OptExpr, SqlCompileError> {
    let source_output_columns = opt_expr_output_columns(&input, scalars, work)?;
    if source_output_columns.len() != target_output_columns.len() {
        return Err(SqlCompileError::Compilation(format!(
            "output column count mismatch while adapting subquery/CTE output: child has {}, target has {}",
            source_output_columns.len(),
            target_output_columns.len()
        )));
    }

    let mut metadata_equal = true;
    for (source, target) in source_output_columns.iter().zip(target_output_columns) {
        work.step()?;
        if !work.opaque(|| output_column_metadata_equal(source, target))? {
            metadata_equal = false;
            break;
        }
    }
    if metadata_equal && output_qualifier.is_none() {
        return Ok(input);
    }

    let mut items = Vec::with_capacity(target_output_columns.len());
    for (source, target) in source_output_columns
        .iter()
        .zip(target_output_columns.iter())
    {
        work.step()?;
        if work.opaque(|| source.value_type.data_type() != target.value_type.data_type())? {
            return Err(SqlCompileError::Compilation(format!(
                "output type mismatch while adapting subquery/CTE column '{}': child={:?}, target={:?}",
                target.name,
                source.value_type.data_type(),
                target.value_type.data_type()
            )));
        }
        if source.value_type.nullable() && !target.value_type.nullable() {
            return Err(SqlCompileError::Compilation(format!(
                "output nullability mismatch while adapting subquery/CTE column '{}': child={}, target={}",
                target.name,
                source.value_type.nullable(),
                target.value_type.nullable()
            )));
        }
        work.opaque(|| {
            scalars.remember_source_column_display(source.column_id, None, source.name.clone())
        })?;
        work.checkpoints.flush()?;
        let expr = scalars.intern_observed(
            ScalarNode::ColumnRef(source.column_id),
            (source.value_type.clone())
                .with_nullable(target.value_type.nullable())
                .expect("valid value root nullability transform"),
            work.control,
        )?;
        items.push(work.opaque(|| {
            let expr_display = Some(ColumnDisplay {
                qualifier: None,
                column: source.name.clone(),
            });
            scalars.remember_project_output_display(target.column_id, None, target.name.clone());
            ScalarProjectItem {
                expr,
                output_name: target.name.clone(),
                output_column_id: target.column_id,
                expr_display,
            }
        })?);
    }

    Ok(OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: output_qualifier.map(str::to_string),
        }),
        vec![input],
    ))
}

fn adapt_cte_replacement_output_with_qualifier(
    input: OptExpr,
    target_output_columns: &[OutputColumn],
    producer_column_ids: &[crate::column_id::ColumnId],
    output_qualifier: Option<&str>,
    scalars: &mut ScalarArena,
    work: &mut CteWork<'_>,
) -> Result<OptExpr, SqlCompileError> {
    if target_output_columns.len() != producer_column_ids.len() {
        return Err(SqlCompileError::Compilation(format!(
            "CTE output/producers arity mismatch while adapting inline replacement: output has {}, producers has {}",
            target_output_columns.len(),
            producer_column_ids.len()
        )));
    }

    let source_output_columns = opt_expr_output_columns(&input, scalars, work)?;
    let mut items = Vec::with_capacity(target_output_columns.len());
    for (target, producer_column_id) in target_output_columns.iter().zip(producer_column_ids) {
        work.step()?;
        let mut matched = None;
        for source in &source_output_columns {
            work.step()?;
            if source.column_id == *producer_column_id {
                matched = Some(source);
                break;
            }
        }
        let source = matched
            .ok_or_else(|| {
                format!(
                    "CTE inline replacement missing producer column {} for output '{}'",
                    producer_column_id.0, target.name
                )
            })
            .map_err(SqlCompileError::Compilation)?;
        if work.opaque(|| source.value_type.data_type() != target.value_type.data_type())? {
            return Err(SqlCompileError::Compilation(format!(
                "output type mismatch while adapting subquery/CTE column '{}': child={:?}, target={:?}",
                target.name,
                source.value_type.data_type(),
                target.value_type.data_type()
            )));
        }
        if source.value_type.nullable() && !target.value_type.nullable() {
            return Err(SqlCompileError::Compilation(format!(
                "output nullability mismatch while adapting subquery/CTE column '{}': child={}, target={}",
                target.name,
                source.value_type.nullable(),
                target.value_type.nullable()
            )));
        }
        work.opaque(|| {
            scalars.remember_source_column_display(source.column_id, None, source.name.clone())
        })?;
        work.checkpoints.flush()?;
        let expr = scalars.intern_observed(
            ScalarNode::ColumnRef(source.column_id),
            (source.value_type.clone())
                .with_nullable(target.value_type.nullable())
                .expect("valid value root nullability transform"),
            work.control,
        )?;
        items.push(work.opaque(|| {
            let expr_display = Some(ColumnDisplay {
                qualifier: None,
                column: source.name.clone(),
            });
            scalars.remember_project_output_display(target.column_id, None, target.name.clone());
            ScalarProjectItem {
                expr,
                output_name: target.name.clone(),
                output_column_id: target.column_id,
                expr_display,
            }
        })?);
    }

    Ok(OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: output_qualifier.map(str::to_string),
        }),
        vec![input],
    ))
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
fn output_column_metadata_equal(left: &OutputColumn, right: &OutputColumn) -> bool {
    left.column_id == right.column_id
        && left.name == right.name
        && left.value_type.data_type() == right.value_type.data_type()
        && left.value_type.nullable() == right.value_type.nullable()
        && left.is_internal == right.is_internal
}

#[cfg(test)]
mod tests;
