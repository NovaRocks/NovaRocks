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

//! Remove dependencies on left columns from LATERAL and expression subqueries.
//!
//! An inner join moves the left input into the right plan, below everything
//! that reads it. A left join cannot do that, because a filter in the right
//! plan would also remove left rows. It joins the part of the right plan that
//! reads nothing from the left, under all predicates above that part, and
//! computes the remaining expressions for matched rows only.
//!
//! Share an aggregate or limit by equality keys when possible. Otherwise the
//! generating row gets an identity before it is expanded.
//!
//! Design: ADR-0448 (docs/adr/ADR-0448-rewrite-lateral-queries-into-joins.md)

use std::collections::{HashMap, HashSet};

use arrow::datatypes::DataType;
use novarocks_scalar_types::{
    CompilePhase, FunctionValueType, OperatorFunction, PureCompileControl,
};
use novarocks_sql_parser::ast::AstBox;

use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::analysis::*;
use crate::analyze_error::AnalyzeError;
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::common::BooleanOp;
use crate::common::binary_operator::typed_operands;
use crate::compiler::SqlCompileError;
use crate::planner::logical::*;
use crate::planner::payload::*;

use super::output::{column_ref, pass_through, plan_output_columns};

mod consumer;
mod restore;
pub(super) use consumer::{Probe, independent_scalar};

#[path = "lateral/aggregate.rs"]
mod aggregate;
#[path = "lateral/limit.rs"]
mod limit;

type Result<T> = std::result::Result<T, SqlCompileError>;

pub(super) struct Decorrelator<'a> {
    bindings: Lateral,
    factory: &'a mut ColumnRefFactory,
    control: &'a dyn PureCompileControl,
}

/// A right plan as a base relation, the predicates over it and its outputs.
/// Predicates and outputs may read the left input, the base cannot.
struct Body {
    /// `None` is the single row of a query without FROM.
    base: Option<LogicalPlanNode>,
    filters: Vec<Predicate>,
    outputs: Vec<Output>,
}

#[derive(Clone)]
struct Predicate {
    expr: TypedExpr,
    volatile: bool,
}

struct Output {
    item: ProjectItem,
    volatile: bool,
    /// A volatile value has one reader, so that all readers see one value.
    read: bool,
}

/// A body whose base also computes the outputs that do not read the left
/// input. The rows for one left row are those with equal keys.
struct KeyedBody {
    base: LogicalPlanNode,
    keys: Vec<OutputColumn>,
    equalities: Vec<Predicate>,
    outputs: Vec<Output>,
    /// The left columns and the outputs that read them.
    correlated: HashSet<ColumnId>,
}

impl<'a> Decorrelator<'a> {
    pub(super) fn new(
        bindings: Lateral,
        factory: &'a mut ColumnRefFactory,
        control: &'a dyn PureCompileControl,
    ) -> Self {
        Self {
            bindings,
            factory,
            control,
        }
    }

    pub(super) fn plan_join(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        join: LogicalJoinNode,
    ) -> Result<LogicalPlanNode> {
        let columns = plan_output_columns(&left)?;
        if !reads(&right, &ids(&columns)) {
            return Ok(LogicalPlanNode::new(
                LogicalPlanKind::Join(join),
                vec![left, right],
                None,
            ));
        }
        match join.join_type {
            JoinKind::Inner | JoinKind::Cross => {
                let joined = self.push(left, right)?;
                Ok(filtered(joined, join.condition))
            }
            JoinKind::LeftOuter => self.left_join(left, right, join.condition),
            _ => Err(self.unsupported()),
        }
    }

    pub(super) fn factory(&mut self) -> &mut ColumnRefFactory {
        self.factory
    }

    fn unsupported(&self) -> SqlCompileError {
        SqlCompileError::Analyze(AnalyzeError::unsupported_query_shape(
            "Given correlated subquery is not supported",
            self.bindings.span,
        ))
    }

    /// The rows of `right` for each row of `left`, with the left columns.
    #[recursive::recursive]
    fn push(&mut self, left: LogicalPlanNode, right: LogicalPlanNode) -> Result<LogicalPlanNode> {
        self.control.checkpoint(CompilePhase::LowerProgram, 1)?;
        let columns = plan_output_columns(&left)?;
        let left_ids = ids(&columns);
        if !reads(&right, &left_ids) {
            if is_unit(&right) {
                return Ok(left);
            }
            let cross = LogicalJoinNode {
                naa_author: None,
                join_type: JoinKind::Cross,
                condition: None,
            };
            return Ok(LogicalPlanNode::new(
                LogicalPlanKind::Join(cross),
                vec![left, right],
                None,
            ));
        }
        let LogicalPlanNode {
            kind,
            mut children,
            required_output_columns: _,
        } = right;
        let kind = match kind {
            LogicalPlanKind::Project(project) => {
                let input = self.push(left, children.remove(0))?;
                let mut items = pass_through(&columns);
                items.extend(project.items);
                return Ok(projected(input, items));
            }
            LogicalPlanKind::Values(values) => {
                let mut items = pass_through(&columns);
                items.extend(self.single_row(values)?);
                return Ok(projected(left, items));
            }
            // The rows of a relation have no order.
            LogicalPlanKind::Sort(sort) if is_relation_order(&sort) => {
                return self.push(left, children.remove(0));
            }
            LogicalPlanKind::CTEAnchor(_) if !reads(&children[0], &left_ids) => {
                let query = children.remove(1);
                children.push(self.push(left, query)?);
                return Ok(LogicalPlanNode::new(kind, children, None));
            }
            LogicalPlanKind::Join(join) => {
                let right = children.remove(1);
                return self.push_join(left, children.remove(0), right, join);
            }
            LogicalPlanKind::Aggregate(aggregate) => {
                return self.push_aggregate(left, children.remove(0), aggregate);
            }
            LogicalPlanKind::Limit(limit) => {
                return self.push_limit(left, children.remove(0), limit);
            }
            // These keep the columns of their first input.
            kind @ (LogicalPlanKind::Filter(_) | LogicalPlanKind::TableFunction(_)) => kind,
            _ => return Err(self.unsupported()),
        };
        let input = children.remove(0);
        children.insert(0, self.push(left, input)?);
        Ok(LogicalPlanNode::new(kind, children, None))
    }

    /// `left` joined with `first JOIN second`.
    fn push_join(
        &mut self,
        left: LogicalPlanNode,
        first: LogicalPlanNode,
        second: LogicalPlanNode,
        join: LogicalJoinNode,
    ) -> Result<LogicalPlanNode> {
        let left_ids = ids(&plan_output_columns(&left)?);
        let first_reads = reads(&first, &left_ids);
        let second_reads = reads(&second, &left_ids);
        let node = |join, first, second| {
            LogicalPlanNode::new(LogicalPlanKind::Join(join), vec![first, second], None)
        };
        match join.join_type {
            JoinKind::Inner | JoinKind::Cross if second_reads => {
                let input = self.push(left, first)?;
                Ok(filtered(self.push(input, second)?, join.condition))
            }
            JoinKind::Inner | JoinKind::Cross => Ok(node(
                LogicalJoinNode {
                    // The condition may read the left input as well.
                    join_type: if join.condition.is_some() {
                        JoinKind::Inner
                    } else {
                        JoinKind::Cross
                    },
                    ..join
                },
                self.push(left, first)?,
                second,
            )),
            JoinKind::LeftOuter if second_reads => {
                let first = self.push(left, first)?;
                self.left_join(first, second, join.condition)
            }
            JoinKind::RightOuter if first_reads => {
                let second = self.push(left, second)?;
                self.left_join(second, first, join.condition)
            }
            JoinKind::RightOuter => Ok(node(join, first, self.push(left, second)?)),
            JoinKind::LeftOuter
            | JoinKind::LeftSemi
            | JoinKind::LeftAnti
            | JoinKind::NullAwareLeftAnti
            | JoinKind::LeftMark { .. }
                if !second_reads =>
            {
                Ok(node(join, self.push(left, first)?, second))
            }
            _ => Err(self.unsupported()),
        }
    }

    fn left_join(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        condition: Option<TypedExpr>,
    ) -> Result<LogicalPlanNode> {
        self.left_join_for(left, right, condition, None)
    }

    fn left_join_for(
        &mut self,
        left: LogicalPlanNode,
        right: LogicalPlanNode,
        condition: Option<TypedExpr>,
        identity: Option<&OutputColumn>,
    ) -> Result<LogicalPlanNode> {
        let columns = plan_output_columns(&left)?;
        if aggregate::has_one_row(&right) {
            return self.left_join_one_row(left, right, condition);
        }
        let condition = condition.filter(|expr| !is_true(expr));
        if condition.is_none() && limit::expands_left(&right, &ids(&columns)) {
            return self.left_join_expansion(left, right);
        }
        let Some(mut body) = self.decompose(right.clone(), &ids(&columns))? else {
            return self.restore_left(left, right, condition, identity);
        };
        if let Some(condition) = condition {
            // An ON clause reads the projected value, including a volatile
            // expression. Materialize it on matched rows before applying ON
            // so the result and the predicate observe the same evaluation.
            let volatile: HashSet<_> = body
                .outputs
                .iter()
                .filter(|o| o.volatile)
                .map(|o| o.item.output_column_id)
                .collect();
            if !volatile.is_empty() && expression_reads(&condition, &volatile) {
                return self.restore_left(left, right, Some(condition), identity);
            }
            self.add_filter(&mut body, condition)?;
        }
        let matched = conjunction(body.filters);
        let mut items = pass_through(&columns);
        let Some(base) = body.base else {
            // The single right row matches when its predicates hold.
            let (input, matched) = match matched {
                None => (left, None),
                Some(matched) => {
                    let mut flagged = items.clone();
                    let flag = self.flag(matched);
                    let read = item_ref(&flag);
                    flagged.push(flag);
                    (projected(left, flagged), Some(read))
                }
            };
            for output in body.outputs {
                items.push(self.computed(output, matched.as_ref())?);
            }
            return Ok(projected(input, items));
        };
        let base_columns = plan_output_columns(&base)?;
        let base_ids = ids(&base_columns);
        let is_base_column = |output: &Output| {
            matches!(&output.item.expr.kind, ExprKind::ColumnRef { column_id, .. }
                if base_ids.contains(column_id))
        };
        // The join leaves NULL in base columns of an unmatched row. A computed
        // value needs to know that no row matched.
        let (base, matched_row) = if body.outputs.iter().all(is_base_column) {
            (base, None)
        } else {
            let mut flagged = pass_through(&base_columns);
            let flag = self.flag(bool_literal(true));
            let read = nullable(item_ref(&flag));
            flagged.push(flag);
            (projected(base, flagged), Some(read))
        };
        let joined = LogicalPlanNode::new(
            LogicalPlanKind::Join(LogicalJoinNode {
                naa_author: None,
                join_type: JoinKind::LeftOuter,
                condition: Some(matched.unwrap_or_else(|| bool_literal(true))),
            }),
            vec![left, base],
            None,
        );
        for output in body.outputs {
            items.push(if is_base_column(&output) {
                ProjectItem {
                    expr: nullable(output.item.expr),
                    ..output.item
                }
            } else {
                self.computed(output, matched_row.as_ref())?
            });
        }
        Ok(projected(joined, items))
    }

    #[recursive::recursive]
    fn decompose(
        &mut self,
        plan: LogicalPlanNode,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Option<Body>> {
        self.control.checkpoint(CompilePhase::LowerProgram, 1)?;
        if !reads(&plan, left_ids) {
            if is_unit(&plan) {
                return Ok(Some(Body {
                    base: None,
                    filters: Vec::new(),
                    outputs: Vec::new(),
                }));
            }
            let columns = pass_through(&plan_output_columns(&plan)?);
            return Ok(Some(Body {
                base: Some(plan),
                filters: Vec::new(),
                outputs: outputs(columns),
            }));
        }
        let LogicalPlanNode {
            kind, mut children, ..
        } = plan;
        match kind {
            LogicalPlanKind::Filter(filter) => {
                let Some(mut body) = self.decompose(children.remove(0), left_ids)? else {
                    return Ok(None);
                };
                self.add_filter(&mut body, filter.predicate)?;
                Ok(Some(body))
            }
            LogicalPlanKind::Project(project) => {
                let Some(mut body) = self.decompose(children.remove(0), left_ids)? else {
                    return Ok(None);
                };
                let mut items = project.items;
                for item in &mut items {
                    self.replace_outputs(&mut item.expr, &mut body.outputs)?;
                }
                body.outputs = outputs(items);
                self.evaluate_volatile(&mut body, left_ids)?;
                Ok(Some(body))
            }
            LogicalPlanKind::Values(values) => {
                let items = self.single_row(values)?;
                Ok(Some(Body {
                    base: None,
                    filters: Vec::new(),
                    outputs: outputs(items),
                }))
            }
            LogicalPlanKind::Sort(sort) if is_relation_order(&sort) => {
                self.decompose(children.remove(0), left_ids)
            }
            LogicalPlanKind::CTEAnchor(_) if !reads(&children[0], left_ids) => {
                let Some(mut body) = self.decompose(children.remove(1), left_ids)? else {
                    return Ok(None);
                };
                body.base = body.base.map(|base| {
                    children.push(base);
                    LogicalPlanNode::new(kind, children, None)
                });
                Ok(Some(body))
            }
            LogicalPlanKind::Join(join)
                if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
            {
                let Some(second) = self.decompose(children.remove(1), left_ids)? else {
                    return Ok(None);
                };
                let Some(mut body) = self.decompose(children.remove(0), left_ids)? else {
                    return Ok(None);
                };
                body.base = match (body.base, second.base) {
                    (Some(first), Some(second)) => Some(LogicalPlanNode::new(
                        LogicalPlanKind::Join(LogicalJoinNode {
                            naa_author: None,
                            join_type: JoinKind::Cross,
                            condition: None,
                        }),
                        vec![first, second],
                        None,
                    )),
                    (first, second) => first.or(second),
                };
                body.filters.extend(second.filters);
                body.outputs.extend(second.outputs);
                if let Some(condition) = join.condition {
                    self.add_filter(&mut body, condition)?;
                }
                Ok(Some(body))
            }
            LogicalPlanKind::Aggregate(aggregate) => {
                self.decompose_aggregate(children.remove(0), aggregate, left_ids)
            }
            LogicalPlanKind::Limit(limit) => {
                self.decompose_limit(children.remove(0), limit, left_ids)
            }
            _ => Ok(None),
        }
    }

    fn keyed_body(
        &mut self,
        body: Body,
        left_ids: &HashSet<ColumnId>,
    ) -> Result<Option<KeyedBody>> {
        let Some(mut base) = body.base else {
            return Ok(None);
        };
        let reads_left = |expr: &TypedExpr| expression_reads(expr, left_ids);
        let mut equalities = Vec::new();
        let mut keys = Vec::new();
        let base_ids = ids(&plan_output_columns(&base)?);
        for filter in body.filters.into_iter().flat_map(split) {
            if filter.volatile {
                return Ok(None);
            }
            if !reads_left(&filter.expr) {
                if self.may_fail(&filter.expr)? {
                    return Ok(None);
                }
                base = filtered(base, Some(filter.expr));
                continue;
            }
            // Only an equality selects the rows of one key.
            let inner = match typed_operands(&filter.expr) {
                Some((OperatorFunction::Equal | OperatorFunction::Identical, [first, second]))
                    if !filter.volatile =>
                {
                    [(first, second), (second, first)]
                        .into_iter()
                        .position(|(inner, outer)| {
                            !reads_left(inner)
                                && expression_reads(inner, &base_ids)
                                && Lateral::can_group(&inner.value_type)
                                && !expression_reads(outer, &base_ids)
                        })
                }
                _ => None,
            };
            let Some(inner) = inner else {
                return Ok(None);
            };
            let mut equality = filter.expr;
            let ExprKind::FunctionCall { args, .. } = &mut equality.kind else {
                unreachable!("a typed equality is a function call");
            };
            if self.may_fail(&args[inner])? || self.may_fail(&args[1 - inner])? {
                return Ok(None);
            }
            let key = self.item("__correlation_key", args[inner].clone());
            args[inner] = item_ref(&key);
            keys.push(key);
            equalities.push(Predicate {
                expr: equality,
                volatile: false,
            });
        }

        let base_columns = plan_output_columns(&base)?;
        let mut items = pass_through(&base_columns);
        let mut correlated = left_ids.clone();
        let mut outputs = Vec::new();
        for output in body.outputs {
            if output.volatile || self.may_fail(&output.item.expr)? {
                return Ok(None);
            }
            if reads_left(&output.item.expr) {
                correlated.insert(output.item.output_column_id);
                outputs.push(output);
                continue;
            }
            outputs.push(Output {
                item: ProjectItem {
                    expr: item_ref(&output.item),
                    ..output.item.clone()
                },
                volatile: false,
                read: false,
            });
            if !base_ids.contains(&output.item.output_column_id) {
                items.push(output.item);
            }
        }
        let key_columns = keys.iter().map(output_column).collect();
        items.extend(keys);
        Ok(Some(KeyedBody {
            base: projected(base, items),
            keys: key_columns,
            equalities,
            outputs,
            correlated,
        }))
    }

    /// Later predicates see only the rows that earlier ones keep.
    fn add_filter(&mut self, body: &mut Body, mut predicate: TypedExpr) -> Result<()> {
        self.replace_outputs(&mut predicate, &mut body.outputs)?;
        let volatile = is_volatile(&predicate);
        if self.may_fail(&predicate)? {
            if body.filters.iter().any(|filter| filter.volatile) {
                return Err(self.unsupported());
            }
            if let Some(kept) = conjunction(body.filters.iter().cloned()) {
                predicate = when(kept, predicate, Some(bool_literal(false)));
            }
        }
        body.filters.push(Predicate {
            expr: predicate,
            volatile,
        });
        Ok(())
    }

    /// Put volatile outputs into the base where that keeps their rows, so that
    /// predicates and outputs read one value.
    fn evaluate_volatile(&mut self, body: &mut Body, left_ids: &HashSet<ColumnId>) -> Result<()> {
        let mut moved = Vec::new();
        for output in &mut body.outputs {
            if body.base.is_none()
                || !output.volatile
                || !body.filters.is_empty()
                || expression_reads(&output.item.expr, left_ids)
            {
                continue;
            }
            let read = item_ref(&output.item);
            let expr = std::mem::replace(&mut output.item.expr, read);
            moved.push(ProjectItem {
                expr,
                ..output.item.clone()
            });
            output.volatile = false;
        }
        if !moved.is_empty()
            && let Some(base) = body.base.take()
        {
            let mut items = pass_through(&plan_output_columns(&base)?);
            items.extend(moved);
            body.base = Some(projected(base, items));
        }
        Ok(())
    }

    fn replace_outputs(&self, expr: &mut TypedExpr, outputs: &mut [Output]) -> Result<()> {
        let positions: HashMap<_, _> = outputs
            .iter()
            .enumerate()
            .map(|(position, output)| (output.item.output_column_id, position))
            .collect();
        let mut repeated = false;
        walk::rewrite_expression(expr, &mut |expr| {
            let ExprKind::ColumnRef { column_id, .. } = &expr.kind else {
                return true;
            };
            if let Some(position) = positions.get(column_id) {
                let output = &mut outputs[*position];
                repeated |= output.volatile && std::mem::replace(&mut output.read, true);
                let declared = std::mem::replace(expr, output.item.expr.clone());
                if matches!(expr.kind, ExprKind::ColumnRef { .. }) {
                    expr.value_type = declared.value_type;
                }
            }
            false
        });
        if repeated {
            return Err(self.unsupported());
        }
        Ok(())
    }

    /// The value of an output for a row that `matched` accepts, else NULL.
    fn computed(&self, output: Output, matched: Option<&TypedExpr>) -> Result<ProjectItem> {
        if output.read && output.volatile {
            return Err(self.unsupported());
        }
        let mut item = output.item;
        if let Some(matched) = matched {
            item.expr = when(matched.clone(), item.expr, None);
        }
        Ok(item)
    }

    fn may_fail(&self, expr: &TypedExpr) -> Result<bool> {
        let effects = ScalarEffectQuery {
            functions: None,
            control: self.control,
        }
        .typed(expr)?;
        Ok(effects.may_fail())
    }

    /// `left` with a key that no two rows share.
    pub(super) fn number_rows(
        &mut self,
        left: LogicalPlanNode,
    ) -> Result<(LogicalPlanNode, OutputColumn)> {
        let key = self.item("__lateral_row", self.bindings.row_key.clone());
        let column = output_column(&key);
        let mut items = pass_through(&plan_output_columns(&left)?);
        items.push(key);
        Ok((projected(left, items), column))
    }

    fn flag(&mut self, expr: TypedExpr) -> ProjectItem {
        self.item("__lateral_match", expr)
    }

    fn item(&mut self, name: &str, expr: TypedExpr) -> ProjectItem {
        let output_name = name.to_string();
        ProjectItem {
            output_column_id: self.factory.create(
                None,
                output_name.clone(),
                expr.value_type.clone(),
            ),
            output_name,
            expr,
        }
    }

    fn single_row(&self, values: PlanValuesNode) -> Result<Vec<ProjectItem>> {
        let Ok([row]) = <[Vec<TypedExpr>; 1]>::try_from(values.rows) else {
            return Err(self.unsupported());
        };
        Ok(row
            .into_iter()
            .zip(values.columns)
            .map(|(expr, column)| ProjectItem {
                expr,
                output_name: column.name,
                output_column_id: column.column_id,
            })
            .collect())
    }
}

fn outputs(items: Vec<ProjectItem>) -> Vec<Output> {
    items
        .into_iter()
        .map(|item| Output {
            volatile: is_volatile(&item.expr),
            item,
            read: false,
        })
        .collect()
}

fn is_volatile(expr: &TypedExpr) -> bool {
    walk::any_expression(
        expr,
        &|expr| matches!(&expr.kind, ExprKind::FunctionCall { volatility, .. } if volatility.is_volatile()),
    )
}

fn ids(columns: &[OutputColumn]) -> HashSet<ColumnId> {
    columns.iter().map(|column| column.column_id).collect()
}

fn is_unit(plan: &LogicalPlanNode) -> bool {
    matches!(&plan.kind, LogicalPlanKind::Values(values)
        if values.columns.is_empty() && values.rows.len() == 1)
}

/// An ORDER BY that selects no rows and feeds no window.
fn is_relation_order(sort: &PlanSortNode) -> bool {
    !sort.for_window && sort.offset.is_none() && sort.partition_limit.is_none()
}

fn projected(input: LogicalPlanNode, items: Vec<ProjectItem>) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    )
}

fn filtered(input: LogicalPlanNode, condition: Option<TypedExpr>) -> LogicalPlanNode {
    match condition.filter(|expr| !is_true(expr)) {
        Some(predicate) => LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate }),
            vec![input],
            None,
        ),
        None => input,
    }
}

fn is_true(expr: &TypedExpr) -> bool {
    matches!(expr.kind, ExprKind::Literal(LiteralValue::Bool(true)))
}

fn is_null(expr: TypedExpr, negated: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::IsNull {
            expr: AstBox::new(expr),
            negated,
        },
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn bool_literal(value: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Bool(value)),
        value_type: FunctionValueType::new(DataType::Boolean, false),
    }
}

fn output_column(item: &ProjectItem) -> OutputColumn {
    OutputColumn {
        column_id: item.output_column_id,
        name: item.output_name.clone(),
        value_type: item.expr.value_type.clone(),
        is_internal: false,
    }
}

fn item_ref(item: &ProjectItem) -> TypedExpr {
    column_ref(&output_column(item))
}

fn nullable(mut expr: TypedExpr) -> TypedExpr {
    expr.value_type = expr
        .value_type
        .with_nullable(true)
        .expect("validated root NULL contract");
    expr
}

/// `otherwise` of `None` is NULL.
fn when(condition: TypedExpr, value: TypedExpr, otherwise: Option<TypedExpr>) -> TypedExpr {
    let value_type = value.value_type.clone();
    let expr = TypedExpr {
        kind: ExprKind::Case {
            ieee_float_equality: false,
            operand: None,
            when_then: vec![(condition, value)].into(),
            else_expr: otherwise.clone().map(AstBox::new),
        },
        value_type,
    };
    match otherwise {
        Some(_) => expr,
        None => nullable(expr),
    }
}

fn conjunction(filters: impl IntoIterator<Item = Predicate>) -> Option<TypedExpr> {
    filters
        .into_iter()
        .map(|filter| filter.expr)
        .reduce(|left, right| TypedExpr {
            value_type: FunctionValueType::new(
                DataType::Boolean,
                left.value_type.nullable() || right.value_type.nullable(),
            ),
            kind: ExprKind::BooleanConnective {
                left: AstBox::new(left),
                op: BooleanOp::And,
                right: AstBox::new(right),
            },
        })
}

#[recursive::recursive]
fn split(predicate: Predicate) -> Vec<Predicate> {
    let Predicate { expr, volatile } = predicate;
    let sides = match expr.kind {
        ExprKind::BooleanConnective {
            left,
            op: BooleanOp::And,
            right,
        } => [left.into_inner(), right.into_inner()],
        kind => {
            let expr = TypedExpr { kind, ..expr };
            return vec![Predicate { expr, volatile }];
        }
    };
    sides
        .into_iter()
        .flat_map(|expr| {
            split(Predicate {
                volatile: is_volatile(&expr),
                expr,
            })
        })
        .collect()
}

fn expression_reads(expr: &TypedExpr, columns: &HashSet<ColumnId>) -> bool {
    walk::any_expression(
        expr,
        &|expr| matches!(&expr.kind, ExprKind::ColumnRef { column_id, .. } if columns.contains(column_id)),
    )
}

/// Whether any expression of `plan` reads one of `columns`.
#[recursive::recursive]
pub(super) fn reads(plan: &LogicalPlanNode, columns: &HashSet<ColumnId>) -> bool {
    node_reads(&plan.kind, columns) || plan.children.iter().any(|child| reads(child, columns))
}

fn node_reads(kind: &LogicalPlanKind, columns: &HashSet<ColumnId>) -> bool {
    let read = |expr: &TypedExpr| expression_reads(expr, columns);
    match kind {
        LogicalPlanKind::Scan(scan) => scan.predicates.iter().any(read),
        LogicalPlanKind::Filter(filter) => read(&filter.predicate),
        LogicalPlanKind::Project(project) => project.items.iter().any(|item| read(&item.expr)),
        LogicalPlanKind::Sort(sort) => {
            sort.items.iter().any(|item| read(&item.expr))
                || sort.analytic_partition_by.iter().any(read)
        }
        LogicalPlanKind::Values(values) => values.rows.iter().flatten().any(read),
        LogicalPlanKind::Repeat(repeat) => repeat
            .all_rollup_column_ids
            .iter()
            .chain(repeat.grouping_fn_arg_ids.iter().flatten())
            .any(|id| columns.contains(id)),
        LogicalPlanKind::Window(window) => window.window_exprs.iter().any(|call| {
            window_group_inputs(
                &call.args,
                &call.function_order_by,
                &call.partition_by,
                &call.order_by,
                call.window_frame.as_ref(),
            )
            .any(read)
        }),
        // The conditions and the calls reference only columns that it creates.
        LogicalPlanKind::RowPattern(pattern) => {
            let spec = &pattern.spec;
            spec.partition_by.iter().any(read)
                || spec.order_by.iter().any(|key| read(&key.expr))
                || spec.read_sources().any(|id| columns.contains(&id))
        }
        LogicalPlanKind::TableFunction(function) => function.args.iter().any(read),
        LogicalPlanKind::Aggregate(aggregate) => {
            aggregate.group_by.iter().any(read)
                || aggregate.aggregates.iter().any(|call| {
                    let source = &call.source;
                    source.arguments().iter().any(read)
                        || source.order_by().iter().any(|key| read(&key.expr))
                        || source.filter().is_some_and(read)
                })
        }
        LogicalPlanKind::Join(join) => {
            join.condition.iter().any(read)
                || join.naa_author.as_deref().is_some_and(|author| {
                    read(&author.comparison) || author.eligibility.iter().any(read)
                })
        }
        LogicalPlanKind::Limit(_)
        | LogicalPlanKind::SystemTable(_)
        | LogicalPlanKind::GenerateSeries(_)
        | LogicalPlanKind::AssertOneRow(_)
        | LogicalPlanKind::Union(_)
        | LogicalPlanKind::Intersect(_)
        | LogicalPlanKind::Except(_)
        | LogicalPlanKind::CTEAnchor(_)
        | LogicalPlanKind::CTEProduce(_)
        | LogicalPlanKind::CTEConsume(_)
        | LogicalPlanKind::ContentApply(_)
        | LogicalPlanKind::PersistentGroupingHash(_)
        | LogicalPlanKind::ImvDelta(_)
        | LogicalPlanKind::ImvVersion(_) => false,
    }
}
