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
//! Small tables and a row-by-row evaluator for join plans.
//!
//! The evaluator knows nothing about equivalence classes or subsets, so its
//! result is an independent check of a rewritten or enumerated join.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

use arrow::datatypes::DataType;
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, OperatorFunction};

use crate::column_id::ColumnId;
use crate::common::{BinOp, BooleanOp, JoinKind, LiteralValue, OutputColumn};
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{
    FilterOp, LogicalJoinOp, Operator, ProjectOp, ScalarProjectItem, ScanOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::options::{JoinReorderingStrategy, SessionOptimizerSettings};
use crate::optimizer::rewrite::context::{RewriteContext, unbounded_rewrite_test_control};
use crate::optimizer::rewrite::rules::eliminate_cross_joins::EliminateCrossJoins;
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr::{column_id, combine_conjuncts};
use crate::planner::table::TableDef;

pub(crate) type Row = BTreeMap<ColumnId, Option<i64>>;

/// Rows of each scan by its first column.
#[derive(Default)]
pub(crate) struct Tables(HashMap<ColumnId, Vec<Row>>);

impl Tables {
    pub(crate) fn with<const N: usize>(
        mut self,
        columns: [u32; N],
        rows: &[[Option<i64>; N]],
    ) -> Self {
        let rows = rows
            .iter()
            .map(|row| columns.map(id).into_iter().zip(*row).collect())
            .collect();
        self.0.insert(id(columns[0]), rows);
        self
    }

    pub(crate) fn run(&self, arena: &ScalarArena, plan: &OptExpr) -> Vec<Row> {
        self.try_run(arena, plan).unwrap()
    }

    pub(crate) fn try_run(
        &self,
        arena: &ScalarArena,
        plan: &OptExpr,
    ) -> Result<Vec<Row>, DivisionByZero> {
        let children: Result<_, _> = plan
            .children
            .iter()
            .map(|child| self.try_run(arena, child))
            .collect();
        self.apply(arena, &plan.op, children?)
    }

    fn apply(
        &self,
        arena: &ScalarArena,
        op: &Operator,
        mut children: Vec<Vec<Row>>,
    ) -> Result<Vec<Row>, DivisionByZero> {
        let mut rows = match op {
            Operator::LogicalScan(scan) => {
                let rows = self.0[&scan.columns[0].column_id].clone();
                keep(arena, rows, &scan.predicates)?
            }
            Operator::LogicalFilter(filter) => {
                keep(arena, children.remove(0), &[filter.predicate])?
            }
            Operator::LogicalProject(project) => {
                let mut rows = Vec::new();
                for row in &children[0] {
                    let columns = project.items.iter().map(|item| {
                        value(arena, item.expr, row).map(|value| (item.output_column_id, value))
                    });
                    rows.push(columns.collect::<Result<_, _>>()?);
                }
                rows
            }
            Operator::LogicalJoin(join) => {
                assert!(matches!(join.join_type, JoinKind::Inner | JoinKind::Cross));
                let rows = product(&children[0], &children[1]);
                let mut rows = keep(arena, rows, join.condition.as_slice())?;
                if let Some(output) = &join.output_columns {
                    for row in &mut rows {
                        *row = output
                            .iter()
                            .map(|column| {
                                let id = column.column_id;
                                (id, row[&id])
                            })
                            .collect();
                    }
                }
                rows
            }
            other => panic!("the evaluator has no rows for {other:?}"),
        };
        rows.sort();
        Ok(rows)
    }

    /// Rows of a group. Every logical expression in it must agree.
    pub(crate) fn run_group(
        &self,
        memo: &Memo,
        group: GroupId,
        done: &mut HashMap<GroupId, Vec<Row>>,
    ) -> Vec<Row> {
        if let Some(rows) = done.get(&group) {
            return rows.clone();
        }
        let mut agreed: Option<Vec<Row>> = None;
        for expr in &memo.groups[group].logical_exprs {
            let children = expr
                .children
                .iter()
                .map(|&child| self.run_group(memo, child, done))
                .collect();
            let rows = self.apply(&memo.scalars, &expr.op, children).unwrap();
            match &agreed {
                Some(seen) => assert_eq!(&rows, seen, "group {group}: {expr:?}"),
                None => agreed = Some(rows),
            }
        }
        let rows = agreed.expect("a group has a logical expression");
        done.insert(group, rows.clone());
        rows
    }
}

fn product(left: &[Row], right: &[Row]) -> Vec<Row> {
    let mut rows = Vec::new();
    for l in left {
        for r in right {
            rows.push(l.iter().chain(r).map(|(&id, &value)| (id, value)).collect());
        }
    }
    rows
}

#[derive(Debug, PartialEq)]
pub(crate) struct DivisionByZero;

/// The rows for which every predicate is true.
fn keep(
    arena: &ScalarArena,
    rows: Vec<Row>,
    predicates: &[ScalarId],
) -> Result<Vec<Row>, DivisionByZero> {
    let mut kept = Vec::new();
    'rows: for row in rows {
        for &predicate in predicates {
            if truth(arena, predicate, &row)? != Some(true) {
                continue 'rows;
            }
        }
        kept.push(row);
    }
    Ok(kept)
}

fn truth(arena: &ScalarArena, expr: ScalarId, row: &Row) -> Result<Option<bool>, DivisionByZero> {
    if let ScalarNode::BooleanConnective { op, left, right } = arena.node(expr) {
        let deciding = match op {
            BooleanOp::And | BooleanOp::ExpandedConjunction => false,
            BooleanOp::Or => true,
        };
        let left = truth(arena, *left, row)?;
        if left == Some(deciding) {
            return Ok(left);
        }
        let right = truth(arena, *right, row)?;
        return Ok(if right == Some(deciding) {
            right
        } else {
            left.zip(right).map(|_| !deciding)
        });
    }
    let (op, [left, right]) =
        crate::common::binary_operator::scalar_comparison(arena, expr).expect("a comparison");
    let (left, right) = (value(arena, left, row)?, value(arena, right, row)?);
    if op == BinOp::EqForNull {
        return Ok(Some(left == right));
    }
    Ok(left.zip(right).map(|(left, right)| match op {
        BinOp::Eq => left == right,
        BinOp::Ne => left != right,
        BinOp::Lt => left < right,
        BinOp::Le => left <= right,
        BinOp::Gt => left > right,
        BinOp::Ge => left >= right,
        other => panic!("the evaluator has no comparison {other:?}"),
    }))
}

fn value(arena: &ScalarArena, expr: ScalarId, row: &Row) -> Result<Option<i64>, DivisionByZero> {
    if let Some(column) = column_id(arena, expr) {
        return Ok(row[&column]);
    }
    if let ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))) = arena.node(expr) {
        return Ok(Some(*value));
    }
    if let ScalarNode::FunctionCall { name, args, .. } = arena.node(expr)
        && name == "coalesce"
    {
        for &arg in args {
            let value = value(arena, arg, row)?;
            if value.is_some() {
                return Ok(value);
            }
        }
        return Ok(None);
    }
    let (operator, [left, right]) =
        crate::common::binary_operator::scalar_operands(arena, expr).expect("integer arithmetic");
    let (left, right) = (value(arena, left, row)?, value(arena, right, row)?);
    let Some((left, right)) = left.zip(right) else {
        return Ok(None);
    };
    Ok(Some(match operator {
        OperatorFunction::Add => left + right,
        OperatorFunction::Subtract => left - right,
        OperatorFunction::Multiply => left * right,
        OperatorFunction::Divide => left.checked_div(right).ok_or(DivisionByZero)?,
        other => panic!("the evaluator has no operator {other:?}"),
    }))
}

pub(crate) fn id(id: u32) -> ColumnId {
    ColumnId::new_for_test(id)
}

pub(crate) fn columns(ids: &[u32]) -> HashSet<ColumnId> {
    ids.iter().copied().map(id).collect()
}

pub(crate) fn typed_column(arena: &mut ScalarArena, column: u32, ty: DataType) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(id(column)),
        FunctionValueType::new(ty, true),
    )
}

pub(crate) fn column(arena: &mut ScalarArena, column: u32) -> ScalarId {
    typed_column(arena, column, DataType::Int64)
}

pub(crate) fn int(arena: &mut ScalarArena, value: i64) -> ScalarId {
    arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))),
        FunctionValueType::new(DataType::Int64, false),
    )
}

pub(crate) fn compare(
    arena: &mut ScalarArena,
    op: BinOp,
    left: ScalarId,
    right: ScalarId,
) -> ScalarId {
    arena.test_intern_operator(op, left, right, DecimalOverflowPolicy::OutputNull)
}

pub(crate) fn compared(arena: &mut ScalarArena, left: u32, op: BinOp, right: u32) -> ScalarId {
    let [left, right] = [left, right].map(|id| column(arena, id));
    compare(arena, op, left, right)
}

pub(crate) fn equal(arena: &mut ScalarArena, left: u32, right: u32) -> ScalarId {
    compared(arena, left, BinOp::Eq, right)
}

/// `left = right - value`, which can overflow.
pub(crate) fn shifted(arena: &mut ScalarArena, left: u32, right: u32, value: i64) -> ScalarId {
    let (left, right) = (column(arena, left), column(arena, right));
    let value = int(arena, value);
    let difference = compare(arena, BinOp::Sub, right, value);
    compare(arena, BinOp::Eq, left, difference)
}

pub(crate) fn scan(ids: &[u32]) -> OptExpr {
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".into(),
        table: TableDef {
            name: "t".into(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        stats_ref: None,
        columns: ids
            .iter()
            .map(|&column| OutputColumn {
                column_id: id(column),
                name: format!("c{column}"),
                value_type: FunctionValueType::new(DataType::Int64, true),
                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn all_of(arena: &mut ScalarArena, terms: &[ScalarId]) -> Option<ScalarId> {
    combine_conjuncts(
        arena,
        terms.to_vec(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

pub(crate) fn filter(arena: &mut ScalarArena, terms: &[ScalarId], input: OptExpr) -> OptExpr {
    let predicate = all_of(arena, terms).unwrap();
    OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![input])
}

pub(crate) fn join_op(arena: &mut ScalarArena, terms: &[ScalarId]) -> LogicalJoinOp {
    let condition = all_of(arena, terms);
    LogicalJoinOp {
        output_columns: None,
        naa_author: None,
        join_type: if condition.is_some() {
            JoinKind::Inner
        } else {
            JoinKind::Cross
        },
        condition,
    }
}

/// An inner join, or a cross join without terms.
pub(crate) fn join(
    arena: &mut ScalarArena,
    left: OptExpr,
    right: OptExpr,
    terms: &[ScalarId],
) -> OptExpr {
    let op = join_op(arena, terms);
    OptExpr::new(Operator::LogicalJoin(op), vec![left, right])
}

/// The first column of every scan, nested as the joins are: `((1 2) 5)`.
pub(crate) fn shape(plan: &OptExpr) -> String {
    match &plan.op {
        Operator::LogicalScan(scan) => scan.columns[0].column_id.0.to_string(),
        Operator::LogicalJoin(join) if join.join_type == JoinKind::Inner => {
            format!("({} {})", shape(plan.left()), shape(plan.right()))
        }
        Operator::LogicalJoin(join) if join.join_type == JoinKind::Cross => {
            format!("({} x {})", shape(plan.left()), shape(plan.right()))
        }
        Operator::LogicalFilter(_) => format!("[{}]", shape(plan.unary_input())),
        _ => format!(
            "<{}>",
            plan.children
                .iter()
                .map(shape)
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

/// Copy a plan into a fresh memo.
pub(crate) fn memo_of(arena: ScalarArena, plan: &OptExpr) -> (Memo, GroupId) {
    let mut memo = Memo::with_scalar_arena(arena);
    memo.function_catalog = Some(catalog());
    let root = crate::optimizer::memo_copy::opt_expr_to_memo(
        plan,
        &mut memo,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    (memo, root)
}

pub(crate) fn catalog() -> std::sync::Arc<dyn crate::compiler::SqlFunctionCatalog> {
    sql_catalog![Value].snapshot()
}

pub(crate) fn joins_of(memo: &Memo, group: GroupId) -> Vec<&MExpr> {
    memo.groups[group]
        .logical_exprs
        .iter()
        .filter(|expr| matches!(expr.op, Operator::LogicalJoin(_)))
        .collect()
}

pub(crate) fn item(output: u32, expr: ScalarId) -> ScalarProjectItem {
    ScalarProjectItem {
        expr,
        output_name: format!("c{output}"),
        output_column_id: id(output),
        expr_display: None,
    }
}

pub(crate) fn project(items: Vec<ScalarProjectItem>, input: OptExpr) -> OptExpr {
    let op = Operator::LogicalProject(ProjectOp {
        items,
        output_qualifier: None,
    });
    OptExpr::new(op, vec![input])
}

/// `coalesce(column, value)`.
pub(crate) fn or_else(arena: &mut ScalarArena, column: u32, value: i64) -> ScalarId {
    let args = [self::column(arena, column), int(arena, value)];
    call(arena, "coalesce", &args)
}

pub(crate) fn call(arena: &mut ScalarArena, name: &str, args: &[ScalarId]) -> ScalarId {
    use crate::analysis::ExprKind;
    let control = crate::optimizer::test_optimizer_control();
    let args = args
        .iter()
        .map(|&arg| crate::planner::optimizer_bridge::scalar::materialize(arena, arg, control))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let resolved = crate::analysis::select_scalar_function(
        sql_catalog![Numeric, Value],
        name,
        &args,
        crate::constant::test_constant_policy(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let novarocks_functions::FunctionResultType::Scalar(value_type) =
        resolved.selected.result_type.clone()
    else {
        panic!("{name} returns a scalar")
    };
    let call = crate::analysis::TypedExpr {
        value_type,
        kind: ExprKind::FunctionCall {
            volatility: resolved.semantics.volatility,
            binding: crate::binding::SqlFunctionBinding::from_test(
                resolved,
                DecimalOverflowPolicy::OutputNull,
            ),
            name: name.into(),
            args: args.into(),
            distinct: false,
        },
    };
    crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &call,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
}

/// `rand() < 1`, which draws a new number at every evaluation.
pub(crate) fn random_below_one(arena: &mut ScalarArena) -> ScalarId {
    let random = call(arena, "rand", &[]);
    let one = arena.intern(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Float(1.))),
        FunctionValueType::new(DataType::Float64, false),
    );
    compare(arena, BinOp::Lt, random, one)
}

/// Run `EliminateCrossJoins` alone, and say whether it changed the plan.
pub(crate) fn run_with(
    arena: &mut ScalarArena,
    plan: OptExpr,
    strategy: JoinReorderingStrategy,
) -> (OptExpr, bool) {
    let shared = Rc::new(RefCell::new(std::mem::replace(arena, ScalarArena::new())));
    let mut ctx = RewriteContext::for_query_with_settings(
        SessionOptimizerSettings {
            join_reordering_strategy: Some(strategy),
            ..Default::default()
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        unbounded_rewrite_test_control(),
    );
    ctx.set_scalar_arena(Rc::clone(&shared));
    ctx.set_function_catalog(catalog());
    let result =
        crate::optimizer::rewrite::tree::rewrite_with_rule(plan, &EliminateCrossJoins, &mut ctx)
            .unwrap();
    drop(ctx);
    *arena = Rc::into_inner(shared).unwrap().into_inner();
    result
}
