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
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

use crate::column_id::ColumnId;
use crate::common::{BinOp, BooleanOp, JoinKind, LiteralValue, OutputColumn};
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{FilterOp, LogicalJoinOp, Operator, ScanOp};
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

    fn scan(&self, arena: &ScalarArena, scan: &ScanOp) -> Vec<Row> {
        let mut rows = self.0[&scan.columns[0].column_id].clone();
        rows.retain(|row| {
            scan.predicates
                .iter()
                .all(|&p| truth(arena, p, row) == Some(true))
        });
        rows
    }

    pub(crate) fn run(&self, arena: &ScalarArena, plan: &OptExpr) -> Vec<Row> {
        let children = plan.children.iter().map(|c| self.run(arena, c)).collect();
        self.apply(arena, &plan.op, children)
    }

    fn apply(&self, arena: &ScalarArena, op: &Operator, mut children: Vec<Vec<Row>>) -> Vec<Row> {
        let mut rows = match op {
            Operator::LogicalScan(scan) => self.scan(arena, scan),
            Operator::LogicalFilter(filter) => {
                let mut rows = children.remove(0);
                rows.retain(|row| truth(arena, filter.predicate, row) == Some(true));
                rows
            }
            Operator::LogicalJoin(join) => {
                assert!(matches!(join.join_type, JoinKind::Inner | JoinKind::Cross));
                let mut rows = product(&children[0], &children[1]);
                rows.retain(|row| {
                    join.condition
                        .is_none_or(|condition| truth(arena, condition, row) == Some(true))
                });
                rows
            }
            other => panic!("the evaluator has no rows for {other:?}"),
        };
        rows.sort();
        rows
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
            let rows = self.apply(&memo.scalars, &expr.op, children);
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

fn truth(arena: &ScalarArena, expr: ScalarId, row: &Row) -> Option<bool> {
    if let ScalarNode::BooleanConnective { op, left, right } = arena.node(expr) {
        let sides = [truth(arena, *left, row), truth(arena, *right, row)];
        let deciding = match op {
            BooleanOp::And
            | BooleanOp::ExpandedConjunction
            | BooleanOp::ExpandedNegatedConjunction => false,
            BooleanOp::Or => true,
        };
        return if sides.contains(&Some(deciding)) {
            Some(deciding)
        } else {
            sides[0].zip(sides[1]).map(|_| !deciding)
        };
    }
    let (op, sides) =
        crate::common::binary_operator::scalar_comparison(arena, expr).expect("a comparison");
    let [left, right] = sides.map(|side| match arena.node(side) {
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))) => Some(*value),
        _ => row[&column_id(arena, side).expect("a column or an integer")],
    });
    if op == BinOp::EqForNull {
        return Some(left == right);
    }
    let (left, right) = left.zip(right)?;
    Some(match op {
        BinOp::Eq => left == right,
        BinOp::Lt => left < right,
        BinOp::Le => left <= right,
        BinOp::Gt => left > right,
        BinOp::Ge => left >= right,
        other => panic!("the evaluator has no comparison {other:?}"),
    })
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

/// `rand() < 1`, which draws a new number at every evaluation.
pub(crate) fn random_below_one(arena: &mut ScalarArena) -> ScalarId {
    use crate::analysis::{ExprKind, TypedExpr};
    let resolved = crate::analysis::select_scalar_function(
        sql_catalog![Numeric, Value],
        "rand",
        &[],
        crate::constant::test_constant_policy(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let novarocks_functions::FunctionResultType::Scalar(value_type) =
        resolved.selected.result_type.clone()
    else {
        panic!("rand returns a scalar")
    };
    let random = TypedExpr {
        value_type,
        kind: ExprKind::FunctionCall {
            volatility: resolved.semantics.volatility,
            binding: crate::binding::SqlFunctionBinding::from_test(
                resolved,
                DecimalOverflowPolicy::OutputNull,
            ),
            name: "rand".into(),
            args: Vec::new().into(),
            distinct: false,
        },
    };
    let random = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &random,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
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
