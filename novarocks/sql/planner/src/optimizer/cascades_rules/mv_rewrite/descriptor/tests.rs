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

//! Check rewrite eligibility on private MV descriptors and memo alternatives.

use super::*;
use crate::analysis::{ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{LogicalAggregateNode, LogicalPlanKind, LogicalPlanNode};
use crate::planner::payload::{AggregateCall, PlanFilterNode, PlanScanNode, PlanSortNode};
use crate::planner::table::{ScanSource, TableDef};
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;

fn col(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn col_ref(c: &OutputColumn) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: c.column_id,
            qualifier: None,
            column: c.name.clone(),
        },
        value_type: c.value_type.clone(),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn cmp(left: TypedExpr, op: crate::analysis::BinOp, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

/// Simplest `ScanSource` to construct in unit tests. The descriptor logic
/// never inspects `ScanSource`, so the cheap `StarRocks` variant (two i64s)
/// is sufficient and avoids building a heavy connector table-info object.
fn test_scan_source() -> ScanSource {
    crate::compiler::mv_rewrite::test_scan_source(crate::planner::table::SqlScanKind::ConnectorRead)
}

fn scan(cols: &[OutputColumn]) -> PlanScanNode {
    PlanScanNode {
        database: "db".to_string(),
        table: TableDef {
            name: "t".to_string(),
            columns: cols
                .iter()
                .map(|c| ColumnDef {
                    name: c.name.clone(),
                    data_type: c.value_type.data_type().clone(),
                    nullable: c.value_type.nullable(),
                    write_default: None,
                    logical_type: None,
                })
                .collect(),
            iceberg_row_lineage_metadata_columns: vec![],
            source: test_scan_source(),
        },
        alias: None,
        columns: cols.to_vec(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }
}

fn scan_plan(cols: &[OutputColumn]) -> LogicalPlanNode {
    LogicalPlanNode::new(LogicalPlanKind::scan(scan(cols)), vec![], None)
}

/// A scan over a named table (the shared `scan()` helper hardcodes "t").
fn scan_named(table_name: &str, cols: &[OutputColumn]) -> PlanScanNode {
    let mut s = scan(cols);
    s.table.name = table_name.to_string();
    s
}

fn scan_plan_named(table_name: &str, cols: &[OutputColumn]) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(scan_named(table_name, cols)),
        vec![],
        None,
    )
}

/// Build `Join(left, right)` with the given kind and ON condition.
fn join_plan(
    kind: crate::common::expr::JoinKind,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
    on: Option<TypedExpr>,
) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Join(crate::planner::logical::LogicalJoinNode {
            naa_author: None,
            join_type: kind,
            condition: on,
        }),
        vec![left, right],
        None,
    )
}

fn descriptor_from_plan(
    plan: &LogicalPlanNode,
) -> Result<(SpjgDescriptor, ScalarArena), crate::compiler::SqlCompileError> {
    let mut arena = ScalarArena::new();
    let opt_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        plan,
        &mut arena,
        crate::optimizer::test_optimizer_control(),
    )?;
    let descriptor = SpjgDescriptor::from_opt_expr(
        &opt_expr,
        &mut arena,
        &crate::compiler::SqlCompileControl::unbounded(),
    )?;
    Ok((descriptor, arena))
}

#[test]
fn split_join_condition_separates_equi_edges_from_residuals() {
    use crate::analysis::BinOp;

    let mut arena = ScalarArena::new();
    // a(=col 1) = b(=col 2)  AND  a > b   (the `>` conjunct is a residual;
    // two ColumnRefs avoid depending on the ScalarNode::Literal payload type).
    let a_ref = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let b_ref = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let eq = arena.test_intern_operator(
        BinOp::Eq,
        a_ref,
        b_ref,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let gt = arena.test_intern_operator(
        BinOp::Gt,
        a_ref,
        b_ref,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let cond = arena.intern(
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            left: eq,
            right: gt,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    );

    let left_columns = HashSet::from([ColumnId(1)]);
    let right_columns = HashSet::from([ColumnId(2)]);
    let (edges, residuals) =
        super::split_join_condition(&arena, Some(cond), &left_columns, &right_columns);
    assert_eq!(edges.len(), 1, "one equi edge");
    assert_eq!(edges[0].left, ColumnId(1));
    assert_eq!(edges[0].right, ColumnId(2));
    assert_eq!(residuals.len(), 1, "the a>b conjunct is a residual");
    assert_eq!(residuals, vec![gt]);
}

#[test]
fn split_join_condition_none_is_empty() {
    let arena = ScalarArena::new();
    let left_columns = HashSet::from([ColumnId(1)]);
    let right_columns = HashSet::from([ColumnId(2)]);
    let (edges, residuals) =
        super::split_join_condition(&arena, None, &left_columns, &right_columns);
    assert!(edges.is_empty() && residuals.is_empty());
}

#[test]
fn split_join_condition_normalizes_reversed_equi_edge() {
    use crate::analysis::BinOp;

    let mut arena = ScalarArena::new();
    let a_ref = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let c_ref = arena.intern(
        ScalarNode::ColumnRef(ColumnId(3)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let cond = arena.test_intern_operator(
        BinOp::Eq,
        c_ref,
        a_ref,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );

    let left_columns = HashSet::from([ColumnId(1), ColumnId(2)]);
    let right_columns = HashSet::from([ColumnId(3), ColumnId(4)]);
    let (edges, residuals) =
        super::split_join_condition(&arena, Some(cond), &left_columns, &right_columns);
    assert!(residuals.is_empty());
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].left, ColumnId(1));
    assert_eq!(edges[0].right, ColumnId(3));
}

#[test]
fn split_join_condition_keeps_same_side_equality_as_residual() {
    use crate::analysis::BinOp;

    let mut arena = ScalarArena::new();
    let a_ref = arena.intern(
        ScalarNode::ColumnRef(ColumnId(1)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let b_ref = arena.intern(
        ScalarNode::ColumnRef(ColumnId(2)),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    let cond = arena.test_intern_operator(
        BinOp::Eq,
        a_ref,
        b_ref,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );

    let left_columns = HashSet::from([ColumnId(1), ColumnId(2)]);
    let right_columns = HashSet::from([ColumnId(3), ColumnId(4)]);
    let (edges, residuals) =
        super::split_join_condition(&arena, Some(cond), &left_columns, &right_columns);
    assert!(edges.is_empty());
    assert_eq!(residuals, vec![cond]);
}

#[test]
fn extracts_inner_join_two_tables() {
    use crate::common::expr::JoinKind;

    // SELECT ... FROM t1 JOIN t2 ON t1.a = t2.c
    let a = col(1, "a");
    let b = col(2, "b");
    let c = col(3, "c");
    let d = col(4, "d");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", &[a.clone(), b.clone()]),
        scan_plan_named("t2", &[c.clone(), d.clone()]),
        Some(on),
    );
    let (desc, _arena) = descriptor_from_plan(&plan).expect("inner join spjg");
    assert_eq!(desc.table.name, "t1", "driving (left-deep first) scan");
    let joins = desc.joins.as_ref().expect("join shape present");
    assert_eq!(joins.inputs.len(), 1);
    assert_eq!(joins.inputs[0].table.name, "t2");
    assert_eq!(joins.equi_edges.len(), 1);
    assert_eq!(joins.equi_edges[0].left, ColumnId(1));
    assert_eq!(joins.equi_edges[0].right, ColumnId(3));
}

#[test]
fn base_name_of_includes_join_input_columns() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let b = col(2, "b");
    let c = col(3, "c");
    let d = col(4, "d");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", &[a.clone(), b.clone()]),
        scan_plan_named("t2", &[c.clone(), d.clone()]),
        Some(on),
    );
    let (desc, _arena) = descriptor_from_plan(&plan).expect("inner join spjg");
    let names = desc.base_name_of();
    // Driving scan columns:
    assert_eq!(names.get(&ColumnId(1)).map(String::as_str), Some("a"));
    assert_eq!(names.get(&ColumnId(2)).map(String::as_str), Some("b"));
    // Join-input columns must also be present:
    assert_eq!(names.get(&ColumnId(3)).map(String::as_str), Some("c"));
    assert_eq!(names.get(&ColumnId(4)).map(String::as_str), Some("d"));
}

#[test]
fn extracts_inner_join_with_driving_filter() {
    use crate::common::expr::JoinKind;

    // SELECT ... FROM (SELECT * FROM t1 WHERE a >= 5) t1 JOIN t2 ON t1.a = t2.c
    let a = col(1, "a");
    let b = col(2, "b");
    let c = col(3, "c");
    let driving = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: cmp(col_ref(&a), crate::analysis::BinOp::Ge, int_lit(5)),
        }),
        vec![scan_plan_named("t1", &[a.clone(), b.clone()])],
        None,
    );
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        driving,
        scan_plan_named("t2", std::slice::from_ref(&c)),
        Some(on),
    );

    let (desc, _arena) = descriptor_from_plan(&plan).expect("inner join spjg");
    assert_eq!(desc.table.name, "t1");
    assert_eq!(
        desc.predicates.len(),
        1,
        "driving-side filter predicate must be included exactly once"
    );
    let joins = desc.joins.as_ref().expect("join shape present");
    assert_eq!(joins.inputs.len(), 1);
    assert_eq!(joins.equi_edges.len(), 1);
}

#[test]
fn rejects_inner_join_without_condition() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let c = col(3, "c");
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", std::slice::from_ref(&a)),
        scan_plan_named("t2", std::slice::from_ref(&c)),
        None,
    );
    assert!(
        descriptor_from_plan(&plan).is_err(),
        "inner join without equi edges must be rejected"
    );
}

#[test]
fn rejects_inner_join_with_only_residual_condition() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let c = col(3, "c");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Gt, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", std::slice::from_ref(&a)),
        scan_plan_named("t2", std::slice::from_ref(&c)),
        Some(on),
    );
    assert!(
        descriptor_from_plan(&plan).is_err(),
        "inner join without equi edges must be rejected"
    );
}

#[test]
fn rejects_inner_join_with_only_same_side_equality() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let b = col(2, "b");
    let c = col(3, "c");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&b));
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", &[a.clone(), b.clone()]),
        scan_plan_named("t2", std::slice::from_ref(&c)),
        Some(on),
    );
    assert!(
        descriptor_from_plan(&plan).is_err(),
        "same-side equality must not be extracted as a join edge"
    );
}

#[test]
fn rejects_left_outer_join() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let c = col(3, "c");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::LeftOuter,
        scan_plan_named("t1", std::slice::from_ref(&a)),
        scan_plan_named("t2", std::slice::from_ref(&c)),
        Some(on),
    );
    assert!(
        descriptor_from_plan(&plan).is_err(),
        "outer join must be rejected"
    );
}

#[test]
fn rejects_right_deep_join() {
    use crate::common::expr::JoinKind;

    // t1 JOIN (t2 JOIN t3): right child is itself a join -> unsupported in v1.
    let a = col(1, "a");
    let c = col(3, "c");
    let e = col(5, "e");
    let on_inner = cmp(col_ref(&c), crate::analysis::BinOp::Eq, col_ref(&e));
    let inner = join_plan(
        JoinKind::Inner,
        scan_plan_named("t2", std::slice::from_ref(&c)),
        scan_plan_named("t3", std::slice::from_ref(&e)),
        Some(on_inner),
    );
    let on_outer = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", std::slice::from_ref(&a)),
        inner,
        Some(on_outer),
    );
    assert!(
        descriptor_from_plan(&plan).is_err(),
        "right-deep join must be rejected"
    );
}

#[test]
fn extracts_filter_scan_shape() {
    let a = col(1, "a");
    let b = col(2, "b");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: cmp(col_ref(&a), crate::analysis::BinOp::Ge, int_lit(5)),
        }),
        vec![scan_plan(&[a.clone(), b.clone()])],
        None,
    );
    let (d, _arena) = descriptor_from_plan(&plan).expect("spjg");
    assert_eq!(d.table.name, "t");
    assert_eq!(d.predicates.len(), 1);
    assert!(d.aggregate.is_none());
    assert_eq!(d.outputs.len(), 2); // pass-through scan columns
}

#[test]
fn single_table_descriptor_has_no_joins() {
    let a = col(1, "a");
    let b = col(2, "b");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: cmp(col_ref(&a), crate::analysis::BinOp::Ge, int_lit(5)),
        }),
        vec![scan_plan(&[a.clone(), b.clone()])],
        None,
    );
    let (d, _arena) = descriptor_from_plan(&plan).expect("spjg");
    assert!(
        d.joins.is_none(),
        "single-table shape must not carry a JoinShape"
    );
}

#[test]
fn extracts_aggregate_shape_and_rejects_join() {
    let a = col(1, "a");
    let v = col(2, "v");
    let sum_out = col(3, "s");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![AggregateCall {
                name: "sum".to_string(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
                output_column_id: sum_out.column_id,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col_ref(&v)],
                    vec![],
                    crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                ),
            }],
            output_columns: vec![col(1, "a"), sum_out.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![scan_plan(&[a.clone(), v.clone()])],
        None,
    );
    let (d, _arena) = descriptor_from_plan(&plan).expect("spjg");
    let agg = d.aggregate.as_ref().expect("aggregate present");
    assert_eq!(agg.group_by.len(), 1);
    // outputs: Dimension(a) then Aggregate(sum(v)); the aggregate call is
    // captured in `outputs`, not duplicated on `SpjgAggregate`.
    assert_eq!(d.outputs.len(), 2);
    assert!(matches!(d.outputs[0].expr, SpjgOutputExpr::Dimension(_)));
    assert!(matches!(d.outputs[1].expr, SpjgOutputExpr::Aggregate(_)));
}

#[test]
fn rejects_sort_and_window() {
    // Any node outside {Scan, Filter, Project, Aggregate} must yield Err.
    let a = col(1, "a");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Sort(PlanSortNode {
            for_window: false,
            items: vec![],
            analytic_partition_by: vec![],
            output_columns: vec![],
            offset: None,
            partition_limit: None,
            topn_type: None,
            distributed: false,
        }),
        vec![scan_plan(std::slice::from_ref(&a))],
        None,
    );
    assert!(descriptor_from_plan(&plan).is_err());
}

/// Build a memo from a plan and return the first logical expr of the root
/// group (cloned) plus the memo, ready for `from_memo`.
fn memo_root(plan: &LogicalPlanNode) -> (crate::optimizer::memo::Memo, MExpr) {
    let mut memo = crate::optimizer::memo::Memo::new();
    let opt_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        plan,
        &mut memo.scalars,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("logical plan to opt expr");
    let root = crate::optimizer::memo_copy::opt_expr_to_memo(
        &opt_expr,
        &mut memo,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let root_expr = memo.groups[root].logical_exprs[0].clone();
    (memo, root_expr)
}

#[test]
fn from_memo_matches_filter_scan() {
    let a = col(1, "a");
    let b = col(2, "b");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: cmp(col_ref(&a), crate::analysis::BinOp::Ge, int_lit(5)),
        }),
        vec![scan_plan(&[a.clone(), b.clone()])],
        None,
    );
    let (logical, _arena) = descriptor_from_plan(&plan).expect("spjg");
    let (mut memo, root_expr) = memo_root(&plan);
    let (mem, shape) = SpjgDescriptor::from_memo(
        &root_expr,
        &mut memo,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("from_memo");
    assert!(matches!(shape, MatchedShape::Spj));
    assert_eq!(mem.table.name, logical.table.name);
    assert_eq!(mem.predicates.len(), logical.predicates.len());
    assert!(mem.aggregate.is_none());
    assert_eq!(mem.outputs.len(), logical.outputs.len());
}

#[test]
fn single_table_predicates_follow_scan_and_filter_execution_order() {
    use crate::analysis::BinOp;
    use crate::planner::optimizer_bridge::scalar::intern_typed;

    let a = col(1, "a");
    let guard = |v| cmp(col_ref(&a), BinOp::Gt, int_lit(v));
    let mut scan = scan(std::slice::from_ref(&a));
    scan.predicates.push(guard(0));
    let scan = LogicalPlanNode::new(LogicalPlanKind::scan(scan), vec![], None);
    let filter = |predicate, input| {
        LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate }),
            vec![input],
            None,
        )
    };
    let plan = filter(
        guard(3),
        filter(
            crate::common::binary_operator::test_operator(
                crate::common::BooleanOp::And,
                guard(1),
                guard(2),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            scan,
        ),
    );
    let control = crate::optimizer::test_optimizer_control();
    let expected = |arena: &mut ScalarArena| {
        (0..=3)
            .map(|v| intern_typed(arena, &guard(v), control).unwrap())
            .collect::<Vec<_>>()
    };

    let (descriptor, mut arena) = descriptor_from_plan(&plan).unwrap();
    assert_eq!(descriptor.predicates, expected(&mut arena));
    let (mut memo, root) = memo_root(&plan);
    let (descriptor, _) = SpjgDescriptor::from_memo(&root, &mut memo, control)
        .unwrap()
        .unwrap();
    assert_eq!(descriptor.predicates, expected(&mut memo.scalars));
}

#[test]
fn from_memo_extracts_inner_join_two_tables() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let b = col(2, "b");
    let c = col(3, "c");
    let d = col(4, "d");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", &[a.clone(), b.clone()]),
        scan_plan_named("t2", &[c.clone(), d.clone()]),
        Some(on),
    );
    let (mut memo, root_expr) = memo_root(&plan);
    let (mem, shape) = SpjgDescriptor::from_memo(
        &root_expr,
        &mut memo,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("from_memo join");
    assert!(matches!(shape, MatchedShape::Spj));
    assert_eq!(mem.table.name, "t1");
    let joins = mem.joins.as_ref().expect("join shape present");
    assert_eq!(joins.inputs.len(), 1);
    assert_eq!(joins.inputs[0].table.name, "t2");
    assert_eq!(joins.equi_edges.len(), 1);
    assert_eq!(joins.equi_edges[0].left, ColumnId(1));
    assert_eq!(joins.equi_edges[0].right, ColumnId(3));
}

#[test]
fn from_memo_rejects_left_outer_join() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let c = col(3, "c");
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::LeftOuter,
        scan_plan_named("t1", std::slice::from_ref(&a)),
        scan_plan_named("t2", std::slice::from_ref(&c)),
        Some(on),
    );
    let (mut memo, root_expr) = memo_root(&plan);
    assert!(
        SpjgDescriptor::from_memo(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn from_memo_extracts_inner_join_with_driving_filter() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let b = col(2, "b");
    let c = col(3, "c");
    let driving = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: cmp(col_ref(&a), crate::analysis::BinOp::Ge, int_lit(5)),
        }),
        vec![scan_plan_named("t1", &[a.clone(), b.clone()])],
        None,
    );
    let on = cmp(col_ref(&a), crate::analysis::BinOp::Eq, col_ref(&c));
    let plan = join_plan(
        JoinKind::Inner,
        driving,
        scan_plan_named("t2", std::slice::from_ref(&c)),
        Some(on),
    );
    let (mut memo, root_expr) = memo_root(&plan);
    let (mem, shape) = SpjgDescriptor::from_memo(
        &root_expr,
        &mut memo,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("from_memo join");
    assert!(matches!(shape, MatchedShape::Spj));
    assert_eq!(mem.table.name, "t1");
    assert_eq!(
        mem.predicates.len(),
        1,
        "driving-side filter predicate must be included exactly once"
    );
    let joins = mem.joins.as_ref().expect("join shape present");
    assert_eq!(joins.inputs.len(), 1);
    assert_eq!(joins.equi_edges.len(), 1);
}

#[test]
fn from_memo_rejects_inner_join_without_condition() {
    use crate::common::expr::JoinKind;

    let a = col(1, "a");
    let c = col(3, "c");
    let plan = join_plan(
        JoinKind::Inner,
        scan_plan_named("t1", std::slice::from_ref(&a)),
        scan_plan_named("t2", std::slice::from_ref(&c)),
        None,
    );
    let (mut memo, root_expr) = memo_root(&plan);
    assert!(
        SpjgDescriptor::from_memo(
            &root_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn from_memo_matches_aggregate() {
    let a = col(1, "a");
    let v = col(2, "v");
    let sum_out = col(3, "s");
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(&a)],
            aggregates: vec![AggregateCall {
                name: "sum".to_string(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
                output_column_id: sum_out.column_id,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col_ref(&v)],
                    vec![],
                    crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                ),
            }],
            output_columns: vec![col(1, "a"), sum_out.clone()],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![scan_plan(&[a.clone(), v.clone()])],
        None,
    );
    let (logical, _arena) = descriptor_from_plan(&plan).expect("spjg");
    let (mut memo, root_expr) = memo_root(&plan);
    let (mem, shape) = SpjgDescriptor::from_memo(
        &root_expr,
        &mut memo,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .expect("from_memo");
    // Shape carries the original aggregate op for output-id reuse.
    let MatchedShape::Spjg { original_agg } = &shape else {
        panic!("expected Spjg shape");
    };
    assert_eq!(original_agg.output_columns.len(), 2);
    assert_eq!(original_agg.stage, AggStage::Single);
    let agg = mem.aggregate.as_ref().expect("aggregate present");
    let logical_agg = logical.aggregate.as_ref().expect("aggregate present");
    assert_eq!(agg.group_by.len(), logical_agg.group_by.len());
    // Aggregate-call parity is covered by output-length equality
    // (outputs = group keys + aggregates) below.
    assert_eq!(mem.outputs.len(), logical.outputs.len());
}

#[test]
fn from_memo_rejects_split_aggregate() {
    use crate::optimizer::operator::{AggregateOutputLayout, LogicalAggregateOp, Operator};
    use crate::planner::optimizer_bridge::scalar::{intern_aggregate_calls, intern_exprs};
    // A split (Local) aggregate is not the original Single shape and must
    // be rejected even when it sits at the matched position.
    let a = col(1, "a");
    let v = col(2, "v");
    let sum_out = col(3, "s");
    let scan_op = scan(&[a.clone(), v.clone()]);
    let plan = LogicalPlanNode::new(LogicalPlanKind::scan(scan_op), vec![], None);
    let mut memo = crate::optimizer::memo::Memo::new();
    let opt_expr = crate::planner::optimizer_bridge::logical::try_to_optimizer_expr(
        &plan,
        &mut memo.scalars,
        crate::optimizer::test_optimizer_control(),
    )
    .expect("logical plan to opt expr");
    let scan_gid = crate::optimizer::memo_copy::opt_expr_to_memo(
        &opt_expr,
        &mut memo,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let group_by = intern_exprs(
        &mut memo.scalars,
        &[col_ref(&a)],
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let aggregates = intern_aggregate_calls(
        &mut memo.scalars,
        &[AggregateCall {
            name: "sum".to_string(),
            distinct: false,
            result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            output_column_id: sum_out.column_id,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![col_ref(&v)],
                vec![],
                crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
            ),
        }],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let output_columns = vec![col(1, "a"), sum_out.clone()];
    let output_layout = AggregateOutputLayout::new(
        output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    let split = LogicalAggregateOp::staged(
        AggStage::Local,
        group_by,
        aggregates,
        output_layout,
        output_columns,
        vec![None],
        true,
    );
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(split),
        children: vec![scan_gid],
    };
    assert!(
        SpjgDescriptor::from_memo(
            &expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn aggregate_mv_substitution_renews_actual_source_revision_without_upgrading_uncertified() {
    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let column = col(71, "original_input");
    let input = crate::planner::optimizer_bridge::scalar::intern_exprs(
        &mut arena,
        &[col_ref(&column)],
        control,
    )
    .unwrap()[0];
    let authored =
        crate::analysis::function_argument(&int_lit(7), arena.constant_policy(), control).unwrap();
    let novarocks_functions::FunctionArgument::Value {
        value_type,
        constant: Some(value),
    } = authored
    else {
        panic!("sole literal author must retain its real constant")
    };
    let replacement = arena
        .intern_observed(ScalarNode::Constant(value.clone()), value_type, control)
        .unwrap();
    let defs = HashMap::from([(column.column_id, replacement)]);
    for certified in [true, false] {
        let binding = crate::functions::test_resolved_aggregate("count", &[DataType::Int64], false);
        let source = if certified {
            crate::binding::AggregateArgumentSource::logical_update(vec![input], vec![], binding)
        } else {
            crate::binding::AggregateArgumentSource::uncertified(vec![input], vec![], binding)
        };
        let call = ScalarAggregateSpec {
            name: "count".into(),
            output_column_id: ColumnId(72),
            distinct: false,
            source,
        };
        let before = call.source.clone();
        let rewritten = substitute_aggregate(&mut arena, &call, &defs, control)
            .unwrap()
            .expect("actual projection substitution");
        assert_eq!(rewritten.source.arguments(), &[replacement]);
        assert_eq!(call.source.arguments(), &[input]);
        assert!(std::ptr::eq(
            call.source.binding().resolved(),
            rewritten.source.binding().resolved()
        ));
        assert!(std::ptr::eq(
            before.binding().resolved(),
            call.source.binding().resolved()
        ));
        match (
            before.logical_identity(),
            rewritten.source.logical_identity(),
        ) {
            (Some(old), Some(new)) => {
                assert!(old.same_revision(call.source.logical_identity().unwrap()));
                assert!(old.same_lineage(new));
                assert!(!old.same_revision(new));
            }
            (None, None) => assert!(rewritten.source.logical_parts().is_none()),
            _ => panic!("actual substitution cannot change certification"),
        }
        assert!(matches!(
            crate::optimizer::scalar::function_argument(&arena, input, control).unwrap(),
            novarocks_functions::FunctionArgument::Value { constant: None, .. }
        ));
        let actual =
            crate::optimizer::scalar::function_argument(&arena, replacement, control).unwrap();
        let novarocks_functions::FunctionArgument::Value {
            constant: Some(actual),
            ..
        } = actual
        else {
            panic!("replacement is an actual constant source")
        };
        assert_eq!(actual.ordinal(), value.ordinal());
        assert!(std::sync::Arc::ptr_eq(
            actual.pool().array(),
            value.pool().array()
        ));
        assert!(std::sync::Arc::ptr_eq(
            actual.pool().field_ref(),
            value.pool().field_ref()
        ));
    }
}

#[test]
fn aggregate_mv_substitution_ordinary_and_control_refusal_leave_original_revision() {
    use crate::compiler::SqlFunctionCatalog;
    use novarocks_scalar_types::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Refuse {
        cause: CompileControlError,
        calls: AtomicUsize,
    }
    impl PureCompileControl for Refuse {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            assert_eq!(
                self.calls.fetch_add(1, Ordering::SeqCst),
                0,
                "callback after first cause"
            );
            Err(self.cause.clone())
        }
    }
    let control = crate::optimizer::test_optimizer_control();
    let mut arena = ScalarArena::new();
    let column = col(81, "original_input");
    let ids = crate::planner::optimizer_bridge::scalar::intern_exprs(
        &mut arena,
        &[
            col_ref(&column),
            int_lit(9),
            cmp(col_ref(&column), BinOp::Eq, int_lit(9)),
        ],
        control,
    )
    .unwrap();
    let arguments = [
        crate::optimizer::scalar::function_argument(&arena, ids[0], control).unwrap(),
        crate::optimizer::scalar::function_argument(&arena, ids[0], control).unwrap(),
    ];
    let selected = test_metadata![Value, Aggregate]
        .resolve_aggregate_binding("array_agg", 1, &arguments, control)
        .unwrap();
    let ordered = ScalarAggregateSpec {
        name: "array_agg".into(),
        output_column_id: ColumnId(82),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::logical_update(
            vec![ids[0]],
            vec![SortKey {
                expr: ids[0],
                asc: false,
                nulls_first: true,
                display: None,
            }],
            crate::binding::SqlFunctionBinding::from_plan(
                crate::binding::PlanBindingAuthority::Optimizer(
                    crate::optimizer::BindingAuthority(()),
                ),
                selected,
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
        ),
    };
    let original = ordered.source.clone();
    assert!(
        substitute_aggregate(
            &mut arena,
            &ordered,
            &HashMap::from([(column.column_id, ids[1])]),
            control
        )
        .unwrap()
        .is_none()
    );
    assert!(
        original
            .logical_identity()
            .unwrap()
            .same_revision(ordered.source.logical_identity().unwrap())
    );
    assert_eq!(ordered.source.arguments(), &[ids[0]]);
    assert_eq!(ordered.source.order_by()[0].expr, ids[0]);

    // A real compound argument reaches the original scalar interner's
    // controlled reconstruction, rather than a direct leaf replacement.
    let call = ScalarAggregateSpec {
        name: "count".into(),
        output_column_id: ColumnId(83),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::logical_update(
            vec![ids[2]],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Boolean], false),
        ),
    };
    let before = call.source.clone();
    for cause in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let refusal = Refuse {
            cause: cause.clone(),
            calls: AtomicUsize::new(0),
        };
        assert_eq!(
            substitute_aggregate(
                &mut arena,
                &call,
                &HashMap::from([(column.column_id, ids[1])]),
                &refusal
            )
            .unwrap_err(),
            crate::compiler::SqlCompileError::from(cause)
        );
        assert_eq!(refusal.calls.load(Ordering::SeqCst), 1);
        assert!(
            before
                .logical_identity()
                .unwrap()
                .same_revision(call.source.logical_identity().unwrap())
        );
        assert_eq!(call.source.arguments(), &[ids[2]]);
        assert!(std::ptr::eq(
            before.binding().resolved(),
            call.source.binding().resolved()
        ));
    }
}
