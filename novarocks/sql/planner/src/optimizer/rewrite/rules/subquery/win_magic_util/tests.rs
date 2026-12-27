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

//! Compare scan identities used to match correlated window inputs.

use std::collections::{HashMap, HashSet};

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{BinOp, ExprKind, JoinKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{LogicalJoinNode, LogicalPlanKind, LogicalPlanNode};
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use crate::planner::payload::PlanScanNode;
use crate::planner::table::TableDef;

fn fixture_table_identity(table: &str) -> TableIdentity {
    TableIdentity::Iceberg {
        catalog: "test_catalog".to_string(),
        namespace: "default".to_string(),
        table: table.to_string(),
        binding: crate::compiler::mv_rewrite::test_target_binding(),
        table_uuid: None,
    }
}

fn make_scan(table_id: i64, cols: Vec<(ColumnId, &str)>) -> LogicalPlanNode {
    let table_name = format!("t{table_id}");
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: table_name.clone(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "test_catalog",
                    "default",
                    &table_name,
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: cols
                .into_iter()
                .map(|(cid, name)| OutputColumn {
                    column_id: cid,
                    name: name.to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                })
                .collect(),
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

fn col_ref(cid: ColumnId, name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: cid,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn binop(left: TypedExpr, op: BinOp, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn collect_table_ids(plan: &LogicalPlanNode) -> Vec<TableIdentity> {
    let mut arena = ScalarArena::new();
    let expr = to_optimizer_expr(plan, &mut arena);
    super::collect_table_ids(&expr)
}

fn collect_scan_column_map(plan: &LogicalPlanNode) -> HashMap<ColumnId, (TableIdentity, String)> {
    let mut arena = ScalarArena::new();
    let expr = to_optimizer_expr(plan, &mut arena);
    super::collect_scan_column_map(&expr)
}

fn expr_phys_eq(
    a: &TypedExpr,
    b: &TypedExpr,
    map: &HashMap<ColumnId, (TableIdentity, String)>,
) -> bool {
    let mut arena = ScalarArena::new();
    let a = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        a,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let b = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        b,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    super::expr_phys_eq(&arena, a, b, map)
}

// -----------------------------------------------------------------
// table_identity_from_connector_scan
// -----------------------------------------------------------------
#[test]
fn table_identity_from_connector_scan() {
    let scan_node = PlanScanNode {
        database: "default".to_string(),
        table: TableDef {
            name: "t".to_string(),
            columns: vec![],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source_for(
                "test_catalog",
                "default",
                "t",
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: None,
        columns: vec![],
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    };
    let plan = LogicalPlanNode::new(LogicalPlanKind::scan(scan_node), vec![], None);
    let mut arena = ScalarArena::new();
    let expr = to_optimizer_expr(&plan, &mut arena);
    let Operator::LogicalScan(scan) = &expr.op else {
        panic!("expected scan")
    };
    let id = TableIdentity::from_scan(scan);
    assert_eq!(id, fixture_table_identity("t"));
}

// -----------------------------------------------------------------
// collect_table_ids_two_scans_under_join
// -----------------------------------------------------------------
#[test]
fn collect_table_ids_two_scans_under_join() {
    let left = make_scan(1, vec![]);
    let right = make_scan(2, vec![]);
    let join = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![left, right],
        None,
    );
    let ids = collect_table_ids(&join);
    assert_eq!(ids.len(), 2);
    let set: HashSet<_> = ids.iter().collect();
    assert_eq!(set.len(), 2);
    assert!(set.contains(&fixture_table_identity("t1")));
    assert!(set.contains(&fixture_table_identity("t2")));
}

// -----------------------------------------------------------------
// collect_table_ids_self_join_detects_dup
// -----------------------------------------------------------------
#[test]
fn collect_table_ids_self_join_detects_dup() {
    let left = make_scan(1, vec![]);
    let right = make_scan(1, vec![]);
    let join = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![left, right],
        None,
    );
    let ids = collect_table_ids(&join);
    assert_eq!(ids.len(), 2, "dup-preserving: should have 2 entries");
    let set: HashSet<_> = ids.iter().collect();
    assert_eq!(set.len(), 1, "both entries map to the same physical table");
}

// -----------------------------------------------------------------
// column_to_table_map_resolves_scan_column
// -----------------------------------------------------------------
#[test]
fn column_to_table_map_resolves_scan_column() {
    let cid = ColumnId(3);
    let plan = make_scan(5, vec![(cid, "l_partkey")]);
    let map = collect_scan_column_map(&plan);
    let entry = map.get(&cid).expect("ColumnId(3) must be in the map");
    assert_eq!(entry.0, fixture_table_identity("t5"));
    assert_eq!(entry.1, "l_partkey");
}

// -----------------------------------------------------------------
// expr_phys_eq_same_physical_column_diff_instance
// -----------------------------------------------------------------
#[test]
fn expr_phys_eq_same_physical_column_diff_instance() {
    // Two separate scan instances of the same physical table (table_id=5),
    // each producing "l_partkey" under a DIFFERENT ColumnId.
    let cid_a = ColumnId(10);
    let cid_b = ColumnId(20);

    let mut map: HashMap<ColumnId, (TableIdentity, String)> = HashMap::new();
    let identity = TableIdentity::Connector {
        database: "default".to_string(),
        table: "t5".to_string(),
    };
    map.insert(cid_a, (identity.clone(), "l_partkey".to_string()));
    map.insert(cid_b, (identity.clone(), "l_partkey".to_string()));

    let expr_a = col_ref(cid_a, "l_partkey");
    let expr_b = col_ref(cid_b, "l_partkey");

    // Same physical (table, col) → equal.
    assert!(
        expr_phys_eq(&expr_a, &expr_b, &map),
        "same physical column from two scan instances must compare equal"
    );

    // Different physical column → not equal.
    let cid_c = ColumnId(30);
    map.insert(cid_c, (identity.clone(), "l_suppkey".to_string()));
    let expr_c = col_ref(cid_c, "l_suppkey");
    assert!(
        !expr_phys_eq(&expr_a, &expr_c, &map),
        "different physical columns must not compare equal"
    );

    // Id absent from the map → falls back to ColumnId equality.
    let cid_missing = ColumnId(99);
    let expr_missing_1 = col_ref(cid_missing, "x");
    let expr_missing_2 = col_ref(cid_missing, "x");
    assert!(
        expr_phys_eq(&expr_missing_1, &expr_missing_2, &map),
        "same ColumnId absent from map must equal itself"
    );

    let cid_missing2 = ColumnId(100);
    let expr_missing3 = col_ref(cid_missing2, "y");
    assert!(
        !expr_phys_eq(&expr_missing_1, &expr_missing3, &map),
        "different ColumnIds absent from map must not be equal"
    );
}

// -----------------------------------------------------------------
// expr_phys_eq_binary_op_structural
// -----------------------------------------------------------------
#[test]
fn expr_phys_eq_binary_op_structural() {
    let map: HashMap<ColumnId, (TableIdentity, String)> = HashMap::new();

    // a Eq b == a Eq b
    let lhs = binop(int_lit(5), BinOp::Eq, int_lit(5));
    let rhs = binop(int_lit(5), BinOp::Eq, int_lit(5));
    assert!(
        expr_phys_eq(&lhs, &rhs, &map),
        "structurally equal BinaryOp with equal literals must be equal"
    );

    // a Eq b != a Lt b
    let lt_expr = binop(int_lit(5), BinOp::Lt, int_lit(5));
    assert!(
        !expr_phys_eq(&lhs, &lt_expr, &map),
        "different op must be unequal"
    );

    // Int(5) == Int(5), Int(5) != Int(6)
    let l5 = int_lit(5);
    let l5b = int_lit(5);
    let l6 = int_lit(6);
    assert!(expr_phys_eq(&l5, &l5b, &map), "same literal must be equal");
    assert!(
        !expr_phys_eq(&l5, &l6, &map),
        "different literals must be unequal"
    );
}

// -----------------------------------------------------------------
// expr_phys_eq_commutative_eq
// -----------------------------------------------------------------
#[test]
fn expr_phys_eq_commutative_eq() {
    // Two physical columns: (table_id=1, "a") and (table_id=1, "b").
    let cid_a = ColumnId(10);
    let cid_b = ColumnId(20);

    let mut map: HashMap<ColumnId, (TableIdentity, String)> = HashMap::new();
    let id1 = TableIdentity::Connector {
        database: "default".to_string(),
        table: "t1".to_string(),
    };
    map.insert(cid_a, (id1.clone(), "a".to_string()));
    map.insert(cid_b, (id1.clone(), "b".to_string()));

    let a = col_ref(cid_a, "a");
    let b = col_ref(cid_b, "b");

    // `a = b` must equal `b = a` (Eq is commutative).
    let a_eq_b = binop(a.clone(), BinOp::Eq, b.clone());
    let b_eq_a = binop(b.clone(), BinOp::Eq, a.clone());
    assert!(
        expr_phys_eq(&a_eq_b, &b_eq_a, &map),
        "Eq must be commutative: a = b should match b = a"
    );

    // `a != b` must equal `b != a` (Ne is commutative).
    let a_ne_b = binop(a.clone(), BinOp::Ne, b.clone());
    let b_ne_a = binop(b.clone(), BinOp::Ne, a.clone());
    assert!(
        expr_phys_eq(&a_ne_b, &b_ne_a, &map),
        "Ne must be commutative: a != b should match b != a"
    );

    // `a < b` must NOT equal `b < a` (Lt is not commutative).
    let a_lt_b = binop(a.clone(), BinOp::Lt, b.clone());
    let b_lt_a = binop(b.clone(), BinOp::Lt, a.clone());
    assert!(
        !expr_phys_eq(&a_lt_b, &b_lt_a, &map),
        "Lt must NOT be commutative: a < b should not match b < a"
    );
}
#[test]
fn reversed_catalog_comparisons_require_the_same_exact_pairing() {
    use novarocks_functions::{FunctionArgument, FunctionBindingRequest, FunctionKind};
    use novarocks_scalar_types::DecimalOverflowPolicy;

    let catalog = test_metadata![Value];
    let control = crate::optimizer::test_optimizer_control();
    let call = |operator: OperatorFunction, left: TypedExpr, right: TypedExpr| {
        let arguments = [&left, &right].map(|operand| FunctionArgument::Value {
            value_type: operand.value_type.clone(),
            constant: None,
        });
        let resolved = catalog
            .resolve_bound_trusted_by_id(
                &operator.function_id(),
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments: &arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: None,
                },
                control,
            )
            .unwrap();
        crate::common::binary_operator::typed_call(
            crate::binding::SqlFunctionBinding::from_plan(
                crate::binding::PlanBindingAuthority::Optimizer(
                    crate::optimizer::BindingAuthority(()),
                ),
                resolved,
                DecimalOverflowPolicy::ReportError,
            ),
            vec![left, right],
        )
    };
    let outer_left = ColumnId(10);
    let outer_right = ColumnId(20);
    let inner_left = ColumnId(30);
    let unrelated = ColumnId(40);
    let left_table = fixture_table_identity("left_table");
    let right_table = fixture_table_identity("right_table");
    let map = HashMap::from([
        (outer_left, (left_table.clone(), "key".to_owned())),
        (inner_left, (left_table, "key".to_owned())),
        (outer_right, (right_table, "key".to_owned())),
        (
            unrelated,
            (fixture_table_identity("unrelated"), "key".to_owned()),
        ),
    ]);
    for (operator, commutes) in [
        (OperatorFunction::Equal, true),
        (OperatorFunction::NotEqual, true),
        (OperatorFunction::LessThan, false),
    ] {
        let forward = call(
            operator,
            col_ref(outer_left, "key"),
            col_ref(outer_right, "key"),
        );
        let reversed = call(
            operator,
            col_ref(outer_right, "key"),
            col_ref(inner_left, "key"),
        );
        assert_eq!(expr_phys_eq(&forward, &reversed, &map), commutes);
        let different = call(
            operator,
            col_ref(outer_right, "key"),
            col_ref(unrelated, "key"),
        );
        assert!(!expr_phys_eq(&forward, &different, &map));
    }
}

#[test]
fn materialized_constants_match_only_the_same_observed_arena_identity() {
    use novarocks_functions::ConstantValue;
    use novarocks_scalar_types::{CompilePhase, FunctionValueType};
    use std::sync::Arc;
    let ty = FunctionValueType::new(DataType::Int64, false);
    let control = crate::optimizer::test_optimizer_control();
    let value = |fact: &str| {
        ConstantValue::from_i64(
            Arc::new(ty.try_to_field("literal").unwrap().with_metadata(
                std::collections::HashMap::<String, String>::from([(
                    "provider.fact".to_owned(),
                    fact.to_owned(),
                )]),
            )),
            ty.clone(),
            7,
            crate::constant::test_constant_policy(),
            CompilePhase::Validate,
            control,
        )
        .unwrap()
    };
    let mut arena = ScalarArena::new();
    let a = arena
        .intern_observed(ScalarNode::Constant(value("a")), ty.clone(), control)
        .unwrap();
    let same = arena
        .intern_observed(ScalarNode::Constant(value("a")), ty.clone(), control)
        .unwrap();
    let other = arena
        .intern_observed(ScalarNode::Constant(value("b")), ty, control)
        .unwrap();
    assert_eq!(a, same);
    assert!(super::expr_phys_eq(&arena, a, same, &HashMap::new()));
    assert_eq!(a, other);
    assert!(super::expr_phys_eq(&arena, a, other, &HashMap::new()));
    let changed_type = FunctionValueType::new(DataType::Int64, false);
    let changed_value = ConstantValue::from_i64(
        Arc::new(changed_type.try_to_field("literal").unwrap()),
        changed_type.clone(),
        8,
        crate::constant::test_constant_policy(),
        CompilePhase::Validate,
        control,
    )
    .unwrap();
    let changed = arena
        .intern_observed(ScalarNode::Constant(changed_value), changed_type, control)
        .unwrap();
    assert!(!super::expr_phys_eq(&arena, a, changed, &HashMap::new()));
}
