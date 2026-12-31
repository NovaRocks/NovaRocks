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

//! Inspect the distribution and ordering inherited by a window operator.

use super::*;
use crate::analysis::{ExprKind, OutputColumn, SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::property::{HashSource, OrderingSpec};
use crate::planner::optimizer_bridge::scalar::intern_window_exprs;
use crate::planner::payload::WindowExpr;

fn test_col(column_id: ColumnId, name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id,
            qualifier: None,
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    }
}

fn test_window(
    output_name: &str,
    output_column_id: ColumnId,
    partition_by: Vec<TypedExpr>,
) -> WindowExpr {
    WindowExpr {
        name: "cume_dist".into(),
        args: vec![],
        binding: crate::analysis::test_window_binding(
            "cume_dist",
            &[],
            arrow::datatypes::DataType::Float64,
            false,
        ),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by,
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
        distinct: false,
        output_name: output_name.into(),
        output_column_id,
        result_type: arrow::datatypes::DataType::Float64,
    }
}

fn window_op(scalars: &mut ScalarArena, exprs: Vec<WindowExpr>) -> WindowOp {
    let output_columns = exprs
        .iter()
        .map(|expr| OutputColumn {
            column_id: expr.output_column_id,
            name: expr.output_name.clone(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                expr.result_type.clone(),
                true,
            ),

            is_internal: false,
        })
        .collect::<Vec<_>>();
    let window_exprs =
        intern_window_exprs(scalars, &exprs, crate::optimizer::test_optimizer_control()).unwrap();
    WindowOp {
        planning: Default::default(),
        owns_sort: false,
        window_exprs,
        output_columns,
    }
}

#[test]
fn output_properties_window_propagates_partition_distribution() {
    let col_c0 = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(2),
            qualifier: None,
            column: "c0".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    };
    let window_expr = WindowExpr {
        name: "max".into(),
        args: vec![col_c0.clone()],
        binding: crate::functions::test_resolved_aggregate(
            "max",
            &[arrow::datatypes::DataType::Int64],
            false,
        ),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![col_c0.clone(), test_col(ColumnId(3), "n")],
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
        distinct: false,
        output_name: "win".into(),
        output_column_id: ColumnId::new_for_test(1001),
        result_type: arrow::datatypes::DataType::Int64,
    };
    let mut scalars = ScalarArena::new();
    let op = window_op(&mut scalars, vec![window_expr]);
    let input = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(2)]),
        ordering: OrderingSpec::Any,
    };
    let props = op.derive_output(&scalars, &[&input]);
    match &props.distribution {
        DistributionSpec::HashPartitioned { cols, source } => {
            assert_eq!(*source, HashSource::ShuffleAgg);
            assert_eq!(cols.as_slice(), &[ColumnId(2)]);
        }
        other => panic!("expected ShuffleAgg([c0]), got {other:?}"),
    }
}

#[test]
fn output_properties_window_without_partition_by_is_gather() {
    let window_expr = WindowExpr {
        name: "row_number".into(),
        args: vec![],
        binding: crate::analysis::test_window_binding(
            "row_number",
            &[],
            arrow::datatypes::DataType::Int64,
            false,
        ),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![],
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
        distinct: false,
        output_name: "win".into(),
        output_column_id: ColumnId::new_for_test(1002),
        result_type: arrow::datatypes::DataType::Int64,
    };
    let mut scalars = ScalarArena::new();
    let op = window_op(&mut scalars, vec![window_expr]);
    let props = op.derive_output(&scalars, &[&PhysicalPropertySet::gather()]);
    assert_eq!(props.distribution, DistributionSpec::Gather);
}

#[test]
fn window_groups_require_their_own_distribution_and_preserve_the_actual_layout() {
    let mut scalars = ScalarArena::new();
    let a = test_col(ColumnId(1), "a");
    let b = test_col(ColumnId(2), "b");
    let by_a = DistributionSpec::shuffle_agg([ColumnId(1)]);
    let by_b = DistributionSpec::shuffle_agg([ColumnId(2)]);
    for (keys, expected, actual) in [
        (
            vec![a.clone()],
            DistributionSpec::Window(vec![ColumnId(1)]),
            by_a.clone(),
        ),
        (
            vec![b.clone()],
            DistributionSpec::Window(vec![ColumnId(2)]),
            by_b,
        ),
        (
            vec![a, b],
            DistributionSpec::Window(vec![ColumnId(1), ColumnId(2)]),
            by_a,
        ),
        (vec![], DistributionSpec::Gather, DistributionSpec::Gather),
    ] {
        let op = window_op(
            &mut scalars,
            vec![test_window("by_keys", ColumnId::new_for_test(1101), keys)],
        );
        let required = op
            .derive_required(&scalars, &PhysicalPropertySet::any(), 1)
            .remove(0);
        assert_eq!(required.distribution, expected);
        let input = PhysicalPropertySet {
            distribution: actual,
            ordering: required.ordering.clone(),
        };
        assert!(input.satisfies(&required));
        assert_eq!(op.derive_output(&scalars, &[&input]), input);
    }
}

#[test]
fn window_requests_colocation_and_keeps_its_own_ordering_keys() {
    let partition = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(2),
            qualifier: None,
            column: "k".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    };
    let order = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(3),
            qualifier: None,
            column: "ts".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    };
    let window_expr = WindowExpr {
        name: "sum".into(),
        args: vec![partition.clone()],
        binding: crate::functions::test_resolved_aggregate(
            "sum",
            &[arrow::datatypes::DataType::Int64],
            false,
        ),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![partition],
        order_by: vec![SortItem {
            expr: order,
            asc: false,
            nulls_first: false,
        }],
        window_frame: None,
        ignore_nulls: false,
        distinct: false,
        output_name: "win".into(),
        output_column_id: ColumnId::new_for_test(1401),
        result_type: arrow::datatypes::DataType::Int64,
    };
    let mut scalars = ScalarArena::new();
    let op = window_op(&mut scalars, vec![window_expr]);

    let reqs = op.derive_required(&scalars, &PhysicalPropertySet::any(), 1);

    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0].distribution,
        DistributionSpec::Window(vec![ColumnId(2)])
    );
    assert_eq!(reqs[0].ordering, OrderingSpec::Any);
    assert!(PhysicalPropertySet::gather().satisfies(&reqs[0]));
    assert!(!PhysicalPropertySet::broadcast().satisfies(&reqs[0]));
    assert!(
        !DistributionSpec::shuffle_agg([ColumnId(2), ColumnId(3)]).satisfies(&reqs[0].distribution)
    );
    assert_eq!(op.window_exprs[0].order_by.len(), 1);
    assert!(!op.window_exprs[0].order_by[0].asc);
    assert!(!op.window_exprs[0].order_by[0].nulls_first);
}

fn sort_item(column: ColumnId, name: &str) -> SortItem {
    SortItem {
        expr: test_col(column, name),
        asc: true,
        nulls_first: false,
    }
}

#[test]
fn an_unpartitioned_window_orders_one_stream_and_keeps_its_order() {
    let mut scalars = ScalarArena::new();
    let mut call = test_window("w", ColumnId::new_for_test(1201), vec![]);
    call.order_by = vec![sort_item(ColumnId(2), "b")];
    let mut op = window_op(&mut scalars, vec![call]);
    op.planning.shared_order = vec![crate::optimizer::property::SortKey {
        column: ColumnId(3),
        asc: false,
        nulls_first: true,
    }];
    let required = op
        .derive_required(&scalars, &PhysicalPropertySet::any(), 1)
        .remove(0);
    assert_eq!(required.distribution, DistributionSpec::Gather);
    let OrderingSpec::Required(keys) = &required.ordering else {
        panic!("the window needs an order");
    };
    assert_eq!(
        keys.iter().map(|key| key.column).collect::<Vec<_>>(),
        [ColumnId(2), ColumnId(3)]
    );
    assert_eq!(op.derive_output(&scalars, &[&required]), required);
}

#[test]
fn a_partitioned_window_leaves_its_order_to_the_local_planner() {
    let mut scalars = ScalarArena::new();
    let mut call = test_window(
        "w",
        ColumnId::new_for_test(1202),
        vec![test_col(ColumnId(1), "a")],
    );
    call.order_by = vec![sort_item(ColumnId(2), "b")];
    let op = window_op(&mut scalars, vec![call]);
    let required = op
        .derive_required(&scalars, &PhysicalPropertySet::any(), 1)
        .remove(0);
    assert_eq!(required.ordering, OrderingSpec::Any);
}
