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

//! Inspect distribution requirements at each physical aggregation stage.

use super::*;
use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::AggregateOutputLayout;
use crate::optimizer::scalar::ScalarId;

use crate::planner::optimizer_bridge::scalar::intern_typed;

fn intern_group_by(scalars: &mut ScalarArena, exprs: Vec<TypedExpr>) -> Vec<ScalarId> {
    exprs
        .iter()
        .map(|expr| {
            intern_typed(scalars, expr, crate::optimizer::test_optimizer_control()).unwrap()
        })
        .collect()
}

#[test]
fn single_grouped_aggregate_gathers_input_and_output() {
    let col_ref = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(3),
            qualifier: Some("t".into()),
            column: "city".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Utf8,
            false,
        ),
    };
    let mut scalars = ScalarArena::new();
    let op = PhysicalHashAggregateOp {
        mode: AggMode::Single,
        group_by: intern_group_by(&mut scalars, vec![col_ref]),
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(
            vec![OutputColumn {
                column_id: ColumnId(3),
                name: "city".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Utf8,
                    false,
                ),

                is_internal: false,
            }],
            vec![],
        ),
        output_columns: vec![OutputColumn {
            column_id: ColumnId(3),
            name: "city".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Utf8,
                false,
            ),

            is_internal: false,
        }],
        state_inputs: vec![],
    };
    let props = op.derive_output(&scalars, &[]);
    assert_eq!(props.distribution, DistributionSpec::Gather);

    let reqs = op.derive_required(&scalars, &PhysicalPropertySet::any(), 1);
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].distribution, DistributionSpec::Gather);
}

#[test]
fn global_grouped_aggregate_outputs_shuffle_by_group_key() {
    let col_ref = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(3),
            qualifier: Some("t".into()),
            column: "city".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Utf8,
            false,
        ),
    };
    let mut scalars = ScalarArena::new();
    let op = PhysicalHashAggregateOp {
        mode: AggMode::Global,
        group_by: intern_group_by(&mut scalars, vec![col_ref]),
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(
            vec![OutputColumn {
                column_id: ColumnId(3),
                name: "city".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Utf8,
                    false,
                ),

                is_internal: false,
            }],
            vec![],
        ),
        output_columns: vec![OutputColumn {
            column_id: ColumnId(3),
            name: "city".into(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Utf8,
                false,
            ),

            is_internal: false,
        }],
        state_inputs: vec![],
    };
    let child = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(3)]),
        ordering: OrderingSpec::Any,
    };
    let props = op.derive_output(&scalars, &[&child]);
    match &props.distribution {
        DistributionSpec::HashPartitioned { cols, source } => {
            assert_eq!(*source, HashSource::ShuffleAgg);
            assert_eq!(cols.as_slice(), &[ColumnId(3)]);
        }
        other => panic!("expected ShuffleAgg([c3]), got {other:?}"),
    }
}

#[test]
fn global_grouped_aggregate_distribution_uses_layout_not_visible_outputs() {
    let input_col = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(3),
            qualifier: Some("t".into()),
            column: "city".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Utf8,
            false,
        ),
    };
    let mut scalars = ScalarArena::new();
    let op = PhysicalHashAggregateOp {
        mode: AggMode::Global,
        group_by: intern_group_by(&mut scalars, vec![input_col]),
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(
            vec![OutputColumn {
                column_id: ColumnId(30),
                name: "city".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Utf8,
                    false,
                ),

                is_internal: false,
            }],
            vec![],
        ),
        output_columns: vec![],
        state_inputs: vec![],
    };
    let child = PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_agg([ColumnId(3)]),
        ordering: OrderingSpec::Any,
    };
    let props = op.derive_output(&scalars, &[&child]);
    match &props.distribution {
        DistributionSpec::HashPartitioned { cols, source } => {
            assert_eq!(*source, HashSource::ShuffleAgg);
            assert_eq!(cols.as_slice(), &[ColumnId(30)]);
        }
        other => panic!("expected ShuffleAgg([c30]), got {other:?}"),
    }
}

#[test]
fn distinct_global_requires_hash_on_group_by() {
    let col_g = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(4),
            qualifier: None,
            column: "g".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    };
    let col_x = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(5),
            qualifier: None,
            column: "x".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    };
    let mut scalars = ScalarArena::new();
    let op = PhysicalHashAggregateOp {
        mode: AggMode::DistinctGlobal,
        group_by: intern_group_by(&mut scalars, vec![col_g, col_x]),
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(
            vec![
                OutputColumn {
                    column_id: ColumnId(4),
                    name: "g".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        arrow::datatypes::DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId(5),
                    name: "x".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        arrow::datatypes::DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
            ],
            vec![],
        ),
        output_columns: vec![],
        state_inputs: vec![],
    };
    let reqs = op.derive_required(&scalars, &PhysicalPropertySet::any(), 1);
    assert_eq!(reqs.len(), 1);
    match &reqs[0].distribution {
        DistributionSpec::HashPartitioned { cols, source } => {
            assert_eq!(*source, HashSource::ShuffleAgg);
            assert_eq!(cols.as_slice(), &[ColumnId(4), ColumnId(5)]);
        }
        other => panic!("expected ShuffleAgg on both g and x, got {other:?}"),
    }
}

#[test]
fn distinct_local_requires_any() {
    let op = PhysicalHashAggregateOp {
        mode: AggMode::DistinctLocal,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    };
    let scalars = ScalarArena::new();
    let reqs = op.derive_required(&scalars, &PhysicalPropertySet::gather(), 1);
    assert_eq!(reqs.len(), 1);
    assert!(matches!(reqs[0].distribution, DistributionSpec::Any));
}

#[test]
fn local_scalar_aggregate_outputs_any_distribution() {
    let op = PhysicalHashAggregateOp {
        mode: AggMode::Local,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    };
    let scalars = ScalarArena::new();
    let props = op.derive_output(&scalars, &[]);
    assert!(matches!(props.distribution, DistributionSpec::Any));
}

#[test]
fn local_grouped_aggregate_outputs_any_distribution() {
    let col_ref = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(7),
            qualifier: None,
            column: "k".into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            false,
        ),
    };
    let mut scalars = ScalarArena::new();
    for mode in [AggMode::Local, AggMode::DistinctLocal] {
        let op = PhysicalHashAggregateOp {
            mode,
            group_by: intern_group_by(&mut scalars, vec![col_ref.clone()]),
            aggregates: vec![],
            output_layout: AggregateOutputLayout::new(
                vec![OutputColumn {
                    column_id: ColumnId(7),
                    name: "k".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        arrow::datatypes::DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                }],
                vec![],
            ),
            output_columns: vec![OutputColumn {
                column_id: ColumnId(7),
                name: "k".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int64,
                    false,
                ),

                is_internal: false,
            }],
            state_inputs: vec![],
        };

        let props = op.derive_output(&scalars, &[]);
        assert!(matches!(props.distribution, DistributionSpec::Any));
    }
}

#[test]
fn global_scalar_aggregate_outputs_and_requires_gather() {
    let op = PhysicalHashAggregateOp {
        mode: AggMode::Global,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    };
    let scalars = ScalarArena::new();
    let out = op.derive_output(&scalars, &[]);
    assert!(matches!(out.distribution, DistributionSpec::Gather));

    let reqs = op.derive_required(&scalars, &PhysicalPropertySet::any(), 1);
    assert_eq!(reqs.len(), 1);
    assert!(matches!(reqs[0].distribution, DistributionSpec::Gather));
}

#[test]
fn single_scalar_aggregate_keeps_gather_output_and_requirement() {
    let op = PhysicalHashAggregateOp {
        mode: AggMode::Single,
        group_by: vec![],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(vec![], vec![]),
        output_columns: vec![],
        state_inputs: vec![],
    };
    let scalars = ScalarArena::new();
    let out = op.derive_output(&scalars, &[]);
    assert!(matches!(out.distribution, DistributionSpec::Gather));

    let reqs = op.derive_required(&scalars, &PhysicalPropertySet::any(), 1);
    assert_eq!(reqs.len(), 1);
    assert!(matches!(reqs[0].distribution, DistributionSpec::Gather));
}

#[test]
fn grouped_aggregation_maps_only_actual_hash_positions() {
    use crate::optimizer::scalar::{ScalarNode, SortKey};
    use arrow::datatypes::DataType;
    let mut scalars = ScalarArena::new();
    let ty = novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true);
    let [k, n] = [1, 2].map(|id| scalars.intern(ScalarNode::ColumnRef(ColumnId(id)), ty.clone()));
    let groups = [11, 12].map(|id| OutputColumn {
        column_id: ColumnId(id),
        name: format!("k{id}"),
        value_type: ty.clone(),
        is_internal: false,
    });
    let mut op = PhysicalHashAggregateOp {
        mode: AggMode::Global,
        group_by: vec![k, n],
        aggregates: vec![],
        output_layout: AggregateOutputLayout::new(groups.to_vec(), vec![]),
        output_columns: groups.to_vec(),
        state_inputs: vec![],
    };
    let hash = |id| PhysicalPropertySet {
        distribution: DistributionSpec::shuffle_join([ColumnId(id)]),
        ordering: OrderingSpec::Any,
    };
    for mode in [AggMode::Global, AggMode::DistinctGlobal, AggMode::Single] {
        op.mode = mode;
        if mode == AggMode::Single {
            let order = vec![SortKey {
                expr: k,
                asc: true,
                nulls_first: false,
                display: None,
            }];
            let binding = crate::optimizer::scalar::resolve_aggregate_binding(
                sql_catalog![Aggregate],
                &scalars,
                "array_agg",
                &[k],
                &order,
                false,
                novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            op.aggregates
                .push(crate::optimizer::operator::ScalarAggregateSpec {
                    output_column_id: ColumnId(13),
                    name: "array_agg".into(),
                    distinct: false,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![k],
                        order,
                        binding,
                    ),
                });
            op.state_inputs.push(None);
        }
        assert_eq!(op.derive_output(&scalars, &[&hash(1)]), hash(11));
        assert_eq!(
            op.derive_output(&scalars, &[&hash(3)]),
            PhysicalPropertySet::any()
        );
        assert_eq!(
            op.derive_output(&scalars, &[&PhysicalPropertySet::gather()]),
            PhysicalPropertySet::gather()
        );
    }
}
