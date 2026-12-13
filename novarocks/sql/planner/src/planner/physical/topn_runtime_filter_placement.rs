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

//! Ordered-bound placement over complete global groups and explicitly admitted
//! direct-scan partial groups in the computed-type path.

use std::num::NonZeroU32;

use arrow::datatypes::DataType;

use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
use crate::planner::physical::runtime_filter::{
    AggregateTopNRuntimeFilterBuildIntent, RuntimeFilterProbeIntent,
};
use crate::planner::physical::{
    AggMode, PhysicalPlanKind, PhysicalPlanNode, PlanSetOpKind, TopNPhase,
};
use crate::planner::runtime_filter::contract::{NullOrder, SortDirection};

struct TopNPlacementProof {
    producer_path: Vec<usize>,
    build_intent: AggregateTopNRuntimeFilterBuildIntent,
    probes: Vec<ProvenSourceProbe>,
}

struct ProvenSourceProbe {
    node_path: Vec<usize>,
    probe_expr: TypedExpr,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AggregateTopNPlacementPolicy {
    GlobalGroups,
    GlobalAndDirectPartialUtf8,
}

pub(super) fn place_aggregate_topn_runtime_filters(
    root: &mut PhysicalPlanNode,
    next_filter_id: &mut i32,
    max_count: usize,
) {
    place_aggregate_topn_runtime_filters_with_policy(
        root,
        next_filter_id,
        max_count,
        AggregateTopNPlacementPolicy::GlobalGroups,
    );
}

pub(super) fn place_aggregate_topn_runtime_filters_with_policy(
    root: &mut PhysicalPlanNode,
    next_filter_id: &mut i32,
    max_count: usize,
    policy: AggregateTopNPlacementPolicy,
) {
    let mut candidates = Vec::new();
    collect_topn_candidates(root, &mut Vec::new(), &mut candidates);

    for candidate_path in candidates {
        let Some(mut proof) = prove_topn_placement(root, &candidate_path, policy) else {
            continue;
        };
        let Ok(filter_id) = usize::try_from(*next_filter_id) else {
            return;
        };
        if filter_id >= max_count {
            return;
        }
        proof.build_intent.filter_id = *next_filter_id;
        let probe_paths = proof
            .probes
            .iter()
            .map(|probe| {
                let mut node_path = candidate_path.clone();
                node_path.extend_from_slice(&probe.node_path);
                node_path
            })
            .collect::<Vec<_>>();
        let mut producer_path = candidate_path.clone();
        producer_path.extend_from_slice(&proof.producer_path);
        if probe_paths
            .iter()
            .any(|path| node_at_path(root, path).is_none())
            || !matches!(
                node_at_path(root, &producer_path).map(|node| &node.kind),
                Some(PhysicalPlanKind::HashAggregate(_))
            )
        {
            return;
        }
        for (probe, node_path) in proof.probes.iter().zip(probe_paths) {
            let node = node_at_path_mut(root, &node_path)
                .expect("validated Aggregate TopN probe path must remain stable");
            node.probe_runtime_filters.push(RuntimeFilterProbeIntent {
                filter_id: *next_filter_id,
                probe_expr: probe.probe_expr.clone(),
            });
        }
        let producer = node_at_path_mut(root, &producer_path)
            .expect("validated Aggregate TopN producer path must remain stable");
        let PhysicalPlanKind::HashAggregate(aggregate) = &mut producer.kind else {
            unreachable!("validated Aggregate TopN producer must remain an aggregate");
        };
        aggregate
            .topn_runtime_filter_builds
            .push(proof.build_intent);
        *next_filter_id += 1;
    }
}

fn collect_topn_candidates(
    node: &PhysicalPlanNode,
    path: &mut Vec<usize>,
    out: &mut Vec<Vec<usize>>,
) {
    if matches!(node.kind, PhysicalPlanKind::TopN(_)) {
        out.push(path.clone());
    }
    for (index, child) in node.children.iter().enumerate() {
        path.push(index);
        collect_topn_candidates(child, path, out);
        path.pop();
    }
}

fn prove_topn_placement(
    root: &PhysicalPlanNode,
    candidate_path: &[usize],
    policy: AggregateTopNPlacementPolicy,
) -> Option<TopNPlacementProof> {
    let topn_node = node_at_path(root, candidate_path)?;
    let PhysicalPlanKind::TopN(topn) = &topn_node.kind else {
        return None;
    };
    if topn.phase != TopNPhase::Partial || topn.items.len() != 1 {
        return None;
    }
    let limit = topn.limit.and_then(|limit| u32::try_from(limit).ok())?;
    let limit = NonZeroU32::new(limit)?;
    if !matches!(topn.offset, None | Some(0)) {
        return None;
    }
    let order_expr = &topn.items[0].expr;
    if !novarocks_local_program::is_aggregate_topn_key_type(&order_expr.value_type) {
        return None;
    }
    let direction = if topn.items[0].asc {
        SortDirection::Ascending
    } else {
        SortDirection::Descending
    };
    let null_order = if topn.items[0].nulls_first {
        NullOrder::First
    } else {
        NullOrder::Last
    };
    if topn_node.children.len() != 1 {
        return None;
    }
    let aggregate_node = &topn_node.children[0];
    let PhysicalPlanKind::HashAggregate(aggregate) = &aggregate_node.kind else {
        return None;
    };
    let direct_partial = aggregate.mode == AggMode::Local
        && policy == AggregateTopNPlacementPolicy::GlobalAndDirectPartialUtf8;
    if (aggregate.mode != AggMode::Global && !direct_partial)
        || aggregate_node.children.len() != 1
        || aggregate.group_by.len() != 1
        || aggregate.output_layout.group_key_columns.len() != 1
    {
        return None;
    }
    let group_output = &aggregate.output_layout.group_key_columns[0];
    if !is_exact_column_ref(order_expr, group_output)
        || aggregate_node
            .output_columns
            .iter()
            .filter(|column| is_same_column(column, group_output))
            .count()
            != 1
        || aggregate
            .output_columns
            .iter()
            .filter(|column| is_same_column(column, group_output))
            .count()
            != 1
    {
        return None;
    }
    let group_input = bind_exact_column_ref(
        &aggregate.group_by[0],
        &aggregate_node.children.first()?.output_columns,
    )?;
    if direct_partial {
        let scan = &aggregate_node.children[0];
        // Local lowers to Partial; distribution facts cannot promote it to
        // Complete. The lowered state/parent proof remains mandatory.
        if !topn.is_split
            || aggregate.aggregates.is_empty()
            || aggregate.is_merge.len() != aggregate.aggregates.len()
            || aggregate.is_merge.iter().any(|is_merge| *is_merge)
            || aggregate.aggregates.iter().any(|call| call.distinct)
            || !ordered_filter_scan_payload_supported(scan)
            || !matches!(
                group_input.value_type.data_type(),
                DataType::Utf8 | DataType::Utf8View
            )
            || !novarocks_local_program::is_ordered_filter_flat_payload_type(
                &group_input.value_type,
            )
            || group_input.value_type != group_output.value_type
            || order_expr.value_type != group_output.value_type
            || scan
                .output_columns
                .iter()
                .filter(|column| {
                    is_exact_column_ref(&group_input, column)
                        && column.value_type == group_input.value_type
                })
                .count()
                != 1
            || aggregate_node.output_columns.iter().any(|column| {
                column.column_id == group_output.column_id
                    && column.value_type != group_output.value_type
            })
            || aggregate.output_columns.iter().any(|column| {
                column.column_id == group_output.column_id
                    && column.value_type != group_output.value_type
            })
        {
            return None;
        }
    }
    let probes = trace_exact_source_probes(
        aggregate_node.children.first()?,
        &group_input,
        &mut vec![0, 0],
    )?;
    if probes.is_empty() {
        return None;
    }
    Some(TopNPlacementProof {
        producer_path: vec![0],
        build_intent: AggregateTopNRuntimeFilterBuildIntent {
            filter_id: -1,
            group_key_expr: group_input,
            group_key_ordinal: 0,
            limit,
            direction,
            null_order,
        },
        probes,
    })
}

fn trace_exact_source_probes(
    node: &PhysicalPlanNode,
    probe_expr: &TypedExpr,
    node_path: &mut Vec<usize>,
) -> Option<Vec<ProvenSourceProbe>> {
    let probe_expr = bind_exact_column_ref(probe_expr, &node.output_columns)?;
    if node.children.is_empty() {
        if !matches!(node.kind, PhysicalPlanKind::Scan(_)) {
            return None;
        }
        if !ordered_filter_scan_payload_supported(node) {
            return Some(Vec::new());
        }
        return Some(vec![ProvenSourceProbe {
            node_path: node_path.clone(),
            probe_expr,
        }]);
    }
    match &node.kind {
        PhysicalPlanKind::Filter(_) | PhysicalPlanKind::Redistribute(_)
            if node.children.len() == 1 =>
        {
            node_path.push(0);
            let probes = trace_exact_source_probes(&node.children[0], &probe_expr, node_path);
            node_path.pop();
            probes
        }
        PhysicalPlanKind::Project(project) if node.children.len() == 1 => {
            let ExprKind::ColumnRef { column_id, .. } = &probe_expr.kind else {
                return None;
            };
            let item = project
                .items
                .iter()
                .find(|item| item.output_column_id == *column_id)?;
            let input_expr = bind_exact_column_ref(&item.expr, &node.children[0].output_columns)?;
            if !same_column_ref(&probe_expr, &input_expr) {
                return None;
            }
            node_path.push(0);
            let probes = trace_exact_source_probes(&node.children[0], &input_expr, node_path);
            node_path.pop();
            probes
        }
        PhysicalPlanKind::HashAggregate(aggregate)
            if aggregate.mode == AggMode::Local
                && node.children.len() == 1
                && aggregate.group_by.len() == 1
                && aggregate.output_layout.group_key_columns.len() == 1 =>
        {
            // The Global producer consumes the Local stage's grouping value,
            // not any aggregate state. Follow that exact output occurrence
            // back to its direct input key before annotating the source scan.
            let output = &aggregate.output_layout.group_key_columns[0];
            if !is_exact_column_ref(&probe_expr, output)
                || node
                    .output_columns
                    .iter()
                    .filter(|column| is_same_column(column, output))
                    .count()
                    != 1
                || aggregate
                    .output_columns
                    .iter()
                    .filter(|column| is_same_column(column, output))
                    .count()
                    != 1
            {
                return None;
            }
            let input =
                bind_exact_column_ref(&aggregate.group_by[0], &node.children[0].output_columns)?;
            if input.value_type != probe_expr.value_type {
                return None;
            }
            node_path.push(0);
            let probes = trace_exact_source_probes(&node.children[0], &input, node_path);
            node_path.pop();
            probes
        }
        PhysicalPlanKind::SetOp(set_op)
            if set_op.kind == PlanSetOpKind::UnionAll
                && set_op.child_output_columns.len() == node.children.len() =>
        {
            let target_index = node
                .output_columns
                .iter()
                .position(|column| is_exact_column_ref(&probe_expr, column))?;
            let mut probes = Vec::new();
            for (child_index, child) in node.children.iter().enumerate() {
                let branch_column = set_op.child_output_columns[child_index].get(target_index)?;
                if branch_column.value_type.data_type() != probe_expr.value_type.data_type()
                    || branch_column.value_type.nullable() != probe_expr.value_type.nullable()
                {
                    return None;
                }
                let branch_expr = TypedExpr {
                    kind: ExprKind::ColumnRef {
                        column_id: branch_column.column_id,
                        qualifier: None,
                        column: branch_column.name.clone(),
                    },
                    value_type: branch_column.value_type.clone(),
                };
                let branch_expr = bind_exact_column_ref(&branch_expr, &child.output_columns)?;
                node_path.push(child_index);
                let branch_probes = trace_exact_source_probes(child, &branch_expr, node_path)?;
                node_path.pop();
                probes.extend(branch_probes);
            }
            Some(probes)
        }
        _ => None,
    }
}

fn bind_exact_column_ref(expr: &TypedExpr, columns: &[OutputColumn]) -> Option<TypedExpr> {
    let ExprKind::ColumnRef { column_id, .. } = &expr.kind else {
        return None;
    };
    let column = columns
        .iter()
        .find(|column| column.column_id == *column_id)?;
    if !is_exact_column_ref(expr, column) {
        return None;
    }
    Some(expr.clone())
}

fn is_exact_column_ref(expr: &TypedExpr, column: &OutputColumn) -> bool {
    matches!(&expr.kind, ExprKind::ColumnRef { column_id, .. } if *column_id == column.column_id)
        && expr.value_type == column.value_type
}

fn same_column_ref(left: &TypedExpr, right: &TypedExpr) -> bool {
    match (&left.kind, &right.kind) {
        (
            ExprKind::ColumnRef {
                column_id: left_id, ..
            },
            ExprKind::ColumnRef {
                column_id: right_id,
                ..
            },
        ) => left_id == right_id && left.value_type == right.value_type,
        _ => false,
    }
}

fn is_same_column(left: &OutputColumn, right: &OutputColumn) -> bool {
    left.column_id == right.column_id && left.value_type == right.value_type
}

fn ordered_filter_scan_payload_supported(node: &PhysicalPlanNode) -> bool {
    matches!(node.kind, PhysicalPlanKind::Scan(_))
        && node.children.is_empty()
        && node.output_columns.iter().all(|column| {
            novarocks_local_program::is_ordered_filter_flat_payload_type(&column.value_type)
        })
}

fn node_at_path<'a>(root: &'a PhysicalPlanNode, path: &[usize]) -> Option<&'a PhysicalPlanNode> {
    let mut node = root;
    for index in path {
        node = node.children.get(*index)?;
    }
    Some(node)
}

fn node_at_path_mut<'a>(
    root: &'a mut PhysicalPlanNode,
    path: &[usize],
) -> Option<&'a mut PhysicalPlanNode> {
    let mut node = root;
    for index in path {
        node = node.children.get_mut(*index)?;
    }
    Some(node)
}

#[cfg(test)]
mod tests {
    use crate::column_value_type::ColumnValueType;
    use arrow::datatypes::{DataType, TimeUnit};

    use super::{is_exact_column_ref, place_aggregate_topn_runtime_filters};
    use crate::analysis::{ExprKind, OutputColumn, ProjectItem, SortItem, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::common::{JoinKind, LiteralValue};
    use crate::optimizer::options::SessionOptimizerSettings;
    use crate::planner::payload::{
        PlanCTEConsumeNode, PlanCTEProduceNode, PlanFilterNode, PlanProjectNode, PlanScanNode,
        PlanValuesNode, PlanWindowNode,
    };
    use crate::planner::physical::runtime_filter::AggregateTopNRuntimeFilterBuildIntent;
    use crate::planner::physical::runtime_filter_placement::{
        RUNTIME_FILTER_RULE, place_runtime_filters, place_runtime_filters_for_compiled_test,
    };
    use crate::planner::physical::{
        AggMode, AggregateOutputLayout, HashSource, PhysicalHashAggregateNode,
        PhysicalHashJoinEqCondition, PhysicalHashJoinNode, PhysicalPlanKind, PhysicalPlanNode,
        PhysicalPlanStats, PhysicalSetOpNode, PhysicalTopNNode, PlanSetOpKind, RedistributeMode,
        RedistributeNode, TopNPhase,
    };
    use crate::planner::physical::{JoinDistribution, JoinExecutionMode};
    use crate::planner::runtime_filter::contract::{NullOrder, SortDirection};
    use crate::planner::table::{SqlScanKind, TableDef};
    use novarocks_catalog_types::schema::ColumnDef;

    #[test]
    fn candidate_places_direct_partial_utf8_with_complete_key_and_order() {
        for nullable in [false, true] {
            for asc in [false, true] {
                for nulls_first in [false, true] {
                    let mut plan =
                        eligible_direct_partial_plan(DataType::Utf8, nullable, asc, nulls_first);
                    place_runtime_filters_for_compiled_test(
                        &mut plan,
                        &SessionOptimizerSettings::default(),
                    );
                    let builds = aggregate_topn_builds(&plan);
                    let probes = source_probes(&plan);
                    assert_eq!(builds.len(), 1);
                    assert_eq!(probes.len(), 1);
                    assert_eq!(builds[0].filter_id, probes[0].filter_id);
                    assert_eq!(
                        builds[0].group_key_expr.value_type,
                        probes[0].probe_expr.value_type
                    );
                    assert_eq!(builds[0].group_key_expr.value_type.nullable(), nullable);
                    assert_eq!(
                        builds[0].direction,
                        if asc {
                            SortDirection::Ascending
                        } else {
                            SortDirection::Descending
                        }
                    );
                    assert_eq!(
                        builds[0].null_order,
                        if nulls_first {
                            NullOrder::First
                        } else {
                            NullOrder::Last
                        }
                    );
                }
            }
        }
    }

    #[test]
    fn compiled_policy_preserves_global_and_direct_partial_placement() {
        {
            let mut global = eligible_topn_plan(DataType::Int32, true, false);
            place_runtime_filters_for_compiled_test(
                &mut global,
                &SessionOptimizerSettings::default(),
            );
            assert_eq!(aggregate_topn_builds(&global).len(), 1);
            assert_eq!(source_probes(&global).len(), 1);
        }
        let mut local = eligible_direct_partial_plan(DataType::Utf8, true, true, false);
        place_runtime_filters_for_compiled_test(&mut local, &SessionOptimizerSettings::default());
        assert_eq!(aggregate_topn_builds(&local).len(), 1);
        assert_eq!(source_probes(&local).len(), 1);
    }

    #[test]
    fn candidate_skips_ineligible_optional_partial_requests_atomically() {
        type Mutation = Box<dyn Fn(&mut PhysicalPlanNode)>;
        let cases: Vec<(&str, Mutation)> = vec![
            ("unsplit", Box::new(|p| topn_mut(p).is_split = false)),
            (
                "empty calls",
                Box::new(|p| {
                    let kind = aggregate_mut(p);
                    kind.aggregates.clear();
                    kind.is_merge.clear();
                    kind.output_layout.aggregate_columns.clear();
                    kind.output_columns
                        .retain(|column| column.column_id == ColumnId::new_for_test(1));
                    aggregate_child_mut(p)
                        .output_columns
                        .retain(|column| column.column_id == ColumnId::new_for_test(1));
                    p.output_columns
                        .retain(|column| column.column_id == ColumnId::new_for_test(1));
                }),
            ),
            ("merge", Box::new(|p| aggregate_mut(p).is_merge[0] = true)),
            (
                "absent merge contract",
                Box::new(|p| aggregate_mut(p).is_merge.clear()),
            ),
            (
                "distinct",
                Box::new(|p| aggregate_mut(p).aggregates[0].distinct = true),
            ),
            (
                "indirect scan",
                Box::new(|p| {
                    let aggregate = aggregate_child_mut(p);
                    aggregate.children[0] = filter_node(aggregate.children[0].clone());
                }),
            ),
            (
                "full output domain mismatch",
                Box::new(|p| {
                    use novarocks_scalar_types::{CharacterKind, CharacterType};
                    let key = &mut aggregate_mut(p).output_layout.group_key_columns[0];
                    key.value_type = ColumnDef {
                        name: key.name.clone(),
                        data_type: DataType::Utf8,
                        nullable: true,
                        write_default: None,
                        logical_type: Some(
                            novarocks_catalog_types::schema::SqlType::BoundedCharacter(
                                CharacterType::new(CharacterKind::Varchar, 10).unwrap(),
                            ),
                        ),
                    }
                    .declared_value_type()
                    .unwrap();
                }),
            ),
            (
                "nested published payload",
                Box::new(|p| {
                    let source = &mut aggregate_child_mut(p).children[0];
                    let payload = output(
                        3,
                        "payload",
                        DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                            "item",
                            DataType::Int64,
                            true,
                        ))),
                        true,
                    );
                    let PhysicalPlanKind::Scan(scan) = &mut source.kind else {
                        unreachable!()
                    };
                    scan.columns.push(payload.clone());
                    scan.table.columns.push(ColumnDef {
                        name: payload.name.clone(),
                        data_type: payload.value_type.data_type().clone(),
                        nullable: true,
                        write_default: None,
                        logical_type: None,
                    });
                    source.output_columns.push(payload);
                }),
            ),
        ];
        for (label, mutate) in cases {
            let mut plan = eligible_direct_partial_plan(DataType::Utf8, true, true, true);
            mutate(&mut plan);
            place_runtime_filters_for_compiled_test(
                &mut plan,
                &SessionOptimizerSettings::default(),
            );
            assert!(aggregate_topn_builds(&plan).is_empty(), "{label}");
            assert!(source_probes(&plan).is_empty(), "{label}");
        }
        let mut integer = eligible_direct_partial_plan(DataType::Int64, true, true, true);
        place_runtime_filters_for_compiled_test(&mut integer, &SessionOptimizerSettings::default());
        assert!(aggregate_topn_builds(&integer).is_empty());
        assert!(source_probes(&integer).is_empty());
    }

    fn eligible_direct_partial_plan(
        data_type: DataType,
        nullable: bool,
        asc: bool,
        nulls_first: bool,
    ) -> PhysicalPlanNode {
        let mut plan = eligible_topn_plan(data_type.clone(), asc, nulls_first);
        topn_mut(&mut plan).is_split = true;
        topn_mut(&mut plan).items[0].expr.value_type =
            novarocks_scalar_types::FunctionValueType::new(data_type.clone(), nullable);
        let aggregate = aggregate_child_mut(&mut plan);
        aggregate.children[0] = leaf(1, "key", data_type.clone(), nullable);
        for column in &mut aggregate.output_columns {
            column.value_type =
                novarocks_scalar_types::FunctionValueType::new(data_type.clone(), nullable);
        }
        let PhysicalPlanKind::HashAggregate(kind) = &mut aggregate.kind else {
            unreachable!()
        };
        kind.mode = AggMode::Local;
        kind.group_by[0].value_type =
            novarocks_scalar_types::FunctionValueType::new(data_type.clone(), nullable);
        kind.output_layout.group_key_columns[0].value_type =
            novarocks_scalar_types::FunctionValueType::new(data_type.clone(), nullable);
        kind.output_columns[0].value_type =
            novarocks_scalar_types::FunctionValueType::new(data_type, nullable);
        kind.aggregates
            .push(crate::planner::payload::AggregateCall {
                name: "count".into(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                source: crate::binding::AggregateArgumentSource::uncertified(
                    Vec::new(),
                    Vec::new(),
                    crate::functions::test_resolved_aggregate("count", &[], false),
                ),
                output_column_id: ColumnId::new_for_test(2),
            });
        kind.is_merge.push(false);
        let count = output(2, "cnt", DataType::Int64, false);
        kind.output_layout.aggregate_columns.push(count.clone());
        kind.output_columns.push(count.clone());
        aggregate.output_columns.push(count);
        plan.output_columns = aggregate.output_columns.clone();
        plan
    }

    #[test]
    fn places_single_key_rows_partial_topn_on_global_aggregate_atomically() {
        let mut plan = eligible_topn_plan(DataType::Int32, true, false);
        let mut next_filter_id = 0;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

        assert_eq!(aggregate_topn_builds(&plan).len(), 1);
        assert_eq!(source_probes(&plan).len(), 1);
        assert_eq!(aggregate_topn_builds(&plan)[0].filter_id, 0);
        assert_eq!(source_probes(&plan)[0].filter_id, 0);
        assert_eq!(next_filter_id, 1);
    }

    #[test]
    fn preserves_supported_key_type_and_order_contracts() {
        let cases = [
            (
                DataType::Int8,
                true,
                false,
                SortDirection::Ascending,
                NullOrder::Last,
            ),
            (
                DataType::Int16,
                true,
                true,
                SortDirection::Ascending,
                NullOrder::First,
            ),
            (
                DataType::Int32,
                false,
                false,
                SortDirection::Descending,
                NullOrder::Last,
            ),
            (
                DataType::Int64,
                false,
                true,
                SortDirection::Descending,
                NullOrder::First,
            ),
            (
                DataType::Utf8,
                true,
                false,
                SortDirection::Ascending,
                NullOrder::Last,
            ),
            (
                DataType::Date32,
                false,
                true,
                SortDirection::Descending,
                NullOrder::First,
            ),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
                false,
                SortDirection::Ascending,
                NullOrder::Last,
            ),
            (
                DataType::Decimal128(18, 2),
                false,
                true,
                SortDirection::Descending,
                NullOrder::First,
            ),
        ];

        for (data_type, asc, nulls_first, direction, null_order) in cases {
            let mut plan = eligible_topn_plan(data_type, asc, nulls_first);
            let mut next_filter_id = 0;

            place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1);

            let intent = &aggregate_topn_builds(&plan)[0];
            assert_eq!(intent.direction, direction);
            assert_eq!(intent.null_order, null_order);
            assert_eq!(source_probes(&plan).len(), 1);
        }
    }

    #[test]
    fn ordered_placement_uses_the_installed_key_domain() {
        for data_type in [
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::FixedSizeBinary(16),
        ] {
            let mut plan = eligible_topn_plan(data_type.clone(), true, true);
            place_aggregate_topn_runtime_filters(&mut plan, &mut 0, 1024);
            assert!(aggregate_topn_builds(&plan).is_empty(), "{data_type:?}");
            assert!(source_probes(&plan).is_empty(), "{data_type:?}");
        }
    }

    #[test]
    fn global_ordered_placement_skips_nested_scan_payload() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, true);
        let source = &mut aggregate_child_mut(&mut plan).children[0];
        let payload = output(
            3,
            "payload",
            DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::Int64,
                true,
            ))),
            true,
        );
        let PhysicalPlanKind::Scan(scan) = &mut source.kind else {
            unreachable!()
        };
        scan.columns.push(payload.clone());
        scan.table.columns.push(ColumnDef {
            name: payload.name.clone(),
            data_type: payload.value_type.data_type().clone(),
            nullable: true,
            write_default: None,
            logical_type: None,
        });
        source.output_columns.push(payload);
        place_aggregate_topn_runtime_filters(&mut plan, &mut 0, 1024);
        assert!(aggregate_topn_builds(&plan).is_empty());
        assert!(source_probes(&plan).is_empty());
    }

    #[test]
    fn global_ordered_placement_keeps_flat_union_consumer_when_another_is_nested() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, true);
        let flat = leaf(1, "key", DataType::Int64, false);
        let mut nested = leaf(1, "key", DataType::Int64, false);
        let payload = output(
            3,
            "payload",
            DataType::List(std::sync::Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::Int64,
                true,
            ))),
            true,
        );
        let PhysicalPlanKind::Scan(scan) = &mut nested.kind else {
            unreachable!()
        };
        scan.columns.push(payload.clone());
        scan.table.columns.push(ColumnDef {
            name: payload.name.clone(),
            data_type: payload.value_type.data_type().clone(),
            nullable: true,
            write_default: None,
            logical_type: None,
        });
        nested.output_columns.push(payload);
        aggregate_child_mut(&mut plan).children[0] = union_all_node(flat, project_node(nested));
        place_aggregate_topn_runtime_filters(&mut plan, &mut 0, 1024);
        assert_eq!(aggregate_topn_builds(&plan).len(), 1);
        assert_eq!(source_probes(&plan).len(), 1);
    }

    #[test]
    fn traces_only_exact_passthrough_paths_to_every_union_all_source() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, false);
        let aggregate = aggregate_child_mut(&mut plan);
        aggregate.children[0] = filter_node(project_node(redistribute_node(union_all_node(
            leaf(1, "left", DataType::Int64, false),
            leaf(1, "right", DataType::Int64, false),
        ))));
        let mut next_filter_id = 0;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

        assert_eq!(aggregate_topn_builds(&plan).len(), 1);
        assert_eq!(source_probes(&plan).len(), 2);
        assert!(
            source_probes(&plan)
                .iter()
                .all(|probe| probe.filter_id == 0)
        );
    }

    #[test]
    fn remaps_union_all_probe_to_each_distinct_branch_column() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, false);
        let aggregate = aggregate_child_mut(&mut plan);
        aggregate.children[0] = union_all_with_distinct_column_ids(
            leaf(11, "left_key", DataType::Int64, false),
            leaf(12, "right_key", DataType::Int64, false),
            output(10, "union_key", DataType::Int64, false),
        );
        let PhysicalPlanKind::HashAggregate(aggregate_kind) = &mut aggregate.kind else {
            panic!("expected aggregate")
        };
        aggregate_kind.group_by[0] = column(10, "union_key", DataType::Int64, false);
        let mut next_filter_id = 0;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

        assert_eq!(aggregate_topn_builds(&plan).len(), 1);
        let probes = source_probes(&plan);
        assert_eq!(probes.len(), 2);
        assert!(is_exact_column_ref(
            &probes[0].probe_expr,
            &output(11, "left_key", DataType::Int64, false),
        ));
        assert!(is_exact_column_ref(
            &probes[1].probe_expr,
            &output(12, "right_key", DataType::Int64, false),
        ));
    }

    #[test]
    fn traces_global_key_through_hash_exchange_and_local_group_output() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, false);
        let local_output = output(10, "local_key", DataType::Int64, false);
        let local = PhysicalPlanNode {
            kind: PhysicalPlanKind::HashAggregate(Box::new(PhysicalHashAggregateNode {
                mode: AggMode::Local,
                group_by: vec![column(11, "source_key", DataType::Int64, false)],
                aggregates: Vec::new(),
                is_merge: Vec::new(),
                output_layout: AggregateOutputLayout::new(vec![local_output.clone()], Vec::new()),
                output_columns: vec![local_output.clone()],
                topn_runtime_filter_builds: Vec::new(),
            })),
            children: vec![leaf(11, "source_key", DataType::Int64, false)],
            output_columns: vec![local_output.clone()],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        let exchanged = PhysicalPlanNode {
            kind: PhysicalPlanKind::Redistribute(RedistributeNode {
                mode: RedistributeMode::Hash {
                    cols: vec![local_output.column_id],
                    source: HashSource::ShuffleAgg,
                },
                partition_exprs: vec![column(10, "local_key", DataType::Int64, false)],
                output_columns: vec![local_output.clone()],
            }),
            children: vec![local],
            output_columns: vec![local_output],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        aggregate_child_mut(&mut plan).children[0] = exchanged;
        aggregate_mut(&mut plan).group_by[0] = column(10, "local_key", DataType::Int64, false);
        let mut next_filter_id = 0;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

        let builds = aggregate_topn_builds(&plan);
        assert_eq!(builds.len(), 1);
        assert!(is_exact_column_ref(
            &builds[0].group_key_expr,
            &output(10, "local_key", DataType::Int64, false)
        ));
        let probes = source_probes(&plan);
        assert_eq!(probes.len(), 1);
        assert!(is_exact_column_ref(
            &probes[0].probe_expr,
            &output(11, "source_key", DataType::Int64, false)
        ));
        assert_eq!(probes[0].filter_id, builds[0].filter_id);

        // A computed Local grouping is not an identity mapping. Do not keep
        // only the Global annotation when its source proof is unsupported.
        let mut inexact = plan;
        aggregate_mut(&mut inexact)
            .topn_runtime_filter_builds
            .clear();
        let local = &mut aggregate_child_mut(&mut inexact).children[0].children[0];
        local.children[0].probe_runtime_filters.clear();
        let PhysicalPlanKind::HashAggregate(local) = &mut local.kind else {
            unreachable!()
        };
        let input = local.group_by[0].clone();
        local.group_by[0] = TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(input.clone()),
                target: input.value_type.data_type().clone(),
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            value_type: input.value_type,
        };
        place_aggregate_topn_runtime_filters(&mut inexact, &mut next_filter_id, 1024);
        assert!(aggregate_topn_builds(&inexact).is_empty());
        assert!(source_probes(&inexact).is_empty());
        assert_eq!(next_filter_id, 1);
    }

    #[test]
    fn rejects_ineligible_or_inexact_shapes_atomically() {
        type PlanMutation = Box<dyn Fn(&mut PhysicalPlanNode)>;
        let cases: Vec<(&str, PlanMutation)> = vec![
            (
                "zero limit",
                Box::new(|plan| topn_mut(plan).limit = Some(0)),
            ),
            (
                "limit above u32",
                Box::new(|plan| topn_mut(plan).limit = Some(i64::from(u32::MAX) + 1)),
            ),
            (
                "nonzero offset",
                Box::new(|plan| topn_mut(plan).offset = Some(1)),
            ),
            (
                "multiple order keys",
                Box::new(|plan| {
                    topn_mut(plan).items.push(sort_item(
                        column(2, "second", DataType::Int64, false),
                        true,
                        false,
                    ))
                }),
            ),
            (
                "final topn",
                Box::new(|plan| topn_mut(plan).phase = TopNPhase::Final),
            ),
            (
                "partial local aggregate",
                Box::new(|plan| aggregate_mut(plan).mode = AggMode::Local),
            ),
            (
                "multiple group keys",
                Box::new(|plan| {
                    aggregate_mut(plan)
                        .group_by
                        .push(column(2, "second", DataType::Int64, false))
                }),
            ),
            (
                "order expression is not a column",
                Box::new(|plan| {
                    topn_mut(plan).items[0].expr = TypedExpr {
                        kind: ExprKind::Cast {
                            cast_mode: None,
                            expr: novarocks_sql_parser::ast::AstBox::new(column(
                                1,
                                "key",
                                DataType::Int64,
                                false,
                            )),
                            target: DataType::Int64,
                            decimal_overflow_policy:
                                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                        },
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            DataType::Int64,
                            false,
                        ),
                    }
                }),
            ),
            (
                "order aggregate output",
                Box::new(|plan| {
                    topn_mut(plan).items[0].expr = column(9, "sum", DataType::Int64, false)
                }),
            ),
            (
                "float key",
                Box::new(|plan| replace_key_type(plan, DataType::Float64)),
            ),
            (
                "boolean key",
                Box::new(|plan| replace_key_type(plan, DataType::Boolean)),
            ),
            (
                "project cast",
                Box::new(wrap_aggregate_input_in_cast_project),
            ),
            (
                "column id drift",
                Box::new(|plan| {
                    aggregate_mut(plan).output_columns[0].column_id = ColumnId::new_for_test(99)
                }),
            ),
            (
                "type drift",
                Box::new(|plan| {
                    aggregate_mut(plan).output_columns[0].value_type =
                        novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                            DataType::Int32,
                            aggregate_mut(plan).output_columns[0].value_type.nullable(),
                            aggregate_mut(plan).output_columns[0]
                                .value_type
                                .logical_type(),
                        )
                        .unwrap()
                }),
            ),
            (
                "nullability drift",
                Box::new(|plan| {
                    aggregate_mut(plan).output_columns[0].value_type = aggregate_mut(plan)
                        .output_columns[0]
                        .value_type
                        .with_nullable(true)
                        .unwrap()
                }),
            ),
            (
                "window boundary",
                Box::new(|plan| {
                    aggregate_child_mut(plan).children[0].kind =
                        PhysicalPlanKind::Window(PlanWindowNode {
                            window_exprs: Vec::new(),
                            output_columns: Vec::new(),
                        })
                }),
            ),
            (
                "hash join boundary",
                Box::new(|plan| {
                    aggregate_child_mut(plan).children[0] = unsupported_hash_join_node()
                }),
            ),
            (
                "cte producer boundary",
                Box::new(|plan| {
                    aggregate_child_mut(plan).children[0] =
                        cte_producer_node(leaf(1, "key", DataType::Int64, false))
                }),
            ),
            (
                "cte consumer boundary",
                Box::new(|plan| aggregate_child_mut(plan).children[0] = cte_consumer_node()),
            ),
            (
                "union distinct",
                Box::new(|plan| {
                    aggregate_child_mut(plan).children[0] = union_distinct_node(
                        leaf(1, "left", DataType::Int64, false),
                        leaf(1, "right", DataType::Int64, false),
                    )
                }),
            ),
            (
                "unreachable union source",
                Box::new(|plan| {
                    aggregate_child_mut(plan).children[0] =
                        union_all_node(leaf(1, "left", DataType::Int64, false), values_node())
                }),
            ),
        ];

        for (name, mutate) in cases {
            let mut plan = eligible_topn_plan(DataType::Int64, true, false);
            mutate(&mut plan);
            let mut next_filter_id = 7;

            place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

            assert!(aggregate_topn_builds(&plan).is_empty(), "{name}");
            assert!(source_probes(&plan).is_empty(), "{name}");
            assert_eq!(next_filter_id, 7, "{name}");
        }
    }

    #[test]
    fn rejects_global_aggregate_with_multiple_inputs_atomically() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, false);
        aggregate_child_mut(&mut plan).children.push(leaf(
            1,
            "second_input",
            DataType::Int64,
            false,
        ));
        let mut next_filter_id = 0;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

        assert!(aggregate_topn_builds(&plan).is_empty());
        assert!(source_probes(&plan).is_empty());
        assert_eq!(next_filter_id, 0);
    }

    #[test]
    fn leaves_plan_unannotated_when_budget_is_exhausted() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, false);
        let mut next_filter_id = 1;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1);

        assert!(aggregate_topn_builds(&plan).is_empty());
        assert!(source_probes(&plan).is_empty());
        assert_eq!(next_filter_id, 1);
    }

    #[test]
    fn values_source_does_not_create_a_scan_runtime_filter_consumer() {
        let mut plan = eligible_topn_plan(DataType::Int64, true, false);
        let aggregate = aggregate_child_mut(&mut plan);
        aggregate.children[0] = values_with_key();
        let mut next_filter_id = 0;

        place_aggregate_topn_runtime_filters(&mut plan, &mut next_filter_id, 1024);

        assert!(aggregate_topn_builds(&plan).is_empty());
        assert!(source_probes(&plan).is_empty());
        assert_eq!(next_filter_id, 0);
    }

    #[test]
    fn session_switches_disable_both_join_and_aggregate_topn_annotations() {
        for settings in [
            SessionOptimizerSettings {
                enable_global_runtime_filter: Some(false),
                ..SessionOptimizerSettings::default()
            },
            SessionOptimizerSettings {
                enable_global_runtime_filter: Some(true),
                disabled_rules: vec![RUNTIME_FILTER_RULE.to_string()],
                ..SessionOptimizerSettings::default()
            },
        ] {
            let mut plan = join_with_eligible_topn();
            place_runtime_filters(&mut plan, &settings);

            assert!(hash_join(&plan).build_runtime_filters.is_empty());
            assert!(aggregate_topn_builds(&plan.children[0]).is_empty());
            assert!(source_probes(&plan).is_empty());
        }
    }

    #[test]
    fn joins_allocate_before_aggregate_topn_in_one_query_local_id_space() {
        let mut plan = join_with_eligible_topn();
        let settings = SessionOptimizerSettings {
            enable_global_runtime_filter: Some(true),
            ..SessionOptimizerSettings::default()
        };

        place_runtime_filters(&mut plan, &settings);

        assert_eq!(hash_join(&plan).build_runtime_filters[0].filter_id, 0);
        assert_eq!(aggregate_topn_builds(&plan.children[0])[0].filter_id, 1);
        let ids = source_probes(&plan)
            .into_iter()
            .map(|probe| probe.filter_id)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(ids, std::collections::BTreeSet::from([0, 1]));
    }

    fn eligible_topn_plan(data_type: DataType, asc: bool, nulls_first: bool) -> PhysicalPlanNode {
        let key = output(1, "key", data_type.clone(), false);
        let source = leaf(1, "key", data_type.clone(), false);
        let aggregate = PhysicalPlanNode {
            kind: PhysicalPlanKind::HashAggregate(Box::new(PhysicalHashAggregateNode {
                mode: AggMode::Global,
                group_by: vec![column(1, "key", data_type.clone(), false)],
                aggregates: Vec::new(),
                is_merge: Vec::new(),
                output_layout: AggregateOutputLayout::new(vec![key.clone()], Vec::new()),
                output_columns: vec![key.clone()],
                topn_runtime_filter_builds: Vec::new(),
            })),
            children: vec![source],
            output_columns: vec![key.clone()],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        PhysicalPlanNode {
            kind: PhysicalPlanKind::TopN(PhysicalTopNNode {
                items: vec![sort_item(
                    column(1, "key", data_type, false),
                    asc,
                    nulls_first,
                )],
                limit: Some(10),
                offset: Some(0),
                phase: TopNPhase::Partial,
                is_split: false,
            }),
            children: vec![aggregate],
            output_columns: vec![key],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn join_with_eligible_topn() -> PhysicalPlanNode {
        let probe = eligible_topn_plan(DataType::Int64, true, false);
        let build = leaf(2, "build_key", DataType::Int64, false);
        let output_columns = probe
            .output_columns
            .iter()
            .chain(build.output_columns.iter())
            .cloned()
            .collect::<Vec<_>>();
        PhysicalPlanNode {
            kind: PhysicalPlanKind::HashJoin(Box::new(PhysicalHashJoinNode {
                join_type: JoinKind::Inner,
                build_side: crate::planner::physical::PhysicalHashJoinBuildSide::Right,
                distribution: JoinDistribution::Broadcast,
                execution_mode: Some(JoinExecutionMode::Broadcast),
                build_runtime_filters: Vec::new(),
                output_columns: output_columns.clone(),
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: column(1, "key", DataType::Int64, false),
                        right: column(2, "build_key", DataType::Int64, false),
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }],
                    residual: None,
                },
            })),
            children: vec![probe, build],
            output_columns,
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn aggregate_topn_builds(plan: &PhysicalPlanNode) -> &[AggregateTopNRuntimeFilterBuildIntent] {
        let PhysicalPlanKind::HashAggregate(aggregate) = &plan.children[0].kind else {
            panic!("expected aggregate")
        };
        &aggregate.topn_runtime_filter_builds
    }

    fn hash_join(plan: &PhysicalPlanNode) -> &PhysicalHashJoinNode {
        let PhysicalPlanKind::HashJoin(join) = &plan.kind else {
            panic!("expected hash join")
        };
        join
    }

    fn source_probes(
        plan: &PhysicalPlanNode,
    ) -> Vec<&crate::planner::physical::runtime_filter::RuntimeFilterProbeIntent> {
        fn collect<'a>(
            node: &'a PhysicalPlanNode,
            probes: &mut Vec<
                &'a crate::planner::physical::runtime_filter::RuntimeFilterProbeIntent,
            >,
        ) {
            probes.extend(node.probe_runtime_filters.iter());
            for child in &node.children {
                collect(child, probes);
            }
        }
        let mut probes = Vec::new();
        collect(plan, &mut probes);
        probes
    }

    fn topn_mut(plan: &mut PhysicalPlanNode) -> &mut PhysicalTopNNode {
        let PhysicalPlanKind::TopN(topn) = &mut plan.kind else {
            panic!("expected topn")
        };
        topn
    }

    fn aggregate_mut(plan: &mut PhysicalPlanNode) -> &mut PhysicalHashAggregateNode {
        let PhysicalPlanKind::HashAggregate(aggregate) = &mut plan.children[0].kind else {
            panic!("expected aggregate")
        };
        aggregate
    }

    fn aggregate_child_mut(plan: &mut PhysicalPlanNode) -> &mut PhysicalPlanNode {
        &mut plan.children[0]
    }

    fn column(id: u32, name: &str, data_type: DataType, nullable: bool) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId::new_for_test(id),
                qualifier: None,
                column: name.to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
        }
    }

    fn output(id: u32, name: &str, data_type: DataType, nullable: bool) -> OutputColumn {
        OutputColumn {
            column_id: ColumnId::new_for_test(id),
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),

            is_internal: false,
        }
    }

    fn sort_item(expr: TypedExpr, asc: bool, nulls_first: bool) -> SortItem {
        SortItem {
            expr,
            asc,
            nulls_first,
        }
    }

    fn leaf(id: u32, name: &str, data_type: DataType, nullable: bool) -> PhysicalPlanNode {
        let output = output(id, name, data_type, nullable);
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Scan(
                PlanScanNode {
                    database: "db".to_string(),
                    table: TableDef {
                        name: "t".to_string(),
                        columns: vec![ColumnDef {
                            name: name.to_string(),
                            data_type: output.value_type.data_type().clone(),
                            nullable,
                            write_default: None,
                            logical_type: None,
                        }],
                        iceberg_row_lineage_metadata_columns: Vec::new(),
                        source: crate::compiler::mv_rewrite::test_scan_source(
                            SqlScanKind::ConnectorRead,
                        ),
                    },
                    alias: None,
                    columns: vec![output.clone()],
                    predicates: Vec::new(),
                    required_columns: None,
                    mv_rewritten_from: None,
                }
                .into(),
            ),
            children: Vec::new(),
            output_columns: vec![output],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn values_node() -> PhysicalPlanNode {
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Values(PlanValuesNode {
                rows: Vec::new(),
                columns: Vec::new(),
            }),
            children: Vec::new(),
            output_columns: Vec::new(),
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn values_with_key() -> PhysicalPlanNode {
        let key = output(1, "key", DataType::Int64, false);
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Values(PlanValuesNode {
                rows: vec![vec![TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Int(1)),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                }]],
                columns: vec![key.clone()],
            }),
            children: Vec::new(),
            output_columns: vec![key],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn filter_node(child: PhysicalPlanNode) -> PhysicalPlanNode {
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Filter(PlanFilterNode {
                predicate: column(1, "key", DataType::Int64, false),
            }),
            output_columns: child.output_columns.clone(),
            children: vec![child],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn project_node(child: PhysicalPlanNode) -> PhysicalPlanNode {
        let key = child.output_columns[0].clone();
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Project(PlanProjectNode {
                items: vec![ProjectItem {
                    expr: column(
                        1,
                        &key.name,
                        key.value_type.data_type().clone(),
                        key.value_type.nullable(),
                    ),
                    output_name: key.name.clone(),
                    output_column_id: key.column_id,
                }],
                output_qualifier: None,
            }),
            output_columns: vec![key],
            children: vec![child],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn cast_project_node(child: PhysicalPlanNode) -> PhysicalPlanNode {
        let key = child.output_columns[0].clone();
        let expr = TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(column(
                    1,
                    &key.name,
                    key.value_type.data_type().clone(),
                    key.value_type.nullable(),
                )),
                target: DataType::Int32,
                decimal_overflow_policy: novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(
                DataType::Int32,
                key.value_type.nullable(),
            ),
        };
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Project(PlanProjectNode {
                items: vec![ProjectItem {
                    expr,
                    output_name: key.name.clone(),
                    output_column_id: key.column_id,
                }],
                output_qualifier: None,
            }),
            output_columns: vec![output(
                1,
                &key.name,
                DataType::Int32,
                key.value_type.nullable(),
            )],
            children: vec![child],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn wrap_aggregate_input_in_cast_project(plan: &mut PhysicalPlanNode) {
        let aggregate = aggregate_child_mut(plan);
        let child = aggregate.children.remove(0);
        aggregate.children.push(cast_project_node(child));
    }

    fn unsupported_hash_join_node() -> PhysicalPlanNode {
        let left = leaf(1, "key", DataType::Int64, false);
        let right = leaf(2, "other", DataType::Int64, false);
        let output_columns = left
            .output_columns
            .iter()
            .chain(right.output_columns.iter())
            .cloned()
            .collect::<Vec<_>>();
        PhysicalPlanNode {
            kind: PhysicalPlanKind::HashJoin(Box::new(PhysicalHashJoinNode {
                join_type: JoinKind::Inner,
                build_side: crate::planner::physical::PhysicalHashJoinBuildSide::Right,
                distribution: JoinDistribution::Broadcast,
                execution_mode: Some(JoinExecutionMode::Broadcast),
                build_runtime_filters: Vec::new(),
                output_columns: output_columns.clone(),
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![PhysicalHashJoinEqCondition {
                        facts: crate::optimizer::operator::HashJoinKeyFacts::new(true),
                        left: column(1, "key", DataType::Int64, false),
                        right: column(2, "other", DataType::Int64, false),
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }],
                    residual: None,
                },
            })),
            children: vec![left, right],
            output_columns,
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn cte_producer_node(child: PhysicalPlanNode) -> PhysicalPlanNode {
        PhysicalPlanNode {
            kind: PhysicalPlanKind::CTEProduce(PlanCTEProduceNode {
                cte_id: 1,
                output_columns: child.output_columns.clone(),
            }),
            children: vec![child.clone()],
            output_columns: child.output_columns,
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn cte_consumer_node() -> PhysicalPlanNode {
        let output_columns = vec![output(1, "key", DataType::Int64, false)];
        PhysicalPlanNode {
            kind: PhysicalPlanKind::CTEConsume(PlanCTEConsumeNode {
                cte_id: 1,
                alias: "cte".to_string(),
                output_columns: output_columns.clone(),
                producer_column_ids: vec![ColumnId::new_for_test(1)],
            }),
            children: Vec::new(),
            output_columns,
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn redistribute_node(child: PhysicalPlanNode) -> PhysicalPlanNode {
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Redistribute(RedistributeNode {
                mode: RedistributeMode::Hash {
                    cols: vec![ColumnId::new_for_test(1)],
                    source: HashSource::ShuffleAgg,
                },
                partition_exprs: Vec::new(),
                output_columns: child.output_columns.clone(),
            }),
            output_columns: child.output_columns.clone(),
            children: vec![child],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn union_all_node(left: PhysicalPlanNode, right: PhysicalPlanNode) -> PhysicalPlanNode {
        set_op_node(PlanSetOpKind::UnionAll, left, right)
    }

    fn union_all_with_distinct_column_ids(
        left: PhysicalPlanNode,
        right: PhysicalPlanNode,
        output_column: OutputColumn,
    ) -> PhysicalPlanNode {
        PhysicalPlanNode {
            kind: PhysicalPlanKind::SetOp(PhysicalSetOpNode {
                kind: PlanSetOpKind::UnionAll,
                output_columns: vec![output_column.clone()],
                child_output_columns: vec![
                    left.output_columns.clone(),
                    right.output_columns.clone(),
                ],
            }),
            children: vec![left, right],
            output_columns: vec![output_column],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }
    fn union_distinct_node(left: PhysicalPlanNode, right: PhysicalPlanNode) -> PhysicalPlanNode {
        set_op_node(PlanSetOpKind::UnionDistinct, left, right)
    }
    fn set_op_node(
        kind: PlanSetOpKind,
        left: PhysicalPlanNode,
        right: PhysicalPlanNode,
    ) -> PhysicalPlanNode {
        let output_columns = left.output_columns.clone();
        PhysicalPlanNode {
            kind: PhysicalPlanKind::SetOp(PhysicalSetOpNode {
                kind,
                output_columns: output_columns.clone(),
                child_output_columns: vec![
                    left.output_columns.clone(),
                    right.output_columns.clone(),
                ],
            }),
            children: vec![left, right],
            output_columns,
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    }

    fn replace_key_type(plan: &mut PhysicalPlanNode, data_type: DataType) {
        topn_mut(plan).items[0].expr.value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                data_type.clone(),
                topn_mut(plan).items[0].expr.value_type.nullable(),
                topn_mut(plan).items[0].expr.value_type.logical_type(),
            )
            .unwrap();
        let aggregate = aggregate_mut(plan);
        aggregate.group_by[0].value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                data_type.clone(),
                aggregate.group_by[0].value_type.nullable(),
                aggregate.group_by[0].value_type.logical_type(),
            )
            .unwrap();
        aggregate.output_columns[0].value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                data_type.clone(),
                aggregate.output_columns[0].value_type.nullable(),
                aggregate.output_columns[0].value_type.logical_type(),
            )
            .unwrap();
        aggregate.output_layout.group_key_columns[0].value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                data_type.clone(),
                aggregate.output_layout.group_key_columns[0]
                    .value_type
                    .nullable(),
                aggregate.output_layout.group_key_columns[0]
                    .value_type
                    .logical_type(),
            )
            .unwrap();
        plan.output_columns[0].value_type =
            novarocks_scalar_types::FunctionValueType::try_with_logical_type(
                data_type,
                plan.output_columns[0].value_type.nullable(),
                plan.output_columns[0].value_type.logical_type(),
            )
            .unwrap();
    }

    fn stats() -> PhysicalPlanStats {
        PhysicalPlanStats {
            output_row_count: 1.0,
            row_count_confidence: crate::planner::physical::PlannerConfidence::Exact,
            column_statistics: Default::default(),
            cost_estimate: None,
            broadcast_decision: None,
        }
    }
}
