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

use super::super::super::fixtures::{column, literal_int, stats, values};
use super::super::*;
use super::fixtures::{
    assert_runtime_filter_attachments_match_endpoints, attach_singleton_join_runtime_filter,
    column_ref, finish_for_test, finish_with_scan_for_test, hash_join, redistribute,
    singleton_scan, sort_item,
};
use crate::planner::physical::PhysicalTopNNode;
use novarocks_physical_plan::NodeKind;

#[test]
fn singleton_right_outer_runtime_filter_finishes_on_its_first_null_safe_key() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let mut nullable_left = left.clone();
    nullable_left.value_type = nullable_left.value_type.with_nullable(true).unwrap();
    let mut hash_join = hash_join(
        crate::common::JoinKind::RightOuter,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        singleton_scan(vec![left]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![nullable_left, right],
    );
    attach_singleton_join_runtime_filter(&mut hash_join, 7, true, true);

    let final_plan = finish_with_scan_for_test(&hash_join).expect("runtime filter must finish");
    let filter = final_plan
        .runtime_filters()
        .get(&RuntimeFilterId::new(8))
        .expect("runtime filter minted one past the placement's own number");
    assert!(matches!(
        filter.domain,
        RuntimeFilterDomain::Membership {
            null_semantics: RuntimeFilterNullSemantics::NullSafeEqual,
            ..
        }
    ));
    assert!(matches!(
        filter.producer.target,
        RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal: 0 }
    ));
    assert!(matches!(
        filter.consumers[0].target,
        RuntimeFilterConsumerTarget::ScanField
    ));
}

#[test]
fn runtime_filter_selected_equality_ordinal_must_exist() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let mut hash_join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![left, right],
    );
    attach_singleton_join_runtime_filter(&mut hash_join, 9, false, false);

    let PhysicalPlanKind::HashJoin(join) = &mut hash_join.kind else {
        unreachable!()
    };
    join.build_runtime_filters[0].expr_order = 1;
    assert!(matches!(
        finish_for_test(&hash_join),
        Err(ContractLoweringError::InvalidRuntimeFilter { id: 9, detail })
            if detail == "selected equality key 1 is absent"
    ));
}

#[test]
fn runtime_filter_rejects_a_conflicting_selected_probe_type() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let mut plan = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![left, right],
    );
    attach_singleton_join_runtime_filter(&mut plan, 9, false, true);
    let probe = &mut plan.children[0].probe_runtime_filters[0].probe_expr;
    probe.value_type = probe.value_type.with_nullable(true).unwrap();
    assert!(matches!(
        finish_for_test(&plan),
        Err(ContractLoweringError::InvalidRuntimeFilter { id: 9, detail })
            if detail == "selected probe type differs from the producer domain"
    ));
}

#[test]
fn runtime_filter_producer_without_probe_witness_fails_before_publication() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let mut hash_join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![left, right],
    );
    attach_singleton_join_runtime_filter(&mut hash_join, 9, false, false);

    assert!(matches!(
        finish_for_test(&hash_join),
        Err(ContractLoweringError::InvalidRuntimeFilter { id: 9, detail })
            if detail == "producer has no static consumer witness"
    ));
}

#[test]
fn a_filter_bound_to_a_node_other_than_a_scan_is_refused() {
    let probe_column = column(1, "probe", DataType::Int64, false);
    let build_column = column(2, "build", DataType::Int64, false);
    let rows = || values(vec![probe_column.clone()], vec![vec![literal_int(9)]]);
    for probe in [rows(), redistribute(rows(), RedistributeMode::Gather)] {
        let mut join = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            probe,
            values(vec![build_column.clone()], vec![vec![literal_int(9)]]),
            vec![probe_column.clone(), build_column.clone()],
        );
        attach_singleton_join_runtime_filter(&mut join, 91, false, true);
        assert!(matches!(
            finish_for_test(&join),
            Err(ContractLoweringError::InvalidRuntimeFilter { id: 91, detail })
                if detail == "consumer is not an exact scan source"
        ));
    }
}

#[test]
fn a_scan_behind_an_exchange_consumes_the_filter_once_in_its_own_fragment() {
    let probe_column = column(1, "probe", DataType::Int64, false);
    let build_column = column(2, "build", DataType::Int64, false);
    let mut scan = singleton_scan(vec![probe_column.clone()]);
    for _ in 0..2 {
        scan.probe_runtime_filters.push(
            crate::planner::physical::runtime_filter::RuntimeFilterProbeIntent {
                filter_id: 91,
                probe_expr: column_ref(&probe_column),
            },
        );
    }
    let mut join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        redistribute(scan, RedistributeMode::Gather),
        values(vec![build_column.clone()], vec![vec![literal_int(9)]]),
        vec![probe_column, build_column],
    );
    attach_singleton_join_runtime_filter(&mut join, 91, false, false);

    let plan = finish_with_scan_for_test(&join).unwrap();
    let filter = &plan.runtime_filters()[&RuntimeFilterId::new(92)];
    let [consumer] = filter.consumers.as_ref() else {
        panic!("one scan field consumes the filter once")
    };
    assert_ne!(
        consumer.endpoint.fragment,
        filter.producer.endpoint.fragment
    );
    let node = &plan.fragments()[&consumer.endpoint.fragment].nodes()[&consumer.endpoint.node];
    assert!(matches!(node.kind, NodeKind::Scan { .. }));
    assert_eq!(consumer.endpoint.values, node.output.columns);
    assert_runtime_filter_attachments_match_endpoints(&plan);
}

fn top_one(child: PhysicalPlanNode) -> PhysicalPlanNode {
    let key = child.output_columns[0].clone();
    PhysicalPlanNode {
        kind: PhysicalPlanKind::TopN(PhysicalTopNNode {
            allow_split: true,
            items: vec![sort_item(&key, true, false)],
            limit: Some(1),
            offset: None,
            phase: SqlTopNPhase::Final,
            is_split: false,
            with_ties: false,
        }),
        output_columns: child.output_columns.clone(),
        children: vec![child],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

#[test]
fn hash_probe_after_topn_creates_no_runtime_filter_channel() {
    for (has_residual, publish_keys) in [(false, true), (true, true), (false, false), (true, false)]
    {
        let left_key = column(1, "probe_key", DataType::Int64, false);
        let right_key = column(2, "build_key", DataType::Int64, false);
        let mut join = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            top_one(singleton_scan(vec![left_key.clone()])),
            values(vec![right_key.clone()], vec![vec![literal_int(2)]]),
            if publish_keys {
                vec![left_key.clone(), right_key.clone()]
            } else {
                vec![]
            },
        );
        if has_residual {
            let PhysicalPlanKind::HashJoin(hash) = &mut join.kind else {
                unreachable!();
            };
            let novarocks_physical_plan::HashJoinCondition::Ordinary { residual, .. } =
                &mut hash.condition
            else {
                unreachable!();
            };
            *residual = Some(crate::common::binary_operator::test_operator(
                crate::common::BinOp::Lt,
                column_ref(&left_key),
                column_ref(&right_key),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ));
        }
        crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled_test(
            &mut join,
            &crate::optimizer::options::SessionOptimizerSettings::default(),
        );

        let plan = finish_with_scan_for_test(&join).unwrap();
        assert!(plan.runtime_filters().is_empty());
        assert!(
            plan.fragments()
                .values()
                .all(|fragment| fragment.runtime_filters().is_empty())
        );
    }
}

#[test]
fn a_probe_with_a_blocked_and_a_scan_branch_keeps_only_the_scan_consumer() {
    let limited = column(1, "limited", DataType::Int64, false);
    let scanned = column(2, "scanned", DataType::Int64, false);
    let build = column(3, "build", DataType::Int64, false);
    let probe = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        top_one(values(
            vec![limited.clone()],
            vec![vec![literal_int(1)], vec![literal_int(2)]],
        )),
        singleton_scan(vec![scanned.clone()]),
        vec![limited.clone(), scanned.clone()],
    );
    let mut join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        probe,
        values(vec![build.clone()], vec![vec![literal_int(2)]]),
        vec![limited, scanned, build],
    );
    crate::planner::physical::runtime_filter_placement::place_runtime_filters_for_compiled_test(
        &mut join,
        &crate::optimizer::options::SessionOptimizerSettings::default(),
    );

    let plan = finish_with_scan_for_test(&join).unwrap();
    let mut filters = plan.runtime_filters().values();
    let filter = filters
        .next()
        .expect("the outer build filters the scan branch");
    assert!(filters.next().is_none(), "the inner probe has no scan");
    let [consumer] = filter.consumers.as_ref() else {
        panic!("only the scan branch consumes the filter")
    };
    assert!(matches!(
        consumer.target,
        RuntimeFilterConsumerTarget::ScanField
    ));
    let node = &plan.fragments()[&consumer.endpoint.fragment].nodes()[&consumer.endpoint.node];
    assert!(matches!(node.kind, NodeKind::Scan { .. }));
    assert_runtime_filter_attachments_match_endpoints(&plan);
}
