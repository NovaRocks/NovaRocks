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
    column_ref, finish_for_test, hash_join, redistribute, sort_item,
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
        values(vec![left], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![nullable_left, right],
    );
    attach_singleton_join_runtime_filter(&mut hash_join, 7, true, true);

    let final_plan = finish_for_test(&hash_join).expect("runtime filter must finish");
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
        RuntimeFilterConsumerTarget::JoinProbeKey
    ));
    assert_eq!(
        filter.consumers[0].activation,
        RuntimeFilterConsumerActivation::BlockingSnapshot
    );
}

#[test]
fn runtime_filter_wait_cycle_downgrades_only_the_cyclic_consumer() {
    for ordered in [false, true] {
        let left = column(1, "left_key", DataType::Int64, false);
        let nested_build = column(2, "nested_build", DataType::Int64, false);
        let outer_probe = column(3, "outer_probe", DataType::Int64, false);
        let probe = values(vec![left.clone()], vec![vec![literal_int(1)]]);
        let probe = if ordered {
            let distributed = redistribute(
                probe,
                RedistributeMode::Hash {
                    cols: vec![left.column_id],
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            );
            super::ordering::topn_request(distributed, 5, 1, false)
        } else {
            probe
        };
        let inner = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            probe,
            values(vec![nested_build.clone()], vec![vec![literal_int(2)]]),
            vec![left.clone(), nested_build.clone()],
        );
        let outer = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Left,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            inner,
            values(vec![outer_probe.clone()], vec![vec![literal_int(3)]]),
            vec![left, nested_build, outer_probe],
        );
        let plan = finish_for_test(&outer).expect("nested singleton joins must finish");
        let fragment_id = plan.result_port().unwrap().fragment;
        let fragment = plan.fragments().get(&fragment_id).unwrap();
        assert_eq!(
            plan.edges().values().any(|edge| edge.merge_keys.is_some()),
            ordered
        );
        let outer_node = fragment.nodes().get(&fragment.root()).unwrap();
        let inner_node = fragment.nodes().get(&outer_node.inputs[0]).unwrap();
        let filter_id = RuntimeFilterId::new(44);
        let mut filters = vec![RuntimeFilter {
            id: filter_id,
            domain: RuntimeFilterDomain::Membership {
                ty: novarocks_physical_plan::ValueType::new(DataType::Int64, false),
                null_semantics: RuntimeFilterNullSemantics::NeverMatches,
            },
            producer: RuntimeFilterProducer {
                endpoint: RuntimeFilterEndpoint {
                    fragment: fragment_id,
                    node: outer_node.id,
                    values: Box::from([inner_node.output.columns[0]]),
                },
                apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                    input_ordinal: 0,
                },
                target: RuntimeFilterProducerTarget::JoinBuildKey { key_ordinal: 0 },
            },
            consumers: Box::from([RuntimeFilterConsumer {
                endpoint: RuntimeFilterEndpoint {
                    fragment: fragment_id,
                    node: inner_node.id,
                    values: Box::from([inner_node.output.columns[0]]),
                },
                apply_point: novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput {
                    input_ordinal: 0,
                },
                capabilities: Box::default(),
                activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
                target: RuntimeFilterConsumerTarget::JoinProbeKey,
            }]),
            policy: RuntimeFilterPolicy {
                max_contribution_bytes: 1024,
                max_artifact_bytes: 4096,
            },
        }];

        resolve_runtime_filter_activations(&mut filters, plan.fragments(), plan.edges()).unwrap();

        assert_eq!(
            filters[0].consumers[0].activation,
            RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
                late_apply: novarocks_physical_plan::LateApplyGranularity::Batch,
            }
        );
    }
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
fn runtime_filter_non_scan_occurrence_does_not_attach_an_unbound_fragment() {
    let probe_column = column(1, "probe", DataType::Int64, false);
    let build_column = column(2, "build", DataType::Int64, false);
    let mut probe = redistribute(
        values(vec![probe_column.clone()], vec![vec![literal_int(9)]]),
        RedistributeMode::Gather,
    );
    probe.children[0].probe_runtime_filters.push(
        crate::planner::physical::runtime_filter::RuntimeFilterProbeIntent {
            filter_id: 91,
            probe_expr: column_ref(&probe_column),
        },
    );
    let mut join = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        probe,
        values(vec![build_column.clone()], vec![vec![literal_int(9)]]),
        vec![probe_column, build_column],
    );
    attach_singleton_join_runtime_filter(&mut join, 91, false, true);
    let plan = finish_for_test(&join).expect("legacy occurrences must not invent endpoints");
    let filter = &plan.runtime_filters()[&RuntimeFilterId::new(92)];
    assert_eq!(filter.consumers.len(), 1);
    assert!(matches!(
        filter.consumers[0].target,
        RuntimeFilterConsumerTarget::JoinProbeKey
    ));
    assert_runtime_filter_attachments_match_endpoints(&plan);
    assert!(
        plan.fragments()
            .values()
            .any(|fragment| fragment.runtime_filters().is_empty())
    );
}

#[test]
fn hash_probe_after_topn_freezes_at_the_producing_join_input() {
    for (has_residual, publish_keys) in [(false, true), (true, true), (false, false), (true, false)]
    {
        let left_key = column(1, "probe_key", DataType::Int64, false);
        let right_key = column(2, "build_key", DataType::Int64, false);
        let probe = PhysicalPlanNode {
            kind: PhysicalPlanKind::TopN(PhysicalTopNNode {
                allow_split: true,
                items: vec![sort_item(&left_key, true, false)],
                limit: Some(1),
                offset: None,
                phase: SqlTopNPhase::Final,
                is_split: false,
                with_ties: false,
            }),
            children: vec![values(
                vec![left_key.clone()],
                vec![vec![literal_int(1)], vec![literal_int(2)]],
            )],
            output_columns: vec![left_key.clone()],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        };
        let mut join = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Singleton,
            Some(JoinExecutionMode::Singleton),
            probe,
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
        assert_eq!(join.probe_runtime_filters.len(), 1);
        assert!(join.children[0].probe_runtime_filters.is_empty());
        assert!(
            join.children[0].children[0]
                .probe_runtime_filters
                .is_empty()
        );

        let plan = finish_for_test(&join).expect("an exact join-probe runtime-filter package");
        let mut filters = plan.runtime_filters().values();
        let filter = filters.next().expect("the build admits a runtime filter");
        assert!(filters.next().is_none());
        let [consumer] = filter.consumers.as_ref() else {
            panic!("only the producing join may filter the probe");
        };
        let producer = &filter.producer;
        assert_eq!(consumer.endpoint.fragment, producer.endpoint.fragment);
        assert_eq!(consumer.endpoint.node, producer.endpoint.node);
        assert_eq!(
            consumer.apply_point,
            novarocks_physical_plan::RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 }
        );
        assert!(matches!(
            consumer.target,
            RuntimeFilterConsumerTarget::JoinProbeKey
        ));
        let fragment = &plan.fragments()[&consumer.endpoint.fragment];
        let join = &fragment.nodes()[&consumer.endpoint.node];
        let probe = &fragment.nodes()[&join.inputs[0]];
        assert!(matches!(probe.kind, NodeKind::Limit { .. }));
        assert_runtime_filter_attachments_match_endpoints(&plan);
    }
}

#[test]
fn runtime_filter_placement_preserves_mixed_scan_and_join_consumers() {
    let build = PendingRuntimeFilterBuild::Join {
        fragment: FragmentId::new(10),
        node: NodeId::new(2),
        key_ordinal: 0,
        build_side: ContractJoinSide::Right,
        build_value: ValueId::new(1),
        probe_column: crate::column_id::ColumnId::new_for_test(7),
        probe_value: ValueId::new(2),
        null_semantics: RuntimeFilterNullSemantics::NeverMatches,
    };
    let scan = PendingRuntimeFilterProbe {
        fragment: FragmentId::new(11),
        node: NodeId::new(3),
        value: ValueId::new(4),
        scan_source: true,
    };
    let occurrence = PendingRuntimeFilterProbe {
        fragment: FragmentId::new(12),
        node: NodeId::new(5),
        value: ValueId::new(6),
        scan_source: false,
    };
    let placement = runtime_filter_placement(9, &build, &[scan, scan, occurrence]).unwrap();
    assert_eq!(placement.producer_fragment, FragmentId::new(10));
    assert!(matches!(placement.consumers.as_slice(), [
        PendingRuntimeFilterConsumerPlacement::Scan(probe),
        PendingRuntimeFilterConsumerPlacement::JoinProbe,
    ] if (probe.fragment, probe.node, probe.value) == (scan.fragment, scan.node, scan.value)));
    let scan_only = runtime_filter_placement(9, &build, &[scan]).unwrap();
    assert!(matches!(
        scan_only.consumers.as_slice(),
        [PendingRuntimeFilterConsumerPlacement::Scan(_)]
    ));
}
