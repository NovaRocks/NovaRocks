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

use super::super::super::fixtures::{column, dop, literal_int, stats, values, version};
use super::super::*;
use super::fixtures::{column_ref, finish_for_test, redistribute, sort_item};
use crate::planner::payload::{PlanLimitNode, PlanSortNode};
use crate::planner::physical::PhysicalTopNNode;
use novarocks_physical_plan::NodeKind;

fn limit_plan(child: PhysicalPlanNode, limit: Option<i64>, offset: i64) -> PhysicalPlanNode {
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Limit(PlanLimitNode {
            requires_order: false,
            limit,
            offset: Some(offset),
            with_ties: false,
        }),
        output_columns: child.output_columns.clone(),
        children: vec![child],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

fn distributed_limit_input() -> PhysicalPlanNode {
    let input = column(1, "number", DataType::Int64, false);
    redistribute(
        values(vec![input.clone()], vec![vec![literal_int(7)]]),
        RedistributeMode::Hash {
            cols: vec![input.column_id],
            source: crate::planner::physical::HashSource::ShuffleJoin,
        },
    )
}

#[test]
fn limit_splits_on_explicit_and_inserted_gathers() {
    use novarocks_physical_plan::{DeliveryRequirement, FragmentOutputPort, OutputRole};

    for explicit_gather in [false, true] {
        let input = distributed_limit_input();
        let child = if explicit_gather {
            redistribute(input, RedistributeMode::Gather)
        } else {
            input
        };
        for offset in [0, 5] {
            let compiled = finish_for_test(&limit_plan(child.clone(), Some(10), offset)).unwrap();
            let gathers = compiled
                .edges()
                .values()
                .filter(|edge| edge.partitioning.destination == Distribution::Singleton)
                .collect::<Vec<_>>();
            let [gather] = gathers.as_slice() else {
                panic!("one gather per limit, explicit={explicit_gather}");
            };
            assert_eq!(gather.kind, EdgeKind::Stream);
            assert_eq!(gather.role, OutputRole::Relational);
            assert_eq!(gather.delivery, DeliveryRequirement::DemandDriven);
            assert_eq!(gather.source.port, FragmentOutputPort::Root);
            let sender = &compiled.fragments()[&gather.source.fragment];
            let partial = &sender.nodes()[&sender.root()];
            let receiver = &compiled.fragments()[&gather.destination.fragment];
            let final_limit = &receiver.nodes()[&receiver.root()];
            assert_eq!(sender.sink(), &FragmentSink::Stream { edge: gather.id });
            assert_eq!(gather.source.projection, partial.output.columns);
            assert_eq!(
                partial.output.columns,
                sender.nodes()[&partial.inputs[0]].output.columns
            );
            assert_eq!(final_limit.inputs.as_ref(), &[gather.destination.node]);
            let source = &receiver.nodes()[&gather.destination.node];
            assert!(
                matches!(source.kind, NodeKind::ExchangeSource { edge, .. } if edge == gather.id)
            );
            assert_eq!(source.output.columns, final_limit.output.columns);
            let NodeKind::Limit {
                limit: Some(bound),
                offset: 0,
                phase: LimitPhase::Partial { sequence },
            } = partial.kind
            else {
                panic!("a partial limit owns the sender root");
            };
            assert_eq!(bound, 10 + u64::try_from(offset).unwrap());
            assert_eq!(
                final_limit.kind,
                NodeKind::Limit {
                    limit: Some(10),
                    offset: offset as u64,
                    phase: LimitPhase::Final { sequence },
                }
            );
            let control = crate::compiler::SqlCompileControl::unbounded();
            let lines = crate::explain::completed_tree::render_completed_plan_tree(
                &compiled,
                crate::explain::ExplainLevel::Normal,
                &control,
            )
            .unwrap();
            let text = lines.join(
                "
",
            );
            assert!(text.contains(&format!("LOCAL LIMIT (limit={bound})")));
            assert!(text.contains("GATHER"));
            if offset == 5 {
                assert!(text.contains("LIMIT (limit=10, offset=5)"));
            }
            let text = crate::explain::completed::render_completed_plan(
                &compiled,
                &[],
                crate::explain::ExplainLevel::Contract,
                None,
                crate::explain::completed::ExplainRenderBudget::default(),
                &control,
            )
            .unwrap()
            .join(
                "
",
            );
            assert!(text.contains(&format!("LOCAL LIMIT (limit={bound})")));
            assert!(text.contains(&format!("limit=10, offset={offset}")));
        }
    }
}

#[test]
fn nested_limits_pair_only_with_their_own_gather() {
    let inner = limit_plan(
        redistribute(distributed_limit_input(), RedistributeMode::Gather),
        Some(20),
        3,
    );
    let outer = limit_plan(redistribute(inner, RedistributeMode::Gather), Some(10), 5);
    let compiled = finish_for_test(&outer).unwrap();
    let pairs = compiled
        .edges()
        .values()
        .filter(|edge| edge.partitioning.destination == Distribution::Singleton)
        .map(|edge| {
            let source = &compiled.fragments()[&edge.source.fragment];
            let NodeKind::Limit {
                limit: Some(bound),
                phase: LimitPhase::Partial { sequence },
                ..
            } = source.nodes()[&source.root()].kind
            else {
                panic!("each gather sends from its own partial limit");
            };
            let destination = &compiled.fragments()[&edge.destination.fragment];
            let final_node = destination
                .nodes()
                .values()
                .find(|node| node.inputs.as_ref() == [edge.destination.node])
                .unwrap();
            let NodeKind::Limit {
                limit: Some(limit),
                offset,
                phase:
                    LimitPhase::Final {
                        sequence: final_sequence,
                    },
            } = final_node.kind
            else {
                panic!("each gather feeds its own final limit directly");
            };
            assert_eq!(sequence, final_sequence);
            assert_eq!(bound, limit + offset);
            (bound, sequence)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(pairs.len(), 2);
    assert_ne!(pairs[&15], pairs[&23]);
}

#[test]
fn single_limits_keep_zero_and_offset_only_counts() {
    let input = column(1, "number", DataType::Int64, false);
    let singleton = values(vec![input], vec![vec![literal_int(7)]]);
    for (child, limit, offset, has_gather) in [
        (singleton, Some(10), 5, false),
        (distributed_limit_input(), None, 7, true),
        (distributed_limit_input(), Some(0), 0, true),
        (
            redistribute(distributed_limit_input(), RedistributeMode::Gather),
            Some(0),
            7,
            true,
        ),
    ] {
        let compiled = finish_for_test(&limit_plan(child, limit, offset)).unwrap();
        let limits = compiled
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values())
            .filter_map(|node| match node.kind {
                NodeKind::Limit {
                    limit,
                    offset,
                    phase,
                } => Some((limit, offset, phase)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            limits,
            [(
                limit.map(|limit| limit as u64),
                offset as u64,
                LimitPhase::Single
            )]
        );
        assert_eq!(
            compiled
                .edges()
                .values()
                .any(|edge| { edge.partitioning.destination == Distribution::Singleton }),
            has_gather,
        );
    }
}

#[test]
fn limit_gather_preserves_replica_rejection_and_skips_split_on_overflow() {
    let installation = installation![Identity];

    let input = column(1, "number", DataType::Int64, false);
    let replicate = values(vec![input], vec![vec![literal_int(7)]]);
    let replicate = redistribute(replicate, RedistributeMode::Broadcast);
    assert!(matches!(
        finish_for_test(&limit_plan(replicate, Some(1), 0)),
        Err(ContractLoweringError::PropertyRequirementUnsatisfied {
            node: "Redistribute",
            detail: "exchange source is not single-copy",
        })
    ));

    // Planner IR uses i64 counts. Isolate the u64 contract boundary at
    // the same placement function used by both production Gather paths.
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut visitor = ContractLoweringVisitor::new(
        version(),
        dop(),
        None,
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap();
    let input = distributed_limit_input();
    let child = visitor.lower_node(&input).unwrap();
    let source_fragment = child.fragment;
    let source_node = child.node;
    visitor.current_fragment = visitor.allocate_fragment().unwrap();
    let (_, phase) = visitor
        .append_limit_gather(child, &input.output_columns, Some(u64::MAX), 1, false)
        .unwrap();
    assert_eq!(phase, LimitPhase::Single);
    assert_eq!(visitor.completions[&source_fragment].0, source_node);
}

#[test]
fn fused_cte_gather_keeps_the_shared_producer_before_its_single_limit() {
    use crate::planner::payload::{PlanCTEAnchorNode, PlanCTEConsumeNode, PlanCTEProduceNode};

    let cte_id = 1;
    let input = column(1, "source_number", DataType::Int64, false);
    let output = column(2, "number", DataType::Int64, false);
    let producer = PhysicalPlanNode {
        kind: PhysicalPlanKind::CTEProduce(PlanCTEProduceNode {
            cte_id,
            output_columns: vec![input.clone()],
        }),
        output_columns: vec![input.clone()],
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let consumer = PhysicalPlanNode {
        kind: PhysicalPlanKind::CTEConsume(PlanCTEConsumeNode {
            cte_id,
            alias: "shared".into(),
            output_columns: vec![output.clone()],
            producer_column_ids: vec![input.column_id],
        }),
        output_columns: vec![output.clone()],
        children: vec![],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::CTEAnchor(PlanCTEAnchorNode { cte_id }),
        output_columns: vec![output],
        children: vec![
            producer,
            limit_plan(
                redistribute(consumer, RedistributeMode::Gather),
                Some(10),
                5,
            ),
        ],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let compiled = finish_for_test(&plan).unwrap();
    let edges = compiled.edges().values().collect::<Vec<_>>();
    let [edge] = edges.as_slice() else {
        panic!("the Gather must fuse into the CTE consumer");
    };
    assert!(edge.kind.cte_delivery_mode().is_some());
    let producer = &compiled.fragments()[&edge.source.fragment];
    assert!(matches!(
        producer.nodes()[&producer.root()].kind,
        NodeKind::Values { .. }
    ));
    let receiver = &compiled.fragments()[&edge.destination.fragment];
    let root = &receiver.nodes()[&receiver.root()];
    assert_eq!(root.inputs.as_ref(), &[edge.destination.node]);
    assert_eq!(
        root.kind,
        NodeKind::Limit {
            limit: Some(10),
            offset: 5,
            phase: LimitPhase::Single
        }
    );
}

#[test]
fn lowers_global_sort_and_limit_with_exact_order_and_row_counts() {
    let input = column(1, "number", DataType::Int64, false);
    let sort = PhysicalPlanNode {
        kind: PhysicalPlanKind::Sort(PlanSortNode {
            for_window: false,
            items: vec![sort_item(&input, false, true)],
            analytic_partition_by: Vec::new(),
            output_columns: vec![input.clone()],
            offset: None,
            partition_limit: None,
            topn_type: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let limit = PhysicalPlanNode {
        kind: PhysicalPlanKind::Limit(PlanLimitNode {
            requires_order: false,
            limit: Some(5),
            offset: Some(2),
            with_ties: false,
        }),
        children: vec![sort],
        output_columns: vec![input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&limit).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    assert!(matches!(
        root.kind,
        NodeKind::Limit {
            limit: Some(5),
            offset: 2,
            phase: LimitPhase::Single,
        }
    ));
    let sort = fragment.nodes().get(&root.inputs[0]).unwrap();
    let NodeKind::Sort { order_by, mode } = &sort.kind else {
        panic!("expected Sort below Limit");
    };
    assert_eq!(mode, &SortMode::Global);
    assert_eq!(order_by[0].direction, SortDirection::Descending);
    assert_eq!(order_by[0].null_ordering, NullOrdering::First);
    assert_eq!(
        sort.output_properties.ordering[0].value,
        sort.output.columns[0]
    );
}

#[test]
fn lowers_unsplit_final_topn_as_a_single_exact_phase() {
    let input = column(1, "number", DataType::Int64, false);
    let topn = PhysicalPlanNode {
        kind: PhysicalPlanKind::TopN(PhysicalTopNNode {
            items: vec![sort_item(&input, true, false)],
            limit: Some(10),
            offset: Some(3),
            phase: SqlTopNPhase::Final,
            is_split: false,
            with_ties: false,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&topn).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    assert!(matches!(
        root.kind,
        NodeKind::TopN {
            limit: 10,
            offset: 3,
            phase: ContractTopNPhase::Single,
            ..
        }
    ));
}

#[test]
fn split_topn_uses_partial_and_final_stages_across_a_gather_edge() {
    let input = column(1, "number", DataType::Int64, false);
    // The planner splits a TopN into two nodes of its own, the way
    // `SplitTopN` does: a partial that prunes and a final above it.
    let partial = PhysicalPlanNode {
        kind: PhysicalPlanKind::TopN(PhysicalTopNNode {
            items: vec![sort_item(&input, true, false)],
            limit: Some(10),
            offset: Some(0),
            phase: SqlTopNPhase::Partial,
            is_split: false,
            with_ties: false,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let split = PhysicalPlanNode {
        kind: PhysicalPlanKind::TopN(PhysicalTopNNode {
            items: vec![sort_item(&input, true, false)],
            limit: Some(10),
            offset: None,
            phase: SqlTopNPhase::Final,
            is_split: true,
            with_ties: false,
        }),
        children: vec![partial],
        output_columns: vec![input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&split).unwrap();
    assert_eq!(final_plan.fragments().len(), 2);
    assert_eq!(final_plan.edges().len(), 1);
    let edge = final_plan.edges().values().next().unwrap();
    assert_eq!(edge.partitioning.destination, Distribution::Singleton);
    let source = final_plan.fragments().get(&edge.source.fragment).unwrap();
    let destination = final_plan
        .fragments()
        .get(&edge.destination.fragment)
        .unwrap();
    let NodeKind::TopN {
        limit: 10,
        offset: 0,
        phase: ContractTopNPhase::Partial,
        ..
    } = source.nodes().get(&source.root()).unwrap().kind
    else {
        panic!("expected partial TopN at source fragment root");
    };
    let NodeKind::TopN {
        limit: 10,
        offset: 0,
        phase: ContractTopNPhase::Final,
        ..
    } = destination.nodes().get(&destination.root()).unwrap().kind
    else {
        panic!("expected final TopN at destination fragment root");
    };
}

#[test]
fn partition_sort_fails_without_exact_ordering_facts() {
    let installation = installation![Identity];

    let input = column(1, "number", DataType::Int64, false);

    let mut partition_sort = PhysicalPlanNode {
        kind: PhysicalPlanKind::Sort(PlanSortNode {
            for_window: false,
            items: vec![sort_item(&input, true, false)],
            analytic_partition_by: vec![column_ref(&input)],
            output_columns: vec![input.clone()],
            offset: None,
            partition_limit: None,
            topn_type: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    // A complete partition prefix may use either NULL placement. Removing
    // the physical key would leave the partition without an ordering.
    let valid = finish_for_test(&partition_sort).unwrap();
    let sort = valid
        .fragments()
        .values()
        .flat_map(|f| f.nodes().values())
        .find(|node| matches!(node.kind, NodeKind::Sort { .. }))
        .unwrap();
    assert_eq!(
        sort.output_properties.ordering[0].null_ordering,
        novarocks_physical_plan::NullOrdering::Last
    );
    let PhysicalPlanKind::Sort(sort) = &mut partition_sort.kind else {
        unreachable!()
    };
    sort.items.clear();
    assert!(matches!(
        lower_final_physical_plan(
            &partition_sort,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .err()
        .expect("partition sort must fail"),
        ContractLoweringError::UnsupportedSortMode { .. }
    ));
}
