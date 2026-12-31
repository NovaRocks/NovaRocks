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

//! Ordered gathers must survive independent sender and receiver compilation.
use arrow::datatypes::{DataType, Field};
use novarocks_builtin_functions::testkit::installed_builtin_owner_catalogue;
use novarocks_local_program::{
    ExchangeInputOrder, LimitScope, LocalExchangeAction, LocalSortMode, ProgramNodeKind,
};
use novarocks_physical_plan::{
    LimitPhase, LocalExchange, NodeKind, SortMode, TopNPhase, TopNReduction,
};

#[test]
fn sql_produces_one_ordered_receiver_over_rows_of_complete_groups_or_raw_inputs() {
    for (sql, grouped, offset, ascending, nulls_first) in [
        (
            "SELECT k FROM fixture.source ORDER BY k DESC NULLS FIRST OFFSET 2 LIMIT 2",
            false,
            2,
            false,
            true,
        ),
        (
            "SELECT k FROM fixture.source ORDER BY k OFFSET 2 ROWS FETCH NEXT 2 ROWS ONLY",
            false,
            2,
            true,
            false,
        ),
        (
            "SELECT k, COUNT(*), MIN(k), MAX(k) FROM fixture.source GROUP BY k ORDER BY k LIMIT 2",
            true,
            0,
            true,
            false,
        ),
    ] {
        let source = novarocks_sql_testkit::try_sql_source_with_dop_in(
            crate::fixtures::product_functions(),
            sql,
            &[Field::new("k", DataType::Int64, false)],
            Default::default(),
            novarocks_sql_testkit::fixture_optimizer_settings(),
            4,
        )
        .unwrap();
        let plan = source.plan();
        let mut merges = plan
            .edges()
            .values()
            .filter(|edge| edge.merge_keys.is_some());
        let edge = merges.next().expect(sql);
        assert!(merges.next().is_none());
        let keys = edge.merge_keys.as_ref().unwrap();
        let sender = &plan.fragments()[&edge.source.fragment];
        let root = &sender.nodes()[&sender.root()];
        let n = offset + 2;
        // Every lane keeps its own candidates. One stream of them leaves.
        assert!(
            matches!(&root.kind, NodeKind::LocalExchange(LocalExchange::MergeLanes { limit: Some(limit), .. }) if limit.get() == n)
        );
        assert!(
            matches!(sender.nodes()[&root.inputs[0]].kind, NodeKind::TopN {phase:TopNPhase::Partial, reduction: TopNReduction::Rows, limit, offset:0,..} if limit == n)
        );
        assert_eq!(root.output_properties.ordering, keys.source);
        let receiver = &plan.fragments()[&edge.destination.fragment];
        let input = &receiver.nodes()[&edge.destination.node];
        assert_eq!(input.output_properties.ordering, keys.destination);
        assert!(receiver.nodes().values().any(|node| node.inputs.as_ref()==[input.id] && matches!(node.kind,
            NodeKind::Limit {phase: LimitPhase::OrderedFinal, limit:Some(2),offset:m} if m == offset)));
        let programs =
            crate::programs::programs_at_dop(&source, &installed_builtin_owner_catalogue(), 4);
        let mut counts = (0, 0, 0);
        for program in programs.values() {
            let nodes = program.graph().nodes();
            for node in nodes {
                match node.kind() {
                    ProgramNodeKind::GroupedTopN { limit, .. } => {
                        counts.0 += 1;
                        assert_eq!(*limit, 2);
                    }
                    ProgramNodeKind::Sort {
                        input,
                        mode:
                            LocalSortMode::RowsTopN {
                                limit,
                                offset,
                                with_ties: false,
                                per_lane: true,
                            },
                        ..
                    } => {
                        counts.1 += 1;
                        assert_eq!((*limit, *offset), (n as usize, 0));
                        if grouped {
                            assert!(matches!(
                                nodes[input.index()].kind(),
                                ProgramNodeKind::Aggregate {
                                    need_finalize: true,
                                    ..
                                }
                            ));
                        }
                    }
                    ProgramNodeKind::Limit {
                        input,
                        scope: LimitScope::OrderedFinal,
                        limit,
                        offset: m,
                    } => {
                        counts.2 += 1;
                        assert_eq!((*limit, *m), (Some(2), offset as usize));
                        let inbound = &program.exchange_inputs()[input];
                        assert_eq!(inbound.edge, edge.id.get());
                        assert_eq!(inbound.order, ExchangeInputOrder::MergeSorted);
                        let source = &nodes[input.index()];
                        let [key] = source.stream().ordering.as_slice() else {
                            panic!("one original SQL key")
                        };
                        assert_eq!((key.ascending, key.nulls_first), (ascending, nulls_first));
                        assert!(source.output_layout().slot_position(key.slot).is_some());
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(counts, (i32::from(grouped), 1, 1), "{sql}");
    }
}

#[test]
fn a_complete_order_sorts_each_lane_and_merges_once_per_task_and_once_overall() {
    let source = novarocks_sql_testkit::try_sql_source_with_dop_in(
        crate::fixtures::product_functions(),
        "SELECT k FROM fixture.source ORDER BY k DESC NULLS FIRST",
        &[Field::new("k", DataType::Int64, false)],
        Default::default(),
        novarocks_sql_testkit::fixture_optimizer_settings(),
        4,
    )
    .unwrap();
    let plan = source.plan();
    let edge = plan
        .edges()
        .values()
        .find(|edge| edge.merge_keys.is_some())
        .expect("a merged exchange");
    let sender = &plan.fragments()[&edge.source.fragment];
    let root = &sender.nodes()[&sender.root()];
    assert!(matches!(
        &root.kind,
        NodeKind::LocalExchange(LocalExchange::MergeLanes { limit: None, .. })
    ));
    assert!(matches!(
        &sender.nodes()[&root.inputs[0]].kind,
        NodeKind::Sort {
            mode: SortMode::Lanes,
            ..
        }
    ));
    let programs =
        crate::programs::programs_at_dop(&source, &installed_builtin_owner_catalogue(), 4);
    let program = programs
        .values()
        .find(|program| {
            program
                .graph()
                .nodes()
                .iter()
                .any(|node| matches!(node.kind(), ProgramNodeKind::Sort { .. }))
        })
        .unwrap();
    let nodes = program.graph().nodes();
    let (input, keys) = nodes
        .iter()
        .find_map(|node| match node.kind() {
            ProgramNodeKind::LocalExchange {
                input,
                action: LocalExchangeAction::MergeLanes { keys, limit: None },
            } => Some((input, keys)),
            _ => None,
        })
        .expect("one local merge");
    let [key] = keys.as_slice() else {
        panic!("one original SQL key")
    };
    assert!(!key.ascending && key.nulls_first);
    let sort = &nodes[input.index()];
    assert!(matches!(
        sort.kind(),
        ProgramNodeKind::Sort {
            mode: LocalSortMode::Lanes,
            ..
        }
    ));
    assert!(sort.output_layout().slot_position(key.slot).is_some());
    let receivers = programs
        .values()
        .flat_map(|program| program.exchange_inputs().values())
        .filter(|input| input.order == ExchangeInputOrder::MergeSorted);
    assert_eq!(receivers.count(), 1);
}
