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
use super::fixtures::{
    column_ref, finish_for_test, literal_bool, literal_float, literal_int32, redistribute,
    scalar_call, sort_item,
};
use crate::analysis::ProjectItem;
use crate::planner::payload::{PlanFilterNode, PlanProjectNode, PlanSortNode};
use novarocks_physical_plan::{NodeKind, ValueOrigin};

#[test]
fn gather_edge_preserves_repeated_occurrences_and_import_identity() {
    let input = column(1, "number", DataType::Int64, false);
    let repeated = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "left".into(),
                    output_column_id: input.column_id,
                },
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "right".into(),
                    output_column_id: input.column_id,
                },
            ],
            output_qualifier: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone(), input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let gather = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode: RedistributeMode::Gather,
            partition_exprs: Vec::new(),
            output_columns: vec![input.clone(), input.clone()],
        }),
        children: vec![repeated],
        output_columns: vec![input.clone(), input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&gather).unwrap();
    let edge = final_plan.edges().values().next().unwrap();
    assert_eq!(edge.source.projection[0], edge.source.projection[1]);
    assert_eq!(
        edge.destination.receive_mapping[0].1,
        edge.destination.receive_mapping[1].1
    );
    let result = final_plan.result_port().unwrap();
    assert_eq!(result.fields[0].name.as_ref(), "number");
    assert_eq!(result.fields[1].name.as_ref(), "number");
    assert_eq!(result.fields[0].alias.as_deref(), Some("left"));
    assert_eq!(result.fields[1].alias.as_deref(), Some("right"));
    assert_eq!(result.fields[0].value, result.fields[1].value);
}

#[test]
fn hash_edge_carries_one_exact_plan_local_partition_scheme() {
    let input = column(1, "number", DataType::Int64, false);
    let hash = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode: RedistributeMode::Hash {
                cols: vec![input.column_id],
                source: crate::planner::physical::HashSource::ShuffleJoin,
            },
            partition_exprs: vec![column_ref(&input)],
            output_columns: vec![input.clone()],
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&hash).unwrap();
    let edge = final_plan.edges().values().next().unwrap();
    let Distribution::Hash {
        keys: source_keys,
        scheme: source_scheme,
    } = &edge.partitioning.source
    else {
        panic!("expected hash source partitioning");
    };
    let Distribution::Hash {
        keys: destination_keys,
        scheme: destination_scheme,
    } = &edge.partitioning.destination
    else {
        panic!("expected hash destination partitioning");
    };
    assert_eq!(source_scheme, destination_scheme);
    assert_eq!(source_scheme.count.admissible.min, dop().min);
    assert_eq!(source_scheme.count.admissible.max, dop().max);
    assert_eq!(source_keys[0], edge.destination.receive_mapping[0].0);
    assert_eq!(destination_keys[0], edge.destination.receive_mapping[0].1);
}

#[test]
fn broadcast_project_and_filter_require_replica_deterministic_expressions() {
    let installation = installation![Numeric, Value];

    let input = column(1, "number", DataType::Int32, false);
    let broadcast = || {
        redistribute(
            values(vec![input.clone()], vec![vec![literal_int32(7)]]),
            RedistributeMode::Broadcast,
        )
    };
    let project = |volatile| {
        // Both expressions come from real registered owners. No fabricated
        // identity or hand-edited volatility is accepted by the lowerer.
        let expression = if volatile {
            scalar_call("rand", vec![])
        } else {
            scalar_call("abs", vec![column_ref(&input)])
        };
        let mut output = column(
            2,
            "computed",
            expression.value_type.data_type().clone(),
            expression.value_type.nullable(),
        );
        output.value_type = expression.value_type.clone();
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Project(PlanProjectNode {
                items: vec![ProjectItem {
                    expr: expression,
                    output_name: output.name.clone(),
                    output_column_id: output.column_id,
                }],
                output_qualifier: None,
            }),
            children: vec![broadcast()],
            output_columns: vec![output],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    };
    let filter = |volatile| {
        let predicate = if volatile {
            crate::common::binary_operator::test_operator(
                crate::common::BinOp::Gt,
                scalar_call("rand", vec![]),
                literal_float(0.0),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            )
        } else {
            literal_bool(true)
        };
        PhysicalPlanNode {
            kind: PhysicalPlanKind::Filter(PlanFilterNode { predicate }),
            children: vec![broadcast()],
            output_columns: vec![input.clone()],
            stats: stats(),
            probe_runtime_filters: Vec::new(),
        }
    };
    let root_distribution = |plan: PhysicalPlanNode| {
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
        visitor
            .lower_node(&plan)
            .expect("tested operator must lower")
            .properties
            .distribution
    };

    assert_eq!(root_distribution(project(false)), Distribution::Broadcast);
    assert_eq!(
        root_distribution(project(true)),
        Distribution::Unconstrained
    );
    assert_eq!(root_distribution(filter(false)), Distribution::Broadcast);
    assert_eq!(root_distribution(filter(true)), Distribution::Unconstrained);
}

#[test]
fn project_drops_incomplete_hash_keys_and_keeps_the_ordering_prefix() {
    let installation = installation![Identity];

    let first = column(1, "first", DataType::Int64, false);
    let second = column(2, "second", DataType::Int64, false);
    let project_first = |child| PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: column_ref(&first),
                output_name: first.name.clone(),
                output_column_id: first.column_id,
            }],
            output_qualifier: None,
        }),
        children: vec![child],
        output_columns: vec![first.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let hash_child = redistribute(
        values(
            vec![first.clone(), second.clone()],
            vec![vec![literal_int(1), literal_int(2)]],
        ),
        RedistributeMode::Hash {
            cols: vec![first.column_id, second.column_id],
            source: crate::planner::physical::HashSource::ShuffleJoin,
        },
    );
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
    let hash_project = visitor.lower_node(&project_first(hash_child)).unwrap();
    assert_eq!(
        hash_project.properties.distribution,
        Distribution::Unconstrained
    );

    let sort = PhysicalPlanNode {
        kind: PhysicalPlanKind::Sort(PlanSortNode {
            for_window: false,
            items: vec![
                sort_item(&first, true, false),
                sort_item(&second, false, true),
            ],
            offset: None,
            analytic_partition_by: Vec::new(),
            output_columns: vec![first.clone(), second.clone()],
            partition_limit: None,
            topn_type: None,
            distributed: false,
        }),
        children: vec![values(
            vec![first.clone(), second.clone()],
            vec![vec![literal_int(1), literal_int(2)]],
        )],
        output_columns: vec![first.clone(), second],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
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
    let ordered_project = visitor.lower_node(&project_first(sort)).unwrap();
    assert_eq!(ordered_project.properties.ordering.len(), 1);
    assert_eq!(
        ordered_project.properties.ordering[0].value,
        ordered_project.output[0]
    );
}

#[test]
fn broadcast_nested_loop_left_outer_mints_nullable_value_identity() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let nullable_right = column(2, "right_key", DataType::Int64, true);
    let broadcast_right = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode: RedistributeMode::Broadcast,
            partition_exprs: Vec::new(),
            output_columns: vec![right.clone()],
        }),
        children: vec![values(vec![right.clone()], vec![vec![literal_int(9)]])],
        output_columns: vec![right],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let join = PhysicalPlanNode {
        kind: PhysicalPlanKind::NestLoopJoin(crate::planner::physical::PhysicalNestLoopJoinNode {
            member: None,
            join_type: crate::common::JoinKind::LeftOuter,
            condition: Some(literal_bool(true)),
            output_columns: vec![left.clone(), nullable_right.clone()],
        }),
        children: vec![
            values(vec![left.clone()], vec![vec![literal_int(7)]]),
            broadcast_right,
        ],
        output_columns: vec![left, nullable_right],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&join).unwrap();
    let fragment = final_plan
        .fragments()
        .get(&final_plan.result_port().unwrap().fragment)
        .unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::NestLoopJoin {
        distribution: NestLoopJoinDistribution::BroadcastRight,
        null_extended,
        ..
    } = &root.kind
    else {
        panic!("expected broadcast-right nested-loop join");
    };
    assert_eq!(null_extended.len(), 1);
    let ValueOrigin::NullExtended { node, of } = fragment
        .values()
        .get(&root.output.columns[1])
        .unwrap()
        .origin
    else {
        panic!("expected nullable join output identity");
    };
    assert_eq!(node, root.id);
    assert_ne!(of, root.output.columns[1]);
}
