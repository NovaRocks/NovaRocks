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
use super::fixtures::{finish_for_test, literal_bool};
use crate::planner::payload::{PlanAssertOneRowNode, PlanRowCountAssertion};
use novarocks_physical_plan::NodeKind;

#[test]
fn lowers_global_and_keyed_assertions_without_losing_their_subjects() {
    let input = column(1, "account_id", DataType::Int64, false);
    let global = PhysicalPlanNode {
        kind: PhysicalPlanKind::AssertOneRow(PlanAssertOneRowNode {
            recursion_probe_depth: None,
            declared_violation: None,
            subquery_text: "select account_id from accounts".to_string(),
            desired_num_rows: Some(1),
            assertion: PlanRowCountAssertion::Le,
            partition_keys: None,
            group_key_column_ids: Vec::new(),
            group_key_labels: Vec::new(),
            keyed_message_prefix: None,
            applicability_column_id: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&global).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    assert!(matches!(
        &fragment.nodes().get(&fragment.root()).unwrap().kind,
        NodeKind::AssertOneRow(RowCountAssertionSpec::Global {
            subject,
            desired_rows: 1,
            comparison: RowCountAssertion::Le,
        }) if subject.as_ref() == "select account_id from accounts"
    ));

    let keyed = PhysicalPlanNode {
        kind: PhysicalPlanKind::AssertOneRow(PlanAssertOneRowNode::per_key_at_most_one(
            "mutation",
            vec![input.column_id],
            vec!["account_id".to_string()],
            "duplicate mutation match",
            None,
        )),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&keyed).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    assert!(matches!(
        &fragment.nodes().get(&fragment.root()).unwrap().kind,
        NodeKind::AssertOneRow(RowCountAssertionSpec::PerKeyAtMostOne {
            labels,
            message,
            ..
        }) if labels[0].as_ref() == "account_id" && message.as_ref() == "duplicate mutation match"
    ));
}

#[test]
fn recursion_probe_lowers_as_an_independent_singleton_assertion() {
    let column = column(1, "n", DataType::Int64, false);
    let depth = std::num::NonZeroU32::new(2).unwrap();
    let probe = PhysicalPlanNode {
        kind: PhysicalPlanKind::AssertOneRow(PlanAssertOneRowNode::recursion_probe(depth)),
        children: vec![values(vec![column.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![column],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let plan = finish_for_test(&probe).unwrap();
    let root = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let node = root.nodes().get(&root.root()).unwrap();
    assert!(matches!(node.kind, NodeKind::AssertOneRow(
        RowCountAssertionSpec::RecursionProbe { max_depth }
    ) if max_depth == depth));
    assert_eq!(
        node.required_inputs[0].distribution,
        Distribution::Singleton
    );
    assert_eq!(
        node.output.columns,
        root.nodes().get(&node.inputs[0]).unwrap().output.columns
    );
}

#[test]
fn global_assertion_cannot_silently_drop_a_declared_keyed_violation() {
    let input = column(1, "id", DataType::Int64, false);
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::AssertOneRow(
            PlanAssertOneRowNode::global_at_most_one("scalar subquery").with_declared_violation(
                Some(novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES),
            ),
        ),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let error = finish_for_test(&plan).unwrap_err();
    assert!(
        error.to_string().contains("global assertion carries keyed"),
        "{error}"
    );
}

#[test]
fn conditional_keyed_assertion_keeps_true_only_scope_and_independent_stage() {
    let key = column(1, "actual_file", DataType::Utf8, true);
    let position = column(3, "actual_position", DataType::Int64, true);
    let action = column(4, "selected_clause", DataType::Int64, false);
    let mask = column(2, "target_file_present", DataType::Boolean, true);
    let columns = vec![key.clone(), position.clone(), action.clone(), mask.clone()];
    let file = || TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String("fixture.parquet".into())),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    };
    let mut assertion = PlanAssertOneRowNode::per_key_at_most_one(
        "mutation",
        vec![key.column_id, position.column_id, action.column_id],
        vec!["_file".into(), "_pos".into(), "selected_clause".into()],
        "duplicate selected target",
        Some(mask.column_id),
    )
    .with_declared_violation(Some(
        novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES,
    ));
    assertion.partition_keys = Some(vec![key.column_id, position.column_id]);
    let keyed = PhysicalPlanNode {
        kind: PhysicalPlanKind::AssertOneRow(assertion),
        children: vec![values(
            columns.clone(),
            vec![
                vec![file(), literal_int(7), literal_int(0), literal_bool(true)],
                vec![file(), literal_int(7), literal_int(0), literal_bool(false)],
                vec![
                    file(),
                    literal_int(7),
                    literal_int(0),
                    TypedExpr {
                        kind: ExprKind::Literal(LiteralValue::Null),
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            DataType::Boolean,
                            true,
                        ),
                    },
                ],
            ],
        )],
        output_columns: columns.clone(),
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let gather = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode: RedistributeMode::Gather,
            partition_exprs: Vec::new(),
            output_columns: columns.clone(),
        }),
        children: vec![keyed],
        output_columns: columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let plan = finish_for_test(&gather).unwrap();
    let edge = plan
        .edges()
        .values()
        .find(|edge| {
            matches!(
                edge.partitioning.source,
                Distribution::ConditionalKey { .. }
            )
        })
        .unwrap();
    let Distribution::ConditionalKey {
        applies,
        keys,
        scheme,
    } = &edge.partitioning.destination
    else {
        panic!("conditional source must have conditional destination")
    };
    assert_eq!(
        scheme.definition.algorithm,
        novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1
    );
    assert_eq!(
        keys.len(),
        2,
        "different clauses for the same target must reach the same worker"
    );
    let fragment = &plan.fragments()[&edge.destination.fragment];
    assert_eq!(
        fragment.stage_placement(),
        &novarocks_physical_plan::StagePlacementPolicy::Spread {
            max_instances: None
        }
    );
    let assertion = fragment
        .nodes()
        .values()
        .find_map(|node| match &node.kind {
            NodeKind::AssertOneRow(spec) => Some(spec),
            _ => None,
        })
        .unwrap();
    assert!(matches!(assertion, RowCountAssertionSpec::PerKeyAtMostOne {
        applicability: novarocks_physical_plan::AssertionApplicability::WhenTrue(mask), keys: actual_keys, declared_violation, ..
    } if mask == applies && actual_keys.len() == 3 && actual_keys.starts_with(keys)
        && *declared_violation == Some(novarocks_failure_types::sql_reason::MERGE_TARGET_ROW_MULTIPLE_MATCHES)));
}
