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

use super::super::super::fixtures::{column, literal_int, stats, values, version};
use super::super::*;
use super::fixtures::{column_ref, finish_for_test};
use crate::analysis::ProjectItem;
use crate::planner::payload::{PlanFilterNode, PlanProjectNode};
use novarocks_physical_plan::{NodeKind, ValueOrigin};

#[test]
fn lowers_values_filter_project_directly_into_the_final_contract() {
    let input = column(1, "number", DataType::Int64, false);
    let predicate = crate::common::binary_operator::test_operator(
        crate::common::BinOp::Gt,
        column_ref(&input),
        literal_int(0),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let filter = PhysicalPlanNode {
        kind: PhysicalPlanKind::Filter(PlanFilterNode { predicate }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let computed = column(2, "next", DataType::Int64, false);
    let project = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "first".to_string(),
                    output_column_id: input.column_id,
                },
                ProjectItem {
                    expr: crate::common::binary_operator::test_operator(
                        crate::common::BinOp::Add,
                        column_ref(&input),
                        literal_int(1),
                        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
                    ),
                    output_name: "next".to_string(),
                    output_column_id: computed.column_id,
                },
            ],
            output_qualifier: None,
        }),
        children: vec![filter],
        output_columns: vec![input, computed],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&project).unwrap();

    assert_eq!(final_plan.version(), version());
    assert!(final_plan.edges().is_empty());
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    assert_eq!(fragment.nodes().len(), 3);
    assert_eq!(fragment.values().len(), 2);
    assert_eq!(final_plan.result_port().unwrap().fields.len(), 2);
    assert!(matches!(
        fragment
            .nodes()
            .get(&fragment.root())
            .unwrap()
            .required_inputs[0]
            .distribution,
        Distribution::Unconstrained
    ));
    assert!(matches!(
        fragment.nodes().get(&fragment.root()).unwrap().kind,
        NodeKind::Project { .. }
    ));
}

#[test]
fn identity_project_reuses_value_identity_for_repeated_occurrences() {
    let input = column(1, "number", DataType::Int64, false);
    let project = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "left".to_string(),
                    output_column_id: input.column_id,
                },
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "right".to_string(),
                    output_column_id: input.column_id,
                },
            ],
            output_qualifier: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone(), input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&project).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    assert_eq!(root.output.columns[0], root.output.columns[1]);
    assert_eq!(fragment.values().len(), 1);
    assert!(matches!(
        fragment
            .values()
            .get(&root.output.columns[0])
            .unwrap()
            .origin,
        ValueOrigin::NodeOutput { .. }
    ));
    assert_eq!(
        final_plan.result_port().unwrap().fields[0].value,
        root.output.columns[0]
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[1].value,
        root.output.columns[0]
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[0].name.as_ref(),
        "number"
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[1].name.as_ref(),
        "number"
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[0].alias.as_deref(),
        Some("left")
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[1].alias.as_deref(),
        Some("right")
    );
}
