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

//! Inspect execution properties stored on physical operator nodes.

use super::*;

#[test]
fn physical_node_carries_execution_properties() {
    let node = OptimizedOperatorNode {
        op: make_test_op(),
        children: vec![],
        stats: Statistics {
            output_row_count: 1.0,
            column_statistics: Default::default(),
            ..Default::default()
        },
        explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
        output_columns: vec![],
        execution_props: PlanExecutionProps {
            order_policy: Default::default(),
            output_property: crate::optimizer::property::PhysicalPropertySet::broadcast(),
            required_property: crate::optimizer::property::PhysicalPropertySet::any(),
            child_output_properties: vec![crate::optimizer::property::PhysicalPropertySet::any()],
            join_distribution: Some(JoinExecutionDistribution::Broadcast),
            split_origin: None,
            enforcer: false,
            scalar_arena: None,
        },
    };

    assert_eq!(
        node.execution_props.join_distribution,
        Some(JoinExecutionDistribution::Broadcast)
    );
    assert_eq!(
        node.execution_props.output_property.distribution,
        crate::optimizer::property::DistributionSpec::Broadcast
    );
}

fn make_test_op() -> Operator {
    use crate::optimizer::operator::ValuesOp;
    Operator::PhysicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    })
}
