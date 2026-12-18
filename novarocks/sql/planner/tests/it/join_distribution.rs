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

use arrow::datatypes::{DataType, Field};
use novarocks_physical_plan::{
    Distribution, HashJoinCondition, JoinDistribution, NodeKind, expression_value,
};
use novarocks_sql_testkit::sql_source_with_declared_fields_in;

#[test]
fn mixed_join_keys_keep_both_input_positions_and_only_public_outputs() {
    for predicate in [
        "l.k = r.k AND CAST(l.s AS BIGINT) = r.v",
        "CAST(l.s AS BIGINT) = r.v AND l.k = r.k",
    ] {
        let source = sql_source_with_declared_fields_in(
            installed![Value],
            &format!(
                "SELECT l.k AS left_key, l.s, r.k AS right_key, r.v FROM fixture l FULL JOIN fixture r ON {predicate}"
            ),
            &[
                Field::new("k", DataType::Int64, false),
                Field::new("s", DataType::Utf8, false),
                Field::new("v", DataType::Int64, false),
            ],
        );
        let plan = source.plan();
        let (fragment, join, keys) = plan
            .fragments()
            .values()
            .flat_map(|fragment| fragment.nodes().values().map(move |node| (fragment, node)))
            .find_map(|(fragment, node)| match &node.kind {
                NodeKind::HashJoin {
                    distribution: JoinDistribution::Partitioned,
                    condition:
                        HashJoinCondition::Ordinary {
                            keys,
                            residual: None,
                        },
                    ..
                } => Some((fragment, node, keys)),
                _ => None,
            })
            .expect("full join with a direct key and a checked cast must retain shuffle");
        assert_eq!(keys.len(), 2);
        for (side, input) in join.required_inputs.iter().enumerate() {
            let Distribution::Hash {
                keys: positions, ..
            } = &input.distribution
            else {
                panic!("expected a complete partition on both join inputs");
            };
            let expected = keys
                .iter()
                .map(|key| {
                    let root = if side == 0 { key.left } else { key.right };
                    expression_value(fragment, join.id, root).unwrap()
                })
                .collect::<Vec<_>>();
            assert_eq!(positions.as_ref(), expected.as_slice());
        }
        assert_eq!(join.output.columns.len(), 4);
        assert_eq!(
            join.output_properties.distribution,
            Distribution::Unconstrained
        );
        assert_eq!(plan.result_port().unwrap().fields.len(), 4);
    }
}
