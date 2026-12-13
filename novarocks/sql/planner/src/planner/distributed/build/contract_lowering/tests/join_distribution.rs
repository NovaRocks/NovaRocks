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

//! Supply private input key mismatches and stale filter intents before package publication.

use super::*;

#[test]
fn composite_shuffle_requires_every_key_in_the_original_order() {
    let left = column(1, "left_key", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let private = column(3, "private", DataType::Int64, false);
    let other = column(4, "other", DataType::Int64, false);
    let expected = vec![left.column_id, private.column_id];
    for cols in [
        expected.clone(),
        vec![left.column_id],
        vec![private.column_id, left.column_id],
    ] {
        let valid = cols == expected;
        let exchange = |columns, cols| {
            redistribute(
                values(columns, vec![vec![literal_int(1), literal_int(2)]]),
                RedistributeMode::Hash {
                    cols,
                    source: crate::planner::physical::HashSource::ShuffleJoin,
                },
            )
        };
        let mut plan = hash_join(
            crate::common::JoinKind::Inner,
            PhysicalHashJoinBuildSide::Right,
            SqlJoinDistribution::Shuffle,
            Some(JoinExecutionMode::Partitioned),
            exchange(vec![left.clone(), private.clone()], cols),
            exchange(
                vec![right.clone(), other.clone()],
                vec![right.column_id, other.column_id],
            ),
            vec![left.clone(), right.clone(), other.clone()],
        );
        let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
            unreachable!()
        };
        let mut key = join.condition.keys()[0].clone();
        key.left = column_ref(&private);
        key.right = column_ref(&other);
        key.facts.private_left = Some(private.column_id);
        key.facts.runtime_filter_eligible = false;
        join.condition.keys_mut().push(key);
        let result = finish_for_test(&plan);
        if valid {
            let completed = result.unwrap();
            let fragment = &completed.fragments()[&ROOT_FRAGMENT_ID];
            let root = &fragment.nodes()[&fragment.root()];
            assert_eq!(
                root.output_properties.distribution,
                Distribution::Unconstrained
            );
            assert_eq!(root.output.columns.len(), 3);
        } else {
            assert!(matches!(
                result,
                Err(ContractLoweringError::PropertyRequirementUnsatisfied {
                    node: "HashJoin",
                    ..
                })
            ));
        }
    }
}

#[test]
fn projected_key_cannot_reacquire_a_filter_during_lowering() {
    let left = column(1, "private", DataType::Int64, false);
    let right = column(2, "right_key", DataType::Int64, false);
    let mut plan = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![left.clone()], vec![vec![literal_int(1)]]),
        values(vec![right.clone()], vec![vec![literal_int(1)]]),
        vec![right],
    );
    attach_singleton_join_runtime_filter(&mut plan, 7, false, true);
    let PhysicalPlanKind::HashJoin(join) = &mut plan.kind else {
        unreachable!()
    };
    let key = &mut join.condition.keys_mut()[0];
    key.facts.private_left = Some(left.column_id);
    key.facts.runtime_filter_eligible = false;
    let completed = finish_for_test(&plan).unwrap();
    assert!(completed.runtime_filters().is_empty());
}
