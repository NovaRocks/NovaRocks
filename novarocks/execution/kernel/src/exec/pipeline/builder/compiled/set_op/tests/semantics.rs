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

use super::{SetOperationKind, execute, oracle};

#[test]
fn compiled_distinct_sets_match_the_reference_across_null_duplicates_and_empty_inputs() {
    let inputs = [
        vec![
            vec![None, Some(1), Some(1), Some(2), Some(3)],
            vec![None, Some(1), Some(1), Some(4)],
            vec![None, None, Some(1), Some(3)],
        ],
        vec![vec![None, None], vec![None], vec![None, None]],
        vec![vec![], vec![None, Some(1)], vec![Some(1)]],
        vec![vec![None, Some(1)], vec![], vec![Some(1)]],
    ];
    for branches in inputs {
        for kind in [SetOperationKind::Intersect, SetOperationKind::Except] {
            assert_eq!(execute(kind, &branches, 1), oracle(kind, &branches));
        }
    }
}

#[test]
fn compiled_all_sets_keep_the_multiplicity_of_every_key() {
    let inputs = [
        // One key three, two and one times; NULL is a key like any other.
        vec![vec![Some(7); 3], vec![Some(7); 2], vec![Some(7)]],
        vec![
            vec![None, None, None, Some(1), Some(2), Some(2)],
            vec![None, None, Some(2), Some(3)],
            vec![None, Some(2), Some(2)],
        ],
        vec![vec![], vec![Some(1)]],
        vec![vec![Some(1), Some(1), None], vec![]],
        vec![vec![Some(1), Some(1), None], vec![], vec![Some(1)]],
    ];
    for branches in inputs {
        for kind in [SetOperationKind::IntersectAll, SetOperationKind::ExceptAll] {
            for dop in [1, 4] {
                assert_eq!(
                    execute(kind, &branches, dop),
                    oracle(kind, &branches),
                    "{kind:?} at {dop}: {branches:?}"
                );
            }
        }
    }
}

#[test]
fn compiled_all_sets_settle_repeated_keys_across_output_pages() {
    let repeat = |copies: usize| -> Vec<Option<i64>> {
        (0..3000)
            .flat_map(|key| std::iter::repeat_n(Some(key), copies + key as usize % 3))
            .collect()
    };
    let branches = [repeat(3), repeat(1), repeat(2)];
    for kind in [SetOperationKind::IntersectAll, SetOperationKind::ExceptAll] {
        assert_eq!(execute(kind, &branches, 4), oracle(kind, &branches));
    }
}
