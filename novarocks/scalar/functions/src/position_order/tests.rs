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

//! Inspect the two buffer sides, write cursor and copy-back boundary.

use super::*;

#[test]
fn window_position_merge_resumes_each_write_including_copy_back() {
    for n in 0usize..=33 {
        // Equal keys occur in different original runs.
        let mut positions: Vec<_> = (0..n).rev().collect();
        let mut expected = positions.clone();
        expected.sort_by_key(|p| p % 3);
        let mut temp = vec![usize::MAX; n];
        let passes = n.next_power_of_two().ilog2() as usize;
        let writes = n * (passes + passes % 2);
        let mut cursor = PositionMerge::default();
        let mut charged = 0;
        for i in 0..=writes {
            let before = (cursor.width, cursor.write, cursor.left, cursor.right);
            let mut advance = |mut allowance: usize| {
                cursor
                    .merge(
                        &mut positions,
                        &mut temp,
                        &mut WindowWork::new(&mut |n| {
                            let taken = allowance.min(n);
                            allowance -= taken;
                            taken
                        }),
                        &mut charged,
                        |charged| {
                            *charged += 1;
                            Ok::<_, ()>(())
                        },
                        |l, r, _| Ok((l % 3).cmp(&(r % 3))),
                    )
                    .unwrap()
            };
            if i == 0 {
                let result = advance(0);
                assert_eq!(result == WindowProgress::Complete(()), writes == 0);
                assert_eq!(
                    before,
                    (cursor.width, cursor.write, cursor.left, cursor.right)
                );
            } else {
                assert_eq!(advance(1) == WindowProgress::Complete(()), i == writes);
            }
            assert_eq!(charged, i);
        }
        assert_eq!(positions, expected);
        assert_eq!(cursor.primary_source, passes.is_multiple_of(2));
        assert_eq!(cursor.write, if cursor.primary_source { 0 } else { n });
    }
}

#[test]
fn window_merge_stops_at_first_refused_visit() {
    let mut cursor = PositionMerge::default();
    let mut positions = [1, 0];
    let mut scratch = [usize::MAX; 2];
    let failure = cursor.merge(
        &mut positions,
        &mut scratch,
        &mut WindowWork::new(&mut |n| n),
        &mut (),
        |_| Err("stop"),
        |_, _, _| panic!("comparison after stop"),
    );
    assert_eq!(failure, Err("stop"));
    assert_eq!(cursor.write, 0);
    assert_eq!(scratch, [usize::MAX; 2]);
}
