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

use super::*;

#[test]
fn surviving_file_has_one_row_owner_and_exact_range_tiling() {
    let before = endpoint_file("kept", vec![]);
    let mut after = endpoint_file("kept", vec![equality_delete_of("new", 13)]);
    after.split_offsets = vec![4, 18, 32, 46, 60, 74, 88];
    let mut source = window_source(vec![before], vec![after], None).unwrap();
    let mut ranges = Vec::new();
    for (i, count) in [2, 2, 2, 1].into_iter().enumerate() {
        let batch = source
            .next_batch(2, &DynamicFilterSnapshot::new(TupleDomain::none(), true))
            .unwrap();
        assert_eq!(batch.no_more_splits(), i == 3);
        assert_eq!(batch.splits().len(), count);
        for split in batch.splits() {
            assert!(matches!(split, IcebergChangeSplit::VisibilityDifference(_)));
            ranges.push((split.data().start(), split.data().length()));
        }
        if i == 0 {
            let cursor = source.cursor.as_ref().unwrap();
            assert_eq!(cursor.next, 0);
            assert!(matches!(
                &cursor.current,
                Some((FileRangeCursor::Offset(2), _))
            ));
        }
    }
    assert_eq!(
        ranges,
        [
            (4, 14),
            (18, 14),
            (32, 14),
            (46, 14),
            (60, 14),
            (74, 14),
            (88, 12)
        ]
    );
    assert!(source.is_finished());
}

#[test]
fn closing_one_window_does_not_advance_a_second_cursor() {
    let mut first = window_source(vec![], vec![endpoint_file("added", vec![])], None).unwrap();
    let files = first.cursor.as_ref().unwrap().window.clone();
    let mut second = IcebergChangeWindowSplitEnumerator::open(
        files,
        IcebergSplitEnumeratorOptions {
            session_max_split_size: Some(25),
            ..Default::default()
        },
    )
    .unwrap();
    let filter = DynamicFilterSnapshot::all_complete();
    assert_eq!(
        second.next_batch(1, &filter).unwrap().splits()[0]
            .data()
            .length(),
        25
    );
    first.close().unwrap();
    let remaining = read_window(second).unwrap();
    assert_eq!(
        remaining
            .iter()
            .map(|s| s.data().start())
            .collect::<Vec<_>>(),
        [25, 50, 75]
    );
}
