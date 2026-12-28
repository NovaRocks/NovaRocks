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

//! Rows kept from a checked selection stay valid without another check.

use novarocks_functions::{SelectedRows, Selection};
use std::convert::Infallible;

fn keep(selection: Selection<'_>, rows: &[usize]) -> SelectedRows {
    selection
        .retain_observed(Vec::new(), |_, row| {
            Ok::<_, Infallible>(rows.contains(&row))
        })
        .unwrap()
}

fn keep_bits(selection: Selection<'_>, words: &[u64]) -> (SelectedRows, Vec<usize>) {
    let mut ordinals = Vec::new();
    let rows = selection
        .retain_bits_observed(
            words.iter().copied(),
            Vec::new(),
            || Ok::<_, Infallible>(()),
            |ordinal| {
                ordinals.push(ordinal);
                Ok(())
            },
        )
        .unwrap();
    (rows, ordinals)
}

#[test]
fn kept_rows_equal_the_checked_sparse_selection() {
    let cases: [(&[usize], bool); 4] = [
        (&[], false),
        (&[0, 1, 2, 3, 4], true),
        (&[1, 2, 3], false),
        (&[0, 2, 4], false),
    ];
    for (rows, all) in cases {
        let kept = keep(Selection::all(5), rows);
        assert_eq!(kept.as_slice(), rows);
        assert_eq!((kept.len(), kept.is_empty()), (rows.len(), rows.is_empty()));
        assert_eq!(kept.selection().is_all(), all);
        let checked = Selection::try_sparse(5, rows).unwrap();
        assert!(
            kept.selection()
                .same_rows_observed(checked, || Ok::<_, Infallible>(()))
                .unwrap()
        );
    }
}

#[test]
fn keeping_from_a_sparse_selection_reports_ordinals_and_batch_rows() {
    let sparse = Selection::try_sparse(9, &[1, 4, 6, 8]).unwrap();
    let mut seen = Vec::new();
    let kept = sparse
        .retain_observed(vec![77], |ordinal, row| {
            seen.push((ordinal, row));
            Ok::<_, Infallible>(row != 4)
        })
        .unwrap();
    assert_eq!(seen, [(0, 1), (1, 4), (2, 6), (3, 8)]);
    assert_eq!(kept.as_slice(), [1, 6, 8]);
    assert_eq!(kept.selection().batch_rows(), 9);
    // A second step keeps rows of the first.
    assert_eq!(keep(kept.selection(), &[6, 8]).as_slice(), [6, 8]);
}

#[test]
fn bits_past_the_selection_are_ignored() {
    let (kept, ordinals) = keep_bits(Selection::all(66), &[1 | 1 << 63, u64::MAX, u64::MAX]);
    assert_eq!(ordinals, [0, 63, 64, 65]);
    assert_eq!(kept.as_slice(), [0, 63, 64, 65]);
    let sparse = Selection::try_sparse(10, &[2, 5, 9]).unwrap();
    let (kept, ordinals) = keep_bits(sparse, &[u64::MAX << 1]);
    assert_eq!((kept.as_slice(), &ordinals[..]), (&[5, 9][..], &[1, 2][..]));
    let (kept, ordinals) = keep_bits(Selection::all(0), &[u64::MAX]);
    assert!(kept.is_empty() && ordinals.is_empty());
}

#[test]
fn a_refusal_stops_the_walk_and_returns_no_rows() {
    let mut visited = 0;
    let refused = Selection::all(4).retain_observed(Vec::new(), |_, row| {
        visited += 1;
        if row == 2 { Err("stop") } else { Ok(true) }
    });
    assert_eq!((refused, visited), (Err("stop"), 3));
}
