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

use super::Centroid;
use crate::{EvaluationCheckpoints, KernelFailure};
use std::cmp::Ordering;

const INSERTION_SORT_LIMIT: usize = 16;
const NINE_PIVOT_LIMIT: usize = 128;

/// The Airlift 451 paired sort moves equal-mean weights in a specific order.
/// Compacting those weights in another order can change the resulting means.
pub(super) fn sort(
    mut entries: &mut [Centroid],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    while entries.len() >= INSERTION_SORT_LIMIT {
        let (less, greater) = partition(entries, work)?;
        let (first, rest) = entries.split_at_mut(less);
        let (_, last) = rest.split_at_mut(rest.len() - greater);
        // The smaller recursive branch bounds the stack even for skewed pivots.
        if less < greater {
            sort(first, work)?;
            entries = last;
        } else {
            sort(last, work)?;
            entries = first;
        }
    }
    for index in 1..entries.len() {
        let entry = entries[index];
        let mut slot = index;
        while slot > 0 {
            work.step()?;
            if !compare(entries[slot - 1].mean, entry.mean).is_gt() {
                break;
            }
            entries[slot] = entries[slot - 1];
            slot -= 1;
        }
        entries[slot] = entry;
    }
    Ok(())
}

fn compare(left: f64, right: f64) -> Ordering {
    // The public writer normally produces numeric keys. The format reader
    // also accepts numeric bit patterns from external payloads. Such a key
    // must still produce a shrinking sort partition if subsequently merged.
    left.partial_cmp(&right)
        .unwrap_or_else(|| left.is_nan().cmp(&right.is_nan()))
}

fn partition(
    entries: &mut [Centroid],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(usize, usize), KernelFailure> {
    let len = entries.len();
    let (mut low, mut middle, mut high) = (0, len / 2, len - 1);
    if len > NINE_PIVOT_LIMIT {
        let eighth = len / 8;
        low = median(entries, low, low + eighth, low + 2 * eighth);
        middle = median(entries, middle - eighth, middle, middle + eighth);
        high = median(entries, high - 2 * eighth, high - eighth, high);
    }
    let pivot = entries[median(entries, low, middle, high)].mean;
    let (mut left, mut left_equals) = (0, 0);
    let (mut right, mut right_equals) = (len, len);
    loop {
        while left < right {
            work.step()?;
            match compare(entries[left].mean, pivot) {
                Ordering::Greater => break,
                Ordering::Equal => {
                    entries.swap(left_equals, left);
                    left_equals += 1;
                }
                Ordering::Less => {}
            }
            left += 1;
        }
        while left < right {
            work.step()?;
            match compare(entries[right - 1].mean, pivot) {
                Ordering::Less => break,
                Ordering::Equal => {
                    right_equals -= 1;
                    entries.swap(right - 1, right_equals);
                }
                Ordering::Greater => {}
            }
            right -= 1;
        }
        if left == right {
            break;
        }
        right -= 1;
        entries.swap(left, right);
        left += 1;
    }
    let less = left - left_equals;
    let greater = right_equals - right;
    let left_swaps = left_equals.min(less);
    let right_swaps = greater.min(len - right_equals);
    for index in 0..left_swaps {
        entries.swap(index, left - left_swaps + index);
        work.step()?;
    }
    for index in 0..right_swaps {
        entries.swap(left + index, len - right_swaps + index);
        work.step()?;
    }
    Ok((less, greater))
}

fn median(entries: &[Centroid], first: usize, second: usize, third: usize) -> usize {
    let (a, b, c) = (
        entries[first].mean,
        entries[second].mean,
        entries[third].mean,
    );
    if compare(a, b).is_lt() {
        if compare(b, c).is_lt() {
            second
        } else if compare(a, c).is_lt() {
            third
        } else {
            first
        }
    } else if compare(b, c).is_gt() {
        second
    } else if compare(a, c).is_gt() {
        third
    } else {
        first
    }
}
