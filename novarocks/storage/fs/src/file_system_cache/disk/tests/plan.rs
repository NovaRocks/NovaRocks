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

//! Observe private source, target and fill ranges before dispatch, including
//! segments that contribute no bytes to the caller's buffer.

use std::ops::Range;
use std::slice::from_ref;

use super::super::plan::{SegmentPlan, holes, segments};

const MIB: u64 = 1024 * 1024;
const WINDOW: usize = 8 * MIB as usize;

fn mib(start: u64, end: u64) -> Range<u64> {
    start * MIB..end * MIB
}

fn part(source: Range<u64>, targets: &[Range<u64>], pages: &[Range<u64>]) -> SegmentPlan {
    SegmentPlan {
        source,
        targets: targets.to_vec(),
        pages: pages.to_vec(),
    }
}

#[test]
fn private_coverage_is_clipped_to_the_request() {
    let request = 4..12;
    assert!(holes(request.clone(), Some(2..14)).is_empty());
    assert!(holes(4..4, None).is_empty());
    for present in [None, Some(0..4), Some(8..8), Some(12..16)] {
        assert_eq!(
            holes(request.clone(), present),
            std::slice::from_ref(&request)
        );
    }
    let left = 4..6;
    let right = 10..12;
    assert_eq!(
        holes(request.clone(), Some(6..16)),
        std::slice::from_ref(&left)
    );
    assert_eq!(
        holes(request.clone(), Some(0..10)),
        std::slice::from_ref(&right)
    );
    assert_eq!(holes(request, Some(6..10)), [left, right]);
}

#[test]
fn large_pages_are_merged_before_splitting_into_source_windows() {
    let plan =
        |gaps: &[Range<u64>], size, expand| segments(gaps, size, 15 * MIB, 0..size, expand, WINDOW);
    // A hit after the first miss leaves the same gap as a cold request.
    let cold = [mib(0, 16)];
    assert_eq!(
        plan(&cold, 40 * MIB, true),
        [
            part(mib(0, 8), &[mib(0, 8)], &[mib(0, 15)]),
            part(mib(8, 16), &[mib(8, 16)], &[mib(0, 15), mib(15, 30)]),
            part(mib(16, 24), &[], &[mib(15, 30)]),
            part(mib(24, 30), &[], &[mib(15, 30)]),
        ]
    );
    assert_eq!(
        plan(&[mib(15, 16)], 40 * MIB, true),
        [
            part(mib(15, 23), &[mib(15, 16)], &[mib(15, 30)]),
            part(mib(23, 30), &[], &[mib(15, 30)]),
        ]
    );
    assert!(plan(&[], 40 * MIB, true).is_empty());
    assert_eq!(
        plan(&cold, 19 * MIB, true),
        [
            part(mib(0, 8), &[mib(0, 8)], &[mib(0, 15)]),
            part(mib(8, 16), &[mib(8, 16)], &[mib(0, 15), mib(15, 19)]),
            part(mib(16, 19), &[], &[mib(15, 19)]),
        ]
    );
    assert_eq!(
        plan(&cold, 40 * MIB, false),
        [
            part(mib(0, 8), &[mib(0, 8)], &[]),
            part(mib(8, 16), &[mib(8, 16)], &[]),
        ]
    );
}

#[test]
fn two_gaps_share_one_page_and_preserve_private_bytes_in_reverse_order() {
    let gaps = holes(16..28, Some(20..24));
    let plans = segments(&gaps, 32, 16, 0..32, true, 10);
    let page = 16..32;
    let last = 26..28;
    assert_eq!(
        plans,
        [
            part(16..26, &[16..20, 24..26], from_ref(&page)),
            part(26..32, &[last], from_ref(&page)),
        ]
    );
    let source = b"0123456789abcdef";
    let mut output = *b"....KEEP....";
    for plan in plans.iter().rev() {
        let body = &source[(plan.source.start - 16) as usize..(plan.source.end - 16) as usize];
        for target in &plan.targets {
            let from = (target.start - plan.source.start) as usize;
            let to = (target.start - 16) as usize;
            let len = (target.end - target.start) as usize;
            output[to..to + len].copy_from_slice(&body[from..from + len]);
        }
    }
    assert_eq!(&output, b"0123KEEP89ab");
    let direct = segments(&gaps, 32, 16, 0..32, false, 10);
    assert_eq!(
        direct,
        [part(16..20, &gaps[..1], &[]), part(24..28, &gaps[1..], &[])]
    );
}

#[test]
fn either_authorization_boundary_can_prevent_expansion() {
    let target = 64 * 1024..128 * 1024;
    let gap = from_ref(&target);
    for allowed in [0..target.end, target.start..MIB, target.clone()] {
        assert_eq!(
            segments(gap, MIB, MIB, allowed, true, WINDOW),
            [part(target.clone(), gap, &[])]
        );
    }
    assert_eq!(
        segments(gap, MIB, MIB, 0..MIB, true, WINDOW),
        [part(mib(0, 1), gap, &[mib(0, 1)])]
    );
    assert_eq!(
        segments(gap, MIB, MIB, 0..MIB, false, WINDOW),
        [part(target.clone(), gap, &[])]
    );
}

#[test]
fn small_pages_merge_only_across_adjacent_source_ranges() {
    let page = 64 * 1024;
    let gaps = [page - 1..page, page..page + 1, 3 * page..3 * page + 2];
    let tail = 3 * page..3 * page + 3;
    let size = tail.end;
    assert_eq!(
        segments(&gaps, size, page, 0..size, true, WINDOW),
        [
            part(0..2 * page, &gaps[..2], &[0..page, page..2 * page]),
            part(tail.clone(), &gaps[2..], from_ref(&tail)),
        ]
    );
}

#[test]
fn a_short_final_page_and_window_can_end_at_the_largest_offset() {
    let end = u64::MAX;
    let page = end - 15..end;
    let gap = end - 2..end;
    assert_eq!(
        segments(from_ref(&gap), end, 16, 0..end, true, 8),
        [
            part(end - 15..end - 7, &[], from_ref(&page)),
            part(end - 7..end, &[gap], &[page]),
        ]
    );
}
