// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Shared ordered-entry sizes and logical lookup work.
//! Keep existing callers on the same numerical author and error provenance.

pub(crate) use novarocks_scalar_types::owned_resources::btree::*;
#[cfg(test)]
use std::alloc::Layout;

#[cfg(test)]
mod tests {
    use super::*;

    #[repr(align(64))]
    struct WideKey([u8; 65]);
    #[repr(align(128))]
    struct AlignedZero;

    #[test]
    fn insertion_only_bounds_charge_entries_and_search_work_before_construction() {
        let node = size_of::<(u32, u64)>();
        let four = insertion_only::<u32, u64>(4).unwrap();
        assert_eq!(four.allocation_requests_upper_bound, 4);
        assert_eq!(four.request_bytes_upper_bound, 4 * node);
        // Four search levels, sixteen units per level, four traversal units.
        assert_eq!(four.cumulative_work_upper_bound, 4 * (64 * 4 + node));
        let empty = insertion_only::<u32, u64>(0).unwrap();
        assert_eq!(
            empty,
            InsertionOnlyFacts {
                allocation_requests_upper_bound: 0,
                request_bytes_upper_bound: 0,
                cumulative_work_upper_bound: 0
            }
        );
        // Existing ordinary-string consumers keep the same original owner.
        assert_eq!(
            node_layout::<u32, u64>().unwrap(),
            node_layout_typed::<u32, u64>().unwrap()
        );
        assert_eq!(lookup_work(4).unwrap(), lookup_work_typed(4).unwrap());
    }

    #[test]
    fn insertion_only_arithmetic_refusals_have_typed_origin() {
        assert!(matches!(
            insertion_only::<u32, u64>(usize::MAX),
            Err(BTreeResourceError::Arithmetic(_))
        ));
        assert!(matches!(
            insertion_only::<u32, u64>(usize::MAX / 288),
            Err(BTreeResourceError::Arithmetic(_))
        ));
    }

    #[test]
    fn projected_records_keep_pair_alignment_including_zero_sized_members() {
        assert_eq!(
            node_layout::<WideKey, AlignedZero>().unwrap(),
            Layout::new::<(WideKey, AlignedZero)>()
        );
        assert_eq!(node_layout::<(), ()>().unwrap(), Layout::new::<((), ())>());
        assert_eq!(
            insertion_only::<(), ()>(5)
                .unwrap()
                .request_bytes_upper_bound,
            0
        );
        // Touch the representative payload so the test carrier has no
        // unused-field suppression that might conceal an accidental change.
        assert_eq!(WideKey([0; 65]).0.len(), 65);
    }
}
