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

//! Logical DTO payloads for fresh Prost decoding from a borrowed byte slice.
//! Every wire occurrence contributes, including later replacements. Allocator
//! requests and live backing are independent runtime observations.

use super::ResourceModelError as E;

pub(super) fn checked_add(left: usize, right: usize) -> Result<usize, E> {
    left.checked_add(right)
        .ok_or(E::Limit("resource size addition overflow"))
}
pub(super) fn checked_mul(left: usize, right: usize) -> Result<usize, E> {
    left.checked_mul(right)
        .ok_or(E::Limit("resource size multiplication overflow"))
}

/// Each repeated occurrence contributes its generated public element size.
pub(super) fn repeated_slots(element_size: usize, occurrences: usize) -> Result<usize, E> {
    replacement_bytes(checked_mul(element_size, occurrences)?)
}

/// Count a replacement even when the previous destination can be reused.
pub(super) fn replacement_bytes(length: usize) -> Result<usize, E> {
    std::alloc::Layout::array::<u8>(length)
        .map(|layout| layout.size())
        .map_err(|_| E::Limit("protobuf payload is unrepresentable"))
}

/// Prost bytes::merge copies the slice to a Bytes temporary and then to
/// the destination. String merge_one_copy has no temporary.
pub(super) fn slice_bytes_payload(length: usize) -> Result<usize, E> {
    checked_add(replacement_bytes(length)?, length)
}

/// One decoder failure can carry a description and one static context pair
/// per message level. The longest Prost wire-type label is LengthDelimited.
/// The two-label diagnostic also covers the shorter u64 key and wire errors.
pub(super) fn error_heap(max_message_depth: usize) -> Result<usize, E> {
    const DESCRIPTION: usize =
        "invalid wire type: LengthDelimited (expected LengthDelimited)".len();
    checked_add(
        checked_add(size_of::<prost::DecodeError>(), DESCRIPTION)?,
        repeated_slots(size_of::<(&str, &str)>(), max_message_depth)?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_payloads_match_initialized_elements_across_widths() {
        for count in [0, 1, 2, 3, 4, 5, 8, 9, 16, 17, 31, 32, 33, 65, 129] {
            assert_eq!(repeated_slots(1, count).unwrap(), count);
            assert_eq!(repeated_slots(8, count).unwrap(), 8 * count);
            assert_eq!(repeated_slots(1025, count).unwrap(), 1025 * count);
            assert_eq!(repeated_slots(0, count).unwrap(), 0);
        }
    }

    #[test]
    fn bytes_slice_temporary_is_counted_independently_of_destination() {
        assert_eq!(replacement_bytes(0).unwrap(), 0);
        assert_eq!(slice_bytes_payload(0).unwrap(), 0);
        assert_eq!(replacement_bytes(7).unwrap(), 7);
        assert_eq!(slice_bytes_payload(7).unwrap(), 14);
        assert_eq!(repeated_slots(4096, 2).unwrap(), 8192);
    }

    #[test]
    fn all_size_operations_refuse_overflow_without_saturating_to_a_budget() {
        assert!(checked_add(usize::MAX, 1).is_err());
        assert!(checked_mul(usize::MAX, 2).is_err());
        assert!(repeated_slots(usize::MAX, 1).is_err());
        assert!(repeated_slots(1, usize::MAX).is_err());
        assert!(replacement_bytes(usize::MAX).is_err());
        assert!(slice_bytes_payload(usize::MAX).is_err());
        assert_eq!(repeated_slots(0, usize::MAX).unwrap(), 0);
        assert!(error_heap(usize::MAX).is_err());
    }

    #[test]
    fn error_context_budget_counts_static_pairs_and_owned_description_separately() {
        let base = error_heap(0).unwrap();
        let twelve = error_heap(12).unwrap();
        assert_eq!(twelve - base, 12 * std::mem::size_of::<(&str, &str)>());
        let invalid_key = format!("invalid key value: {}", u64::MAX);
        assert!(base >= invalid_key.len() + size_of::<prost::DecodeError>());
    }
}
