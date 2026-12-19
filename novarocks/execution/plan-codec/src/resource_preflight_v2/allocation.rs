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
mod tests;
