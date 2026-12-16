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

//! Ordered collections are charged in public entry and lookup units.
//! Their private nodes are ordinary allocations in the surrounding scope.

use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BTreeResourceError {
    SourceModel(&'static str),
    Arithmetic(&'static str),
}
impl std::fmt::Display for BTreeResourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}
impl std::error::Error for BTreeResourceError {}
impl BTreeResourceError {
    pub const fn message(self) -> &'static str {
        match self {
            Self::SourceModel(message) | Self::Arithmetic(message) => message,
        }
    }
}

/// Keep the existing validation weight (16 units per binary decision
/// level plus the final check). This is a logical work unit shared by
/// codecs and validators, independent of library node fanout.
pub fn lookup_work(entries: usize) -> Result<usize, &'static str> {
    lookup_work_typed(entries).map_err(BTreeResourceError::message)
}

pub fn lookup_work_typed(entries: usize) -> Result<usize, BTreeResourceError> {
    let levels = usize::try_from(usize::BITS - entries.leading_zeros()).map_err(|_| {
        BTreeResourceError::Arithmetic("expression lookup depth is unrepresentable")
    })?;
    levels
        .checked_add(1)
        .and_then(|n| n.checked_mul(16))
        .ok_or(BTreeResourceError::Arithmetic(
            "expression resource product overflow",
        ))
}

pub fn node_layout<K, V>() -> Result<Layout, &'static str> {
    node_layout_typed::<K, V>().map_err(BTreeResourceError::message)
}

pub fn node_layout_typed<K, V>() -> Result<Layout, BTreeResourceError> {
    Ok(Layout::new::<(K, V)>())
}

/// At most one stored pair per attempted insertion. The count bounds
/// authored entries, not calls into the system allocator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InsertionOnlyFacts {
    pub allocation_requests_upper_bound: usize,
    pub request_bytes_upper_bound: usize,
    pub cumulative_work_upper_bound: usize,
}

pub fn insertion_only<K, V>(entries: usize) -> Result<InsertionOnlyFacts, BTreeResourceError> {
    let node = node_layout_typed::<K, V>()?;
    let lookup = lookup_work_typed(entries)?;
    let request_bytes_upper_bound =
        entries
            .checked_mul(node.size())
            .ok_or(BTreeResourceError::Arithmetic(
                "BTree insertion product overflow",
            ))?;
    let cumulative_work_upper_bound = traversal_work(entries, node, lookup)?;
    Ok(InsertionOnlyFacts {
        allocation_requests_upper_bound: entries,
        request_bytes_upper_bound,
        cumulative_work_upper_bound,
    })
}

pub fn retain_work<K, V>(entries: usize) -> Result<usize, BTreeResourceError> {
    traversal_work(
        entries,
        node_layout_typed::<K, V>()?,
        lookup_work_typed(entries)?,
    )
}

fn traversal_work(
    entries: usize,
    node: Layout,
    lookup: usize,
) -> Result<usize, BTreeResourceError> {
    let mul = |a: usize, b: usize| {
        a.checked_mul(b).ok_or(BTreeResourceError::Arithmetic(
            "BTree insertion product overflow",
        ))
    };
    // Visit one pair per entry, plus its ordered lookup. Keep the
    // existing four units per lookup step for the traversal.
    let movement = mul(entries, node.size())?;
    let search = mul(entries, mul(lookup, 4)?)?;
    search
        .checked_add(movement)
        .ok_or(BTreeResourceError::Arithmetic(
            "BTree insertion sum overflow",
        ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_preserve_pair_alignment_and_check_products() {
        let pair = Layout::new::<(u8, u128)>();
        assert_eq!(node_layout::<u8, u128>().unwrap(), pair);
        let entries = insertion_only::<u8, u128>(3).unwrap();
        assert_eq!(entries.request_bytes_upper_bound, 3 * pair.size());
        assert_eq!(
            entries.cumulative_work_upper_bound,
            3 * (pair.size() + 4 * 3 * 16)
        );
        assert_eq!(retain_work::<(), ()>(0), Ok(0));
        assert_eq!(
            insertion_only::<(), ()>(2)
                .unwrap()
                .request_bytes_upper_bound,
            0
        );
        assert!(matches!(
            insertion_only::<u64, u64>(usize::MAX),
            Err(BTreeResourceError::Arithmetic(_))
        ));
    }
}
