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

//! The key of every participating build row, delivered page by page with the
//! row's original position in that page.

use super::{
    KeyId, KeyMatch, PreparedKeyBatch,
    bulk_read::BulkKey,
    capture::{CapturedPage, CapturedPageId},
    direct_int::{self, DirectWork},
    hash_build::PartitionIds,
    invariant,
    local_hash::EXCLUDED,
    page_slots::PageSlots,
    route::RouteDirectory,
    statistics::visit_integer_occurrences,
    vector,
};
use crate::{
    exec::pipeline::operator::ConstructionFailure,
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_scalar_types::{
    ValueTypeStorageLifetime, owned_resources::layout::LayoutResourceError,
};
use novarocks_value_arrays::ValueViolation;
use std::{ops::Range, sync::Arc};

/// Rows of one page segment read back from completed direct integer storage.
pub(super) struct DirectPairs {
    page: CapturedPageId,
    start: usize,
    length: usize,
    rows: Vec<u32>,
    ids: Vec<KeyId>,
    _storage: ValueTypeStorageLifetime,
}

impl DirectPairs {
    /// The caller has crossed the graph's Fill and Null barriers.
    pub(super) fn read(
        store: &direct_int::Storage,
        page: &CapturedPage,
        range: Range<usize>,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Self> {
        store.check_failure()?;
        let checkpoint = || work.control.checkpoint(0).map_err(ExecutionFailure::from);
        let (start, length) = (range.start, range.len());
        u32::try_from(length)
            .map_err(|_| ConstructionFailure::from(LayoutResourceError::Arithmetic))?;
        let (_, states) = page.hashes().states(range.clone())?;
        let participating = states.iter().filter(|&&state| state != EXCLUDED).count();
        let mut rows = vector(work.owner, participating)?;
        let mut ids = vector(work.owner, participating)?;
        let prepared = PreparedKeyBatch::from_captured(
            store.spec(),
            page.input(),
            work.allocator.clone(),
            &checkpoint,
        )?;
        visit_integer_occurrences(&prepared, range, &checkpoint, &mut |occurrence, value| {
            match store.lookup_value_after_fill(value)? {
                KeyMatch::Found(id) => {
                    rows.push((occurrence - start) as u32);
                    ids.push(id);
                    Ok(())
                }
                KeyMatch::Unmatchable => Ok(()),
                // Every participating row was marked and filled.
                KeyMatch::Miss => Err(invariant(ValueViolation::RowTransaction)),
            }
        })?;
        Ok(Self {
            page: page.id(),
            start,
            length,
            rows,
            ids,
            _storage: work.owner.storage_lifetime(),
        })
    }
}

enum Pages {
    /// An empty key domain, or an index that only answers presence.
    None,
    Hash {
        routes: Arc<RouteDirectory>,
        partitions: Vec<PartitionIds>,
        _storage: ValueTypeStorageLifetime,
    },
    Direct(PageSlots<DirectPairs>),
}

/// Holds the row numbers and keys apart from the immutable index. The caller may
/// finish its row index and drop them while probes still read the keys.
pub(crate) struct BulkAssignments(Pages);

impl BulkAssignments {
    pub(super) fn none() -> Self {
        Self(Pages::None)
    }

    pub(super) fn hash(
        routes: Arc<RouteDirectory>,
        partitions: Vec<PartitionIds>,
        storage: ValueTypeStorageLifetime,
    ) -> Self {
        Self(Pages::Hash {
            routes,
            partitions,
            _storage: storage,
        })
    }

    pub(super) fn direct(pages: PageSlots<DirectPairs>) -> Self {
        Self(Pages::Direct(pages))
    }

    /// Page segments in input order, independent of worker completion order.
    pub(crate) fn range_count(&self) -> usize {
        match &self.0 {
            Pages::None => 0,
            Pages::Hash { routes, .. } => routes.len(),
            Pages::Direct(pages) => pages.len(),
        }
    }

    pub(crate) fn range(&self, ordinal: usize) -> ExecutionResult<PagePairs<'_>> {
        match &self.0 {
            Pages::None => Err(invariant(ValueViolation::Bounds)),
            Pages::Hash {
                routes, partitions, ..
            } => {
                let route = routes.page(ordinal)?;
                Ok(PagePairs {
                    page: route.page(),
                    start: route.start(),
                    length: route.length(),
                    rows: route.rows(),
                    keys: Keys::Hash {
                        offsets: route.offsets(),
                        partitions,
                        ordinal,
                    },
                })
            }
            Pages::Direct(pages) => {
                let page = pages.get(ordinal)?;
                Ok(PagePairs {
                    page: page.page,
                    start: page.start,
                    length: page.length,
                    rows: &page.rows,
                    keys: Keys::Direct(&page.ids),
                })
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = PagePairs<'_>> {
        (0..self.range_count()).map(|ordinal| self.range(ordinal).unwrap())
    }
}

#[derive(Clone, Copy)]
enum Keys<'a> {
    Hash {
        offsets: &'a [u32],
        partitions: &'a [PartitionIds],
        ordinal: usize,
    },
    Direct(&'a [KeyId]),
}

/// One page segment. Rows that do not participate have no pair, and pairs are
/// not in row order: a reader takes each pair's own position.
#[derive(Clone, Copy)]
pub(crate) struct PagePairs<'a> {
    page: CapturedPageId,
    start: usize,
    length: usize,
    rows: &'a [u32],
    keys: Keys<'a>,
}

impl<'a> PagePairs<'a> {
    pub(crate) fn page(self) -> CapturedPageId {
        self.page
    }

    /// First row of the segment in its page.
    pub(crate) fn start(self) -> usize {
        self.start
    }

    /// Rows of the segment, including those without a pair.
    pub(crate) fn length(self) -> usize {
        self.length
    }

    /// Pairs of the segment.
    pub(crate) fn len(self) -> usize {
        self.rows.len()
    }

    /// Pairs from the `from`th on, each with its row in the original page. The
    /// order is fixed, so a reader resumes at the number of pairs it consumed.
    pub(crate) fn pairs(self, from: usize) -> impl Iterator<Item = (usize, BulkKey)> + 'a {
        let partition = match self.keys {
            Keys::Hash { offsets, .. } => offsets
                .partition_point(|&start| start as usize <= from)
                .saturating_sub(1),
            Keys::Direct(_) => 0,
        };
        let start = self.start;
        Intervals {
            pairs: self,
            partition,
            from,
        }
        .flat_map(move |(partition, rows, ids)| {
            rows.iter()
                .zip(ids)
                .map(move |(&row, &id)| (start + row as usize, BulkKey { partition, id }))
        })
    }
}

/// Runs of pairs that share one partition.
struct Intervals<'a> {
    pairs: PagePairs<'a>,
    partition: usize,
    from: usize,
}

impl<'a> Iterator for Intervals<'a> {
    type Item = (usize, &'a [u32], &'a [KeyId]);

    fn next(&mut self) -> Option<Self::Item> {
        let rows = self.pairs.rows;
        if self.from >= rows.len() {
            return None;
        }
        let partition = self.partition;
        let from = self.from;
        let (end, ids) = match self.pairs.keys {
            Keys::Hash {
                offsets,
                partitions,
                ordinal,
            } => {
                let start = offsets[partition] as usize;
                let end = offsets[partition + 1] as usize;
                let ids = partitions[partition].page(ordinal, end - start);
                (end, &ids[from - start..])
            }
            Keys::Direct(ids) => (rows.len(), &ids[from..]),
        };
        self.partition += 1;
        self.from = end;
        Some((partition, &rows[from..end], ids))
    }
}

#[cfg(test)]
mod tests;
