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

//! Arrow 60 Metadata construction and retained-backing projections.
//! These numerical requests do not create a source receipt or grant capacity.

use super::{btree, layout};
use btree::BTreeResourceError;
use std::{alloc::Layout, collections::BTreeMap};

type Entry = (String, String);

fn arithmetic() -> BTreeResourceError {
    BTreeResourceError::Arithmetic("Arrow metadata request arithmetic overflow")
}
fn add(a: usize, b: usize) -> Result<usize, BTreeResourceError> {
    a.checked_add(b).ok_or_else(arithmetic)
}
fn mul(a: usize, b: usize) -> Result<usize, BTreeResourceError> {
    a.checked_mul(b).ok_or_else(arithmetic)
}

pub fn map_arc_layout() -> Result<Layout, BTreeResourceError> {
    layout::arc_layout(Layout::new::<BTreeMap<String, String>>()).map_err(|error| match error {
        layout::LayoutResourceError::SourceModel => {
            BTreeResourceError::SourceModel("Arrow metadata Arc allocation source model drift")
        }
        _ => arithmetic(),
    })
}

/// Public records and shared map payload retained by nonempty Metadata.
/// The owner accounts for the actual String capacities separately.
pub fn retained_backing_upper_bound(entries: usize) -> Result<usize, BTreeResourceError> {
    hashmap_conversion_requests(entries)?.retained_backing_upper_bound()
}

/// Logical payloads for HashMap -> Metadata. Each unique entry moves once.
/// Private sorting storage, tree topology and reference counters belong to
/// ordinary allocation accounting, independent of these input limits.
#[derive(Clone, Copy, Debug)]
pub struct HashMapConversionRequests {
    pub entry: Layout,
    pub entries: usize,
    pub map_arc: Option<Layout>,
}
impl HashMapConversionRequests {
    pub fn allocation_requests_upper_bound(self) -> Result<usize, BTreeResourceError> {
        add(self.entries, usize::from(self.map_arc.is_some()))
    }
    pub fn retained_backing_upper_bound(self) -> Result<usize, BTreeResourceError> {
        add(
            mul(self.entries, self.entry.size())?,
            self.map_arc.map_or(0, |layout| layout.size()),
        )
    }
    pub fn request_bytes_upper_bound(self) -> Result<usize, BTreeResourceError> {
        self.retained_backing_upper_bound()
    }
}

pub fn hashmap_conversion_requests(
    entries: usize,
) -> Result<HashMapConversionRequests, BTreeResourceError> {
    Layout::array::<Entry>(entries).map_err(|_| arithmetic())?;
    Ok(HashMapConversionRequests {
        entry: Layout::new::<Entry>(),
        entries,
        map_arc: (entries != 0).then(map_arc_layout).transpose()?,
    })
}

/// Charge the existing pairwise key comparisons and record movements plus
/// logical insertion work, independently of the sorting implementation.
pub fn hashmap_conversion_work_upper_bound(
    entries: usize,
    max_key_bytes: usize,
) -> Result<usize, BTreeResourceError> {
    let comparisons = mul(
        mul(entries, entries)?,
        add(mul(2, max_key_bytes)?, std::mem::size_of::<Entry>())?,
    )?;
    add(
        comparisons,
        btree::insertion_only::<String, String>(entries)?.cumulative_work_upper_bound,
    )
}
