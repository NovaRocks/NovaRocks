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

use super::{ConnectorError, IcebergColumnHandle, PredicateCheck, TupleDomain, unsupported};

/// Frozen scan assignments followed by the equality keys of this split.
/// Delete verification already returns keys once each in table order. A key
/// may also have one or more independent assignments in the scan.
pub(super) struct ScanLayout {
    handles: Vec<IcebergColumnHandle>,
    prefix_len: usize,
}

impl ScanLayout {
    pub(super) fn new(mut scan: Vec<IcebergColumnHandle>, keys: &[IcebergColumnHandle]) -> Self {
        let prefix_len = scan.len();
        scan.extend_from_slice(keys);
        Self {
            handles: scan,
            prefix_len,
        }
    }

    pub(super) fn handles(&self) -> &[IcebergColumnHandle] {
        &self.handles
    }

    pub(super) fn prefix_len(&self) -> usize {
        self.prefix_len
    }

    pub(super) fn split<'a, T>(&self, columns: &'a [T]) -> (&'a [T], &'a [T]) {
        columns.split_at(self.prefix_len)
    }

    /// Match the first assignment of the complete handle, as the FE does
    /// when freezing the scan. A delete key cannot supply a missing assignment.
    pub(super) fn predicate_checks(
        &self,
        predicate: &TupleDomain<IcebergColumnHandle>,
    ) -> Result<Vec<PredicateCheck>, ConnectorError> {
        let (scan, _) = self.split(&self.handles);
        let domains = predicate.domains().ok_or_else(|| {
            super::invalid("iceberg scan opened a split whose effective predicate is unsatisfiable")
        })?;
        domains
            .iter()
            .map(|(column, domain)| {
                let channel = scan
                    .iter()
                    .position(|handle| handle == column)
                    .ok_or_else(|| {
                        unsupported(format!(
                            "iceberg scan constrains field id {} that its page does not produce",
                            column.base_field_id()
                        ))
                    })?;
                Ok(PredicateCheck {
                    channel,
                    domain: domain.clone(),
                })
            })
            .collect()
    }
}
