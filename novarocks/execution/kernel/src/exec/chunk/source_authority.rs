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

use arrow::array::RecordBatch;
use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{ConnectorOutputMemoryToken, SharedSourceHold};

/// Borrows only the authorities actually attached to one Chunk. Construction
/// stays beside its private owner fields; no byte or buffer identity is used.
#[derive(Clone, Copy)]
pub(crate) struct ChunkSourceAuthorityRef<'a> {
    scan: Option<&'a Arc<RecordBatch>>,
    connector: Option<&'a Arc<Mutex<ConnectorOutputMemoryToken>>>,
    shared_connector: Option<&'a Arc<Vec<SharedSourceHold>>>,
}

impl<'a> ChunkSourceAuthorityRef<'a> {
    pub(super) fn from_attached(
        connector: Option<&'a Arc<Mutex<ConnectorOutputMemoryToken>>>,
        shared_connector: Option<&'a Arc<Vec<SharedSourceHold>>>,
    ) -> Self {
        Self {
            scan: None,
            connector,
            shared_connector,
        }
    }

    pub(super) fn for_scan(batch: &'a Arc<RecordBatch>) -> Self {
        Self {
            scan: Some(batch),
            connector: None,
            shared_connector: None,
        }
    }

    pub(crate) fn is_attached(self) -> bool {
        self.scan.is_some() || self.connector.is_some() || self.shared_connector.is_some()
    }

    /// Shares the original charge without allocation, transfer or a new
    /// reservation. Attaching this handle to escaping buffers is a separate
    /// operation, with its own admission and writer handoff obligations.
    #[allow(
        dead_code,
        reason = "Prepared internal capture port; production callers only borrow"
    )]
    pub(crate) fn capture(self) -> Option<ChunkSourceAuthority> {
        self.is_attached().then(|| ChunkSourceAuthority {
            scan: self.scan.cloned(),
            _connector: self.connector.map(Arc::clone),
            _shared_connector: self.shared_connector.map(Arc::clone),
        })
    }

    #[cfg(test)]
    pub(crate) fn strong_counts(self) -> (Option<usize>, Option<usize>) {
        (
            self.shared_connector.map(Arc::strong_count),
            self.connector.map(Arc::strong_count),
        )
    }

    #[cfg(test)]
    pub(crate) fn owner_identity(self) -> (Option<usize>, Option<usize>) {
        (
            self.shared_connector
                .map(|owner| Arc::as_ptr(owner) as usize),
            self.connector.map(|owner| Arc::as_ptr(owner) as usize),
        )
    }
}

/// Fixed-size original owner handles. Their existing last-Arc Drop releases
/// the original charge. This grants no split, shrink or transfer capability.
#[derive(Clone)]
#[allow(
    dead_code,
    reason = "Prepared capture handle; not installed on production output buffers"
)]
pub(crate) struct ChunkSourceAuthority {
    scan: Option<Arc<RecordBatch>>,
    _connector: Option<Arc<Mutex<ConnectorOutputMemoryToken>>>,
    _shared_connector: Option<Arc<Vec<SharedSourceHold>>>,
}

impl ChunkSourceAuthority {
    pub(super) fn borrowed(&self) -> ChunkSourceAuthorityRef<'_> {
        if let Some(batch) = &self.scan {
            return ChunkSourceAuthorityRef::for_scan(batch);
        }
        ChunkSourceAuthorityRef::from_attached(
            self._connector.as_ref(),
            self._shared_connector.as_ref(),
        )
    }
}
