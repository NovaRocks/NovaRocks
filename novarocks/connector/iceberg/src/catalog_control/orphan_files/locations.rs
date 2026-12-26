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

//! Physical directory boundaries shared by MV storage DDL and orphan scans.

use novarocks_connector_api::connector::ConnectorMvStorageLocations;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, ConnectorStorageLocation};

use crate::commit::snapshot_lifecycle_helpers::reclamation::ObjectKey;

/// These addresses are for comparison only. They confer no listing or delete authority.
pub(super) struct StorageRoot(ObjectKey);

impl StorageRoot {
    fn parse(path: &str) -> Result<Self, ConnectorError> {
        // Never surface a signed location from a REST response in a diagnostic.
        ObjectKey::parse(path).map(Self).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Cannot determine a materialized view storage location",
            )
            .with_public_failure_detail()
        })
    }

    fn contains(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (ObjectKey::Local(root), ObjectKey::Local(path)) => path.starts_with(root),
            (ObjectKey::ObjectStore(a, root), ObjectKey::ObjectStore(b, path))
            | (ObjectKey::Hdfs(a, root), ObjectKey::Hdfs(b, path))
                if a == b =>
            {
                let mut parts = path.trim_end_matches('/').split('/');
                root.trim_end_matches('/')
                    .split('/')
                    .all(|part| parts.next() == Some(part))
            }
            _ => false,
        }
    }

    pub(super) fn exclude(&self, path: &str) -> Result<(), ConnectorError> {
        if self.contains(&Self::parse(path)?) {
            return Err(overlap());
        }
        Ok(())
    }

    fn exclude_writes(&self, other: &ConnectorMvStorageLocations) -> Result<(), ConnectorError> {
        for location in other.data.iter().chain(other.metadata.iter()) {
            self.exclude(&location.0)?;
        }
        Ok(())
    }
}

fn overlap() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "Materialized view storage locations or retained files overlap another object's cleanup scope",
    )
    .with_public_failure_detail()
}

/// The view location may be unknown until REST accepts a new view. A cleanup
/// always supplies its actual metadata file and checks retained paths as well.
pub fn validate_mv_storage_locations(
    table: &ConnectorMvStorageLocations,
    peer: Option<&ConnectorMvStorageLocations>,
    view_metadata: Option<&ConnectorStorageLocation>,
) -> Result<(), ConnectorError> {
    checked_roots(table, peer, view_metadata).map(|_| ())
}

pub(super) fn checked_roots(
    table: &ConnectorMvStorageLocations,
    peer: Option<&ConnectorMvStorageLocations>,
    view_metadata: Option<&ConnectorStorageLocation>,
) -> Result<(StorageRoot, Option<StorageRoot>), ConnectorError> {
    let root = StorageRoot::parse(&table.root.0)?;
    if let Some(view) = view_metadata {
        root.exclude(&view.0)?;
    }
    let Some(peer) = peer else {
        return Ok((root, None));
    };
    let peer_root = StorageRoot::parse(&peer.root.0)?;
    if root.contains(&peer_root) || peer_root.contains(&root) {
        return Err(overlap());
    }
    root.exclude_writes(peer)?;
    peer_root.exclude_writes(table)?;
    if let Some(view) = view_metadata {
        peer_root.exclude(&view.0)?;
    }
    Ok((root, Some(peer_root)))
}
