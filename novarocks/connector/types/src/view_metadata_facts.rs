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

use crate::{ConnectorError, ConnectorErrorKind, ConnectorViewDefinition, ConnectorViewIdentity};
use std::sync::Arc;

/// First registered relation in the namespace's physical table and view lists.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectorNamespaceOccupancy {
    Empty,
    PublicRelation,
    PrivateMvStorage,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorStorageTableIdentifier {
    pub namespace: Arc<[Arc<str>]>,
    pub name: Arc<str>,
    pub catalog: Option<Arc<str>>,
}

/// Effective endpoints of the bound catalog session and the local declaration
/// that its server persists a storage-table identifier on view versions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ConnectorViewCapabilities {
    pub list: bool,
    pub load: bool,
    pub create: bool,
    pub commit: bool,
    pub drop: bool,
    pub rename: bool,
    pub storage_table: bool,
}

/// Actual connector location. Paths can contain credentials or signed queries.
#[derive(Clone, Eq, PartialEq)]
pub struct ConnectorStorageLocation(pub Arc<str>);

impl std::fmt::Debug for ConnectorStorageLocation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConnectorStorageLocation(<redacted>)")
    }
}

/// A load can identify a view even if its SQL definition cannot be consumed
/// locally. In particular, a foreign dialect never prevents metadata DDL.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorCurrentView {
    pub identity: ConnectorViewIdentity,
    pub version: ConnectorIcebergViewVersion,
    pub version_timestamp_ms: Option<i64>,
    pub kind: ConnectorObjectKind,
    /// None when the response could only be identified.
    pub metadata_location: Option<ConnectorStorageLocation>,
    /// Connector provenance used only to reconcile the original CREATE.
    pub creation_operation: Option<crate::ConnectorMutationOperationId>,
    pub storage_catalog_present: bool,
    pub metadata: Result<ConnectorViewMetadataValue, ConnectorError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorMvInventoryTablePage {
    pub tables: Vec<super::ConnectorTableIdentity>,
    pub next_page_token: Option<Arc<str>>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorMvStorageReferenceSearch {
    Referenced {
        /// Exact connector components, including namespaces SQL cannot address.
        namespace: Arc<[Arc<str>]>,
        view: Arc<str>,
        version: ConnectorIcebergViewVersion,
    },
    CompleteNoReference,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorViewListPage {
    pub views: Vec<ConnectorViewIdentity>,
    /// Absence is the original terminal page. A failed page has no token.
    pub next_page_token: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorClassifiedViewEntry {
    pub view: ConnectorViewIdentity,
    pub kind: Result<ConnectorObjectKind, ConnectorError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorClassifiedViewPage {
    pub views: Vec<ConnectorClassifiedViewEntry>,
    pub next_page_token: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConnectorObjectKind {
    Table,
    View,
    MaterializedView {
        storage_table: ConnectorStorageTableIdentifier,
    },
}

/// A stored view carries the literal owner name, never cached group membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ViewExecutionMode {
    Definer { owner: Arc<str> },
    Invoker,
}

/// The original Iceberg view object and numeric version. Its declaration
/// version token is retained separately because Iceberg can reuse a version ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectorIcebergViewVersion {
    pub uuid: [u8; 16],
    pub version_id: i32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
// Design: ADR-0218 (docs/adr/ADR-0218-sql-output-declarations-and-stored-view-analysis.md)
pub struct ConnectorViewMetadataValue {
    pub execution_mode: ViewExecutionMode,
    pub identity: ConnectorViewIdentity,
    pub definition: ConnectorViewDefinition,
    /// Immutable connector identity for the same observed definition/schema.
    pub version: Arc<str>,
    pub iceberg_version: Option<ConnectorIcebergViewVersion>,
    pub comment: Option<Arc<str>>,
    pub properties: Vec<(Arc<str>, Arc<str>)>,
}

impl ConnectorViewMetadataValue {
    pub fn try_new(
        execution_mode: ViewExecutionMode,
        identity: ConnectorViewIdentity,
        definition: ConnectorViewDefinition,
        version: Arc<str>,
        iceberg_version: Option<ConnectorIcebergViewVersion>,
        comment: Option<Arc<str>>,
        mut properties: Vec<(Arc<str>, Arc<str>)>,
    ) -> Result<Self, ConnectorError> {
        definition
            .validate_output_declaration()
            .map_err(|message| ConnectorError::new(ConnectorErrorKind::CorruptData, message))?;
        if version.is_empty()
            || definition.raw_sql.is_empty()
            || definition.default_namespace.is_empty()
            || definition
                .default_catalog
                .as_ref()
                .is_some_and(|catalog| catalog.is_empty())
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "connector view metadata contains an empty definition source or context",
            ));
        }
        properties.sort_by(|left, right| left.0.cmp(&right.0));
        if properties
            .windows(2)
            .any(|pair| pair[0].0.as_ref() == pair[1].0.as_ref())
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "connector view metadata contains duplicate property keys",
            ));
        }
        Ok(Self {
            execution_mode,
            identity,
            definition,
            version,
            iceberg_version,
            comment,
            properties,
        })
    }
}
