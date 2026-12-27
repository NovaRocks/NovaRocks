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

use std::sync::Arc;

use bytes::Bytes;

use super::{CatalogName, ConnectorError, ConnectorErrorKind, ConnectorTableObjectId};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorTableHandle {
    owner: CatalogName,
    payload: Bytes,
}

impl ConnectorTableHandle {
    pub fn try_new(owner: CatalogName, payload: Bytes) -> Result<Self, ConnectorError> {
        Ok(Self { owner, payload })
    }

    pub fn owner(&self) -> &CatalogName {
        &self.owner
    }

    pub fn payload(&self) -> &Bytes {
        &self.payload
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorScanHandle {
    owner: CatalogName,
    payload: Bytes,
}

impl ConnectorScanHandle {
    pub fn try_new(owner: CatalogName, payload: Bytes) -> Result<Self, ConnectorError> {
        Ok(Self { owner, payload })
    }

    pub fn owner(&self) -> &CatalogName {
        &self.owner
    }

    pub fn payload(&self) -> &Bytes {
        &self.payload
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorSplit {
    owner: CatalogName,
    split_id: Arc<str>,
    payload: Bytes,
    estimated_bytes: Option<u64>,
}

impl ConnectorSplit {
    pub fn try_new(
        owner: CatalogName,
        split_id: impl Into<Arc<str>>,
        payload: Bytes,
        estimated_bytes: Option<u64>,
    ) -> Result<Self, ConnectorError> {
        let split_id = split_id.into();
        if split_id.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector split ID must not be empty",
            ));
        }
        Ok(Self {
            owner,
            split_id,
            payload,
            estimated_bytes,
        })
    }

    pub fn owner(&self) -> &CatalogName {
        &self.owner
    }

    pub fn split_id(&self) -> &str {
        &self.split_id
    }

    pub fn payload(&self) -> &Bytes {
        &self.payload
    }

    pub const fn estimated_bytes(&self) -> Option<u64> {
        self.estimated_bytes
    }
}

/// The hard bound on how many files one pinned read may name.
pub const MAX_CONNECTOR_PINNED_FILES: usize = 4096;

/// Exactly the files one connector-frozen cohort reads, at the relation version
/// they were frozen at.
///
/// This is a set the connector mints while preparing its own mutation or
/// rewrite; the engine only carries it back to that connector. It is named
/// rather than described because the cohort's commit replaces precisely these
/// files: a read narrowed by a predicate, a size threshold, or a re-derived
/// selection would let the read and the commit disagree, which corrupts the
/// relation instead of returning a wrong answer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorPinnedFileSet {
    namespace: Arc<str>,
    table: Arc<str>,
    object_id: ConnectorTableObjectId,
    version_ordinal: i64,
    schema_id: i32,
    files: Vec<Arc<str>>,
}

impl ConnectorPinnedFileSet {
    /// The relation is named here, and not recovered from whatever synthetic
    /// name the engine planned the cohort under: only the connector knows
    /// which relation its own frozen files belong to.
    ///
    /// `version_ordinal` is the connector's own version identity, exactly as
    /// `ConnectorWritePreparation::base_version_ordinal` reports it.
    ///
    /// The schema is the projection selected for this object when the
    /// cohort was planned. It can differ from the schema of its data version.
    /// Both identifiers are connector facts, carried unchanged by the engine.
    ///
    /// An empty set is legal and reads no rows. The files are sorted and
    /// deduplicated here so one pinned read has one spelling everywhere.
    pub fn try_new<F: AsRef<str>>(
        namespace: impl AsRef<str>,
        table: impl AsRef<str>,
        object_id: ConnectorTableObjectId,
        version_ordinal: i64,
        schema_id: i32,
        files: impl IntoIterator<Item = F>,
    ) -> Result<Self, ConnectorError> {
        let namespace = namespace.as_ref();
        let table = table.as_ref();
        if namespace.is_empty() || table.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector pinned file set requires a complete relation name",
            ));
        }
        let mut sorted = Vec::new();
        for file in files {
            let file = file.as_ref();
            if file.is_empty() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "connector pinned file identity must not be empty",
                ));
            }
            sorted.push(Arc::<str>::from(file));
        }
        sorted.sort();
        let named = sorted.len();
        sorted.dedup();
        if sorted.len() != named {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector pinned file set names the same file more than once",
            ));
        }
        if sorted.len() > MAX_CONNECTOR_PINNED_FILES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "connector pinned file count exceeds the hard limit",
            ));
        }
        Ok(Self {
            namespace: Arc::from(namespace),
            table: Arc::from(table),
            object_id,
            version_ordinal,
            schema_id,
            files: sorted,
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn object_id(&self) -> &ConnectorTableObjectId {
        &self.object_id
    }

    pub const fn schema_id(&self) -> i32 {
        self.schema_id
    }

    pub const fn version_ordinal(&self) -> i64 {
        self.version_ordinal
    }

    pub fn files(&self) -> &[Arc<str>] {
        &self.files
    }
}
