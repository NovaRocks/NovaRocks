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

//! Separate the original definition from the exact read view. Neither value
//! carries a storage client, a credential, or a callback into the catalog.
use super::*;
use crate::file_io::sdk_error;
use novarocks_connector_types::ConnectorIdentity;
use paimon::{
    Table,
    catalog::Identifier,
    spec::{Snapshot, TableSchema, TableType},
    table::SchemaManager,
};
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub(crate) struct AuthorizedTable {
    pub(crate) identity: ConnectorTableIdentity,
    pub(crate) location: String,
    pub(crate) branch: String,
    pub(crate) origin: [u8; 32],
    pub(crate) schema: Arc<TableSchema>,
}

#[derive(Clone)]
pub(crate) struct FrozenReadView {
    pub(crate) historical: bool,
    pub(crate) table: Arc<AuthorizedTable>,
    pub(crate) schema: Arc<TableSchema>,
    // None means that the SDK resolved an empty table, never "resolve later".
    pub(crate) snapshot: Option<Arc<Snapshot>>,
}

#[derive(Clone)]
pub(crate) struct Binding {
    pub(crate) key: LocalConnectorBindingKey,
    pub(crate) reader: ConnectorIdentity,
    pub(crate) view: FrozenReadView,
}

fn invalid() -> Error {
    Error::new(Kind::CorruptData, "invalid Paimon table definition")
}

pub(super) fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "Paimon requires a supported ordinary current table",
    )
}

pub(crate) fn check_schema(schema: &TableSchema) -> Result<()> {
    if schema.id() < 0 || schema.fields().is_empty() {
        return Err(invalid());
    }
    if schema.core_options().table_type().map_err(|_| invalid())? != TableType::Table {
        return Err(unsupported());
    }
    crate::options::check_model(schema)?;
    // Only SDK options with table-local read semantics are portable. Do not
    // copy unknown options, selectors or storage configuration into a handle.
    for key in schema.options().keys() {
        if !matches!(
            key.as_str(),
            "type"
                | "bucket"
                | "bucket-key"
                | "primary-key"
                | "file.format"
                | "file.compression"
                | "manifest.compression"
                | "manifest.format"
                | "manifest.delete-file-drop-stats"
                | "metadata.stats-mode"
                | "postpone.batch-write-fixed-bucket"
                | "write-only"
                | "deletion-vectors.enabled"
                | "deletion-vectors.merge-on-read"
                | "sequence.field.sort-order"
                | "merge-engine"
                | "sequence.field"
                | "changelog-producer"
                | "partition.default-name"
                | "target-file-size"
                | "source.split.target-size"
                | "source.split.open-file-cost"
                | "compaction.min.file-num"
                | "snapshot.num-retained.min"
                | "snapshot.num-retained.max"
                | "snapshot.time-retained"
                | "path"
        ) && !(key.starts_with("fields.") && key.ends_with(".aggregate-function"))
        {
            return Err(unsupported());
        }
    }
    let mut names = std::collections::BTreeSet::new();
    for field in schema.fields() {
        if field.id() < 0 || field.name().is_empty() || !names.insert(field.name().to_lowercase()) {
            return Err(invalid());
        }
    }
    Ok(())
}

fn object_fingerprint(location: &str, branch: &str, first: &TableSchema) -> Result<[u8; 32]> {
    // Managed object metadata does not expose an mtime to Table::uuid().
    // Treat recycling the earliest schema as an identity change. Identical
    // recreations at the same location still require external retention.
    let mut value = serde_json::to_value((location, branch, first)).map_err(|_| invalid())?;
    value.sort_all_objects();
    Ok(Sha256::digest(serde_json::to_vec(&value).map_err(|_| invalid())?).into())
}

impl AuthorizedTable {
    pub(crate) fn open(&self, io: &ManagedIo) -> Result<Table> {
        let name = Identifier::new(
            self.identity.namespace.as_ref(),
            self.identity.table.as_ref(),
        );
        Table::from_resolved_schema(
            io.sdk().clone(),
            name,
            self.location.clone(),
            self.schema.as_ref().clone(),
            self.branch.clone(),
        )
        .map_err(|_| invalid())
    }
}

impl Session {
    pub(super) async fn authorize(
        &self,
        identity: ConnectorTableIdentity,
    ) -> Result<AuthorizedTable> {
        if crate::system_read::suffix(&identity.table).is_some() {
            return Err(Error::new(
                Kind::Unsupported,
                "Paimon system reads require bounded SDK materialization and metadata column authorization",
            ));
        }
        let location = self.location(&identity).await?;
        let manager = SchemaManager::new(self.io.sdk().clone(), location.clone());
        let ids = manager.list_all_ids().await.map_err(sdk_error)?;
        let Some((&first, &last)) = ids.first().zip(ids.last()) else {
            if self.registration.is_some() {
                return Err(Error::new(
                    Kind::CorruptData,
                    "registered Paimon table has no schema at its authorized location",
                ));
            }
            return Err(Error::new(Kind::NotFound, "Paimon table does not exist"));
        };
        let schema = manager.schema(last).await.map_err(sdk_error)?;
        check_schema(&schema)?;
        if schema.id() != last || first < 0 {
            return Err(invalid());
        }
        if schema
            .options()
            .get("path")
            .is_some_and(|path| path != &location)
        {
            return Err(Error::new(
                Kind::PermissionDenied,
                "conflicting Paimon table location",
            ));
        }
        let initial = manager.schema(first).await.map_err(sdk_error)?;
        if initial.id() != first {
            return Err(invalid());
        }
        let branch = "main".to_string();
        let origin = object_fingerprint(&location, &branch, &initial)?;
        let table = AuthorizedTable {
            identity,
            location,
            branch,
            origin,
            schema,
        };
        table.open(&self.io)?;
        Ok(table)
    }

    pub(super) async fn current(&self, authorized: AuthorizedTable) -> Result<FrozenReadView> {
        let table = authorized.open(&self.io)?;
        let snapshot = table.resolve_read_snapshot().await.map_err(sdk_error)?;
        if let Some(data) = &snapshot {
            if data.schema_id() > authorized.schema.id() {
                return Err(Error::new(
                    Kind::Unavailable,
                    "Paimon schema changed during capture",
                ));
            }
            if data.id() <= 0
                || data.schema_id() < 0
                || data.base_manifest_list().is_empty()
                || data.delta_manifest_list().is_empty()
            {
                return Err(invalid());
            }
        }
        Ok(FrozenReadView {
            historical: false,
            schema: authorized.schema.clone(),
            table: Arc::new(authorized),
            snapshot: snapshot.map(Arc::new),
        })
    }
}

impl FrozenReadView {
    pub(crate) fn revision(&self) -> Result<Vec<u8>> {
        // Equal numbers only alias when the complete frozen facts agree.
        let mut value = serde_json::to_value((
            self.historical,
            self.table.origin,
            &self.table.location,
            &self.table.branch,
            self.schema.as_ref(),
            self.snapshot.as_deref(),
        ))
        .map_err(|_| invalid())?;
        value.sort_all_objects();
        Ok(Sha256::digest(serde_json::to_vec(&value).map_err(|_| invalid())?).to_vec())
    }
    pub(super) fn reauthorize(&self, next: &Self) -> Result<()> {
        let a = &self.table;
        let b = &next.table;
        if a.identity != b.identity
            || a.origin != b.origin
            || a.location != b.location
            || a.branch != b.branch
            || a.schema.id() > b.schema.id()
            || (a.schema.id() == b.schema.id() && a.schema != b.schema)
            || match (&self.snapshot, &next.snapshot) {
                (Some(x), Some(y)) if self.historical => x.id() == y.id() && x != y,
                (Some(x), Some(y)) => x.id() > y.id() || (x.id() == y.id() && x != y),
                (Some(_), None) => true,
                _ => false,
            }
        {
            return Err(Error::new(
                Kind::Unavailable,
                "Paimon statement input is no longer available",
            ));
        }
        Ok(())
    }
}
