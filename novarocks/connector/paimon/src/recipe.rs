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

//! Portable facts for one scan. Selection is represented by the actual
//! snapshot rather than by dynamic options copied into the definition.
use crate::{
    access::{Installation, ManagedIo},
    catalog::{
        ordinary,
        view::{FrozenReadView, check_schema},
    },
    file_io::sdk_error,
};
use bytes::Bytes;
use novarocks_connector_types::{
    CatalogHandle, ConnectorError as Error, ConnectorErrorKind as Kind,
};
use paimon::{
    ReadBuilder, Table,
    catalog::Identifier,
    spec::{Snapshot, TableSchema},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fmt, sync::Arc};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Recipe {
    pub(crate) catalog: String,
    pub(crate) generation: [u8; 32],
    pub(crate) origin: [u8; 32],
    pub(crate) database: String,
    pub(crate) name: String,
    pub(crate) location: String,
    pub(crate) branch: String,
    pub(crate) schema: TableSchema,
    pub(crate) snapshot: Option<Snapshot>,
    pub(crate) projection: Vec<i32>,
    pub(crate) choices: crate::pushdown::Choices,
}

#[derive(Clone)]
pub struct PaimonReadView {
    pub(crate) recipe: Arc<Recipe>,
    pub(crate) encoded: Bytes,
    pub(crate) id: [u8; 32],
}

impl fmt::Debug for PaimonReadView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PaimonReadView")
            .field("schema", &self.schema_id())
            .field("snapshot", &self.snapshot_id())
            .field("columns", &self.recipe.projection.len())
            .finish_non_exhaustive()
    }
}

pub(crate) fn invalid() -> Error {
    Error::new(
        Kind::InvalidRequest,
        "invalid or incompatible Paimon scan facts",
    )
}

impl Recipe {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        check_schema(&self.schema)?;
        self.choices.check(&self.schema)?;
        if !ordinary(&self.database)
            || !ordinary(&self.name)
            || self.branch != "main"
            || self
                .schema
                .options()
                .get("path")
                .is_some_and(|p| p != &self.location)
            || crate::file_io::Warehouse::parse(&self.location).is_err()
        {
            return Err(invalid());
        }
        let ids: BTreeSet<_> = self.schema.fields().iter().map(|f| f.id()).collect();
        if ids.len() != self.schema.fields().len()
            || self.projection.iter().any(|id| !ids.contains(id))
        {
            return Err(invalid());
        }
        if let Some(s) = &self.snapshot {
            if s.id() <= 0
                || s.schema_id() < 0
                || s.schema_id() > self.schema.id()
                || s.base_manifest_list().is_empty()
                || s.delta_manifest_list().is_empty()
            {
                return Err(invalid());
            }
            if s.properties().is_some_and(|p| {
                p.keys().any(|k| {
                    let key = k.to_ascii_lowercase();
                    [
                        "secret",
                        "credential",
                        "password",
                        "token",
                        "access-key",
                        "access.key",
                        "authorization",
                    ]
                    .iter()
                    .any(|v| key.contains(v))
                })
            }) {
                return Err(Error::new(
                    Kind::Unsupported,
                    "Paimon snapshot contains private properties",
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn matches(&self, handle: &CatalogHandle) -> bool {
        self.catalog == handle.catalog_name().as_str()
            && &self.generation == handle.version().as_bytes()
    }
}

impl PaimonReadView {
    pub(crate) fn freeze(
        view: &FrozenReadView,
        handle: &CatalogHandle,
        projection: Vec<i32>,
    ) -> Result<Self, Error> {
        let t = &view.table;
        if t.identity.catalog_name != *handle.catalog_name() {
            return Err(invalid());
        }
        Self::encode(Recipe {
            catalog: handle.catalog_name().as_str().to_owned(),
            generation: *handle.version().as_bytes(),
            origin: t.origin,
            database: t.identity.namespace.to_string(),
            name: t.identity.table.to_string(),
            location: t.location.clone(),
            branch: t.branch.clone(),
            schema: view.schema.as_ref().clone(),
            snapshot: view.snapshot.as_deref().cloned(),
            projection,
            choices: Default::default(),
        })
    }
    pub(crate) fn encode(recipe: Recipe) -> Result<Self, Error> {
        recipe.validate()?;
        let raw = serde_json::to_vec(&recipe).map_err(|_| invalid())?;
        let id = Sha256::digest(&raw).into();
        Ok(Self {
            recipe: Arc::new(recipe),
            encoded: raw.into(),
            id,
        })
    }
    pub(crate) fn decode(
        encoded: Bytes,
        id: [u8; 32],
        handle: &CatalogHandle,
    ) -> Result<Self, Error> {
        if <[u8; 32]>::from(Sha256::digest(&encoded)) != id {
            return Err(invalid());
        }
        let recipe: Recipe = serde_json::from_slice(&encoded).map_err(|_| invalid())?;
        if !recipe.matches(handle) {
            return Err(invalid());
        }
        recipe.validate()?;
        Ok(Self {
            recipe: Arc::new(recipe),
            encoded,
            id,
        })
    }
    pub fn snapshot_id(&self) -> Option<i64> {
        self.recipe.snapshot.as_ref().map(Snapshot::id)
    }
    pub fn schema_id(&self) -> i64 {
        self.recipe.schema.id()
    }
    pub fn projection(&self) -> &[i32] {
        &self.recipe.projection
    }
    pub fn recipe_id(&self) -> [u8; 32] {
        self.id
    }
    pub fn project(&self, columns: Vec<i32>) -> Result<Self, Error> {
        Self::encode(Recipe {
            choices: crate::pushdown::Choices {
                narrow: !columns.is_empty(),
                ..self.recipe.choices.clone()
            },
            projection: columns,
            ..self.recipe.as_ref().clone()
        })
    }
    pub(crate) fn table(&self, install: &Installation, io: &ManagedIo) -> Result<Table, Error> {
        let r = &self.recipe;
        let root = install.warehouse();
        let allowed = if install.metastore().is_some() {
            crate::hms::discovery::authorized(root, &r.location)?;
            true
        } else {
            root.relative(&r.location)? == format!("{}.db/{}", r.database, r.name)
        };
        if !r.matches(install.handle()) || !allowed {
            return Err(Error::new(
                Kind::PermissionDenied,
                "Paimon scan belongs to another catalog",
            ));
        }
        let table = Table::from_resolved_schema(
            io.sdk().clone(),
            Identifier::new(&r.database, &r.name),
            r.location.clone(),
            r.schema.clone(),
            r.branch.clone(),
        )
        .map_err(sdk_error)?;
        Ok(table.copy_with_pinned_snapshot(r.snapshot.as_ref()))
    }
    pub(crate) fn builder<'a>(&self, table: &'a Table) -> Result<ReadBuilder<'a>, Error> {
        let mut builder = self.projected_builder(table)?;
        crate::pushdown::configure(&mut builder, self.recipe.choices.filter.clone(), None);
        Ok(builder)
    }
    pub(crate) fn projected_builder<'a>(&self, table: &'a Table) -> Result<ReadBuilder<'a>, Error> {
        let mut builder = table.new_read_builder();
        if self.recipe.choices.narrow && !self.projection().is_empty() {
            let inputs = self.inputs()?;
            let names: Vec<_> = inputs.iter().map(|k| k.name()).collect();
            builder.with_projection(&names).map_err(sdk_error)?;
        }
        Ok(builder)
    }
}
