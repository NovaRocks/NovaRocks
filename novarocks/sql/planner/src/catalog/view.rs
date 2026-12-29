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

//! Immutable declaration read from one exact stored-view version.

use novarocks_catalog_types::naming::TableIdentity;
use novarocks_scalar_types::{CanonicalFactWriter, FunctionValueType};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlViewColumn {
    pub name: Arc<str>,
    pub value_type: FunctionValueType,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlViewOrigin {
    Session,
    Iceberg { uuid: [u8; 16], version_id: i32 },
    External,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlViewDialect {
    Trino,
}

impl SqlViewDialect {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Trino => "trino",
        }
    }
}

/// One view encountered during analysis of a materialized view definition.
/// The stored version token remains distinct from an Iceberg version number.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlMvViewDependency {
    pub materialized: bool,
    identity: TableIdentity,
    origin: SqlViewOrigin,
    depth: u32,
    dialect: SqlViewDialect,
    version: Arc<str>,
    canonical: Arc<[u8]>,
}

impl SqlMvViewDependency {
    pub fn try_from_definition(view: &SqlViewDefinition, depth: u32) -> Result<Self, &'static str> {
        let mut writer = CanonicalFactWriter::new("novarocks.mv-view-dependency", 1);
        writer.text(&view.identity.catalog);
        match view.origin {
            SqlViewOrigin::Session => {
                writer.u32(1);
                writer.text(&view.identity.namespace);
                writer.text(&view.identity.table);
            }
            SqlViewOrigin::Iceberg { uuid, version_id } => {
                writer.u32(2);
                writer.bytes(&uuid);
                writer.i32(version_id);
            }
            SqlViewOrigin::External => {
                return Err("Materialized view source has no exact Connector view identity");
            }
        }
        writer.u32(depth);
        writer.text(view.dialect.as_str());
        writer.text(&view.version);
        Ok(Self {
            materialized: view.materialized,
            identity: view.identity.clone(),
            origin: view.origin,
            depth,
            dialect: view.dialect,
            version: view.version.clone(),
            canonical: writer.finish().into(),
        })
    }

    pub fn identity(&self) -> &TableIdentity {
        &self.identity
    }

    pub const fn depth(&self) -> u32 {
        self.depth
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub const fn iceberg_version(&self) -> Option<([u8; 16], i32)> {
        match self.origin {
            SqlViewOrigin::Iceberg { uuid, version_id } => Some((uuid, version_id)),
            SqlViewOrigin::Session | SqlViewOrigin::External => None,
        }
    }

    pub const fn dialect(&self) -> &'static str {
        self.dialect.as_str()
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        &self.canonical
    }
}

/// Pure facts only: this value carries no catalog lease or I/O capability.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlViewDefinition {
    pub materialized: bool,
    pub execution_mode: novarocks_connector_types::ViewExecutionMode,
    pub identity: TableIdentity,
    pub origin: SqlViewOrigin,
    pub dialect: SqlViewDialect,
    pub version: Arc<str>,
    pub raw_sql: Arc<str>,
    pub default_catalog: Arc<str>,
    pub default_database: Arc<str>,
    pub columns: Arc<[SqlViewColumn]>,
}

impl SqlViewDefinition {
    pub fn validate(&self) -> Result<(), String> {
        if self.version.is_empty()
            || self.raw_sql.is_empty()
            || self.default_catalog.is_empty()
            || self.default_database.is_empty()
            || self.identity.catalog.is_empty()
            || self.identity.namespace.is_empty()
            || self.identity.table.is_empty()
            || self.columns.is_empty()
        {
            return Err(
                "stored view facts have an empty identity, source, context, or declaration".into(),
            );
        }
        let mut names = std::collections::HashSet::new();
        for column in self.columns.iter() {
            if column.name.is_empty() || !names.insert(column.name.to_lowercase()) {
                return Err(
                    "stored view facts have an empty or duplicate declared column name".into(),
                );
            }
        }
        Ok(())
    }
}
