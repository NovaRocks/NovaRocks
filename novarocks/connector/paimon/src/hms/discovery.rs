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

//! Only the shared client resolves metastore calls. The connector checks
//! ordinary Paimon registration and location before allowing SDK storage I/O.
use super::config::Discovery;
use crate::{catalog::ordinary, file_io::Warehouse};
use async_trait::async_trait;
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorRequestContext as Request,
};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind as Kind};
use novarocks_hive_metastore::{ErrorKind, MetastoreError, Table};
use novarocks_resource_api::ThriftServiceOrigin;
use std::{collections::BTreeSet, sync::Arc};

type Result<T> = std::result::Result<T, Error>;
const INPUT: &str = "org.apache.paimon.hive.mapred.PaimonInputFormat";
const OUTPUT: &str = "org.apache.paimon.hive.mapred.PaimonOutputFormat";

fn failure(e: MetastoreError) -> Error {
    Error::new(
        category(e.kind),
        format!("Paimon Hive Metastore {:?} failed ({:?})", e.method, e.kind),
    )
}
pub(super) fn category(kind: ErrorKind) -> Kind {
    use ErrorKind as K;
    match kind {
        K::Missing => Kind::NotFound,
        K::PermissionDenied => Kind::PermissionDenied,
        K::Cancelled => Kind::Cancelled,
        K::Deadline | K::Timeout => Kind::DeadlineExceeded,
        K::Admission => Kind::ResourceExhausted,
        K::InvalidRequest => Kind::InvalidRequest,
        K::UnknownMethod => Kind::Unsupported,
        K::InvalidObject | K::InvalidResponse => Kind::CorruptData,
        K::Connect | K::Transport | K::Metastore | K::Application | K::Worker => Kind::Unavailable,
    }
}

#[async_trait]
pub(crate) trait Directory: Send + Sync {
    fn endpoint(&self) -> &ThriftServiceOrigin;
    async fn databases(&self, ctx: &Request) -> Result<Vec<String>>;
    async fn names(&self, ctx: &Request, db: &str) -> Result<Vec<String>>;
    async fn lookup(&self, ctx: &Request, db: &str, table: &str) -> Result<Option<Table>>;
}

#[async_trait]
impl Directory for Discovery {
    fn endpoint(&self) -> &ThriftServiceOrigin {
        &self.origin
    }
    async fn databases(&self, ctx: &Request) -> Result<Vec<String>> {
        self.client.databases(ctx).await.map_err(failure)
    }
    async fn names(&self, ctx: &Request, db: &str) -> Result<Vec<String>> {
        Ok(self
            .client
            .tables(ctx, db)
            .await
            .map_err(failure)?
            .into_iter()
            .map(|t| t.name)
            .collect())
    }
    async fn lookup(&self, ctx: &Request, db: &str, table: &str) -> Result<Option<Table>> {
        self.client.table(ctx, db, table).await.map_err(failure)
    }
}

pub(crate) struct Registration {
    pub(crate) directory: Arc<dyn Directory>,
    pub(crate) root: Warehouse,
    pub(crate) request: Request,
}

fn unsupported() -> Error {
    Error::new(
        Kind::Unsupported,
        "expected a standard Paimon Hive Metastore table with an explicit storage location",
    )
}

pub(crate) fn authorized(root: &Warehouse, path: &str) -> Result<()> {
    if root.relative(path)?.is_empty() || path.contains('%') || path.ends_with('/') {
        return Err(Error::new(
            Kind::PermissionDenied,
            "Paimon registration requires an unambiguous table root under the authorized warehouse",
        ));
    }
    Ok(())
}

pub(super) fn location(table: &Table, root: &Warehouse) -> Result<String> {
    // HIVE-01 carries service capability restrictions without interpreting
    // them. Never bypass one by reading the registered object directly.
    if table.access_type.is_some()
        || table
            .required_read_capabilities
            .as_ref()
            .is_some_and(|v| !v.is_empty())
    {
        return Err(Error::new(
            Kind::PermissionDenied,
            "Paimon cannot satisfy additional HMS access restrictions",
        ));
    }
    let sd = table.storage.as_ref().ok_or_else(unsupported)?;
    if !matches!(
        table.table_type.as_deref(),
        Some("MANAGED_TABLE" | "EXTERNAL_TABLE")
    ) || table.temporary == Some(true)
        || table.original_view.is_some()
        || table.expanded_view.is_some()
        || sd.input_format.as_deref() != Some(INPUT)
        || sd.output_format.as_deref() != Some(OUTPUT)
        || sd
            .serde
            .as_ref()
            .and_then(|s| s.library.as_deref())
            .is_some_and(|s| s != "org.apache.paimon.hive.PaimonSerDe")
    {
        return Err(unsupported());
    }
    for properties in [
        table.parameters.as_ref(),
        sd.parameters.as_ref(),
        sd.serde.as_ref().and_then(|s| s.parameters.as_ref()),
    ]
    .into_iter()
    .flatten()
    {
        for (key, value) in properties {
            let key = key.to_ascii_lowercase();
            if key.contains("location")
                || key == "path"
                || key.ends_with(".path")
                || (key == "table_type" && !value.eq_ignore_ascii_case("paimon"))
                || (key == "storage_handler"
                    && value != "org.apache.paimon.hive.PaimonStorageHandler")
                || (key == "transactional" && !value.eq_ignore_ascii_case("false"))
            {
                return Err(unsupported());
            }
        }
    }
    let raw = sd
        .location
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(unsupported)?;
    let path = raw.strip_suffix('/').unwrap_or(raw);
    authorized(root, path)?;
    Ok(path.to_owned())
}

impl Registration {
    fn active(&self) -> Result<()> {
        self.request.original_operation_control().check_active()?;
        Ok(())
    }
    pub(crate) async fn databases(&self) -> Result<BTreeSet<String>> {
        self.active()?;
        let all = self.directory.databases(&self.request).await?;
        self.active()?;
        Ok(all.into_iter().filter(|name| ordinary(name)).collect())
    }

    pub(crate) async fn location(&self, db: &str, name: &str) -> Result<String> {
        self.active()?;
        if !ordinary(db) || !ordinary(name) {
            return Err(unsupported());
        }
        let table = self
            .directory
            .lookup(&self.request, db, name)
            .await?
            .ok_or_else(|| {
                Error::new(
                    Kind::NotFound,
                    "Paimon table is not registered in the selected Hive Metastore catalog",
                )
            })?;
        self.active()?;
        if !table.database.eq_ignore_ascii_case(db) || !table.name.eq_ignore_ascii_case(name) {
            return Err(unsupported());
        }
        location(&table, &self.root)
    }

    pub(crate) async fn tables(&self, db: &str) -> Result<Vec<String>> {
        self.active()?;
        if !ordinary(db) {
            return Err(unsupported());
        }
        let mut names = BTreeSet::new();
        for name in self.directory.names(&self.request, db).await? {
            self.active()?;
            if !ordinary(&name) {
                continue;
            }
            // Only registration rejections are omittable. A service failure
            // (including an unsupported RPC) must fail the entire listing.
            let table = match self.directory.lookup(&self.request, db, &name).await {
                Ok(Some(t)) => t,
                Ok(None) => continue,
                Err(e) if matches!(e.kind(), Kind::PermissionDenied | Kind::NotFound) => continue,
                Err(e) => return Err(e),
            };
            if !table.database.eq_ignore_ascii_case(db) || !table.name.eq_ignore_ascii_case(&name) {
                return Err(Error::new(
                    Kind::CorruptData,
                    "unexpected HMS listing identity",
                ));
            }
            if location(&table, &self.root).is_ok() {
                names.insert(name);
            }
        }
        self.active()?;
        Ok(names.into_iter().collect())
    }
}
