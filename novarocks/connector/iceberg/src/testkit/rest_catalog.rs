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

//! A local REST catalog backed by the upstream Iceberg in-memory namespace.

use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex as StdMutex, OnceLock, mpsc};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{Mutex, OnceCell, oneshot};

use crate::iceberg::io::FileIO;
use crate::iceberg::memory::MemoryCatalogBuilder;
use crate::iceberg::spec::{FormatVersion, TableMetadata, TableMetadataBuilder};
use crate::iceberg::table::Table;
use crate::iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, MemoryCatalog, MetadataLocation, NamespaceIdent,
    Result, TableCreation, TableIdent, TableRequirement, TableUpdate,
};
use crate::rest_protocol::wire::{
    CommitTableRequest, CreateNamespaceRequest, CreateTableRequest, LoadTableResult,
    NamespaceResponse,
};

use super::http::{RecordedRequest, Reply, Script, TestServer};

/// A stateful loopback REST server with a disposable local warehouse.
pub struct RestTestCatalog {
    server: TestServer,
    warehouse: String,
    directory: tempfile::TempDir,
    responses: Arc<StdMutex<Vec<(RecordedRequest, u16)>>>,
}

impl RestTestCatalog {
    /// Start an empty, independent catalog.
    pub fn start() -> Self {
        Self::with_script(Script::new())
    }

    /// Explicit script entries take precedence over the stateful catalog.
    pub fn with_script(script: Script) -> Self {
        Self::start_with(script, |_| None)
    }

    /// Let a test override selected requests before the catalog handles them.
    pub fn with_interceptor(
        intercept: impl Fn(&RecordedRequest) -> Option<Reply> + Send + Sync + 'static,
    ) -> Self {
        Self::start_with(Script::new(), intercept)
    }

    fn start_with(
        script: Script,
        intercept: impl Fn(&RecordedRequest) -> Option<Reply> + Send + Sync + 'static,
    ) -> Self {
        let directory = tempfile::tempdir().expect("REST test warehouse");
        let warehouse = url::Url::from_directory_path(directory.path())
            .expect("absolute REST test warehouse")
            .as_str()
            .trim_end_matches('/')
            .to_owned();
        let warehouse_for_handler = warehouse.clone();
        let state = OnceCell::new();
        let responses = Arc::new(StdMutex::new(Vec::new()));
        let record = Arc::clone(&responses);
        let server = TestServer::start(script.otherwise(move |request| {
            if let Some(reply) = intercept(request) {
                return reply;
            }
            runtime().block_on(async {
                let state = state
                    .get_or_init(|| async {
                        Mutex::new(CatalogState::new(warehouse_for_handler.clone()).await)
                    })
                    .await;
                let mut catalog = state.lock().await;
                let reply = catalog.handle(request).await.unwrap_or_else(error_reply);
                if request.method == "POST"
                    && request.path().contains("/tables/")
                    && let Reply::Respond(response) = &reply
                {
                    record
                        .lock()
                        .unwrap()
                        .push((request.clone(), response.status));
                }
                reply
            })
        }));
        Self {
            server,
            warehouse,
            directory,
            responses,
        }
    }

    /// URL supplied to the real REST client.
    pub fn uri(&self) -> String {
        self.server.url()
    }

    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    pub fn path(&self) -> &Path {
        self.directory.path()
    }

    /// Local development catalog definition used by the production adapter.
    pub fn catalog_properties(&self) -> [(String, String); 3] {
        [
            ("iceberg.catalog.type".into(), "rest".into()),
            ("uri".into(), self.uri()),
            ("iceberg.catalog.warehouse".into(), self.warehouse.clone()),
        ]
    }

    /// Seed an external table without an append. SQL CREATE also publishes
    /// an empty snapshot, so it cannot exercise the no-snapshot read path.
    pub async fn create_snapshotless_table(
        &self,
        namespace: &str,
        name: &str,
        version: u8,
        schema: serde_json::Value,
    ) {
        let mut url = url::Url::parse(&self.uri()).expect("fixture URL");
        url.path_segments_mut().expect("fixture URL path").extend([
            "v1",
            "namespaces",
            namespace,
            "tables",
        ]);
        let body = json!({
            "name": name,
            "schema": schema,
            "properties": {"format-version": version.to_string()},
            "stage-create": false
        });
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("fixture HTTP client")
            .post(url)
            .header("content-type", "application/json")
            .body(body.to_string())
            .send()
            .await
            .expect("create fixture table")
            .error_for_status()
            .expect("fixture creation accepted");
        let bytes = response.bytes().await.expect("fixture table response");
        let created: LoadTableResult = serde_json::from_slice(&bytes).expect("fixture table JSON");
        assert!(created.metadata.current_snapshot_id().is_none());
    }

    /// Observe the published pointer and full catalog metadata over HTTP.
    pub async fn load_table(&self, namespace: &str, table: &str) -> (String, TableMetadata) {
        let mut url = url::Url::parse(&self.uri()).expect("fixture URL");
        url.path_segments_mut().expect("fixture URL path").extend([
            "v1",
            "namespaces",
            namespace,
            "tables",
            table,
        ]);
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("fixture HTTP client")
            .get(url)
            .send()
            .await
            .expect("load fixture table")
            .error_for_status()
            .expect("fixture table exists");
        let body = response.bytes().await.expect("fixture table response");
        let table: LoadTableResult = serde_json::from_slice(&body).expect("fixture table JSON");
        (
            table.metadata_location.expect("published table pointer"),
            table.metadata,
        )
    }

    #[cfg(test)]
    pub(crate) async fn production_owner(
        &self,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Arc<dyn crate::catalog::NovaRocksCatalog> {
        let configuration =
            crate::catalog_config::parse_catalog_configuration("ice", &self.catalog_properties())
                .expect("fixture REST catalog definition");
        let client = crate::catalog_runtime::build_catalog_client(
            &configuration,
            binding,
            crate::iceberg::Runtime::try_current().unwrap(),
        )
        .await
        .expect("production REST client");
        crate::catalog::factory::NovaRocksCatalogFactory::adopt(&configuration, &client)
            .expect("production REST owner")
    }

    /// An independent REST SDK observer used by fixtures that exercise the
    /// production catalog owner's real send.
    #[cfg(test)]
    pub(crate) async fn observer_catalog(&self) -> crate::iceberg_catalog_rest::RestCatalog {
        crate::iceberg_catalog_rest::RestCatalogBuilder::default()
            .with_storage_factory(Arc::new(crate::iceberg::io::LocalFsStorageFactory))
            .with_runtime(crate::iceberg::Runtime::try_current().unwrap())
            .load(
                "fixture",
                HashMap::from([
                    ("uri".into(), self.uri()),
                    ("warehouse".into(), self.warehouse.clone()),
                    ("rest.auth.type".into(), "none".into()),
                ]),
            )
            .await
            .expect("independent fixture catalog observer")
    }

    /// Register an externally authored table through the fixture REST API.
    #[cfg(test)]
    pub(crate) async fn register_external_table(
        &self,
        ident: &TableIdent,
        metadata: &TableMetadata,
    ) -> Table {
        let catalog = self.observer_catalog().await;
        let namespace = ident.namespace();
        if !catalog
            .namespace_exists(namespace)
            .await
            .expect("external table namespace")
        {
            catalog
                .create_namespace(namespace, HashMap::new())
                .await
                .expect("create external table namespace");
        }
        let location =
            MetadataLocation::try_new_with_metadata(metadata).expect("external metadata location");
        metadata
            .write_to(&FileIO::new_with_fs(), &location)
            .await
            .expect("write external metadata file");
        catalog
            .register_table(ident, location.to_string())
            .await
            .expect("register external table")
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.server.requests()
    }

    pub fn requests_to(&self, method: &str, path: &str) -> Vec<RecordedRequest> {
        self.server.requests_to(method, path)
    }

    /// Table commit responses in handler completion order, paired with their requests.
    pub fn responses_to(&self, method: &str, path: &str) -> Vec<(RecordedRequest, u16)> {
        self.responses
            .lock()
            .unwrap()
            .iter()
            .filter(|(request, _)| request.method == method && request.path() == path)
            .cloned()
            .collect()
    }
}

/// One intercepted request that proceeds to the normal handler on release.
pub struct HeldRequest {
    reached: oneshot::Receiver<()>,
    release: mpsc::Sender<()>,
}

impl HeldRequest {
    /// Wait until the selected request is held before catalog state is locked.
    pub async fn reached(&mut self) {
        tokio::time::timeout(Duration::from_secs(15), &mut self.reached)
            .await
            .expect("selected catalog request reached the interceptor")
            .expect("catalog interceptor is still running");
    }

    /// Dropping the request also disconnects the channel and releases the handler.
    pub fn release(self) {
        let _ = self.release.send(());
    }
}

/// Hold the first matching request, then let the real catalog check and apply it.
pub fn hold_request(
    predicate: impl Fn(&RecordedRequest) -> bool + Send + Sync + 'static,
) -> (
    impl Fn(&RecordedRequest) -> Option<Reply> + Send + Sync + 'static,
    HeldRequest,
) {
    let (signal, reached) = oneshot::channel();
    let (release, released) = mpsc::channel();
    let barrier = StdMutex::new(Some((signal, released)));
    let intercept = move |request: &RecordedRequest| {
        if predicate(request) {
            let first = barrier.lock().unwrap().take();
            if let Some((signal, released)) = first
                && signal.send(()).is_ok()
            {
                let _ = released.recv();
            }
        }
        None
    };
    (intercept, HeldRequest { reached, release })
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("REST test catalog runtime")
    })
}

struct CatalogState {
    catalog: MemoryCatalog,
    warehouse: String,
    staged: HashMap<(TableIdent, uuid::Uuid), String>,
    file_io: FileIO,
}

impl CatalogState {
    async fn new(warehouse: String) -> Self {
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(crate::iceberg::io::LocalFsStorageFactory))
            .load(
                "fixture",
                HashMap::from([("warehouse".into(), warehouse.clone())]),
            )
            .await
            .expect("initialize fixture memory catalog");
        Self {
            catalog,
            warehouse,
            staged: HashMap::new(),
            file_io: FileIO::new_with_fs(),
        }
    }

    async fn handle(&mut self, request: &RecordedRequest) -> Result<Reply> {
        let path: Vec<_> = request.path().trim_start_matches('/').split('/').collect();
        let query: HashMap<_, _> =
            url::form_urlencoded::parse(request.query().unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        let reply = match (request.method.as_str(), path.as_slice()) {
            ("GET", ["v1", "config"]) => {
                Reply::config(&[("warehouse", &self.warehouse)], &[], None)
            }
            ("GET", ["v1", "namespaces"]) => {
                let parent = query
                    .get("parent")
                    .map(|value| namespace(value))
                    .transpose()?;
                let mut namespaces = self.catalog.list_namespaces(parent.as_ref()).await?;
                namespaces.sort_by(|left, right| left.as_ref().cmp(right.as_ref()));
                Reply::json(200, &json!({"namespaces": namespaces}))
            }
            ("POST", ["v1", "namespaces"]) => {
                let body: CreateNamespaceRequest = decode(request)?;
                let created = self
                    .catalog
                    .create_namespace(&body.namespace, body.properties)
                    .await?;
                json_reply(NamespaceResponse::from(&created))
            }
            ("GET", ["v1", "namespaces", name]) => {
                let found = self
                    .catalog
                    .get_namespace(&namespace(&segment(name))?)
                    .await?;
                json_reply(NamespaceResponse::from(&found))
            }
            ("HEAD", ["v1", "namespaces", name]) => exists(
                self.catalog
                    .namespace_exists(&namespace(&segment(name))?)
                    .await?,
            ),
            ("DELETE", ["v1", "namespaces", name]) => {
                self.catalog
                    .drop_namespace(&namespace(&segment(name))?)
                    .await?;
                Reply::status(204)
            }
            ("GET", ["v1", "namespaces", name, "tables"]) => {
                let mut tables = self
                    .catalog
                    .list_tables(&namespace(&segment(name))?)
                    .await?;
                tables.sort_by(|left, right| left.name().cmp(right.name()));
                Reply::json(200, &json!({"identifiers": tables}))
            }
            ("POST", ["v1", "namespaces", name, "tables"]) => {
                self.create(&namespace(&segment(name))?, decode(request)?)
                    .await?
            }
            ("POST", ["v1", "namespaces", name, "register"]) => {
                #[derive(Deserialize)]
                #[serde(rename_all = "kebab-case")]
                struct Register {
                    name: String,
                    metadata_location: String,
                }
                let body: Register = decode(request)?;
                let ident = TableIdent::new(namespace(&segment(name))?, body.name);
                self.register(&ident, body.metadata_location).await?
            }
            ("GET", ["v1", "namespaces", ns, "tables", name]) => {
                table_reply(self.catalog.load_table(&table_ident(ns, name)?).await?)
            }
            ("HEAD", ["v1", "namespaces", ns, "tables", name]) => {
                exists(self.catalog.table_exists(&table_ident(ns, name)?).await?)
            }
            ("POST", ["v1", "namespaces", ns, "tables", name]) => {
                self.commit(&table_ident(ns, name)?, decode(request)?)
                    .await?
            }
            ("DELETE", ["v1", "namespaces", ns, "tables", name]) => {
                let ident = table_ident(ns, name)?;
                if query
                    .get("purgeRequested")
                    .is_some_and(|value| value == "true")
                {
                    self.catalog.purge_table(&ident).await?;
                } else {
                    self.catalog.drop_table(&ident).await?;
                }
                Reply::status(204)
            }
            _ => rest_error(
                404,
                "NoSuchEndpointException",
                "Unsupported test fixture endpoint",
            ),
        };
        Ok(reply)
    }

    async fn create(
        &mut self,
        namespace: &NamespaceIdent,
        request: CreateTableRequest,
    ) -> Result<Reply> {
        let CreateTableRequest {
            name,
            location,
            schema,
            partition_spec,
            write_order,
            stage_create,
            mut properties,
        } = request;
        let ident = TableIdent::new(namespace.clone(), name.clone());
        let namespace = self.catalog.get_namespace(namespace).await?;
        let namespace_root = namespace
            .properties()
            .get("location")
            .cloned()
            .unwrap_or_else(|| format!("{}/{}", self.warehouse, namespace.name().join("/")));
        let location =
            location.unwrap_or_else(|| format!("{}/{name}", namespace_root.trim_end_matches('/')));
        let format_version = match properties.remove("format-version").as_deref() {
            Some("1") => FormatVersion::V1,
            None | Some("2") => FormatVersion::V2,
            Some("3") => FormatVersion::V3,
            Some(_) => return Err(invalid("Unknown table format version")),
        };
        let creation = TableCreation {
            name,
            location: Some(location),
            schema,
            partition_spec,
            sort_order: write_order,
            format_version,
            properties,
        };
        if self.catalog.table_exists(&ident).await? {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                "Table already exists",
            ));
        }
        if stage_create == Some(true) {
            let metadata = TableMetadataBuilder::from_table_creation(creation)?
                .build()?
                .metadata;
            self.staged
                .insert((ident, metadata.uuid()), metadata.location().to_owned());
            Ok(metadata_reply(None, metadata))
        } else {
            Ok(table_reply(
                self.catalog
                    .create_table(namespace.name(), creation)
                    .await?,
            ))
        }
    }

    async fn register(&self, ident: &TableIdent, location: String) -> Result<Reply> {
        // MemoryCatalog reserves its pointer before it reads the supplied file.
        TableMetadata::read_from(&self.file_io, &location).await?;
        Ok(table_reply(
            self.catalog.register_table(ident, location).await?,
        ))
    }

    async fn commit(&mut self, ident: &TableIdent, request: CommitTableRequest) -> Result<Reply> {
        if request
            .identifier
            .as_ref()
            .is_some_and(|from_body| from_body != ident)
        {
            return Err(invalid("Table identifier in request differs from the URL"));
        }
        if request.requirements.contains(&TableRequirement::NotExist) {
            return self.commit_staged(ident, request).await;
        }
        let before = self.catalog.load_table(ident).await?;
        for requirement in &request.requirements {
            requirement.check(Some(before.metadata()))?;
        }
        let previous = before.metadata_location_result()?.to_owned();
        let builder = before
            .metadata()
            .clone()
            .into_builder(Some(previous.clone()));
        let updated = apply_updates(builder, request.updates)?;
        let next = MetadataLocation::from_str(&previous)?
            .with_next_version()
            .try_with_new_metadata(&updated)?;
        updated.write_to(&self.file_io, &next).await?;

        // TableCommit's public API cannot construct a commit from wire parts.
        // Use upstream requirements and updates above, then switch the
        // MemoryCatalog pointer while this request owns the fixture lock.
        let next = next.to_string();
        self.catalog.drop_table(ident).await?;
        match self.catalog.register_table(ident, next.clone()).await {
            Ok(table) => Ok(table_reply(table)),
            Err(error) => {
                // register_table may already have inserted the failed pointer.
                if self.catalog.table_exists(ident).await? {
                    self.catalog.drop_table(ident).await?;
                }
                self.catalog.register_table(ident, previous).await?;
                self.file_io.delete(&next).await?;
                Err(error)
            }
        }
    }

    async fn commit_staged(
        &mut self,
        ident: &TableIdent,
        request: CommitTableRequest,
    ) -> Result<Reply> {
        if self.catalog.table_exists(ident).await? {
            let table = self.catalog.load_table(ident).await?;
            TableRequirement::NotExist.check(Some(table.metadata()))?;
        }
        for requirement in &request.requirements {
            requirement.check(None)?;
        }
        let uuid = request
            .updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AssignUuid { uuid } => Some(*uuid),
                _ => None,
            })
            .ok_or_else(|| invalid("Missing staged create initialization: assign-uuid"))?;
        let staged_location = self
            .staged
            .get(&(ident.clone(), uuid))
            .ok_or_else(|| invalid("Missing stage-create state for assert-create UUID"))?;
        // Upstream new() needs the first schema, spec and sort order. Seed
        // those exclusively from the wire initialization, with no published
        // catalog state, then apply all updates through the upstream builder.
        let init = |name| invalid(format!("Missing staged create initialization: {name}"));
        let schema = request
            .updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSchema { schema } => Some(schema.clone()),
                _ => None,
            })
            .ok_or_else(|| init("add-schema"))?;
        let spec = request
            .updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSpec { spec } => Some(spec.clone()),
                _ => None,
            })
            .ok_or_else(|| init("add-spec"))?;
        let order = request
            .updates
            .iter()
            .find_map(|update| match update {
                TableUpdate::AddSortOrder { sort_order } => Some(sort_order.clone()),
                _ => None,
            })
            .ok_or_else(|| init("add-sort-order"))?;
        let builder = TableMetadataBuilder::new(
            schema,
            spec,
            order,
            staged_location.clone(),
            FormatVersion::V1,
            HashMap::new(),
        )?;
        let metadata = apply_updates(builder, request.updates)?;
        if metadata.uuid() != uuid || metadata.location() != staged_location {
            return Err(invalid(
                "Create initialization differs from the staged UUID or location",
            ));
        }
        let location = MetadataLocation::try_new_with_metadata(&metadata)?;
        metadata.write_to(&self.file_io, &location).await?;
        let reply = self.register(ident, location.to_string()).await?;
        self.staged
            .retain(|(staged_ident, _), _| staged_ident != ident);
        Ok(reply)
    }
}

fn apply_updates(
    mut builder: TableMetadataBuilder,
    updates: Vec<TableUpdate>,
) -> Result<TableMetadata> {
    for update in updates {
        builder = update.apply(builder)?;
    }
    Ok(builder.build()?.metadata)
}

fn namespace(value: &str) -> Result<NamespaceIdent> {
    NamespaceIdent::from_vec(value.split('\x1f').map(str::to_owned).collect())
}

fn table_ident(namespace_name: &str, table: &str) -> Result<TableIdent> {
    Ok(TableIdent::new(
        namespace(&segment(namespace_name))?,
        segment(table),
    ))
}

fn segment(raw: &str) -> String {
    // URL path segments leave literal plus and ampersand intact.
    let escaped = format!("p={}", raw.replace('+', "%2B").replace('&', "%26"));
    url::form_urlencoded::parse(escaped.as_bytes())
        .next()
        .expect("fixture path segment")
        .1
        .into_owned()
}

fn decode<T: DeserializeOwned>(request: &RecordedRequest) -> Result<T> {
    serde_json::from_slice(&request.body).map_err(|error| invalid(error.to_string()))
}

fn json_reply(value: impl Serialize) -> Reply {
    Reply::json(
        200,
        &serde_json::to_value(value).expect("encode REST fixture response"),
    )
}

fn table_reply(table: Table) -> Reply {
    metadata_reply(
        table.metadata_location().map(str::to_owned),
        table.metadata().clone(),
    )
}

fn metadata_reply(metadata_location: Option<String>, metadata: TableMetadata) -> Reply {
    json_reply(LoadTableResult {
        metadata_location,
        metadata,
        config: HashMap::new(),
        storage_credentials: None,
    })
}

fn exists(exists: bool) -> Reply {
    Reply::status(if exists { 204 } else { 404 })
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, message.into())
}

fn rest_error(code: u16, kind: &str, message: &str) -> Reply {
    Reply::json(
        code,
        &json!({"error": {"code": code, "type": kind, "message": message}}),
    )
}

fn error_reply(error: Error) -> Reply {
    let (code, kind) = match error.kind() {
        ErrorKind::CatalogCommitConflicts | ErrorKind::PreconditionFailed => {
            (409, "CommitFailedException")
        }
        ErrorKind::TableAlreadyExists | ErrorKind::NamespaceAlreadyExists => {
            (409, "AlreadyExistsException")
        }
        ErrorKind::NamespaceNotFound => (404, "NoSuchNamespaceException"),
        ErrorKind::TableNotFound => (404, "NoSuchTableException"),
        ErrorKind::DataInvalid => (400, "BadRequestException"),
        _ => (500, "RESTException"),
    };
    rest_error(code, kind, &error.to_string())
}

#[cfg(test)]
mod tests;
