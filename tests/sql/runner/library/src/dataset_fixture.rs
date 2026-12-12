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

use crate::fixture_object_store::{FixtureObjectStore, canonical_fixture_s3};
use crate::suite_manifest::{DatasetName, PreparedDatasetRequirement};
use crate::types::ConnectionConfig;
use anyhow::{Context, Result, ensure};
use novarocks_fs::FileCancellation;
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

type DatasetKey = BTreeMap<String, String>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReadyDatasetBinding {
    pub dataset_key: DatasetKey,
    pub exact_warehouse: String,
    pub manifest_uri: String,
    pub ready_uri: String,
    pub publication_identity: String,
    #[serde(skip_serializing)]
    tables: BTreeMap<String, String>,
}

impl DatasetName {
    pub(crate) fn catalog_and_namespace(self) -> (&'static str, &'static str) {
        use crate::preconfigured_catalogs::CatalogPurpose;
        match self {
            Self::Ssb => (CatalogPurpose::Ssb.name(), "ssb"),
            Self::TpcH => (CatalogPurpose::TpcH.name(), "tpch"),
            Self::TpcDs => (CatalogPurpose::TpcDs.name(), "tpcds"),
        }
    }
}

/// The runner consumes the producer resolver's explicit file for a selected
/// suite and scale. Generation and prepublication object checks run outside it.
#[derive(Debug, Deserialize)]
struct ResolvedDataset {
    schema_version: u32,
    dataset_key: DatasetKey,
    dataset_root: String,
    staging_parent: String,
    ready_uri: String,
    contract: serde_json::Value,
    producer_fingerprint: serde_json::Value,
}

#[derive(Deserialize)]
struct ReadyMarker {
    schema_version: u32,
    dataset_key: DatasetKey,
    state: String,
    exact_warehouse: String,
    manifest_uri: String,
    contract: serde_json::Value,
    producer_fingerprint: serde_json::Value,
    publication: Publication,
}

#[derive(Deserialize)]
struct Publication {
    ready_uri: String,
    identity: String,
}

#[derive(Deserialize)]
struct DatasetManifest {
    dataset_key: DatasetKey,
    fixture_contract: serde_json::Value,
    producer_fingerprint: serde_json::Value,
    tables: Vec<DatasetTable>,
}

#[derive(Deserialize)]
struct DatasetTable {
    name: String,
    metadata_uri: String,
}

// Design: ADR-0323 (docs/adr/ADR-0323-consume-documented-sql-fixture-inputs.md)
pub(crate) fn bind_prepared_dataset(
    requirement: &PreparedDatasetRequirement,
    resolved_path: &Path,
    store: &FixtureObjectStore,
) -> Result<ReadyDatasetBinding> {
    let resolved = read_resolved_input(requirement, resolved_path)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let cancellation = FileCancellation::new();
        let access = store.resolve(&resolved.ready_uri, &cancellation).await?;
        read_binding(
            &resolved,
            async |uri| store.read_file(&access, uri, &cancellation).await,
            async |uri| store.manifest_parts(&access, uri, &cancellation).await,
        )
        .await
    })
}

fn read_resolved_input(
    requirement: &PreparedDatasetRequirement,
    resolved_path: &Path,
) -> Result<ResolvedDataset> {
    let bytes = std::fs::read(resolved_path)
        .with_context(|| format!("read prepared dataset input {}", resolved_path.display()))?;
    let resolved: ResolvedDataset = serde_json::from_slice(&bytes)
        .with_context(|| format!("decode prepared dataset input {}", resolved_path.display()))?;
    ensure!(
        resolved.schema_version == 1
            && resolved.dataset_key.get("suite").map(String::as_str)
                == Some(requirement.dataset.as_str())
            && resolved.dataset_key.get("scale") == Some(&requirement.scale)
            && resolved
                .dataset_key
                .get("fixture_contract_id")
                .is_some_and(|id| !id.is_empty()),
        "prepared dataset input does not match the selected suite and scale"
    );
    let root = canonical_fixture_s3(&resolved.dataset_root)?;
    ensure!(
        resolved.staging_parent == format!("{root}/staging")
            && canonical_fixture_s3(&resolved.ready_uri)? == resolved.ready_uri
            && resolved
                .ready_uri
                .strip_prefix(&format!("{root}/"))
                .is_some_and(|name| !name.is_empty() && !name.contains('/')),
        "prepared dataset input places READY or staging outside its dataset root"
    );
    Ok(resolved)
}

async fn read_binding(
    resolved: &ResolvedDataset,
    mut read_file: impl AsyncFnMut(&str) -> Result<Vec<u8>>,
    mut list_parts: impl AsyncFnMut(&str) -> Result<Vec<String>>,
) -> Result<ReadyDatasetBinding> {
    let marker: ReadyMarker = serde_json::from_slice(
        &read_file(&resolved.ready_uri)
            .await
            .with_context(|| format!("read prepared dataset READY at {}", resolved.ready_uri))?,
    )
    .with_context(|| format!("decode READY at {}", resolved.ready_uri))?;
    ensure!(
        marker.schema_version == 1
            && marker.state == "ReadyValid"
            && marker.dataset_key == resolved.dataset_key
            && marker.contract == resolved.contract
            && marker.producer_fingerprint == resolved.producer_fingerprint
            && marker.publication.ready_uri == resolved.ready_uri
            && !marker.publication.identity.trim().is_empty(),
        "READY differs from the selected prepared dataset or has no publication identity"
    );
    let warehouse = canonical_fixture_s3(&marker.exact_warehouse)?;
    let prefix = canonical_fixture_s3(&marker.manifest_uri)?;
    ensure!(
        warehouse.starts_with(&format!("{}/", resolved.staging_parent))
            && prefix.starts_with(&format!("{warehouse}/")),
        "READY warehouse or manifest is outside the prepared dataset's staging path"
    );

    let mut tables = BTreeMap::new();
    let expected: BTreeSet<String> = serde_json::from_value(resolved.contract["tables"].clone())
        .context("decode selected prepared dataset table names")?;
    for part in list_parts(&prefix)
        .await
        .with_context(|| format!("list READY manifest parts at {prefix}"))?
    {
        let bytes = read_file(&part)
            .await
            .with_context(|| format!("read READY manifest part {part}"))?;
        let manifest: DatasetManifest = serde_json::from_slice(&bytes)
            .with_context(|| format!("decode READY manifest part {part}"))?;
        ensure!(
            manifest.dataset_key == resolved.dataset_key
                && manifest.fixture_contract == resolved.contract
                && manifest.producer_fingerprint == resolved.producer_fingerprint,
            "READY manifest differs from the selected prepared dataset"
        );
        for DatasetTable { name, metadata_uri } in manifest.tables {
            ensure!(
                is_simple_identifier(&name),
                "invalid READY table name {name:?}"
            );
            let metadata_uri = match metadata_uri.strip_prefix("s3a://") {
                Some(path) => format!("s3://{path}"),
                None => metadata_uri,
            };
            ensure!(
                !metadata_uri.ends_with('/'),
                "READY table metadata URI is a prefix"
            );
            let metadata_uri = canonical_fixture_s3(&metadata_uri)?;
            ensure!(
                expected.contains(&name) && metadata_uri.starts_with(&format!("{warehouse}/")),
                "READY manifest has a table outside its contract or warehouse"
            );
            ensure!(
                tables.insert(name, metadata_uri).is_none(),
                "READY manifest names a table twice"
            );
        }
    }
    ensure!(
        !tables.is_empty() && tables.len() == expected.len(),
        "READY manifest does not contain the selected prepared dataset tables"
    );
    Ok(ReadyDatasetBinding {
        dataset_key: marker.dataset_key,
        exact_warehouse: marker.exact_warehouse,
        manifest_uri: marker.manifest_uri,
        ready_uri: marker.publication.ready_uri,
        publication_identity: marker.publication.identity,
        tables,
    })
}

fn is_simple_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

fn rest_client() -> Result<Client> {
    Ok(Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

#[derive(Deserialize)]
struct RestTableIdentifier {
    namespace: Vec<String>,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct RestTablePage {
    identifiers: Vec<RestTableIdentifier>,
    next_page_token: Option<String>,
}

impl ReadyDatasetBinding {
    /// Register the immutable publication in a distinct namespace for this run.
    pub(crate) fn register_in_rest(
        &self,
        dataset: DatasetName,
        rest_uri: &str,
        namespace: &str,
    ) -> Result<()> {
        self.assert_dataset(dataset, namespace)?;
        let client = rest_client()?;
        let namespaces = format!("{}/v1/namespaces", rest_uri.trim_end_matches('/'));
        let response = client
            .post(&namespaces)
            .json(&serde_json::json!({"namespace": [namespace], "properties": {}}))
            .send()
            .with_context(|| format!("create READY namespace {namespace}"))?;
        ensure!(
            response.status().is_success(),
            "create READY namespace {namespace} returned HTTP {}",
            response.status()
        );

        for (name, metadata) in &self.tables {
            let response = client
                .post(format!("{namespaces}/{namespace}/register"))
                .json(&serde_json::json!({"name": name, "metadata-location": metadata}))
                .send()
                .with_context(|| format!("register READY table {namespace}.{name}"))?;
            ensure!(
                response.status().is_success(),
                "register READY table {namespace}.{name} returned HTTP {}",
                response.status()
            );
            let registered: serde_json::Value = response.json().with_context(|| {
                format!("read REST registration response for {namespace}.{name}")
            })?;
            ensure!(
                registered["metadata-location"].as_str() == Some(metadata.as_str()),
                "REST registration of {namespace}.{name} returned a different metadata location"
            );
        }
        Ok(())
    }

    /// Remove actual catalog registrations, including out-of-band evidence of
    /// a POST whose response was lost. The caller drops the now-empty schema
    /// using RESTRICT only after this entire operation has succeeded.
    pub(crate) fn unregister_from_rest(
        &self,
        dataset: DatasetName,
        rest_uri: &str,
        namespace: &str,
    ) -> Result<()> {
        self.assert_dataset(dataset, namespace)?;
        let client = rest_client()?;
        let tables = format!(
            "{}/v1/namespaces/{namespace}/tables",
            rest_uri.trim_end_matches('/')
        );
        let mut names = BTreeSet::new();
        let mut seen_tokens = BTreeSet::new();
        let mut token = None;
        loop {
            let mut request = client.get(&tables);
            if let Some(token) = &token {
                request = request.query(&[("pageToken", token)]);
            }
            let response = request
                .send()
                .with_context(|| format!("list READY registrations in {namespace}"))?;
            ensure!(
                response.status().is_success(),
                "list READY registrations in {namespace} returned HTTP {}",
                response.status()
            );
            let page: RestTablePage = response
                .json()
                .with_context(|| format!("decode READY registrations in {namespace}"))?;
            for identifier in page.identifiers {
                ensure!(
                    identifier.namespace.as_slice() == [namespace]
                        && self.tables.contains_key(&identifier.name),
                    "READY registration response names a table outside this binding in {namespace}"
                );
                names.insert(identifier.name);
            }
            let Some(next) = page.next_page_token.filter(|next| !next.is_empty()) else {
                break;
            };
            ensure!(
                seen_tokens.insert(next.clone()),
                "REST repeated a READY listing page token"
            );
            token = Some(next);
        }

        let mut failures = Vec::new();
        for name in names {
            // Iceberg REST's default unregisters the catalog pointer only.
            match client.delete(format!("{tables}/{name}")).send() {
                Ok(response) if response.status().is_success() => (),
                Ok(response) => failures.push(format!("{name}: HTTP {}", response.status())),
                Err(error) => failures.push(format!("{name}: {error}")),
            }
        }
        ensure!(
            failures.is_empty(),
            "unregister READY tables in {namespace}: {}",
            failures.join(", ")
        );
        Ok(())
    }

    /// Observe the real SQL catalog, beyond the successful REST response.
    pub(crate) fn require_visible(
        &self,
        dataset: DatasetName,
        namespace: &str,
        connection: &ConnectionConfig,
        query_timeout: u64,
    ) -> Result<()> {
        self.assert_dataset(dataset, namespace)?;
        for (table, sql) in self.visibility_checks(dataset, namespace) {
            crate::session::run_trino_sql_until(connection, query_timeout, &sql, None)
                .with_context(|| {
                    format!(
                        "read READY dataset {} table {table} through SQL",
                        dataset.as_str()
                    )
                })?;
        }
        Ok(())
    }

    fn assert_dataset(&self, dataset: DatasetName, namespace: &str) -> Result<()> {
        ensure!(
            self.dataset_key.get("suite").map(String::as_str) == Some(dataset.as_str()),
            "READY binding differs from the selected dataset"
        );
        ensure!(
            is_simple_identifier(namespace),
            "invalid READY run namespace {namespace:?}"
        );
        Ok(())
    }

    fn visibility_checks<'a>(
        &'a self,
        dataset: DatasetName,
        namespace: &'a str,
    ) -> impl Iterator<Item = (&'a str, String)> + 'a {
        let catalog = dataset.catalog_and_namespace().0;
        self.tables.keys().map(move |table| {
            let name = format!(r#""{catalog}"."{namespace}"."{table}""#);
            let sql = match dataset {
                DatasetName::Ssb => format!("SHOW CREATE TABLE {name};"),
                DatasetName::TpcH | DatasetName::TpcDs => format!("SELECT 1 FROM {name} LIMIT 1;"),
            };
            (table.as_str(), sql)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;
    use serde_json::json;
    use std::cell::{Cell, RefCell};

    fn fixture(dataset: DatasetName) -> ResolvedDataset {
        let suite = dataset.as_str();
        let scale = match dataset {
            DatasetName::Ssb | DatasetName::TpcH => "1",
            DatasetName::TpcDs => "1GB",
        };
        let root = format!("s3://fixture/{suite}");
        ResolvedDataset {
            schema_version: 1,
            dataset_key: BTreeMap::from([
                ("suite".into(), suite.into()),
                ("scale".into(), scale.into()),
                ("fixture_contract_id".into(), "contract".into()),
            ]),
            ready_uri: format!("{root}/READY"),
            staging_parent: format!("{root}/staging"),
            dataset_root: root,
            contract: json!({"tables": ["lineitem"]}),
            producer_fingerprint: json!({"version": 1}),
        }
    }

    fn ready(resolved: &ResolvedDataset, writer: &str) -> Vec<u8> {
        let warehouse = format!("{}/{writer}/warehouse", resolved.staging_parent);
        serde_json::to_vec(&json!({
            "schema_version": 1,
            "dataset_key": resolved.dataset_key,
            "state": "ReadyValid",
            "exact_warehouse": warehouse,
            "manifest_uri": format!("{warehouse}/manifest"),
            "contract": resolved.contract,
            "producer_fingerprint": resolved.producer_fingerprint,
            "publication": {"ready_uri": resolved.ready_uri, "identity": writer},
        }))
        .unwrap()
    }

    fn manifest(resolved: &ResolvedDataset, metadata: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "dataset_key": resolved.dataset_key,
            "fixture_contract": resolved.contract,
            "producer_fingerprint": resolved.producer_fingerprint,
            "tables": [{"name": "lineitem", "metadata_uri": metadata}],
        }))
        .unwrap()
    }

    #[test]
    fn one_get_freezes_ready_while_the_producer_replaces_the_marker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let resolved = fixture(DatasetName::TpcH);
            let first_prefix = format!("{}/first/warehouse/manifest", resolved.staging_parent);
            let metadata = format!(
                "{}/first/warehouse/lineitem/v1.json",
                resolved.staging_parent
            );
            let current_ready = RefCell::new(ready(&resolved, "first"));
            let gets = RefCell::new(Vec::new());
            let binding = read_binding(
                &resolved,
                async |uri| {
                    gets.borrow_mut().push(uri.to_string());
                    if uri == resolved.ready_uri {
                        return Ok(current_ready.borrow().clone());
                    }
                    assert_eq!(uri, format!("{first_prefix}/part-00000"));
                    Ok(manifest(&resolved, &metadata))
                },
                async |prefix| {
                    assert_eq!(prefix, first_prefix);
                    *current_ready.borrow_mut() = ready(&resolved, "replacement");
                    Ok(vec![format!("{prefix}/part-00000")])
                },
            )
            .await
            .unwrap();
            assert_eq!(binding.publication_identity, "first");
            assert_eq!(binding.manifest_uri, first_prefix);
            assert_eq!(binding.tables["lineitem"], metadata);
            assert_eq!(
                gets.into_inner(),
                [resolved.ready_uri, format!("{first_prefix}/part-00000")]
            );
        });
    }

    #[test]
    fn missing_ready_fails_without_listing_or_retry() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let resolved = fixture(DatasetName::Ssb);
            let reads = Cell::new(0);
            let error = read_binding(
                &resolved,
                async |uri| {
                    assert_eq!(uri, resolved.ready_uri);
                    reads.set(reads.get() + 1);
                    bail!("NoSuchKey");
                },
                async |_| unreachable!("missing READY must not list any manifest"),
            )
            .await
            .unwrap_err();
            assert_eq!(reads.get(), 1);
            assert!(format!("{error:#}").contains("NoSuchKey"));
        });
    }

    #[test]
    fn unreadable_manifest_is_bound_to_the_original_ready() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let resolved = fixture(DatasetName::TpcDs);
            let error = read_binding(
                &resolved,
                async |uri| {
                    if uri == resolved.ready_uri {
                        return Ok(ready(&resolved, "test"));
                    }
                    bail!("manifest read refused");
                },
                async |prefix| Ok(vec![format!("{prefix}/part-0")]),
            )
            .await
            .unwrap_err();
            assert!(format!("{error:#}").contains("manifest read refused"));
        });
    }

    #[test]
    fn manifest_pointers_stay_in_the_original_warehouse() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let resolved = fixture(DatasetName::TpcH);
            let error = read_binding(
                &resolved,
                async |uri| {
                    if uri == resolved.ready_uri {
                        return Ok(ready(&resolved, "test"));
                    }
                    Ok(manifest(
                        &resolved,
                        "s3://fixture/tpc-h/staging/test/warehouse-other/lineitem/v1.json",
                    ))
                },
                async |prefix| Ok(vec![format!("{prefix}/part-0")]),
            )
            .await
            .unwrap_err();
            assert!(format!("{error:#}").contains("outside its contract or warehouse"));
        });
    }

    #[test]
    fn detach_lists_actual_registrations_and_deletes_without_purge() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;
        use std::time::Duration;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let mut requests = Vec::new();
            let pages = [
                (
                    "200 OK",
                    r#"{"identifiers":[{"namespace":["run_b0"],"name":"orders"}],"next-page-token":"second +"}"#,
                ),
                (
                    "200 OK",
                    r#"{"identifiers":[{"namespace":["run_b0"],"name":"lineitem"}]}"#,
                ),
                ("500 Internal Server Error", "{}"),
                ("204 No Content", ""),
            ];
            for (status, body) in pages {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut source = BufReader::new(&mut socket);
                let mut request = String::new();
                source.read_line(&mut request).unwrap();
                requests.push(request.trim().to_owned());
                let mut header = String::new();
                loop {
                    header.clear();
                    if source.read_line(&mut header).unwrap() == 0 || header == "\r\n" {
                        break;
                    }
                }
                write!(
                    socket,
                    "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
            requests
        });
        let resolved = fixture(DatasetName::TpcH);
        let binding = ReadyDatasetBinding {
            dataset_key: resolved.dataset_key,
            ready_uri: resolved.ready_uri,
            publication_identity: "first".into(),
            exact_warehouse: format!("{}/first/warehouse", resolved.staging_parent),
            manifest_uri: format!("{}/first/warehouse/manifest", resolved.staging_parent),
            tables: BTreeMap::from([
                ("lineitem".into(), String::new()),
                ("orders".into(), String::new()),
                ("supplier".into(), String::new()),
            ]),
        };
        let error = binding
            .unregister_from_rest(DatasetName::TpcH, &endpoint, "run_b0")
            .unwrap_err();
        assert!(format!("{error:#}").contains("lineitem: HTTP 500"));
        assert_eq!(
            server.join().unwrap(),
            [
                "GET /v1/namespaces/run_b0/tables HTTP/1.1",
                "GET /v1/namespaces/run_b0/tables?pageToken=second+%2B HTTP/1.1",
                "DELETE /v1/namespaces/run_b0/tables/lineitem HTTP/1.1",
                "DELETE /v1/namespaces/run_b0/tables/orders HTTP/1.1",
            ]
        );
    }

    #[test]
    fn visibility_queries_select_the_actual_run_schema() {
        for (dataset, expected) in [
            (
                DatasetName::Ssb,
                r#"SHOW CREATE TABLE "ice_ssb"."run_b0"."lineitem";"#,
            ),
            (
                DatasetName::TpcH,
                r#"SELECT 1 FROM "ice_tpch"."run_b0"."lineitem" LIMIT 1;"#,
            ),
            (
                DatasetName::TpcDs,
                r#"SELECT 1 FROM "ice_tpcds"."run_b0"."lineitem" LIMIT 1;"#,
            ),
        ] {
            let resolved = fixture(dataset);
            let binding = ReadyDatasetBinding {
                dataset_key: resolved.dataset_key,
                ready_uri: resolved.ready_uri,
                publication_identity: "first".into(),
                exact_warehouse: format!("{}/first/warehouse", resolved.staging_parent),
                manifest_uri: format!("{}/first/warehouse/manifest", resolved.staging_parent),
                tables: BTreeMap::from([("lineitem".into(), String::new())]),
            };
            assert_eq!(
                binding
                    .visibility_checks(dataset, "run_b0")
                    .collect::<Vec<_>>(),
                vec![("lineitem", expected.to_owned())],
            );
        }
    }
}
