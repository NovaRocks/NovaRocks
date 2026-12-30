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

//! Complete metadata reads through actual admitted catalog owners.

use super::{CatalogTableName, NovaRocksCatalog};
use crate::access_binding::IcebergReadBinding;
use crate::catalog_runtime::RestAccessDelegationMode;
use crate::rest_protocol::test_server::{BodyPlan, Reply, Script, TestServer};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_resource_api::stop::StopSource;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn request_context(budget: Duration, stop: &StopSource) -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + budget,
        stop.view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .unwrap()
}
fn binding(context: ConnectorRequestContext) -> IcebergReadBinding {
    let handle = tokio::runtime::Handle::current();
    IcebergReadBinding::new(
        None,
        novarocks_fs::FsAccessResolver::new(),
        Arc::new(novarocks_fs::TokioFileIoRuntime::new(handle.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(handle.clone()),
        Arc::new(novarocks_fs::TokioFileIoSpawner::new(handle)),
    )
    .for_request(context)
}
fn metadata() -> crate::iceberg::spec::TableMetadata {
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, TableMetadataBuilder, Type,
        UnboundPartitionSpec,
    };
    TableMetadataBuilder::new(
        Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
        UnboundPartitionSpec::default(),
        SortOrder::unsorted_order(),
        "s3://warehouse/db/t".into(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}
fn response() -> serde_json::Value {
    let mut complete = serde_json::to_value(metadata()).unwrap();
    complete["last-sequence-number"] = serde_json::json!(2);
    complete["last-updated-ms"] = serde_json::json!(2);
    complete["current-snapshot-id"] = serde_json::json!(22);
    complete["snapshots"] = serde_json::json!([
        {"snapshot-id":11,"sequence-number":1,"timestamp-ms":1,
            "manifest-list":"s3://warehouse/db/t/list-11.avro",
            "summary":{"operation":"append"},"schema-id":0},
        {"snapshot-id":22,"parent-snapshot-id":11,"sequence-number":2,"timestamp-ms":2,
            "manifest-list":"s3://warehouse/db/t/list-22.avro",
            "summary":{"operation":"append"},"schema-id":0}
    ]);
    complete["snapshot-log"] = serde_json::json!([
        {"timestamp-ms":1,"snapshot-id":11},{"timestamp-ms":2,"snapshot-id":22}
    ]);
    complete["refs"] = serde_json::json!({"main":{"snapshot-id":22,"type":"branch"}});
    serde_json::json!({"metadata-location":"s3://warehouse/db/t/metadata/v1.json",
        "metadata":complete,
        "storage-credentials":[{"prefix":"s3://warehouse/db/t",
            "config":{"s3.access-key-id":"credential-canary"}}]})
}
async fn owner(server: &TestServer, extra: &[(&str, &str)]) -> Arc<dyn NovaRocksCatalog> {
    owner_with_identity(server, extra, None).await
}
async fn owner_with_identity(
    server: &TestServer,
    extra: &[(&str, &str)],
    identity: Option<crate::access_binding::IcebergRestAuthMaterial>,
) -> Arc<dyn NovaRocksCatalog> {
    let mut properties = HashMap::from([("uri".to_owned(), server.url())]);
    properties.extend(
        extra
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string())),
    );
    let endpoints = crate::catalog_runtime::build_vended_rest_generation_for_test(
        properties,
        identity,
        crate::iceberg::Runtime::try_current().unwrap(),
    )
    .await
    .unwrap();
    Arc::new(super::rest::NovaRocksRestCatalog::new(
        endpoints,
        RestAccessDelegationMode::Vended,
    ))
}
fn table() -> CatalogTableName {
    CatalogTableName::new("db", "t")
}

#[tokio::test]
async fn real_vended_owner_reads_all_without_storage_materialization() {
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on("POST", "/v1/oauth/tokens", Reply::token("gc-role-token"))
            .on(
                "GET",
                "/v1/namespaces/db/tables/t",
                Reply::json(200, &response()),
            ),
    );
    let catalog = owner_with_identity(
        &server,
        &[("header.x-tenant", "tenant-a")],
        Some(crate::rest_protocol::test_server::oauth2_identity(
            "fe-gc", "secret",
        )),
    )
    .await;
    let stop = StopSource::new();
    let read = binding(request_context(Duration::from_secs(5), &stop));
    let base = catalog
        .load_complete_metadata_for_read(table(), read)
        .await
        .unwrap();
    assert_eq!(
        base.metadata_location,
        "s3://warehouse/db/t/metadata/v1.json"
    );
    let mut ids = base
        .metadata
        .snapshots()
        .map(|snapshot| snapshot.snapshot_id())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(
        ids,
        [11, 22],
        "full metadata must retain the unreferenced historical snapshot"
    );
    assert!(
        base.metadata
            .refs()
            .values()
            .all(|reference| reference.snapshot_id != 11)
    );
    let loads = server.requests_to("GET", "/v1/namespaces/db/tables/t");
    assert_eq!(loads.len(), 1);
    let request = &loads[0];
    assert_eq!(request.target, "/v1/namespaces/db/tables/t?snapshots=all");
    assert_eq!(request.header("x-tenant"), Some("tenant-a"));
    assert_eq!(
        request.header("authorization"),
        Some("Bearer gc-role-token")
    );
    assert_eq!(
        request.header("x-iceberg-access-delegation"),
        Some("vended-credentials")
    );
    assert_eq!(server.count("GET", "/v1/config"), 1);
    assert_eq!(server.count("POST", "/v1/oauth/tokens"), 1);
    assert_eq!(
        server.count("GET", "/v1/namespaces/db/tables/t/credentials"),
        0
    );
}

#[tokio::test]
async fn complete_metadata_refuses_an_unsolicited_304() {
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_sequence(
                "GET",
                "/v1/namespaces/db/tables/t",
                vec![Reply::json(200, &response()), Reply::status(304)],
            ),
    );
    let catalog = owner(&server, &[]).await;
    let stop = StopSource::new();
    let read = binding(request_context(Duration::from_secs(5), &stop));
    let base = catalog
        .load_complete_metadata_for_read(table(), read.clone())
        .await
        .unwrap();
    assert_eq!(
        base.metadata_location,
        "s3://warehouse/db/t/metadata/v1.json"
    );
    assert_eq!(
        catalog
            .load_complete_metadata_for_read(table(), read)
            .await
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::Unavailable
    );
    assert_eq!(server.count("GET", "/v1/namespaces/db/tables/t"), 2);
}

#[tokio::test]
async fn original_stop_prohibits_io_and_original_deadline_bounds_streamed_body() {
    let response_bytes = response().to_string().into_bytes();
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on(
                "GET",
                "/v1/namespaces/db/tables/t",
                Reply::status(200).with_body(BodyPlan::Chunked(vec![
                    (Duration::ZERO, response_bytes[..1].to_vec()),
                    (Duration::from_millis(400), response_bytes[1..].to_vec()),
                ])),
            ),
    );
    let catalog = owner(&server, &[]).await;
    let stopped = StopSource::new();
    stopped.request_stop();
    let error = catalog
        .load_complete_metadata_for_read(
            table(),
            binding(request_context(Duration::from_secs(5), &stopped)),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
    assert!(server.requests().is_empty());
    // Establish the unchanged session before the short read interval.
    let warm_stop = StopSource::new();
    let warm = binding(request_context(Duration::from_secs(5), &warm_stop));
    let _ = catalog.table_exists_for_read(table(), warm).await;
    let stop = StopSource::new();
    let started = Instant::now();
    assert!(
        catalog
            .load_complete_metadata_for_read(
                table(),
                binding(request_context(Duration::from_millis(100), &stop)),
            )
            .await
            .is_err()
    );
    assert!(
        started.elapsed() < Duration::from_millis(350),
        "read acquired a fresh deadline"
    );
}

#[tokio::test]
async fn rest_path_uses_real_request_bound_metadata() {
    use crate::iceberg::TableCreation;
    let fixture = crate::testkit::rest_catalog::RestTestCatalog::start();
    let stop = StopSource::new();
    let read = binding(request_context(Duration::from_secs(5), &stop));
    let catalog = fixture.production_owner(read.clone()).await;
    let created = crate::catalog::admission_test_support::create_static_fixture_table_with_owner(
        Arc::clone(&catalog),
        read.clone(),
        novarocks_connector_types::LocalConnectorBindingEpoch::from_bytes([3; 16]),
        crate::catalog::CatalogNamespaceName::new("db"),
        TableCreation::builder()
            .name("t".to_string())
            .schema(metadata().current_schema().as_ref().clone())
            .build(),
    )
    .await;
    let base = catalog
        .load_complete_metadata_for_read(table(), read)
        .await
        .unwrap();
    assert_eq!(base.metadata.uuid(), created.metadata().uuid());
    assert_eq!(
        Some(base.metadata_location.as_str()),
        created.metadata_location()
    );
}

#[tokio::test]
async fn missing_or_expired_original_context_is_refused_before_session_io() {
    let server = TestServer::start(Script::new());
    let catalog = owner(&server, &[]).await;
    let stop = StopSource::new();
    let with_context = binding(request_context(Duration::from_millis(20), &stop));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        catalog
            .load_complete_metadata_for_read(table(), with_context)
            .await
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::DeadlineExceeded
    );
    let handle = tokio::runtime::Handle::current();
    let without_context = IcebergReadBinding::new(
        None,
        novarocks_fs::FsAccessResolver::new(),
        Arc::new(novarocks_fs::TokioFileIoRuntime::new(handle.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(handle.clone()),
        Arc::new(novarocks_fs::TokioFileIoSpawner::new(handle)),
    );
    assert_eq!(
        catalog
            .load_complete_metadata_for_read(table(), without_context)
            .await
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
    assert!(server.requests().is_empty());
}

#[test]
fn complete_metadata_requires_an_exact_nonempty_location() {
    for location in [None, Some("")] {
        assert_eq!(
            super::metadata_read::complete_metadata(metadata(), location)
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::CorruptData
        );
    }
}
