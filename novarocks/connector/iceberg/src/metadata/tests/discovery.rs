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

use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorIoRequest, ConnectorMetadata,
    ConnectorPayloadRetentionGuard, ConnectorRequestContext, ConnectorTableRequest,
    ConnectorTableResolution, DiscoveredRelation, DiscoveryColumnProjection, DiscoveryProjection,
    DiscoveryTableColumnsStage as Stage, DiscoveryTableColumnsUnavailable as Failure,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind as Kind};
use novarocks_resource_api::SharedDependency;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::super::plan_splits_pruning_tests::{
    connector_with_catalog, connector_with_catalog_at, connector_with_delegation_at,
};
use super::{IcebergMetadata, context, footer_port, original_capture_request};
use crate::catalog_runtime::RestAccessDelegationMode;
use crate::iceberg::spec::{
    FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, TableMetadataBuilder,
    UnboundPartitionSpec,
};
use crate::rest_protocol::test_server::{Reply, Script, TestServer};
use crate::testkit::rest_catalog::RestTestCatalog;

const TARGET: &str = "/v1/namespaces/db/tables/t";

async fn discover(
    connector: &IcebergMetadata,
    context: ConnectorRequestContext,
    types: Option<bool>,
) -> Result<DiscoveredRelation, ConnectorError> {
    let request = ConnectorTableRequest {
        table: original_capture_request(connector, "db").table,
        resolution: ConnectorTableResolution::StrictBaseTable,
        context,
    };
    let projection = DiscoveryProjection {
        columns: types.map(|data_type| DiscoveryColumnProjection {
            data_type,
            ..Default::default()
        }),
        view_definition: false,
    };
    let (_release, port) = footer_port(connector);
    connector
        .discover_table_async(request, projection, port)
        .await
}

#[test]
fn target_status_and_metadata_decode_failures_only_mark_column_requests() {
    for (reply, kind, stage) in [
        (
            Reply::status(403),
            Kind::PermissionDenied,
            Some(Stage::Load),
        ),
        (
            Reply::bytes(200, b"{".to_vec()),
            Kind::Unavailable,
            Some(Stage::Load),
        ),
        (Reply::status(404), Kind::NotFound, None),
    ] {
        let warehouse = RestTestCatalog::with_interceptor(move |request| {
            (request.method == "GET" && request.path() == TARGET).then(|| reply.clone())
        });
        let (runtime, connector) = connector_with_catalog_at(
            "rest",
            warehouse.uri().strip_prefix("http://").unwrap(),
            warehouse.path(),
        );
        runtime.block_on(async {
            for types in [None, Some(false), Some(true)] {
                let before = warehouse.requests_to("GET", TARGET).len();
                let error = discover(&connector, context(), types).await.unwrap_err();
                assert_eq!(warehouse.requests_to("GET", TARGET).len() - before, 1);
                assert_eq!(error.kind(), kind);
                assert_eq!(Failure::stage(&error), types.and(stage));
                assert_eq!(Failure::restore(error).kind(), kind);
            }
        });
    }
}

fn load_response() -> crate::rest_protocol::wire::LoadTableResult {
    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::required(1, "id", PrimitiveType::Long.into())),
            Arc::new(NestedField::optional(
                2,
                "label",
                PrimitiveType::String.into(),
            )),
            Arc::new(NestedField::optional(
                3,
                "__hidden",
                PrimitiveType::Long.into(),
            )),
        ])
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        schema,
        UnboundPartitionSpec::default(),
        SortOrder::unsorted_order(),
        "s3://warehouse/db/t".into(),
        FormatVersion::V2,
        Default::default(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    crate::rest_protocol::wire::LoadTableResult {
        metadata_location: Some("s3://warehouse/db/t/metadata/v1.json".into()),
        metadata,
        config: Default::default(),
        storage_credentials: None,
    }
}

fn scripted_load(response: &serde_json::Value) -> TestServer {
    TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on("GET", TARGET, Reply::json(200, response)),
    )
}

#[test]
fn private_declaration_failure_reaches_both_column_projections_through_the_original_cpu() {
    let table = load_response();
    let unassigned = table.metadata.last_column_id() + 1;
    let mut response = serde_json::to_value(table).unwrap();
    let declaration =
        serde_json::json!({"version":1,"fields":[{"id":unassigned,"domain":"tinyint"}]});
    response["metadata"]["properties"][crate::schema_mapping::nominal_declaration::PROPERTY] =
        declaration.to_string().into();
    let server = scripted_load(&response);
    let (runtime, connector) = connector_with_catalog_at(
        "rest",
        &server.address().to_string(),
        std::path::Path::new("s3://warehouse"),
    );
    runtime.block_on(async {
        let relation = discover(&connector, context(), None).await.unwrap();
        assert!(relation.columns.is_empty());
        assert!(relation.version.is_some());
        for types in [false, true] {
            let before = server.count("GET", TARGET);
            let error = discover(&connector, context(), Some(types))
                .await
                .unwrap_err();
            assert_eq!(server.count("GET", TARGET) - before, 1);
            assert_eq!(Failure::stage(&error), Some(Stage::Columns));
            assert_eq!(Failure::restore(error).kind(), Kind::CorruptData);
        }
    });
}

#[test]
fn vended_table_without_credentials_fails_after_successful_metadata_load() {
    let response = serde_json::to_value(load_response()).unwrap();
    assert!(response.get("storage-credentials").is_none());
    let decoded =
        crate::metadata_json::from_slice_document::<crate::rest_protocol::wire::LoadTableResult>(
            &serde_json::to_vec(&response).unwrap(),
            crate::metadata_json::Document::TableResponse,
        )
        .unwrap();
    assert!(decoded.storage_credentials.is_none());
    let server = scripted_load(&response);
    let (runtime, connector) = connector_with_delegation_at(
        "rest",
        &server.address().to_string(),
        std::path::Path::new("s3://warehouse"),
        RestAccessDelegationMode::Vended,
    );
    runtime.block_on(async {
        for types in [false, true] {
            let error = discover(&connector, context(), Some(types))
                .await
                .unwrap_err();
            assert_eq!(error.kind(), Kind::InvalidRequest);
            assert_eq!(Failure::stage(&error), None);
        }
    });
    let gets = server.requests_to("GET", TARGET);
    assert_eq!(gets.len(), 2);
    for get in gets {
        assert_eq!(
            get.header("x-iceberg-access-delegation"),
            Some("vended-credentials")
        );
    }
}

#[derive(Default)]
struct DeniedIo {
    network: AtomicUsize,
    thrift: AtomicUsize,
}
impl ConnectorIoAdmissionPort for DeniedIo {
    fn request(&self, dependency: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError> {
        match dependency {
            SharedDependency::Network(_) => &self.network,
            SharedDependency::Thrift(_) => &self.thrift,
            _ => panic!("unexpected discovery dependency"),
        }
        .fetch_add(1, Ordering::SeqCst);
        Err(
            ConnectorError::new(Kind::PermissionDenied, "original I/O admission denied")
                .with_public_failure_detail(),
        )
    }
    fn request_owned(&self, _: NonZeroU64) -> Result<ConnectorIoRequest, ConnectorError> {
        panic!("no storage reads")
    }
    fn publication_obligation_started(&self) {
        panic!("no publication")
    }
    fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        panic!("no payload")
    }
}

async fn check_admission(connector: &IcebergMetadata) -> Arc<DeniedIo> {
    let io = Arc::new(DeniedIo::default());
    let error = discover(
        connector,
        context().with_io_admission(io.clone()),
        Some(false),
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), Kind::PermissionDenied);
    assert_eq!(
        error.public_failure_detail(),
        Some("original I/O admission denied")
    );
    assert_eq!(Failure::stage(&error), None);
    io
}

#[test]
fn rest_target_io_denial_preserves_original_cause_before_send() {
    let server = scripted_load(&serde_json::to_value(load_response()).unwrap());
    let (runtime, connector) = connector_with_catalog_at(
        "rest",
        &server.address().to_string(),
        std::path::Path::new("s3://warehouse"),
    );
    runtime.block_on(async {
        // Establish this same session before installing a refusal on the table GET.
        discover(&connector, context(), None).await.unwrap();
        let before = server.count("GET", TARGET);
        assert_eq!(before, 1);
        let io = check_admission(&connector).await;
        assert_eq!(io.network.load(Ordering::SeqCst), 1);
        assert_eq!(server.count("GET", TARGET) - before, 0);
    });
}

#[test]
fn hms_thrift_admission_and_upstream_table_failure_are_distinct() {
    // Reserve a local port without listening. Only the admitted SDK request
    // reaches the refused connection.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let (runtime, _warehouse, connector) =
        connector_with_catalog("hive", &socket.local_addr().unwrap().to_string());
    runtime.block_on(async {
        let io = check_admission(&connector).await;
        assert_eq!(io.thrift.load(Ordering::SeqCst), 1);
        let error = discover(&connector, context(), Some(true))
            .await
            .unwrap_err();
        assert_eq!(Failure::stage(&error), Some(Stage::Load));
        assert_eq!(Failure::restore(error).kind(), Kind::Unavailable);
    });
}
