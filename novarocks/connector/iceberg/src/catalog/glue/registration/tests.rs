// SPDX-License-Identifier: Apache-2.0
use super::super::tests::install;
use super::*;
use crate::fs_io::TEST_STORAGE_REQUESTS;
use crate::iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadataBuilder,
};
use crate::testkit::http::{Reply, Script, TestServer};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    CatalogName, ConnectorErrorKind, ConnectorTableIdentity, testkit::statement_operation_identity,
};
use novarocks_failure_types::{FailureProjection, connector_reason};
use novarocks_resource_api::stop::StopSource;
use serde_json::json;
use std::{
    fs,
    io::Write,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

fn database() -> Reply {
    Reply::json(200, &json!({"Database":{"Name":"db"}}))
}

fn table() -> ConnectorTableIdentity {
    ConnectorTableIdentity {
        catalog_name: CatalogName::parse("ice").unwrap(),
        namespace: "db".into(),
        table: "orders".into(),
    }
}

async fn setup(server: &TestServer) -> (GlueCatalog, IcebergReadBinding) {
    let client = install(server, "1").await.unwrap();
    let ctx = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        StopSource::new().view(),
        statement_operation_identity(),
    )
    .unwrap();
    let binding = client.binding.for_request(ctx);
    (
        GlueCatalog::new(Arc::new(client), Default::default()),
        binding,
    )
}

fn metadata(location: &str) -> Vec<u8> {
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::optional(
            1,
            "id",
            PrimitiveType::Long.into(),
        ))])
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        location.to_owned(),
        FormatVersion::V2,
        Default::default(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    serde_json::to_vec(&metadata).unwrap()
}

#[tokio::test]
async fn explicit_registration_skips_listing_and_preserves_pointer_owner_and_table_root() {
    let server =
        TestServer::start(Script::new().on_sequence("POST", "/", vec![database(), database()]));
    let (catalog, binding) = setup(&server).await;
    let dir = tempfile::tempdir().unwrap();
    let root = format!("file://{}", dir.path().display());
    let original = "s3a://bucket/orders";
    let bytes = metadata(original);
    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gzip.write_all(&bytes).unwrap();
    let compressed = gzip.finish().unwrap();
    fs::write(dir.path().join("v7.metadata.json"), &bytes).unwrap();
    fs::write(dir.path().join("00008-ab.gz.metadata.json"), &compressed).unwrap();
    for (explicit, expected) in [
        (Some("v7.metadata.json"), "v7.metadata.json"),
        (None, "00008-ab.gz.metadata.json"),
    ] {
        let operation = Operation::RegisterTable {
            table: table(),
            table_location: "s3://bucket/orders/".to_owned(),
            metadata_file_name: explicit.map(str::to_owned),
            metadata_location: Some(format!("{root}/")),
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let action = TEST_STORAGE_REQUESTS
            .scope(
                requests.clone(),
                catalog.prepare_registration(&operation, &binding),
            )
            .await
            .unwrap();
        let input = action.input.unwrap();
        let pointer = format!("{root}/{expected}");
        assert_eq!(input.owner(), Some("test-user"));
        assert_eq!(
            input.storage_descriptor().unwrap().location(),
            Some(original)
        );
        assert_eq!(action.pointer.as_deref(), Some(pointer.as_str()));
        let requests = requests.lock().unwrap();
        let reads: Vec<_> = requests.iter().map(|r| r.operation).collect();
        if explicit.is_some() {
            assert_eq!(reads, ["read"]);
        } else {
            assert_eq!(reads, ["registration_list", "read"]);
        }
        assert_eq!(requests.last().unwrap().path, pointer);
    }
    assert_eq!(
        fs::read(dir.path().join("v7.metadata.json")).unwrap(),
        bytes
    );
    assert_eq!(
        fs::read(dir.path().join("00008-ab.gz.metadata.json")).unwrap(),
        compressed
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    assert_eq!(server.requests().len(), 2);
}

#[tokio::test]
async fn missing_explicit_file_and_wrong_table_root_have_distinct_failures() {
    let server = TestServer::start(Script::new().on("POST", "/", database()));
    let (catalog, binding) = setup(&server).await;
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("metadata")).unwrap();
    fs::write(
        dir.path().join("metadata/v7.metadata.json"),
        metadata("s3://other/table"),
    )
    .unwrap();
    for (file, reason) in [
        (" ", connector_reason::PROCEDURE_ARGUMENT_INVALID),
        ("other/file", connector_reason::PROCEDURE_ARGUMENT_INVALID),
        (
            "v6.metadata.json",
            connector_reason::PROCEDURE_ARGUMENT_INVALID,
        ),
        (
            "v7.metadata.json",
            connector_reason::ICEBERG_INVALID_METADATA,
        ),
    ] {
        let operation = Operation::RegisterTable {
            table: table(),
            table_location: format!("file://{}", dir.path().display()),
            metadata_file_name: Some(file.into()),
            metadata_location: None,
        };
        let error = catalog
            .prepare_registration(&operation, &binding)
            .await
            .err()
            .unwrap();
        assert_eq!(error.failure_fact().reason(), reason, "{file}: {error}");
    }
}

#[tokio::test]
async fn unregister_only_classifies_the_entry_and_never_reads_metadata() {
    let missing = || Reply::json(400, &json!({"__type":"EntityNotFoundException"}));
    let server = TestServer::start(Script::new().on_sequence("POST","/",vec![
        missing(),
        database(), missing(),
        database(), Reply::json(200,&json!({"Table":{"Name":"orders","TableType":"VIRTUAL_VIEW","Parameters":{"table_type":"ICEBERG"}}})),
        database(), Reply::json(200,&json!({"Table":{"Name":"orders","Parameters":{"table_type":"ICEBERG","metadata_location":"s3://unavailable/file"}}})),
        database(), Reply::json(200,&json!({"Table":{"Name":"orders","Parameters":{"table_type":"ICEBERG"}}})),
    ]));
    let (catalog, binding) = setup(&server).await;
    let operation = Operation::UnregisterTable { table: table() };
    let requests = Arc::new(Mutex::new(Vec::new()));
    TEST_STORAGE_REQUESTS
        .scope(requests.clone(), async {
            for kind in [
                ConnectorErrorKind::NotFound,
                ConnectorErrorKind::NotFound,
                ConnectorErrorKind::Unsupported,
            ] {
                let error = catalog
                    .prepare_registration(&operation, &binding)
                    .await
                    .err()
                    .unwrap();
                assert_eq!(error.kind(), kind);
            }
            for expected in [Some("s3://unavailable/file"), None] {
                let action = catalog
                    .prepare_registration(&operation, &binding)
                    .await
                    .unwrap();
                assert!(action.input.is_none());
                assert_eq!(action.pointer.as_deref(), expected);
            }
        })
        .await;
    assert_eq!(server.requests().len(), 9);
    assert!(requests.lock().unwrap().is_empty());
}
