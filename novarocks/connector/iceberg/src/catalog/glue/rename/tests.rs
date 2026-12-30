// SPDX-License-Identifier: Apache-2.0
use super::super::tests::install;
use super::*;
use crate::catalog::publication_send::{CatalogHandoff, test_authority::Gate};
use crate::commit::attempt::observation::CatalogSendEvidence as Evidence;
use crate::fixtures::statistics::{linear, schema, table_metadata};
use crate::iceberg::spec::PrimitiveType;
use crate::testkit::http::{Reply, Script, TestServer};
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    CatalogName, ConnectorTableIdentity, testkit::statement_operation_identity,
};
use novarocks_resource_api::stop::StopSource;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

fn command(if_exists: bool) -> ConnectorCatalogMutationOperation {
    let identity = |db: &str, name: &str| ConnectorTableIdentity {
        catalog_name: CatalogName::parse("glue").unwrap(),
        namespace: db.into(),
        table: name.into(),
    };
    ConnectorCatalogMutationOperation::RenameTable {
        table: identity("db", "a"),
        target: identity("other", "b"),
        if_exists,
    }
}

fn record(name: &str, pointer: &str) -> Value {
    json!({
        "Name": name,
        "Owner": "original",
        "VersionId": if name == "a" { "11" } else { "1" },
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {
            "table_type":"ICEBERG", "metadata_location":pointer,
            "previous_metadata_location":"m6", "external_parameter":"preserved"
        },
        "StorageDescriptor": {"Location": "s3://warehouse/separate"}
    })
}

fn metadata(directory: &tempfile::TempDir) -> String {
    let path = directory.path().join("v7.metadata.json");
    let data = table_metadata(
        "s3://warehouse/data",
        &[schema(&[(1, "id", PrimitiveType::Long)])],
        &linear(2),
        vec![],
    );
    std::fs::write(&path, serde_json::to_vec(&data).unwrap()).unwrap();
    format!("file://{}", path.display())
}

fn missing() -> Reply {
    Reply::json(400, &json!({"__type":"EntityNotFoundException"}))
}

fn denied() -> Reply {
    Reply::json(
        400,
        &json!({"__type":"AccessDeniedException","Message":"private"}),
    )
}

fn found(table: &Value) -> Reply {
    Reply::json(200, &json!({"Table":table}))
}

fn db() -> Reply {
    Reply::json(200, &json!({"Database":{"Name":"other"}}))
}

struct Fixture {
    server: TestServer,
    catalog: GlueCatalog,
    binding: IcebergReadBinding,
    _stop: StopSource,
}

impl Fixture {
    async fn new(replies: Vec<Reply>, cache: bool) -> Self {
        let server = TestServer::start(Script::new().on_sequence("POST", "/", replies));
        let mut client = install(&server, "2").await.unwrap();
        client.settings.cache_metadata = cache;
        let stop = StopSource::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(30),
            stop.view(),
            statement_operation_identity(),
        )
        .unwrap()
        .with_statement_publication(Some(Arc::new(Gate::default())));
        let binding = client.binding.for_request(context);
        Self {
            server,
            catalog: GlueCatalog::new(Arc::new(client), Default::default()),
            binding,
            _stop: stop,
        }
    }

    async fn prepare(&self) -> Rename {
        self.catalog
            .prepare_rename(&command(false), &self.binding)
            .await
            .unwrap()
            .unwrap()
    }

    async fn issue(&self, action: Action) -> Evidence {
        let handoff = CatalogHandoff::open(read::context(&self.binding).unwrap(), [7; 16]).unwrap();
        let result = action.send(&self.catalog.client, handoff).await;
        assert!(result.finalization.is_none());
        result.evidence
    }
}

#[tokio::test]
async fn if_exists_only_applies_to_a_missing_source() {
    let mut view = record("a", "m7");
    view["TableType"] = json!("VIRTUAL_VIEW");
    let mut storage = record("a", "m7");
    storage["Parameters"]["novarocks.mv.storage"] = json!("true");
    let source = record("a", "m7");
    let fixture = Fixture::new(
        vec![
            missing(),
            missing(),
            denied(),
            found(&view),
            found(&storage),
            found(&source),
            missing(),
            found(&source),
            db(),
            found(&record("b", "m7")),
        ],
        true,
    )
    .await;
    assert!(
        fixture
            .catalog
            .prepare_rename(&command(true), &fixture.binding)
            .await
            .unwrap()
            .is_none()
    );
    use ConnectorErrorKind::*;
    for (if_exists, kind) in [
        (false, NotFound),
        (true, PermissionDenied),
        (true, Unsupported),
        (true, Unsupported),
        (true, NotFound),
        (true, InvalidRequest),
    ] {
        let error = fixture
            .catalog
            .prepare_rename(&command(if_exists), &fixture.binding)
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), kind);
        if kind == InvalidRequest {
            assert_eq!(error.failure_fact().reason(), ICEBERG_TABLE_ALREADY_EXISTS);
        }
    }
    assert!(fixture.server.requests().iter().all(|r| matches!(
        r.header("x-amz-target"),
        Some("AWSGlue.GetTable" | "AWSGlue.GetDatabase")
    )));
}

#[tokio::test]
async fn create_rebuilds_columns_without_relocating_the_table_or_inventing_storage() {
    let directory = tempfile::tempdir().unwrap();
    let pointer = metadata(&directory);
    let mut original = record("a", &pointer);
    original
        .as_object_mut()
        .unwrap()
        .remove("StorageDescriptor");
    original["Parameters"]["trino_table_metadata_info_valid_for"] = json!("old");
    let ok = || Reply::json(200, &json!({}));
    let fixture = Fixture::new(vec![found(&original), db(), missing(), ok(), ok()], true).await;
    let rename = fixture.prepare().await;
    assert_eq!(rename.snapshot, Some(2));
    assert!(matches!(
        fixture.issue(rename.create()).await,
        Evidence::Applied { .. }
    ));
    assert!(matches!(
        fixture.issue(rename.remove()).await,
        Evidence::Applied { .. }
    ));
    let requests = fixture.server.requests();
    let create: Value = serde_json::from_slice(&requests[3].body).unwrap();
    assert_eq!(create["DatabaseName"], "other");
    let input = &create["TableInput"];
    assert_eq!(input["Name"], "b");
    assert_eq!(input["Owner"], "original");
    assert!(input["StorageDescriptor"]["Location"].is_null());
    assert_eq!(input["StorageDescriptor"]["Columns"][0]["Name"], "id");
    assert_eq!(input["Parameters"]["external_parameter"], "preserved");
    assert_eq!(input["Parameters"]["metadata_location"], pointer);
    assert_eq!(input["Parameters"]["previous_metadata_location"], "m6");
    assert_eq!(
        input["Parameters"]["trino_table_metadata_info_valid_for"],
        pointer
    );
    let delete: Value = serde_json::from_slice(&requests[4].body).unwrap();
    assert_eq!(delete["DatabaseName"], "db");
    assert_eq!(delete["Name"], "a");
    assert_eq!(
        requests[4].header("x-amz-target"),
        Some("AWSGlue.DeleteTable")
    );
}

#[tokio::test]
async fn rejected_removal_can_only_compensate_the_expected_projection() {
    let directory = tempfile::tempdir().unwrap();
    let pointer = metadata(&directory);
    let source = record("a", &pointer);
    let target = record("b", &pointer);
    for (response, outcome) in [
        (Reply::json(200, &json!({})), "applied"),
        (denied(), "rejected"),
        (Reply::CloseAfterRequest, "unknown"),
    ] {
        let fixture = Fixture::new(
            vec![
                found(&source),
                db(),
                missing(),
                Reply::json(200, &json!({})),
                denied(),
                found(&source),
                found(&target),
                response,
            ],
            false,
        )
        .await;
        let rename = fixture.prepare().await;
        assert!(matches!(
            fixture.issue(rename.create()).await,
            Evidence::Applied { .. }
        ));
        assert!(matches!(
            fixture.issue(rename.remove()).await,
            Evidence::Rejected { .. }
        ));
        let (_, compensation) = rename.observe(&fixture.catalog, &fixture.binding).await;
        let result = fixture.issue(compensation.unwrap()).await;
        assert!(matches!(
            (result, outcome),
            (Evidence::Applied { .. }, "applied")
                | (Evidence::Rejected { .. }, "rejected")
                | (Evidence::Unknown { .. }, "unknown")
        ));
        let requests = fixture.server.requests();
        assert_eq!(requests.len(), 8);
        let request =
            |index: usize| -> Value { serde_json::from_slice(&requests[index].body).unwrap() };
        assert_eq!(
            request(3)["TableInput"]["StorageDescriptor"]["Location"],
            "s3://warehouse/separate"
        );
        assert_eq!(request(4)["Name"], "a");
        assert_eq!(request(5)["Name"], "a");
        assert_eq!(request(6)["Name"], "b");
        assert_eq!(request(7)["Name"], "b");
        assert_eq!(
            requests[7].header("x-amz-target"),
            Some("AWSGlue.DeleteTable")
        );
    }
}

#[tokio::test]
async fn changed_or_unreadable_entries_and_replaced_files_prevent_compensation() {
    let directory = tempfile::tempdir().unwrap();
    let pointer = metadata(&directory);
    let source = record("a", &pointer);
    let target = record("b", &pointer);
    let mut updated_source = source.clone();
    updated_source["VersionId"] = json!("12");
    let mut changed_owner = target.clone();
    changed_owner["Owner"] = json!("later");
    let fixture = Fixture::new(
        vec![
            found(&source),
            db(),
            missing(),
            denied(),
            found(&target),
            found(&source),
            denied(),
            missing(),
            found(&target),
            found(&source),
            missing(),
            found(&updated_source),
            found(&target),
            found(&source),
            found(&changed_owner),
            found(&source),
            found(&record("b", "m8")),
            found(&source),
            found(&target),
        ],
        false,
    )
    .await;
    let rename = fixture.prepare().await;
    for diagnostic in [
        "source: read denied",
        "target: read denied",
        "source: absent",
        "target: absent",
        "source: changed",
        "target: changed",
        "target: different",
        "metadata changed",
    ] {
        if diagnostic == "metadata changed" {
            assert_eq!(metadata(&directory), pointer);
        }
        let (message, compensation) = rename.observe(&fixture.catalog, &fixture.binding).await;
        assert!(compensation.is_none());
        assert!(message.contains(diagnostic), "{message}");
        assert!(!message.contains("private") && !message.contains(&pointer));
    }
    assert_eq!(fixture.server.requests().len(), 19);
}
