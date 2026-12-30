// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::catalog_config::{IcebergDeploymentText, prepare_glue_deployment_configuration};
use crate::testkit::http::{Reply, Script, TestServer};
use novarocks_connector_types::ConnectorErrorKind;
use novarocks_fs::{
    FsAccessResolver, TokioFileIoRuntime, TokioFileIoSpawner, TokioRefreshExecutor,
};
use serde_json::{Value, json};

fn binding() -> IcebergReadBinding {
    let handle = tokio::runtime::Handle::current();
    IcebergReadBinding::new(
        None,
        FsAccessResolver::new(),
        Arc::new(TokioFileIoRuntime::new(handle.clone())),
        TokioRefreshExecutor::shared(handle.clone()),
        Arc::new(TokioFileIoSpawner::new(handle)),
    )
}

pub(super) async fn install(server: &TestServer, attempts: &str) -> Result<GlueClient, String> {
    let url = server.url();
    let config = prepare_glue_deployment_configuration(|key| {
        let value = match key {
            "hive.metastore.glue.endpoint-url" => &url,
            "hive.metastore.glue.region" => "eu-west-1",
            "hive.metastore.glue.aws-access-key" => "glue-id",
            "hive.metastore.glue.aws-secret-key" => "glue-secret",
            "hive.metastore.glue.catalogid" => "123456789012",
            "hive.metastore.glue.max-error-retries" => attempts,
            _ => return None,
        };
        Some(IcebergDeploymentText {
            value,
            sensitive: false,
        })
    })
    .unwrap();
    GlueClient::install(
        config.glue.unwrap(),
        binding(),
        crate::iceberg::Runtime::try_current().unwrap(),
    )
    .await
}

#[tokio::test]
async fn follows_empty_pages_and_preserves_the_signed_catalog() {
    let server=TestServer::start(Script::new().on_sequence("POST","/",vec![
        Reply::json(200,&json!({"DatabaseList":[],"NextToken":"database-page"})),
        Reply::json(200,&json!({"DatabaseList":[{"Name":"db"}]})),
        Reply::json(200,&json!({"TableList":[{"Name":"orders","Parameters":{"table_type":"ICEBERG"}}],"NextToken":"next"})),
        Reply::json(400,&json!({"__type":"AccessDeniedException"})),
        Reply::json(400,&json!({"__type":"AccessDeniedException"})),
    ]));
    let client = install(&server, "1").await.unwrap();
    let bound = ConnectorListingPageSize::DEFAULT;
    assert_eq!(client.databases(bound).await.unwrap(), ["db"]);
    assert_eq!(
        client.table_names("db", bound, true).await.unwrap(),
        ["orders"]
    );
    assert_eq!(
        client
            .table_names("db", bound, false)
            .await
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::PermissionDenied
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 5);
    for (i, r) in requests.iter().enumerate() {
        let request: Value = serde_json::from_slice(&r.body).unwrap();
        assert_eq!(request["CatalogId"], "123456789012");
        assert_eq!(
            request["NextToken"].as_str(),
            match i {
                1 => Some("database-page"),
                3 => Some("next"),
                _ => None,
            }
        );
        let authorization = r.header("authorization").unwrap();
        assert!(authorization.contains("Credential=glue-id/"));
        assert!(authorization.contains("/eu-west-1/glue/aws4_request"));
    }
}

#[tokio::test]
async fn attempt_limit_counts_initial_request_and_stops_after_possible_delete() {
    let server = TestServer::start(Script::new().on_sequence(
        "POST",
        "/",
        vec![
            Reply::json(400, &json!({"__type":"ThrottlingException"})),
            Reply::json(400, &json!({"__type":"ConcurrentModificationException"})),
            Reply::json(200, &json!({"Database":{"Name":"db"}})),
            Reply::CloseAfterRequest,
        ],
    ));
    assert!(install(&server, "0").await.is_err());
    assert!(server.requests().is_empty());
    assert!(
        install(&server, "1")
            .await
            .unwrap()
            .get_database("db")
            .await
            .is_err()
    );
    assert_eq!(server.requests().len(), 1);
    let client = install(&server, "2").await.unwrap();
    assert_eq!(client.get_database("db").await.unwrap().name(), "db");
    let result = client
        .call(false, || {
            client
                .sdk
                .delete_table()
                .set_catalog_id(client.catalog_id())
                .database_name("db")
                .name("orders")
                .send()
        })
        .await;
    assert!(result.unwrap_err().uncertain);
    assert_eq!(server.requests().len(), 4);
}

#[tokio::test]
async fn drop_requires_positive_classification_and_an_acknowledged_delete() {
    use crate::catalog::{
        PreparedTableDrop,
        catalog_request::CatalogPublicationRequest,
        publication_send::{CatalogHandoff, PreparedPublication, test_authority::Gate},
    };
    use crate::commit::attempt::observation::CatalogSendEvidence;
    use novarocks_connector_api::connector::{
        ConnectorDropPreparation, ConnectorTableRequest, ConnectorTableResolution,
        ExternalMutationFinalization,
    };
    use novarocks_connector_types::{
        CatalogName, ConnectorTableIdentity, LocalConnectorBindingEpoch,
        testkit::statement_operation_identity,
    };
    use novarocks_resource_api::stop::StopSource;
    use std::time::{Duration, Instant};
    let missing = || Reply::json(400, &json!({"__type":"EntityNotFoundException"}));
    let damaged = || {
        Reply::json(
            200,
            &json!({"Table":{"Name":"orders","TableType":"EXTERNAL_TABLE","Parameters":{"table_type":"ICEBERG"}}}),
        )
    };
    let server=TestServer::start(Script::new().on_sequence("POST","/",vec![
        missing(),Reply::json(400,&json!({"__type":"AccessDeniedException"})),
        Reply::json(200,&json!({"Table":{"Name":"orders","TableType":"VIRTUAL_VIEW","Parameters":{"table_type":"ICEBERG"}}})),
        damaged(),Reply::CloseAfterRequest,missing(),damaged(),Reply::json(200,&json!({})),
    ]));
    let client = install(&server, "3").await.unwrap();
    let owner = GlueCatalog::new(Arc::new(client), Default::default());
    let source = StopSource::new();
    let gate = Gate::default();
    let ctx = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(30),
        source.view(),
        statement_operation_identity(),
    )
    .unwrap()
    .with_statement_publication(Some(Arc::new(gate.clone())));
    let operation = [4; 16];
    let table = CatalogTableName::new("db", "orders");
    let request = ConnectorTableRequest {
        table: ConnectorTableIdentity {
            catalog_name: CatalogName::parse("ice").unwrap(),
            namespace: "db".into(),
            table: "orders".into(),
        },
        resolution: ConnectorTableResolution::StrictBaseTable,
        context: ctx.clone(),
    };
    let prepare = || {
        owner.prepare_drop(
            request.clone(),
            operation,
            LocalConnectorBindingEpoch::from_bytes([9; 16]),
            None,
            binding().for_request(ctx.clone()),
        )
    };
    assert!(matches!(
        prepare().await.unwrap(),
        ConnectorDropPreparation::Missing
    ));
    assert_eq!(
        prepare().await.err().unwrap().kind(),
        ConnectorErrorKind::PermissionDenied
    );
    assert_eq!(
        prepare().await.err().unwrap().kind(),
        ConnectorErrorKind::Unsupported
    );
    assert!(owner.consume(&ctx, operation, &table).is_err());
    for acknowledged in [false, true] {
        assert!(matches!(
            prepare().await.unwrap(),
            ConnectorDropPreparation::Damaged
        ));
        let retained = owner.consume(&ctx, operation, &table).unwrap();
        assert!(owner.consume(&ctx, operation, &table).is_err());
        let mut frozen = owner
            .freeze_catalog_request(
                CatalogPublicationRequest::DropTable {
                    table: table.clone(),
                    no_op_if_missing: true,
                    purge: true,
                    capture: Some(retained.receipt()),
                },
                operation,
            )
            .unwrap();
        frozen.attach_drop(Some(retained));
        assert!(frozen.drop_scope().is_none());
        let PreparedPublication::Mutation { send, .. } = owner
            .prepare_native(frozen, ctx.clone(), binding().for_request(ctx.clone()))
            .await
            .unwrap()
        else {
            panic!("missing drop send")
        };
        let completion = send
            .send_once(
                owner.evidence_policy.begin_evidence(&ctx).unwrap(),
                CatalogHandoff::open(&ctx, operation).unwrap(),
            )
            .await;
        if acknowledged {
            assert!(matches!(
                completion.evidence,
                CatalogSendEvidence::Applied { .. }
            ));
            let finalization = completion
                .finalization
                .unwrap()
                .run(owner.evidence_policy.begin_finalization().unwrap())
                .await;
            assert!(matches!(
                finalization,
                ExternalMutationFinalization::Failed(_)
            ));
        } else {
            assert!(matches!(
                completion.evidence,
                CatalogSendEvidence::Unknown { .. }
            ));
            assert!(completion.finalization.is_none());
        }
    }
    assert_eq!(gate.counts(), (2, 2));
    assert_eq!(server.requests().len(), 8);
    assert_eq!(
        server
            .requests()
            .iter()
            .filter(|r| r.header("x-amz-target") == Some("AWSGlue.DeleteTable"))
            .count(),
        2
    );
}

#[test]
fn iceberg_defaults_to_skipping_glue_archives() {
    for (value, expected) in [(None, true), (Some("false"), false), (Some("true"), true)] {
        let config = prepare_glue_deployment_configuration(|key| {
            if key == "hive.metastore.glue.skip-archive" {
                value.map(|value| IcebergDeploymentText {
                    value,
                    sensitive: false,
                })
            } else {
                None
            }
        })
        .unwrap();
        assert_eq!(config.glue.unwrap().skip_archive, expected);
    }
}

#[tokio::test]
async fn conditional_replays_keep_the_original_version_and_earlier_uncertainty() {
    let server = TestServer::start(Script::new().on_sequence(
        "POST",
        "/",
        vec![
            Reply::CloseAfterRequest,
            Reply::json(400, &json!({"__type":"ConcurrentModificationException"})),
            Reply::json(400, &json!({"__type":"AccessDeniedException"})),
        ],
    ));
    let client = install(&server, "10").await.unwrap();
    let input = aws_sdk_glue::types::TableInput::builder()
        .name("orders")
        .parameters("metadata_location", "s3://test/metadata/v2.metadata.json")
        .build()
        .unwrap();
    let call = || {
        client
            .sdk
            .update_table()
            .set_catalog_id(client.catalog_id())
            .database_name("db")
            .table_input(input.clone())
            .version_id("41")
            .skip_archive(false)
            .send()
    };
    let conflict = client.conditional(call).await.unwrap_err();
    assert!(conflict.uncertain);
    assert_eq!(conflict.code, "ConcurrentModificationException");
    let calls = server.requests();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].body, calls[1].body);
    let doc: serde_json::Value = serde_json::from_slice(&calls[1].body).unwrap();
    assert_eq!(doc["VersionId"], "41");
    assert_eq!(doc["SkipArchive"], false);
    let denied = client.conditional(call).await.unwrap_err();
    assert!(!denied.uncertain);
    assert_eq!(denied.code, "AccessDeniedException");
    assert_eq!(server.requests().len(), 3);
}
