// SPDX-License-Identifier: Apache-2.0

//! Observe the connector's internal scheduling, pagination and retained pointer.
use super::super::tests::install;
use super::*;
use crate::testkit::http::{Reply, Script, TestServer};
use novarocks_connector_api::connector::{ConnectorRequestContext, DiscoveryColumnProjection};
use novarocks_connector_types::testkit::statement_operation_identity;
use novarocks_resource_api::stop::StopSource;
use serde_json::{Value, json};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

#[tokio::test]
async fn name_listing_overlaps_databases_without_interleaving_their_continuations() {
    // The first database cannot return its token until the other starts.
    let started = Mutex::new(0);
    let gate = Condvar::new();
    let server = TestServer::start(Script::new().on_fn("POST", "/", move |request, _| {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let db = body["DatabaseName"].as_str().unwrap();
        if let Some(token) = body["NextToken"].as_str() {
            assert_eq!(token, format!("{db}-next"));
            return Reply::json(200, &json!({"TableList":[{"Name":"t","DatabaseName":db}]}));
        }
        let mut ready = started.lock().unwrap();
        *ready += 1;
        gate.notify_all();
        let (_ready, timeout) = gate
            .wait_timeout_while(ready, Duration::from_secs(10), |n| *n < 2)
            .unwrap();
        if timeout.timed_out() {
            return Reply::json(400, &json!({"__type":"NoConcurrentRequest"}));
        }
        Reply::json(
            200,
            &json!({"TableList":[],"NextToken":format!("{db}-next")}),
        )
    }));
    let client = install(&server, "1").await.unwrap();
    let tables = client
        .discover(vec!["a".into(), "b".into()], false)
        .await
        .unwrap();
    assert_eq!(tables.len(), 2);
    assert_eq!(server.requests().len(), 4);
}

#[tokio::test]
async fn column_listing_and_single_thread_name_listing_finish_each_database_in_order() {
    for columns in [true, false] {
        let server = TestServer::start(Script::new().on_fn("POST", "/", |request, _| {
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            if body.get("NextToken").is_none() {
                return Reply::json(200, &json!({"NextToken":"next"}));
            }
            Reply::json(200, &json!({"TableList":[]}))
        }));
        let mut client = install(&server, "1").await.unwrap();
        if !columns {
            client.settings.parallelism = 1;
        }
        client
            .discover(vec!["a".into(), "b".into()], columns)
            .await
            .unwrap();
        let ordered = server
            .requests()
            .iter()
            .map(|request| {
                let body: Value = serde_json::from_slice(&request.body).unwrap();
                body["DatabaseName"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>();
        assert_eq!(ordered, ["a", "a", "b", "b"]);
    }
}

#[tokio::test]
async fn mixed_listing_uses_original_cache_without_point_lookups_or_files() {
    let pointer = "s3://inaccessible/table/metadata/v3.json";
    let server=TestServer::start(Script::new().on("POST","/",Reply::json(200,&json!({"TableList":[
        {"Name":"cached","Parameters":{"table_type":"iceberg","metadata_location":pointer,"trino_table_metadata_info_valid_for":pointer},
            "StorageDescriptor":{"Columns":[{"Name":"id","Type":"int","Parameters":{"trino_type_id":"integer","trino_not_null":"true"}}]}},
        {"Name":"hive","TableType":"EXTERNAL_TABLE"},
        {"Name":"view","TableType":"VIRTUAL_VIEW"},
        {"Name":"mv","TableType":"VIRTUAL_VIEW","Parameters":{"comment":"Presto Materialized View"}},
        {"Name":"stale","Parameters":{"table_type":"ICEBERG","metadata_location":pointer,"trino_table_metadata_info_valid_for":"old"},
            "StorageDescriptor":{"Columns":[{"Name":"id","Type":"int","Parameters":{"trino_type_id":"integer"}}]}},
    ]}))));
    let client = install(&server, "1").await.unwrap();
    let mut tables = client.discover(vec!["db".into()], true).await.unwrap();
    assert_eq!(tables.len(), 5);
    let cached = tables.remove(0);
    let (version, source) = cached
        .columns
        .unwrap()
        .resolve(client.binding.clone())
        .await
        .unwrap();
    assert_eq!(version, pointer);
    let context = ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(60),
        StopSource::new().view(),
        statement_operation_identity(),
    )
    .unwrap();
    let columns = crate::metadata::with_pure_schema_creation(&context, |creation| {
        source
            .columns(
                DiscoveryColumnProjection {
                    data_type: true,
                    ..Default::default()
                },
                creation,
            )
            .map_err(crate::metadata::metadata_creation_error)
    })
    .unwrap();
    assert_eq!(columns.len(), 1);
    assert_eq!(columns[0].name.as_ref(), "id");
    assert!(!columns[0].nullable);
    assert!(columns[0].data_type.is_some());
    assert_eq!(tables[0].kind, ListedRelationKind::ForeignTable);
    assert_eq!(tables[1].kind, ListedRelationKind::MaterializedView);
    assert_eq!(tables[3].kind, ListedRelationKind::View);
    for i in [0, 1, 3] {
        assert!(tables[i].columns.is_none())
    }
    let stale = tables[2].columns.as_ref().unwrap();
    assert_eq!(stale.pointer.as_deref(), Some(pointer));
    assert!(stale.cached.is_none());
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn display_continues_after_missing_or_denied_databases_but_reports_other_failures() {
    let server = TestServer::start(Script::new().on_sequence(
        "POST",
        "/",
        vec![
            Reply::json(400, &json!({"__type":"AccessDeniedException"})),
            Reply::json(400, &json!({"__type":"EntityNotFoundException"})),
            Reply::json(200, &json!({"TableList":[{"Name":"orders"}]})),
            Reply::json(400, &json!({"__type":"InvalidInputException"})),
        ],
    ));
    let client = install(&server, "1").await.unwrap();
    let tables = client
        .discover(vec!["a".into(), "b".into(), "c".into()], true)
        .await
        .unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].table.namespace.as_ref(), "c");
    let error = client
        .table_names("d", ConnectorListingPageSize::DEFAULT, true)
        .await
        .unwrap_err();
    assert!(error.message().contains("ICEBERG_CATALOG_ERROR"));
    assert!(error.message().contains("InvalidInputException"));
}
