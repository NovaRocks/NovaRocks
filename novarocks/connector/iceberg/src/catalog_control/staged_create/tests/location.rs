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

use super::*;
use crate::rest_protocol::test_server::{Reply, Script, TestServer};
use novarocks_connector_api::connector::{
    ConnectorCatalogMutation, ConnectorCatalogMutationOperation, ConnectorCatalogMutationRequest,
    ExternalMutationOutcome,
};
use novarocks_connector_types::DdlPropertyValue;
use novarocks_failure_types::FailureProjection;
use novarocks_failure_types::connector_reason::ICEBERG_FILESYSTEM_ERROR;
use serde_json::json;

#[derive(Clone, Copy)]
enum CreateResult {
    Accepted,
    PlantFile,
    Conflict,
}

fn catalog_server(namespace: Option<&str>, assigned: String, response: CreateResult) -> TestServer {
    let namespace = namespace.map_or_else(|| json!({}), |location| json!({"location": location}));
    let visible = Arc::new(Mutex::new(None::<serde_json::Value>));
    let current = visible.clone();
    TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_fn("GET", "/v1/namespaces/db/tables/t", move |_,_|{
                current.lock().unwrap().as_ref().map_or_else(||Reply::status(404),|metadata|Reply::json(200,metadata))
            })
            .on("POST","/v1/namespaces/db/tables/t",Reply::status(400))
            .on(
                "GET",
                "/v1/namespaces/db",
                Reply::json(200, &json!({"namespace": ["db"], "properties": namespace})),
            )
            .on_fn("POST", "/v1/namespaces/db/tables", move |request, _| {
                let request: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                let location = request["location"].as_str().unwrap_or(&assigned);
                if matches!(response,CreateResult::Conflict) {
                    return Reply::status(409);
                }
                let staged=request["stage-create"] == true;
                if matches!(response,CreateResult::PlantFile) {
                    let local = std::path::Path::new(location.strip_prefix("file://").unwrap());
                    std::fs::create_dir_all(local).unwrap();
                    std::fs::write(local.join("other-writer.parquet"), b"prior content").unwrap();
                }
                let schema = Schema::builder()
                    .with_fields(vec![Arc::new(crate::iceberg::spec::NestedField::required(
                        1,
                        "id",
                        crate::iceberg::spec::Type::Primitive(
                            crate::iceberg::spec::PrimitiveType::Long,
                        ),
                    ))])
                    .build()
                    .unwrap();
                let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
                    schema,
                    crate::iceberg::spec::PartitionSpec::unpartition_spec(),
                    crate::iceberg::spec::SortOrder::unsorted_order(),
                    location.to_owned(),
                    FormatVersion::V2,
                    HashMap::new(),
                )
                .unwrap()
                .build()
                .unwrap()
                .metadata;
                let body=json!({"metadata-location": (!staged).then(||format!("{location}/metadata/v1.json")), "metadata": metadata});
                if !staged{
                    *visible.lock().unwrap()=Some(body.clone());
                }
                Reply::json(200,&body)
            }),
    )
}

fn request_with_properties(
    adapter: &IcebergStagedCreateAdapter,
    location: Option<&str>,
    version: i32,
) -> ConnectorStagedCreatePrepareRequest {
    let original = stage_http_request(adapter, context());
    let lease = ordinary_ctas_lease(adapter);
    let mut values = ctas_defaults(&lease);
    values
        .iter_mut()
        .find(|(key, _)| key.as_ref() == "format_version")
        .unwrap()
        .1 = DdlPropertyValue::Integer(version);
    if let Some(location) = location {
        values.push((
            "location".into(),
            DdlPropertyValue::Varchar(location.into()),
        ));
    }
    let storage = lease
        .prepare_ctas_properties(values.into(), None, &original.context)
        .unwrap();
    lease
        .prepare_typed_request(
            original.publication_id,
            original.operation_id,
            original.table,
            original.columns,
            storage,
            original.policy,
            original.context,
        )
        .unwrap()
}

fn recorded_location(
    request: &crate::rest_protocol::test_server::RecordedRequest,
) -> Option<String> {
    serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["location"]
        .as_str()
        .map(str::to_owned)
}

fn assert_computed_location(location: &str, namespace: &str) {
    let suffix = location.strip_prefix(&format!("{namespace}/t-")).unwrap();
    assert_eq!(suffix.len(), 32);
    assert!(
        suffix
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );
}

// Observes the original stage's location binding before any writer is opened.
#[test]
fn ctas_stages_explicit_and_derived_locations_and_retains_an_immediate_create_receipt() {
    let root = tempfile::tempdir().unwrap();
    let explicit = format!("file://{}/explicit", root.path().display());
    let assigned = format!("file://{}/assigned", root.path().display());
    std::fs::create_dir(root.path().join("assigned")).unwrap();
    std::fs::write(
        root.path().join("assigned/existing.parquet"),
        b"owned by another writer",
    )
    .unwrap();
    let namespace = format!("file://{}/namespace", root.path().display());

    for (namespace, explicit) in [
        (Some(namespace.as_str()), Some(explicit.as_str())),
        (Some(namespace.as_str()), None),
        (None, None),
    ] {
        let server = catalog_server(namespace, assigned.clone(), CreateResult::Accepted);
        let (executor, adapter) = stage_http_adapter(&server);
        let request = request_with_properties(&adapter, explicit, 2);
        let request_context = request.context.clone();
        let outcome = executor.block_on(adapter.prepare_async(request)).unwrap();
        let ConnectorStagedCreatePrepareOutcome::Prepared {
            handle, receipt, ..
        } = outcome
        else {
            panic!("REST create with an admitted table location: {outcome:?}");
        };
        let immediate = explicit.is_none() && namespace.is_none();
        assert_eq!(receipt.target_visible_at_prepare(), immediate);
        let post = server.requests_to("POST", "/v1/namespaces/db/tables");
        let body: serde_json::Value = serde_json::from_slice(&post[0].body).unwrap();
        assert_eq!(body["stage-create"] == true, !immediate);
        {
            let operations = adapter.operations.lock().unwrap();
            let Some(OperationState::Prepared(prepared)) = operations.get(&handle.operation_id())
            else {
                panic!("missing prepared table")
            };
            assert_eq!(
                matches!(prepared.staged.base, CreateBase::Created),
                immediate
            );
            if immediate {
                assert_eq!(prepared.staged.table.metadata().location(), assigned);
                assert_eq!(
                    prepared.staged.table.metadata_location().unwrap(),
                    format!("{assigned}/metadata/v1.json")
                );
                assert!(prepared.staged.initialization_updates.is_empty());
                assert!(prepared.staged.publication_updates.is_empty());
            }
        }
        adapter
            .plan_write(ConnectorStagedWritePlanningRequest {
                handle,
                context: request_context,
            })
            .unwrap();
        let posts = server.requests_to("POST", "/v1/namespaces/db/tables");
        assert_eq!(posts.len(), 1);
        let recorded = recorded_location(&posts[0]);
        match (explicit, namespace) {
            (Some(explicit), _) => assert_eq!(recorded.as_deref(), Some(explicit)),
            (None, Some(namespace)) => {
                assert_computed_location(recorded.as_deref().unwrap(), namespace)
            }
            (None, None) => assert!(recorded.is_none()),
        }
    }
}

// Observes a stage that succeeded and owns a handle, but cannot lend a writer.
#[test]
fn staged_create_rejects_a_nonempty_location_before_lending_a_writer() {
    let root = tempfile::tempdir().unwrap();
    let existing = root.path().join("existing.parquet");
    std::fs::write(&existing, b"prior content").unwrap();
    let location = format!("file://{}", root.path().display());
    let server = catalog_server(None, location.clone(), CreateResult::Accepted);
    let (executor, adapter) = stage_http_adapter(&server);
    let request = request_with_properties(&adapter, Some(&location), 2);
    let context = request.context.clone();
    let operation_id = request.operation_id;
    let ConnectorStagedCreatePrepareOutcome::Prepared {
        handle, receipt, ..
    } = executor.block_on(adapter.prepare_async(request)).unwrap()
    else {
        panic!("staged response was accepted before listing");
    };
    assert_eq!(receipt.effect(), ExternalMutationEffect::Applied);
    let error = adapter
        .plan_write(ConnectorStagedWritePlanningRequest {
            handle: handle.clone(),
            context: context.clone(),
        })
        .err()
        .unwrap();
    assert_eq!(error.failure_fact().reason(), ICEBERG_FILESYSTEM_ERROR);
    assert!(
        error
            .message()
            .starts_with("Cannot create a table on a non-empty location: ")
    );
    let outcome = executor
        .block_on(adapter.abort_async(ConnectorStagedCreateAbortRequest {
            operation_id,
            handle,
            write: None,
            context,
        }))
        .unwrap();
    assert!(matches!(
        outcome,
        ConnectorStagedCreateAbortOutcome::Aborted {
            finalization: ExternalMutationFinalization::Complete,
            ..
        }
    ));
    assert_eq!(std::fs::read(&existing).unwrap(), b"prior content");
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
}

// Observes a calculated location that becomes non-empty before the stage response.
#[test]
fn staged_create_checks_its_calculated_location_after_the_stage_response() {
    let root = tempfile::tempdir().unwrap();
    let namespace = format!("file://{}", root.path().display());
    let server = catalog_server(Some(&namespace), namespace.clone(), CreateResult::PlantFile);
    let (executor, adapter) = stage_http_adapter(&server);
    let request = request_with_properties(&adapter, None, 2);
    let context = request.context.clone();
    let ConnectorStagedCreatePrepareOutcome::Prepared { handle, .. } =
        executor.block_on(adapter.prepare_async(request)).unwrap()
    else {
        panic!("stage succeeds before consulting storage");
    };
    let refusal = adapter
        .plan_write(ConnectorStagedWritePlanningRequest { handle, context })
        .err()
        .unwrap();
    assert_eq!(refusal.failure_fact().reason(), ICEBERG_FILESYSTEM_ERROR);
    let posts = server.requests_to("POST", "/v1/namespaces/db/tables");
    let location = recorded_location(&posts[0]).unwrap();
    assert_computed_location(&location, &namespace);
    let sentinel = std::path::Path::new(location.strip_prefix("file://").unwrap())
        .join("other-writer.parquet");
    assert_eq!(std::fs::read(sentinel).unwrap(), b"prior content");
}

// Observes the ordinary request's frozen REST location and the storage-first refusal.
fn definition_request(
    original: ConnectorStagedCreatePrepareRequest,
) -> ConnectorCatalogMutationRequest {
    let properties = original
        .ordinary_typed_properties()
        .unwrap()
        .unwrap()
        .properties()
        .to_vec();
    ConnectorCatalogMutationRequest {
        operation_id: original.operation_id,
        target: original.owner,
        operation: ConnectorCatalogMutationOperation::CreateTable {
            replacement: None,
            table: original.table,
            columns: original.columns,
            comment: None,
            properties,
            policy: CreatePolicy::FailIfExists,
        },
        context: original.context,
    }
}

#[test]
fn empty_create_sends_one_snapshot_with_the_original_creation_condition() {
    use novarocks_connector_api::connector::ConnectorReplacementTarget;
    for (explicit, replace) in [(true, false), (false, false), (false, true)] {
        let root = tempfile::tempdir().unwrap();
        let location = format!("file://{}/target", root.path().display());
        let server = catalog_server(None, location.clone(), CreateResult::Accepted);
        let (_executor, adapter) = stage_http_adapter(&server);
        let mut request = definition_request(request_with_properties(
            &adapter,
            explicit.then_some(location.as_str()),
            2,
        ));
        let marker = operation_marker(request.operation_id);
        if replace {
            let ConnectorCatalogMutationOperation::CreateTable { replacement, .. } =
                &mut request.operation
            else {
                unreachable!()
            };
            *replacement = Some(ConnectorReplacementTarget::Absent);
        }
        let outcome =
            ConnectorCatalogMutation::execute(adapter.connector.as_ref(), request).unwrap();
        let first = server.requests_to("POST", "/v1/namespaces/db/tables");
        assert_eq!(first.len(), 1, "{outcome:?}");
        let body: serde_json::Value = serde_json::from_slice(&first[0].body).unwrap();
        let staged = explicit || replace;
        assert_eq!(body["stage-create"] == true, staged);
        let commits = server.requests_to("POST", "/v1/namespaces/db/tables/t");
        assert_eq!(commits.len(), 1, "{outcome:?}");
        let commit: serde_json::Value = serde_json::from_slice(&commits[0].body).unwrap();
        let requirements = commit["requirements"].as_array().unwrap();
        assert_eq!(
            requirements
                .iter()
                .any(|item| item["type"] == "assert-create"),
            staged
        );
        assert_eq!(
            requirements
                .iter()
                .any(|item| item["type"] == "assert-table-uuid"),
            !staged
        );
        let snapshots = commit["updates"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|u| u["action"] == "add-snapshot")
            .collect::<Vec<_>>();
        assert_eq!(snapshots.len(), 1);
        let snapshot = &snapshots[0]["snapshot"];
        assert_eq!(snapshot["summary"][CTAS_OPERATION_MARKER], marker);
        assert!(snapshot["parent-snapshot-id"].is_null());
        // A REST 400 can follow publication. Keep the files and evidence.
        assert!(
            matches!(outcome, ExternalMutationOutcome::CommitUnknown { .. }),
            "{outcome:?}"
        );
        assert!(
            server
                .requests_to("DELETE", "/v1/namespaces/db/tables/t")
                .is_empty()
        );
    }
}

#[test]
fn ordinary_create_uses_the_same_location_author_in_its_catalog_publication() {
    let root = tempfile::tempdir().unwrap();
    let namespace = format!("file://{}/namespace", root.path().display());
    let explicit = format!("file://{}/explicit", root.path().display());
    let nonempty = format!("file://{}/nonempty", root.path().display());
    std::fs::create_dir(root.path().join("nonempty")).unwrap();
    let sentinel = root.path().join("nonempty/existing.parquet");
    std::fs::write(&sentinel, b"prior content").unwrap();

    for (namespace, explicit, refuses) in [
        (Some(namespace.as_str()), Some(explicit.as_str()), false),
        (Some(namespace.as_str()), None, false),
        (None, None, false),
        (None, Some(nonempty.as_str()), true),
    ] {
        let server = catalog_server(
            namespace,
            nonempty.clone(),
            if refuses {
                CreateResult::Accepted
            } else {
                CreateResult::Conflict
            },
        );
        let (_executor, adapter) = stage_http_adapter(&server);
        let original = request_with_properties(&adapter, explicit, 2);
        let request = definition_request(original);
        let outcome =
            ConnectorCatalogMutation::execute(adapter.connector.as_ref(), request).unwrap();
        let ExternalMutationOutcome::KnownUncommitted { failure, .. } = outcome else {
            panic!("the spy only responds with a commit rejection");
        };
        let posts = server.requests_to("POST", "/v1/namespaces/db/tables");
        assert_eq!(posts.len(), 1);
        let body: serde_json::Value = serde_json::from_slice(&posts[0].body).unwrap();
        assert_eq!(
            body["stage-create"] == true,
            explicit.is_some() || namespace.is_some()
        );
        assert!(
            server
                .requests_to("POST", "/v1/namespaces/db/tables/t")
                .is_empty()
        );
        if refuses {
            assert_eq!(failure.failure_fact().reason(), ICEBERG_FILESYSTEM_ERROR);
            assert_eq!(std::fs::read(&sentinel).unwrap(), b"prior content");
        } else {
            assert_eq!(failure.kind(), ConnectorMutationFailureKind::AlreadyExists);
            let recorded = recorded_location(&posts[0]);
            match (explicit, namespace) {
                (Some(explicit), _) => assert_eq!(recorded.as_deref(), Some(explicit)),
                (None, Some(namespace)) => {
                    assert_computed_location(recorded.as_deref().unwrap(), namespace)
                }
                (None, None) => assert!(recorded.is_none()),
            }
        }
    }
}

#[test]
fn ctas_accepts_all_create_table_format_versions() {
    let server = TestServer::start(Script::new());
    let (_executor, adapter) = stage_http_adapter(&server);
    for (number, format) in [
        (1, FormatVersion::V1),
        (2, FormatVersion::V2),
        (3, FormatVersion::V3),
    ] {
        let request = request_with_properties(&adapter, None, number);
        let prepared = prepare_typed_staged_table(&request, "").unwrap();
        assert_eq!(prepared.format_version, format);
    }
}

#[test]
fn replace_missing_stages_even_when_rest_assigns_the_location() {
    let root = tempfile::tempdir().unwrap();
    let assigned = format!("file://{}/assigned", root.path().display());
    let server = catalog_server(None, assigned, CreateResult::Accepted);
    let (_executor, adapter) = stage_http_adapter(&server);
    let original = stage_http_request(&adapter, context());
    let session = ordinary_ctas_lease(&adapter);
    let storage = session
        .prepare_ctas_target(
            ctas_defaults(&session).into(),
            None,
            Some(novarocks_connector_api::connector::ConnectorReplacementTarget::Absent),
            &original.context,
        )
        .unwrap();
    let request = session
        .prepare_typed_request(
            original.publication_id,
            original.operation_id,
            original.table,
            original.columns,
            storage,
            original.policy,
            original.context,
        )
        .unwrap();
    let outcome = adapter.prepare(request).unwrap();
    let ConnectorStagedCreatePrepareOutcome::Prepared { receipt, .. } = outcome else {
        panic!("replacement needs a staged target: {outcome:?}")
    };
    assert!(!receipt.target_visible_at_prepare());
    let posts = server.requests_to("POST", "/v1/namespaces/db/tables");
    assert_eq!(posts.len(), 1);
    let body: serde_json::Value = serde_json::from_slice(&posts[0].body).unwrap();
    assert_eq!(body["stage-create"], true);
    assert!(body["location"].is_null());
}

#[test]
fn a_view_cannot_be_treated_as_an_absent_replacement_target() {
    use novarocks_connector_api::connector::{
        ConnectorMetadata, ConnectorTableRequest, ConnectorTableResolution,
    };
    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on("GET", "/v1/namespaces/db/tables/t", Reply::status(404))
            .on("HEAD", "/v1/namespaces/db/views/t", Reply::status(204)),
    );
    let (executor, adapter) = stage_http_adapter(&server);
    let original = stage_http_request(&adapter, context());
    let request = ConnectorTableRequest {
        table: original.table,
        resolution: ConnectorTableResolution::StrictBaseTable,
        context: original.context,
    };
    let error = executor
        .block_on(adapter.connector.replacement_target(request))
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    assert!(error.to_string().contains("cannot replace a view"));
    assert_eq!(
        server
            .requests_to("HEAD", "/v1/namespaces/db/views/t")
            .len(),
        1
    );
    assert!(
        server
            .requests_to("POST", "/v1/namespaces/db/tables")
            .is_empty()
    );
}
