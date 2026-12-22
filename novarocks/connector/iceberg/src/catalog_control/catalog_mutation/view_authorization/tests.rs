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

use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{
    ConnectorCatalogMutation, ConnectorCatalogMutationOperation,
    ConnectorCatalogMutationReconcileRequest, ConnectorCatalogMutationRequest,
    ConnectorMutationFailureKind, ExternalMutationEffect, ExternalMutationOutcome,
};
use novarocks_connector_types::{ConnectorViewIdentity, LocalConnectorBindingKey};
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::tests::{
    complete_view_response, context, variant_definition_connector, view_request,
};
use crate::metadata::IcebergMetadata;
use crate::rest_protocol::test_server::{Reply, Script, TestServer};

const VIEW: &str = "/v1/namespaces/db/views/v";
const OWNER: &str = "trino.run-as-owner";

fn transfer(connector: &IcebergMetadata) -> ConnectorCatalogMutationRequest {
    let catalog_name = connector.descriptor().catalog_name.clone();
    ConnectorCatalogMutationRequest {
        target: LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: connector.incarnation(),
        },
        operation_id: novarocks_connector_types::testkit::connector_mutation_operation_id(),
        operation: ConnectorCatalogMutationOperation::SetViewOwner {
            view: ConnectorViewIdentity {
                catalog_name,
                namespace: "db".into(),
                view: "v".into(),
            },
            expected_uuid: Uuid::from_u128(1).into_bytes(),
            owner: "Dana".into(),
        },
        context: context(),
    }
}

fn definer() -> Value {
    let mut document = complete_view_response();
    document["metadata"]["properties"] = json!({"trino.run-as-owner":"alice","comment":"keep"});
    document
}

fn script() -> Script {
    Script::new().on("GET", "/v1/config", Reply::config(&[], &[], None))
}

#[test]
fn transfer_checks_the_observed_object_before_mode_and_skips_unchanged_owners() {
    let mut recreated = complete_view_response();
    recreated["metadata"]["view-uuid"] = json!(Uuid::from_u128(2));
    let mut mv = definer();
    mv["metadata"]["versions"][0]["storage-table"] = json!({"namespace":["db"],"name":"storage"});
    let mut unchanged = definer();
    unchanged["metadata"]["properties"][OWNER] = "Dana".into();
    use ConnectorMutationFailureKind::{Conflict, NotFound, Unsupported};
    for (reply, expected) in [
        (Reply::status(404), Some(NotFound)),
        (Reply::json(200, &mv), Some(NotFound)),
        (Reply::json(200, &recreated), Some(Conflict)),
        (
            Reply::json(200, &complete_view_response()),
            Some(Unsupported),
        ),
        (Reply::json(200, &unchanged), None),
    ] {
        let server = TestServer::start(script().on("GET", VIEW, reply));
        let (_executor, connector) = variant_definition_connector(&server.url());
        let result = connector.execute(transfer(&connector)).unwrap();
        match (expected, result) {
            (Some(kind), ExternalMutationOutcome::KnownUncommitted { failure, .. }) => {
                assert_eq!(failure.kind(), kind);
                assert!(failure.connector_source().is_none());
            }
            (
                None,
                ExternalMutationOutcome::KnownCommitted {
                    effect: ExternalMutationEffect::NoOp,
                    ..
                },
            ) => (),
            other => panic!("Unexpected transfer preflight: {other:?}"),
        }
        assert_eq!(server.count("GET", VIEW), 1);
        assert!(
            server
                .requests()
                .iter()
                .all(|request| request.method == "GET")
        );
    }
}

#[test]
fn transfer_applies_to_a_concurrent_invoker_replacement_with_the_same_uuid() {
    let state = Arc::new(Mutex::new(definer()));
    let read = state.clone();
    let write = state.clone();
    let server = TestServer::start(
        script()
            .on_fn("GET", VIEW, move |_, _| {
                Reply::json(200, &read.lock().unwrap())
            })
            .on_fn("POST", VIEW, move |request, _| {
                let mut document = write.lock().unwrap();
                // A concurrent INVOKER replacement commits between the read and this write.
                let metadata = &mut document["metadata"];
                metadata["properties"]
                    .as_object_mut()
                    .unwrap()
                    .remove(OWNER);
                metadata["current-version-id"] = 2.into();
                metadata["versions"][0]["version-id"] = 2.into();
                metadata["versions"][0]["representations"][0]["sql"] = "select 2 as a".into();
                metadata["version-log"][0]["version-id"] = 2.into();
                let sent: Value = serde_json::from_slice(&request.body).unwrap();
                if sent["requirements"][0]["uuid"] != metadata["view-uuid"] {
                    return Reply::status(409);
                }
                metadata["properties"][OWNER] = sent["updates"][0]["updates"][OWNER].clone();
                Reply::json(200, &document)
            }),
    );
    let (_executor, connector) = variant_definition_connector(&server.url());
    let result = connector.execute(transfer(&connector)).unwrap();
    assert!(
        matches!(
            result,
            ExternalMutationOutcome::KnownCommitted {
                effect: ExternalMutationEffect::Applied,
                ..
            }
        ),
        "{result:?}"
    );
    assert_eq!(server.count("GET", VIEW), 1);
    let posts = server.requests_to("POST", VIEW);
    assert_eq!(posts.len(), 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&posts[0].body).unwrap(),
        json!({
            "identifier":{"namespace":["db"],"name":"v"},
            "requirements":[{"type":"assert-view-uuid","uuid":Uuid::from_u128(1)}],
            "updates":[{"action":"set-properties","updates":{"trino.run-as-owner":"Dana"}}]
        })
    );
    let document = state.lock().unwrap();
    assert_eq!(
        document["metadata"]["properties"],
        json!({"trino.run-as-owner":"Dana","comment":"keep"})
    );
    assert_eq!(
        document["metadata"]["versions"][0]["representations"][0]["sql"],
        "select 2 as a"
    );
    assert_eq!(document["metadata"]["current-version-id"], 2);
}

#[test]
fn replacement_and_transfer_cannot_modify_a_recreated_view() {
    for replace in [true, false] {
        let server = TestServer::start(
            script()
                .on(
                    "GET",
                    "/v1/namespaces/db/tables",
                    Reply::json(200, &json!({"identifiers":[]})),
                )
                .on("GET", VIEW, Reply::json(200, &definer()))
                .on_fn("POST", VIEW, |request, _| {
                    let sent: Value = serde_json::from_slice(&request.body).unwrap();
                    let mut recreated = complete_view_response();
                    recreated["metadata"]["view-uuid"] = json!(Uuid::from_u128(2));
                    if sent["requirements"][0]["uuid"] == recreated["metadata"]["view-uuid"]
                        || sent["requirements"][0].is_null()
                    {
                        Reply::json(200, &recreated)
                    } else {
                        Reply::status(409)
                    }
                }),
        );
        let (_executor, connector) = variant_definition_connector(&server.url());
        let request = if replace {
            view_request(&connector, "replace")
        } else {
            transfer(&connector)
        };
        let result = connector.execute(request).unwrap();
        let ExternalMutationOutcome::KnownUncommitted { failure, .. } = result else {
            panic!("The original view disappeared: {result:?}");
        };
        assert_eq!(failure.kind(), ConnectorMutationFailureKind::Conflict);
        let posts = server.requests_to("POST", VIEW);
        assert_eq!(posts.len(), 1);
        let sent: Value = serde_json::from_slice(&posts[0].body).unwrap();
        assert_eq!(
            sent["requirements"],
            json!([{"type":"assert-view-uuid","uuid":Uuid::from_u128(1)}])
        );
    }
}

#[test]
fn matching_owner_after_an_unknown_transfer_is_not_operation_proof() {
    let mut matching = definer();
    matching["metadata"]["properties"][OWNER] = "Dana".into();
    let server = TestServer::start(
        script()
            .on_sequence(
                "GET",
                VIEW,
                vec![Reply::json(200, &definer()), Reply::json(200, &matching)],
            )
            .on("POST", VIEW, Reply::status(503)),
    );
    let (_executor, connector) = variant_definition_connector(&server.url());
    let ExternalMutationOutcome::CommitUnknown { evidence, .. } =
        connector.execute(transfer(&connector)).unwrap()
    else {
        panic!("A lost response cannot confirm the transfer");
    };
    assert_eq!(evidence.operation_kind(), "set-view-owner");
    let result = connector
        .reconcile(ConnectorCatalogMutationReconcileRequest {
            evidence: evidence.clone(),
            context: context(),
        })
        .unwrap();
    assert!(
        matches!(result, ExternalMutationOutcome::CommitUnknown { evidence: retained, .. } if retained == evidence)
    );
    assert_eq!(server.count("GET", VIEW), 1);
    assert_eq!(server.count("POST", VIEW), 1);
}
