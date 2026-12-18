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
use novarocks_cluster_harness::{
    isolated_iceberg_rest::IsolatedIcebergRestFixture,
    publication_catalog::{CatalogRequestEvent, PublicationCatalogFixture},
};
use novarocks_connector_api::connector::ConnectorCatalogMutationReceiving;
use novarocks_connector_types::ConnectorTableObjectId;
use novarocks_connector_types::{ConnectorStorageTableIdentifier, ConnectorViewDefinition};
use serde_json::{Value, json};

const NS: &str = "db";
const STORAGE: &str = "__novarocks_mv_storage_00000000000000000000000000000001";

#[test]
#[ignore = "starts a private Docker Iceberg REST and MinIO fixture"]
fn materialized_view_mutations_and_purge_on_real_rest() {
    let root = tempfile::tempdir().unwrap();
    let mut fixture = IsolatedIcebergRestFixture::start(root.path()).unwrap();
    let endpoints = fixture.endpoints();
    let uri = endpoints.rest_mv_uri.trim_end_matches('/');
    let mut proxy = PublicationCatalogFixture::start(uri.to_owned()).unwrap();
    let control = proxy.control().unwrap();
    control
        .begin_request_recording(&root.path().join("request-observations.jsonl"))
        .unwrap();
    let (executor, connector) = rest_connector_observed(proxy.uri(), None, true);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let send = |method, url: &str, body: Option<Value>| {
        executor.block_on(async {
            let request = client.request(method, url);
            match body {
                Some(body) => request.json(&body),
                None => request,
            }
            .send()
            .await
            .unwrap()
        })
    };
    let get_json = |url: &str| {
        executor.block_on(async {
            client
                .get(url)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<Value>()
                .await
                .unwrap()
        })
    };
    let config_url = reqwest::Url::parse_with_params(
        &format!("{uri}/v1/config"),
        [("warehouse", &endpoints.rest_mv_warehouse)],
    )
    .unwrap();
    let config = get_json(config_url.as_str());
    let prefix = config["overrides"]["prefix"]
        .as_str()
        .or_else(|| config["defaults"]["prefix"].as_str())
        .unwrap_or("")
        .trim_matches('/');
    let namespace_dir = if prefix.is_empty() {
        format!("{uri}/v1/namespaces")
    } else {
        format!("{uri}/v1/{prefix}/namespaces")
    };
    let namespace_url = format!("{namespace_dir}/{NS}");
    assert!(
        send(
            reqwest::Method::POST,
            &namespace_dir,
            Some(json!({"namespace":[NS],"properties":{}})),
        )
        .status()
        .is_success()
    );

    let table_url = |name| format!("{namespace_url}/tables/{name}");
    let ownership = "novarocks.fixture.mv-owner";
    let create_table = |name| {
        let response = send(
            reqwest::Method::POST,
            &format!("{namespace_url}/tables"),
            Some(json!({
                "name": name,
                "schema": {"type":"struct","schema-id":0,"fields":[
                    {"id":1,"name":"id","required":true,"type":"int"}
                ]},
                "properties": {"format-version":"3","gc.enabled":"true",(ownership):"fixture"}
            })),
        );
        assert!(response.status().is_success(), "create table {name}");
        let wire = get_json(&table_url(name));
        assert!(
            fixture
                .object_exists(wire["metadata-location"].as_str().unwrap())
                .unwrap()
        );
        wire
    };
    let storage = create_table(STORAGE);
    let ordinary = create_table("ordinary");
    let lease = document_control_planning_pin(&connector)
        .derive_mutation_lease()
        .unwrap();
    let apply = |operation| {
        let request = ConnectorCatalogMutationRequest {
            operation_id: novarocks_connector_types::testkit::connector_mutation_operation_id(),
            target: LocalConnectorBindingKey {
                catalog_name: connector.descriptor().catalog_name.clone(),
                incarnation: connector.incarnation(),
            },
            operation,
            context: context(),
        };
        let receiving = ConnectorCatalogMutationReceiving::new();
        executor
            .block_on(lease.execute_async_in(request, &receiving))
            .unwrap();
        let observed = receiving.observation();
        assert!(observed.connector_call_exited());
        let Some(Ok(ExternalMutationOutcome::KnownCommitted {
            receipt,
            effect: ExternalMutationEffect::Applied,
            ..
        })) = observed.raw_outcome()
        else {
            panic!("expected applied REST result: {:?}", observed.raw_outcome());
        };
        receipt.clone()
    };
    let apply_view = |operation| {
        let receipt = apply(ConnectorCatalogMutationOperation::MaterializedView(
            operation,
        ));
        receipt.committed_view().unwrap().clone().unwrap()
    };
    let ConnectorCatalogMutationOperation::CreateView {
        view, definition, ..
    } = view_request(&connector, "create").operation
    else {
        unreachable!()
    };
    let pointer = ConnectorStorageTableIdentifier {
        namespace: vec![Arc::from(NS)].into(),
        name: STORAGE.into(),
        catalog: None,
    };
    let first = apply_view(ConnectorMaterializedViewMutation::Create {
        view: view.clone(),
        definition: definition.clone(),
        storage_table: pointer.clone(),
        properties: vec![],
        policy: CreatePolicy::FailIfExists,
    });
    let uuid = first.version.uuid;
    let view_url = format!("{namespace_url}/views/v");
    let independently_read = |receipt: &novarocks_connector_types::ConnectorCurrentView| {
        assert_eq!(receipt.version.uuid, uuid);
        assert_eq!(
            receipt.kind,
            ConnectorObjectKind::MaterializedView {
                storage_table: pointer.clone()
            }
        );
        let wire = get_json(&view_url)["metadata"].clone();
        assert_eq!(wire["view-uuid"], uuid::Uuid::from_bytes(uuid).to_string());
        assert_eq!(wire["current-version-id"], receipt.version.version_id);
        println!("{}", json!({"view_metadata": wire}));
        wire
    };
    independently_read(&first);

    let replace = |sql: &str| {
        apply_view(ConnectorMaterializedViewMutation::Replace {
            view: view.clone(),
            expected_uuid: uuid,
            definition: ConnectorViewDefinition {
                raw_sql: sql.into(),
                ..definition.clone()
            },
            storage_table: pointer.clone(),
            properties: vec![],
        })
    };
    let second = replace("select 2 as a");
    assert_eq!(
        current_version(&independently_read(&second))["representations"][0]["sql"],
        "select 2 as a"
    );
    let restored = replace(&definition.raw_sql);
    assert_ne!(second.version.version_id, first.version.version_id);
    assert_ne!(restored.version.version_id, first.version.version_id);
    assert_eq!(
        restored.metadata.as_ref().unwrap().definition,
        first.metadata.as_ref().unwrap().definition
    );
    let wire = independently_read(&restored);
    let version = current_version(&wire);
    assert_eq!(
        version["representations"][0]["sql"],
        definition.raw_sql.as_ref()
    );
    assert!(version["summary"]["novarocks.operation-id"].is_string());

    let mut version_id = restored.version.version_id;
    for doc in ["old", "new", "old"] {
        let updated = apply_view(ConnectorMaterializedViewMutation::SetColumnComment {
            view: view.clone(),
            expected_uuid: uuid,
            column: "a".into(),
            comment: Some(doc.into()),
        });
        assert_ne!(updated.version.version_id, version_id);
        version_id = updated.version.version_id;
        assert_eq!(
            updated.metadata.as_ref().unwrap().definition,
            first.metadata.as_ref().unwrap().definition
        );
        let wire = independently_read(&updated);
        let version = current_version(&wire);
        let schema = wire["schemas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|schema| schema["schema-id"] == version["schema-id"])
            .unwrap();
        assert_eq!(schema["fields"][0]["doc"], doc);
        assert!(version["summary"]["novarocks.operation-id"].is_string());
    }
    let commented = apply_view(ConnectorMaterializedViewMutation::PatchProperties {
        view: view.clone(),
        expected_uuid: uuid,
        changes: vec![ConnectorPropertyChange::Set {
            key: "comment".into(),
            value: "visible in properties".into(),
        }],
    });
    assert_eq!(commented.version.version_id, version_id);
    assert_eq!(
        independently_read(&commented)["properties"]["comment"],
        "visible in properties"
    );
    apply(ConnectorCatalogMutationOperation::MaterializedView(
        ConnectorMaterializedViewMutation::Drop {
            view,
            expected_uuid: uuid,
            policy: DropPolicy::FailIfMissing,
        },
    ));
    assert_eq!(send(reqwest::Method::GET, &view_url, None).status(), 404);

    let table = |name: &str| ConnectorTableIdentity {
        catalog_name: connector.descriptor().catalog_name.clone(),
        namespace: NS.into(),
        table: name.into(),
    };
    apply(ConnectorCatalogMutationOperation::PurgeTable {
        table: table(STORAGE),
        expected_object_id: ConnectorTableObjectId::try_new(Bytes::copy_from_slice(
            storage["metadata"]["table-uuid"]
                .as_str()
                .unwrap()
                .as_bytes(),
        ))
        .unwrap(),
        expected_properties: vec![(ownership.into(), Some("fixture".into()))],
    });
    apply(ConnectorCatalogMutationOperation::DropTable {
        table: table("ordinary"),
        policy: DropPolicy::FailIfMissing,
        data_disposition: ConnectorDropTableDataDisposition::Purge,
        managed: None,
    });
    for name in [STORAGE, "ordinary"] {
        assert_eq!(
            send(reqwest::Method::GET, &table_url(name), None).status(),
            404
        );
    }
    assert!(
        !fixture
            .object_exists(storage["metadata-location"].as_str().unwrap())
            .unwrap()
    );
    assert!(
        fixture
            .object_exists(ordinary["metadata-location"].as_str().unwrap())
            .unwrap()
    );
    let observations = control.request_observations().unwrap();
    println!("{}", json!({"catalog_requests": observations}));
    for suffix in [
        "/views/v".to_string(),
        format!("/tables/{STORAGE}"),
        "/tables/ordinary".into(),
    ] {
        let writes: Vec<_> = observations
            .iter()
            .filter(|entry| {
                matches!(&entry.event, CatalogRequestEvent::Received { method, path, .. }
                if method == "DELETE" && path.ends_with(&suffix))
            })
            .collect();
        assert_eq!(writes.len(), 1, "DELETE {suffix}");
        let downstream: Vec<_> = observations
            .iter()
            .filter(|entry| entry.request_id == writes[0].request_id)
            .filter_map(|entry| match entry.event {
                CatalogRequestEvent::DownstreamResponse { status } => Some(status),
                _ => None,
            })
            .collect();
        assert!(
            matches!(downstream.as_slice(), [200 | 204]),
            "DELETE {suffix} returned {downstream:?}"
        );
    }
    proxy.shutdown().unwrap();
    fixture.shutdown().unwrap();
}

fn current_version(wire: &Value) -> &Value {
    wire["versions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|version| version["version-id"] == wire["current-version-id"])
        .unwrap()
}
