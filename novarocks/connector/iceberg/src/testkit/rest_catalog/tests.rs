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

const NAMESPACES: &str = "/v1/namespaces";
const TABLES: &str = "/v1/namespaces/db/tables";

fn client() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

async fn send(
    client: &reqwest::Client,
    fixture: &RestTestCatalog,
    method: reqwest::Method,
    path: &str,
    request: Option<serde_json::Value>,
    status: u16,
) -> serde_json::Value {
    let mut call = client.request(method, format!("{}{path}", fixture.uri()));
    if let Some(request) = request {
        call = call.json(&request);
    }
    let response = call.send().await.unwrap();
    let actual = response.status().as_u16();
    let body = response.bytes().await.unwrap();
    assert_eq!(
        actual,
        status,
        "wire response: {}",
        String::from_utf8_lossy(&body)
    );
    if body.is_empty() {
        return serde_json::Value::Null;
    }
    serde_json::from_slice(&body).unwrap()
}

fn table_request(name: &str, stage: bool) -> serde_json::Value {
    json!({
        "name": name,
        "schema": {"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
        ]},
        "properties": {"format-version": "3", "owner": "fixture"},
        "stage-create": stage,
    })
}

async fn create_namespace(client: &reqwest::Client, fixture: &RestTestCatalog) {
    send(
        client,
        fixture,
        reqwest::Method::POST,
        NAMESPACES,
        Some(json!({"namespace":["db"], "properties":{"fixture":"owned"}})),
        200,
    )
    .await;
}

fn file_path(location: &serde_json::Value) -> std::path::PathBuf {
    url::Url::parse(location.as_str().unwrap())
        .unwrap()
        .to_file_path()
        .unwrap()
}

#[tokio::test]
async fn catalog_routes_preserve_pointer_on_requirement_conflict_and_distinguish_drop_and_purge() {
    let fixture = RestTestCatalog::start();
    let client = client();
    assert_eq!(
        send(
            &client,
            &fixture,
            reqwest::Method::GET,
            "/v1/config",
            None,
            200
        )
        .await["defaults"]["warehouse"],
        fixture.warehouse()
    );
    create_namespace(&client, &fixture).await;
    assert_eq!(
        send(
            &client,
            &fixture,
            reqwest::Method::GET,
            NAMESPACES,
            None,
            200
        )
        .await["namespaces"],
        json!([["db"]])
    );
    assert_eq!(
        send(
            &client,
            &fixture,
            reqwest::Method::GET,
            "/v1/namespaces/db",
            None,
            200
        )
        .await["properties"]["fixture"],
        "owned"
    );
    let table = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        TABLES,
        Some(table_request("t", false)),
        200,
    )
    .await;
    let table_path = format!("{TABLES}/t");
    assert_eq!(
        send(
            &client,
            &fixture,
            reqwest::Method::GET,
            &table_path,
            None,
            200
        )
        .await,
        table
    );
    assert_eq!(
        send(&client, &fixture, reqwest::Method::GET, TABLES, None, 200).await["identifiers"],
        json!([{"namespace":["db"],"name":"t"}])
    );
    let original = file_path(&table["metadata-location"]);
    assert!(original.is_file());

    let updates = json!([{"action":"set-properties","updates":{"owner":"updated"}}]);
    let conflict = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        &table_path,
        Some(
            json!({"requirements":[{"type":"assert-table-uuid","uuid":uuid::Uuid::nil()}],
                    "updates":updates}),
        ),
        409,
    )
    .await;
    assert_eq!(conflict["error"]["type"], "CommitFailedException");
    assert_eq!(
        send(
            &client,
            &fixture,
            reqwest::Method::GET,
            &table_path,
            None,
            200
        )
        .await,
        table
    );
    assert_eq!(
        std::fs::read_dir(original.parent().unwrap())
            .unwrap()
            .count(),
        1
    );

    let update = send(&client, &fixture, reqwest::Method::POST, &table_path,
        Some(json!({"requirements":[{"type":"assert-table-uuid","uuid":table["metadata"]["table-uuid"]}],
                    "updates":updates})), 200).await;
    assert_eq!(update["metadata"]["properties"]["owner"], "updated");
    assert_eq!(
        update["metadata"]["table-uuid"],
        table["metadata"]["table-uuid"]
    );
    assert_ne!(update["metadata-location"], table["metadata-location"]);
    assert_eq!(
        update["metadata"]["metadata-log"][0]["metadata-file"],
        table["metadata-location"]
    );
    assert_eq!(
        send(
            &client,
            &fixture,
            reqwest::Method::GET,
            &table_path,
            None,
            200
        )
        .await,
        update
    );
    let latest = file_path(&update["metadata-location"]);
    assert!(latest.is_file());

    send(
        &client,
        &fixture,
        reqwest::Method::DELETE,
        &table_path,
        None,
        204,
    )
    .await;
    send(
        &client,
        &fixture,
        reqwest::Method::GET,
        &table_path,
        None,
        404,
    )
    .await;
    assert!(latest.is_file());
    let register = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        "/v1/namespaces/db/register",
        Some(json!({"name":"again","metadata-location":update["metadata-location"]})),
        200,
    )
    .await;
    assert_eq!(register, update);
    send(
        &client,
        &fixture,
        reqwest::Method::DELETE,
        &format!("{TABLES}/again?purgeRequested=true"),
        None,
        204,
    )
    .await;
    send(
        &client,
        &fixture,
        reqwest::Method::GET,
        &format!("{TABLES}/again"),
        None,
        404,
    )
    .await;
    assert!(!latest.exists());
    send(
        &client,
        &fixture,
        reqwest::Method::DELETE,
        "/v1/namespaces/db",
        None,
        204,
    )
    .await;
}

#[tokio::test]
async fn assert_create_uses_wire_initialization_and_rejects_an_existing_table() {
    let fixture = RestTestCatalog::start();
    let client = client();
    create_namespace(&client, &fixture).await;
    let stage = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        TABLES,
        Some(table_request("staged", true)),
        200,
    )
    .await;
    let table = format!("{TABLES}/staged");
    let contender_location = format!("{}/contender-staging", fixture.warehouse());
    let mut contender = table_request("staged", true);
    contender["location"] = json!(contender_location);
    let contender = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        TABLES,
        Some(contender),
        200,
    )
    .await;
    assert_ne!(
        stage["metadata"]["table-uuid"],
        contender["metadata"]["table-uuid"]
    );
    assert_ne!(
        stage["metadata"]["location"],
        contender["metadata"]["location"]
    );
    assert!(stage["metadata-location"].is_null());
    send(&client, &fixture, reqwest::Method::GET, &table, None, 404).await;
    let initial: TableMetadata = serde_json::from_value(stage["metadata"].clone()).unwrap();
    let mut updates = crate::commit::staging::staged_create_updates(&initial).unwrap();
    updates.push(TableUpdate::SetProperties {
        updates: HashMap::from([("owner".to_owned(), "wire-commit".to_owned())]),
    });
    let mut wrong_stage = updates.clone();
    wrong_stage.push(TableUpdate::SetLocation {
        location: contender_location,
    });
    send(
        &client,
        &fixture,
        reqwest::Method::POST,
        &table,
        Some(json!({
            "requirements":[TableRequirement::NotExist], "updates":wrong_stage
        })),
        400,
    )
    .await;
    let body = json!({"requirements":[TableRequirement::NotExist],"updates":updates});
    let created = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        &table,
        Some(body.clone()),
        200,
    )
    .await;
    assert_eq!(
        created["metadata"]["table-uuid"],
        stage["metadata"]["table-uuid"]
    );
    assert_eq!(
        created["metadata"]["current-schema-id"],
        stage["metadata"]["current-schema-id"]
    );
    assert_eq!(created["metadata"]["schemas"], stage["metadata"]["schemas"]);
    assert_eq!(created["metadata"]["format-version"], 3);
    assert_eq!(created["metadata"]["properties"]["owner"], "wire-commit");
    assert!(file_path(&created["metadata-location"]).is_file());
    let conflict = send(
        &client,
        &fixture,
        reqwest::Method::POST,
        &table,
        Some(body),
        409,
    )
    .await;
    assert_eq!(conflict["error"]["type"], "CommitFailedException");
    assert_eq!(
        send(&client, &fixture, reqwest::Method::GET, &table, None, 200).await,
        created
    );
}
