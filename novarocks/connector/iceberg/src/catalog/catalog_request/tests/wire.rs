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
use crate::catalog::publication::CatalogEvidencePolicy;
use crate::catalog::publication_send::CatalogHandoff;
use crate::catalog::view_request::{
    OPERATION_ID_SUMMARY_KEY, ValidatedViewReplace, ViewCreate, ViewDefinition,
};
use crate::iceberg::{
    NamespaceIdent, TableIdent,
    spec::{NestedField, PrimitiveType, Schema, Type},
};
use crate::rest_protocol::evidence::RestSendStage;
use crate::rest_protocol::mutation::prepared::PreparedRestMutation;
use crate::rest_protocol::test_server::{Reply, Script, TestServer};
use crate::rest_protocol::view_metadata::decode_test_metadata;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::testkit::{
    connector_mutation_operation_id, local_connector_binding_epoch, statement_operation_identity,
};
use novarocks_resource_api::stop::StopSource;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use uuid::Uuid;

const NS: &str = "MiX+d b";
const NAME: &str = "a+b%2B";
const PRIVATE: &str = "a+b%2B__storage";
const TABLES: &str = "/v1/namespaces/MiX%2Bd%20b/tables";
const VIEW: &str = "/v1/namespaces/MiX%2Bd%20b/views/a%2Bb%252B";

fn schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .unwrap()
}

fn definition() -> ViewDefinition {
    ViewDefinition {
        schema: schema(),
        sql: "SELECT 1 AS id".into(),
        summary: HashMap::new(),
        default_catalog: None,
        default_namespace: NamespaceIdent::new(NS.into()),
        timestamp_ms: 2,
    }
}

fn replacement(
    uuid: Uuid,
    operation: novarocks_connector_types::ConnectorMutationOperationId,
) -> ValidatedViewReplace {
    let current = decode_test_metadata(json!({
        "view-uuid":uuid, "format-version":1, "location":"s3://warehouse/db/v",
        "current-version-id":1, "schemas":[schema()], "properties":{},
        "version-log":[{"version-id":1,"timestamp-ms":1}],
        "versions":[{
            "version-id":1, "schema-id":0, "timestamp-ms":1, "summary":{},
            "representations":[{"type":"sql","sql":"SELECT 0 AS id","dialect":"trino"}],
            "default-namespace":[NS]
        }]
    }));
    ValidatedViewReplace::validate(
        TableIdent::new(NamespaceIdent::new(NS.into()), NAME.into()),
        &current,
        definition(),
        HashMap::new(),
        operation,
    )
    .unwrap()
}

fn create_table(name: &str, properties: HashMap<String, String>) -> CatalogPublicationRequest {
    CatalogPublicationRequest::CreateTable {
        namespace: CatalogNamespaceName::discovery(NS),
        creation: TableCreation::builder()
            .name(name.to_owned())
            .schema(schema())
            .properties(properties)
            .build(),
        no_op_if_exists: false,
    }
}

#[tokio::test]
async fn catalog_requests_send_raw_json_and_bind_the_exact_encoded_target() {
    use CatalogPublicationRequest::*;

    let server = TestServer::start(
        Script::new()
            .on("GET", "/v1/config", Reply::config(&[], &[], None))
            .on_sequence(
                "POST",
                "/v1/tables/rename",
                vec![Reply::status(429), Reply::status(409)],
            )
            .otherwise(|_| Reply::status(409)),
    );
    let endpoints = crate::catalog_runtime::build_vended_rest_generation_for_test(
        HashMap::from([("uri".into(), server.url())]),
        None,
        crate::iceberg::Runtime::try_current().unwrap(),
    )
    .await
    .unwrap();
    let generation = local_connector_binding_epoch();
    endpoints.publication_generation.bind(generation).unwrap();
    let namespace = || CatalogNamespaceName::discovery(NS);
    let item = || CatalogTableName::discovery(NS, NAME);
    let view = ViewCreate::validate(NAME.into(), definition(), HashMap::new(), None).unwrap();
    let uuid = Uuid::from_u128(42);
    let replace_id = connector_mutation_operation_id();
    let ownership = HashMap::from([
        ("novarocks.fixture.mv-owner".to_owned(), uuid.to_string()),
        ("format-version".to_owned(), "3".to_owned()),
    ]);
    // Compare against independent wire targets and selected JSON fields. Both
    // DELETE forms have empty bodies. Only purging operations add the query.
    let cases = [
        (
            CreateNamespace {
                namespace: namespace(),
                properties: HashMap::new(),
                no_op_if_exists: false,
            },
            "POST",
            "/v1/namespaces",
            json!({"namespace":[NS]}),
        ),
        (
            DropNamespace {
                namespace: namespace(),
                no_op_if_missing: false,
            },
            "DELETE",
            "/v1/namespaces/MiX%2Bd%20b",
            Value::Null,
        ),
        (
            create_table(NAME, HashMap::new()),
            "POST",
            TABLES,
            json!({"name":NAME}),
        ),
        (
            create_table(PRIVATE, ownership.clone()),
            "POST",
            TABLES,
            json!({"name":PRIVATE,"properties":ownership}),
        ),
        (
            DropTable {
                table: item(),
                no_op_if_missing: false,
                purge: true,
                capture: None,
            },
            "DELETE",
            "/v1/namespaces/MiX%2Bd%20b/tables/a%2Bb%252B?purgeRequested=true",
            Value::Null,
        ),
        (
            DropTable {
                table: item(),
                no_op_if_missing: false,
                purge: false,
                capture: None,
            },
            "DELETE",
            "/v1/namespaces/MiX%2Bd%20b/tables/a%2Bb%252B",
            Value::Null,
        ),
        (
            PurgeTable {
                table: CatalogTableName::discovery(NS, PRIVATE),
                uuid,
            },
            "DELETE",
            "/v1/namespaces/MiX%2Bd%20b/tables/a%2Bb%252B__storage?purgeRequested=true",
            Value::Null,
        ),
        (
            CreateView {
                namespace: namespace(),
                creation: view,
            },
            "POST",
            "/v1/namespaces/MiX%2Bd%20b/views",
            json!({"name":NAME}),
        ),
        (
            ReplaceView(replacement(uuid, replace_id)),
            "POST",
            VIEW,
            json!({"identifier":{"namespace":[NS],"name":NAME},"requirements":[{"type":"assert-view-uuid","uuid":uuid}]}),
        ),
        (
            RenameTable {
                source: item(),
                destination: CatalogTableName::discovery("Other#.Sub", "A?B"),
            },
            "POST",
            "/v1/tables/rename",
            json!({"source":{"namespace":[NS],"name":NAME},"destination":{"namespace":["Other#","Sub"],"name":"A?B"}}),
        ),
        (
            RegisterTable {
                table: CatalogTableName::discovery("Root.MiX+d b", NAME),
                pointer: "s3://warehouse/db/a/metadata/3.metadata.json".to_owned(),
                uuid,
            },
            "POST",
            "/v1/namespaces/Root%1FMiX%2Bd%20b/register",
            json!({"name":NAME,"metadata-location":"s3://warehouse/db/a/metadata/3.metadata.json"}),
        ),
        (
            RenameView {
                source: item(),
                destination: CatalogTableName::discovery("Other#", "A?B"),
            },
            "POST",
            "/v1/views/rename",
            json!({"source":{"namespace":[NS],"name":NAME},"destination":{"namespace":["Other#"],"name":"A?B"}}),
        ),
        (DropView(item()), "DELETE", VIEW, Value::Null),
    ];
    let count = cases.len();
    for (request, method, target, fields) in cases {
        let replacing = matches!(request, ReplaceView(_));
        let operation = if replacing {
            replace_id
        } else {
            connector_mutation_operation_id()
        }
        .to_bytes();
        let frozen = request.freeze(operation).unwrap();
        let descriptor = PublicationDescriptor::catalog(
            operation,
            frozen.targets(),
            frozen.request_bytes().to_vec(),
            frozen.attribution().clone(),
        )
        .unwrap();
        frozen.validate_descriptor(&descriptor).unwrap();
        let (route, expectation) = frozen.rest_protocol().unwrap();
        let stop = StopSource::new();
        let context = ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(5),
            stop.view(),
            statement_operation_identity(),
        )
        .unwrap();
        let prepared = PreparedRestMutation::prepare(
            endpoints.clone(),
            route,
            &descriptor,
            generation,
            &context,
            expectation,
            frozen.keep_document,
        )
        .await
        .unwrap();
        assert_eq!(
            prepared.binding().endpoint,
            format!("{}{target}", server.url())
        );
        prepared
            .binding()
            .validate_generation(generation.to_bytes())
            .unwrap();
        let sent = prepared
            .send(
                CatalogEvidencePolicy::default()
                    .begin_evidence(&context)
                    .unwrap(),
                CatalogHandoff::open(&context, operation).unwrap(),
            )
            .await
            .unwrap();
        assert!(matches!(
            sent.stage,
            RestSendStage::Status { code: 409, .. }
        ));
        let recorded = server.requests().pop().unwrap();
        assert_eq!(recorded.target, target);
        assert_eq!(recorded.method, method);
        assert_eq!(recorded.body, descriptor.request);
        let Some(fields) = fields.as_object() else {
            assert!(recorded.body.is_empty());
            continue;
        };
        let body: Value = serde_json::from_slice(&recorded.body).unwrap();
        for (key, expected) in fields {
            assert_eq!(&body[key.as_str()], expected);
        }
        if replacing {
            // Even a view with no observed owner can acquire one before commit.
            assert_eq!(
                body["updates"][0],
                json!({"action":"remove-properties","removals":["trino.run-as-owner"]})
            );
            let version = &body["updates"][1]["view-version"];
            assert_eq!(
                version["summary"][OPERATION_ID_SUMMARY_KEY],
                json!(Uuid::from_bytes(operation))
            );
            assert_eq!(version["default-namespace"], json!([NS]));
            assert_eq!(version["representations"][0]["sql"], "SELECT 1 AS id");
        }
    }
    let rename = server.requests_to("POST", "/v1/tables/rename");
    assert_eq!(rename.len(), 2);
    assert_eq!(rename[0].body, rename[1].body);
    assert_eq!(rename[0].header("idempotency-key"), None);
    assert_eq!(server.requests().len(), count + 2);
}
