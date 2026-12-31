// SPDX-License-Identifier: Apache-2.0
//! Freeze a real coordinator route and use a different key on the worker.

use super::*;
use crate::authority_source::IcebergAuthorityMaterialSource;
use crate::execution_authority::{
    ExecutionNodeAcquisitionPath, ExecutionNodeCredentialsEndpointRefresher,
    IcebergExecutionRestAuthority,
};
use crate::loaded_table::{EndpointAuth, EndpointAuthSource, EndpointAuthValue};
use crate::resources::IcebergCatalogRuntime;
use crate::rest_protocol::routing::{RouteTarget, credential_table_identity, route_for_lease};
use novarocks_connector_api::connector::CredentialRenewalPath;
use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, StorageCredentialScope,
};
use novarocks_fs::{AcquisitionFailure, AuthorityMaterialSource, SecretValue};
use serde_json::json;

const PREFIX: &str = "s3://warehouse/db/t";
const ENDPOINT: &str = "/v1/files";
const TABLE: &str = "/v1/namespaces/db/tables/t";
const DELEGATION: &str = "x-iceberg-access-delegation";

fn script() -> Script {
    Script::new().on("GET", "/v1/config", Reply::config(&[], &[], None))
}

fn files(key: &str) -> Reply {
    Reply::json(
        200,
        &json!({
            "storage-credentials":[{"prefix":PREFIX, "config":{
                "s3.access-key-id":key, "s3.secret-access-key":"secret", "s3.session-token":"session"
            }}]
        }),
    )
}

fn worker(
    server: &TestServer,
    session: &str,
    path: CredentialRenewalPath,
) -> IcebergAuthorityMaterialSource {
    let prepared = deployment(&server.url(), session, ClusterRole::Worker, true);
    let handle = CatalogHandle::new(
        CatalogName::parse("warehouse").unwrap(),
        CatalogVersion::from_bytes([7; 32]),
    );
    let generation = IcebergExecutionRestAuthority::for_deployment(handle, &prepared)
        .unwrap()
        .unwrap();
    let scope = StorageCredentialScope::try_from_prefix(PREFIX).unwrap();
    let refresher = ExecutionNodeCredentialsEndpointRefresher::for_deployment(
        generation,
        IcebergCatalogRuntime::new(tokio::runtime::Handle::current()),
        ExecutionNodeAcquisitionPath::project(&path).unwrap(),
        scope.clone(),
    );
    IcebergAuthorityMaterialSource::new(Arc::new(refresher), scope)
}

#[tokio::test]
async fn independent_get_uses_each_roles_signer_and_stops_at_revocation() {
    let server = TestServer::start(script().on_sequence(
        "GET",
        ENDPOINT,
        vec![
            files("fe"),
            files("worker-first"),
            files("worker-next"),
            Reply::status(403),
        ],
    ));
    let fe = coordinator(&server.url(), "NONE", true);
    let stop = StopSource::new();
    let context = caller(&stop);
    fe.load_credentials_in("v1/files", &context).await.unwrap();
    let route = route_for_lease(
        &fe.established_binding().unwrap(),
        &fe.route_admission(),
        RouteTarget::CredentialsEndpoint("v1/files"),
    )
    .unwrap();
    let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
    let source = worker(
        &server,
        "NONE",
        CredentialRenewalPath::CredentialsEndpoint {
            routing: route,
            table: credential_table_identity(&table, uuid::Uuid::now_v7()).unwrap(),
        },
    );
    let request = context.connector().unwrap();
    for key in ["worker-first", "worker-next"] {
        let material = source
            .acquire_async(request.deadline(), request.clone())
            .await
            .unwrap();
        assert_eq!(material.access_key_id().expose_secret(), key);
        assert!(material.not_after().is_none());
    }
    assert!(matches!(
        source
            .acquire_async(request.deadline(), request.clone())
            .await,
        Err(AcquisitionFailure::Denied(_))
    ));
    assert_eq!(server.count("GET", "/v1/config"), 1);
    assert_eq!(server.requests().len(), 5);
    for (i, get) in server.requests_to("GET", ENDPOINT).iter().enumerate() {
        let signature = get.header("authorization").unwrap();
        let signer = if i == 0 { "rest-id" } else { "worker-id" };
        assert!(signature.contains(&format!("Credential={signer}/")));
        assert!(signature.contains(DELEGATION));
        assert_eq!(get.header(DELEGATION), Some("vended-credentials"));
        assert!(get.header(ORIGINAL).is_none());
    }
}

#[tokio::test]
async fn user_load_rebuilds_the_reader_before_signing_and_checks_the_original_table() {
    let uuid = uuid::Uuid::now_v7();
    let load = |id: uuid::Uuid| {
        Reply::json(
            200,
            &json!({
                "metadata":{"table-uuid":id.to_string(),"location":PREFIX},
                "config":{"s3.access-key-id":"from-table","s3.secret-access-key":"secret"},
                "storage-credentials":[{"prefix":PREFIX,"config":{"s3.session-token":"session"}}]
            }),
        )
    };
    let server = TestServer::start(
        script()
            .on("POST", TOKEN_PATH, Reply::token("worker-user"))
            .on_sequence("GET", TABLE, vec![load(uuid), load(uuid::Uuid::now_v7())]),
    );
    let fe = coordinator(&server.url(), "USER", true);
    let stop = StopSource::new();
    let context = caller(&stop);
    let binding = fe.binding_in(&context).await.unwrap();
    let table = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
    let route = route_for_lease(
        &binding,
        &fe.route_admission(),
        RouteTarget::LoadTable(&table),
    )
    .unwrap();
    let request = context.connector().unwrap();
    let mut user = fe.renewal_user(Some(request)).unwrap().unwrap();
    user.user = "original-reader".into();
    let source = worker(
        &server,
        "USER",
        CredentialRenewalPath::LoadTableDelegation {
            routing: route.clone().with_user(user.clone()),
            table: credential_table_identity(&table, uuid).unwrap(),
        },
    );
    // Neither a missing reader nor a wider worker session may substitute
    // the AWS service identity for this table's user.
    for (mode, routing) in [("NONE", route.clone().with_user(user)), ("USER", route)] {
        let refused = worker(
            &server,
            mode,
            CredentialRenewalPath::LoadTableDelegation {
                routing,
                table: credential_table_identity(&table, uuid).unwrap(),
            },
        );
        assert!(matches!(
            refused
                .acquire_async(request.deadline(), request.clone())
                .await,
            Err(AcquisitionFailure::Denied(_))
        ));
    }
    assert_eq!(server.requests().len(), 1);
    let material = source
        .acquire_async(request.deadline(), request.clone())
        .await
        .unwrap();
    assert_eq!(material.access_key_id().expose_secret(), "from-table");
    assert!(matches!(
        source
            .acquire_async(request.deadline(), request.clone())
            .await,
        Err(AcquisitionFailure::Denied(_))
    ));
    assert_eq!(server.count("GET", "/v1/config"), 1);
    let tokens = server.requests_to("POST", TOKEN_PATH);
    assert_eq!(tokens.len(), 1);
    let token = &tokens[0];
    assert!(token.header("authorization").is_none());
    assert_eq!(token.header(DELEGATION), Some("vended-credentials"));
    let form = token
        .form()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
    assert!(!form.contains_key("actor_token"));
    let payload = URL_SAFE_NO_PAD
        .decode(form["subject_token"].split('.').nth(1).unwrap())
        .unwrap();
    let claims: serde_json::Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(claims["sub"], "original-reader");
    assert_eq!(claims["trinoCatalog"], "warehouse");
    assert_eq!(claims["iss"], "published");
    let loads = server.requests_to("GET", TABLE);
    assert_eq!(loads.len(), 2);
    for load in loads {
        let signature = load.header("authorization").unwrap();
        assert!(signature.contains("Credential=worker-id/"));
        assert!(signature.contains(ORIGINAL));
        assert!(signature.contains(DELEGATION));
        assert_eq!(load.header(ORIGINAL), Some("Bearer worker-user"));
    }
}

#[tokio::test]
async fn standalone_user_get_requires_an_endpoint_grant_and_never_exchanges_the_reader() {
    let server = TestServer::start(script().on("GET", ENDPOINT, files("fe")).on(
        "POST",
        TOKEN_PATH,
        Reply::token("endpoint"),
    ));
    let fe = coordinator(&server.url(), "USER", true);
    let stop = StopSource::new();
    let context = caller(&stop);
    let denied = fe
        .load_credentials_in("v1/files", &context)
        .await
        .unwrap_err();
    assert_eq!(denied.kind(), ConnectorErrorKind::PermissionDenied);
    assert!(!denied.retryable_before_progress());
    for value in [
        EndpointAuthValue::Token(SecretValue::new("prefix")),
        EndpointAuthValue::Credential(SecretValue::new("id:grant")),
    ] {
        let auth = EndpointAuth {
            source: EndpointAuthSource::Prefix,
            value,
        };
        fe.load_credentials_in("v1/files", &context.clone().for_credentials(Some(auth)))
            .await
            .unwrap();
    }
    let tokens = server.requests_to("POST", TOKEN_PATH);
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0].header(DELEGATION), Some("vended-credentials"));
    assert!(tokens[0].header("authorization").is_none());
    assert!(
        tokens[0]
            .form()
            .iter()
            .any(|(k, v)| k == "grant_type" && v == "client_credentials")
    );
    let gets = server.requests_to("GET", ENDPOINT);
    assert_eq!(gets.len(), 2);
    assert_eq!(gets[0].header(ORIGINAL), Some("Bearer prefix"));
    assert_eq!(gets[1].header(ORIGINAL), Some("Bearer endpoint"));
    assert!(
        gets.iter()
            .all(|get| get.header("authorization").unwrap().contains(ORIGINAL))
    );
}

#[tokio::test]
async fn grantless_create_can_only_acquire_for_the_same_published_table() {
    use crate::loaded_table::{IcebergLoadedTableMaterialization, create_delegation};
    use crate::rest_protocol::deferred::FrozenLoadTable;
    use crate::rest_protocol::endpoints::tests::load_response;

    let mut original = load_response(false);
    original["config"] = json!({"client.refresh-credentials-enabled":"false"});
    let mut loaded = original.clone();
    loaded["config"] = json!({"s3.access-key-id":"file","s3.secret-access-key":"secret","s3.session-token":"token"});
    let mut moved = loaded.clone();
    moved["metadata"]["location"] = json!("s3://warehouse/replaced");
    let mut replaced = loaded.clone();
    replaced["metadata"]["table-uuid"] = json!(uuid::Uuid::now_v7().to_string());
    let server = TestServer::start(
        script()
            .on_sequence(
                "GET",
                TABLE,
                vec![
                    Reply::json(200, &moved),
                    Reply::json(200, &replaced),
                    Reply::json(200, &original),
                    Reply::status(403),
                    Reply::json(200, &loaded),
                ],
            )
            .on("GET", ENDPOINT, files("staged")),
    );
    let fe = coordinator(&server.url(), "NONE", true);
    let stop = StopSource::new();
    let context = caller(&stop);
    fe.binding_in(&context).await.unwrap();
    let ident = TableIdent::new(NamespaceIdent::new("db".into()), "t".into());
    let frozen = |doc: &serde_json::Value| {
        FrozenLoadTable::from_response(
            ident.clone(),
            serde_json::from_value(doc.clone()).unwrap(),
            fe.runtime().clone(),
        )
    };
    let table = IcebergLoadedTableMaterialization::DeferredRest(Box::new(frozen(&original).0));
    let acquire = |doc: &serde_json::Value, immediate| {
        create_delegation(
            &fe,
            &table,
            frozen(doc).1,
            immediate,
            context.connector().unwrap(),
        )
    };
    assert!(acquire(&original, false).await.is_err());
    let mut partial = original.clone();
    partial["config"]["s3.access-key-id"] = json!("incomplete");
    assert!(acquire(&partial, true).await.is_err());
    let mut endpoint = original.clone();
    endpoint["config"]["client.refresh-credentials-endpoint"] = json!("v1/files");
    let acquired = acquire(&endpoint, false).await.unwrap();
    let entry = acquired.select_for_location(PREFIX).unwrap();
    assert!(!entry.refresh_enabled);
    assert_eq!(entry.refresh_endpoint.as_deref(), Some("v1/files"));
    assert_eq!(server.count("GET", TABLE), 0);
    for expected in 1..=4 {
        assert!(acquire(&original, true).await.is_err());
        assert_eq!(server.count("GET", TABLE), expected);
    }
    let initial = acquire(&original, true).await.unwrap();
    assert!(!initial.select_for_location(PREFIX).unwrap().refresh_enabled);
    assert_eq!(server.count("GET", TABLE), 5);
    assert_eq!(server.count("GET", ENDPOINT), 1);
}
