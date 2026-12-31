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

//! The execution node's own acquisition path for vended data credentials.
//!
//! CAD-1 D1 puts the catalog identity on the node that consumes the material:
//! an execution node authenticates to the REST control plane as itself and
//! exchanges that identity for storage credentials, instead of waiting for a
//! coordinator to push material it cannot renew.
//!
//! The node never rediscovers the catalog. It uses the frozen route and policy,
//! constructing the required session and signature locally. The acquisition
//! budget, retry shape and failure classification belong to
//! [`crate::authority_source`], which wraps this refresher.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use novarocks_connector_api::connector::{
    ConnectorVendedS3CredentialLeaseRefresher, CredentialRoutingContext,
    VendedS3CredentialLeaseRefresh, VendedS3CredentialRefreshCallPolicy,
};
use novarocks_connector_types::{CatalogHandle, ConnectorError, ConnectorErrorKind};

use crate::access_binding::IcebergRestAuthMaterial;
use crate::catalog_config::{
    IcebergCatalogKind, IcebergRestDeploymentAccess, PreparedIcebergRestDeployment,
    parse_catalog_configuration,
};
use crate::loaded_table::{IcebergAccessDelegation, parse_rest_delegation};
use crate::resources::IcebergCatalogRuntime;
use crate::rest_protocol::auth::{PersistentRestConfig, RestAuthOwner};
use crate::rest_protocol::http::{RequestContext, RestHttpClient};
use crate::rest_protocol::routing::require_deployment_credential_origin;
use novarocks_cluster_types::ClusterRole;

const ACQUISITION_OPERATION: &str = "Iceberg execution-node credential acquisition";

/// The BE's REST credentials and origin policy for one installed catalog
/// generation. Every table's storage authority may share this authenticator.
pub struct IcebergExecutionRestAuthority {
    handle: CatalogHandle,
    access: Arc<IcebergRestDeploymentAccess>,
    owner: Arc<RestAuthOwner>,
}

impl IcebergExecutionRestAuthority {
    /// Build the role's REST authentication owner without a request. Catalogs
    /// without BE credential vending require no REST authority.
    pub fn for_deployment(
        handle: CatalogHandle,
        prepared: &PreparedIcebergRestDeployment,
    ) -> Result<Option<Arc<Self>>, ConnectorError> {
        let access = &prepared.access;
        if access.role() != ClusterRole::Worker || prepared.catalog.kind != IcebergCatalogKind::Rest
        {
            return Err(invalid(
                "REST execution authority requires a BE REST deployment",
            ));
        }
        if !access.vended_credentials_enabled() {
            return Ok(None);
        }
        let uri = prepared
            .catalog
            .rest_uri
            .as_ref()
            .ok_or_else(|| invalid("REST execution authority requires a local catalog URI"))?;
        let persistent = PersistentRestConfig::from_properties(&HashMap::from([(
            "uri".to_owned(),
            uri.clone(),
        )]))
        .map_err(invalid)?;
        let http = RestHttpClient::configured(access.client)
            .map_err(|error| ConnectorError::new(ConnectorErrorKind::Internal, error))?;
        // A USER exchange on the worker needs the same catalog name as the
        // coordinator's JWT. It comes from the installed handle, not the URL.
        let access = access
            .clone()
            .with_catalog_name(handle.catalog_name().as_str());
        let owner =
            RestAuthOwner::for_deployment(&access, persistent, http, None).map_err(invalid)?;
        Ok(Some(Arc::new(Self {
            handle,
            access: Arc::new(access),
            owner,
        })))
    }

    pub fn handle(&self) -> &CatalogHandle {
        &self.handle
    }

    pub(crate) fn require_route(
        &self,
        routing: &CredentialRoutingContext,
    ) -> Result<(), ConnectorError> {
        let url = url::Url::parse(routing.url())
            .map_err(|_| invalid("the REST routing address is not a valid URL"))?;
        require_deployment_credential_origin(&self.access, &url)?;
        // SigV4 also carries a session policy, even without a configured
        // OAuth service credential. The worker must install it before USER.
        match (routing.session_policy(), self.owner.has_deployed_oauth()) {
            (None, false) => Ok(()),
            (Some(policy), true) => {
                let uri = policy
                    .catalog_uri_override
                    .as_deref()
                    .unwrap_or(self.owner.persistent().uri());
                if policy.catalog_uri_override.is_some() {
                    let effective = url::Url::parse(uri)
                        .map_err(|_| invalid("Invalid effective catalog URI"))?;
                    require_deployment_credential_origin(&self.access, &effective)?;
                }
                self.owner
                    .install_policy(policy.clone(), uri)
                    .map_err(|_| invalid("Inconsistent REST acquisition session policy"))
            }
            _ => Err(invalid(
                "REST acquisition policy does not match the local catalog",
            )),
        }
    }
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

/// Which of the two advertised shapes this node acquires along.
///
/// A consumer selects one and never probes the other after a failure: the
/// catalog stated which path it serves, and trying the other would assert a
/// capability the deployment may not have (CAD-1 D2). Both carry the routing
/// context the coordinator froze.
#[derive(Clone, Debug)]
pub(crate) enum ExecutionNodeAcquisitionPath {
    /// The scope's credentials are served from this address.
    CredentialsEndpoint {
        routing: CredentialRoutingContext,
        table: novarocks_connector_api::connector::CredentialTableIdentity,
    },
    /// The catalog vends only inside a load-table response for this table.
    LoadTableDelegation {
        routing: CredentialRoutingContext,
        table: crate::iceberg::TableIdent,
        expected_table_uuid: uuid::Uuid,
    },
}

impl ExecutionNodeAcquisitionPath {
    /// Project one announced path into the connector's own vocabulary.
    ///
    /// Fallible on purpose, and resolved before the authority is formed: an
    /// announcement this node cannot parse is a disagreement about the table,
    /// and an acquisition that proceeded with a degraded identity would have
    /// nothing meaningful left to compare a response against.
    pub(crate) fn project(
        announced: &novarocks_connector_api::connector::CredentialRenewalPath,
    ) -> Result<Self, ConnectorError> {
        let routing = announced.routing().clone();
        // The coordinator validated the address; an address this node would
        // not send is refused rather than repaired.
        crate::rest_protocol::routing::canonical_route_url(routing.url()).and_then(
            |canonical| {
                (canonical == routing.url()).then_some(()).ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "announced routing address is not in canonical form",
                    )
                })
            },
        )?;
        let identity = announced.table_identity();
        let expected_table_uuid = uuid::Uuid::parse_str(identity.table_uuid()).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "announced credential table identity must contain a UUID",
            )
        })?;
        match announced {
            novarocks_connector_api::connector::CredentialRenewalPath::CredentialsEndpoint {
                table,
                ..
            } => Ok(Self::CredentialsEndpoint {
                routing,
                table: table.clone(),
            }),
            novarocks_connector_api::connector::CredentialRenewalPath::LoadTableDelegation {
                table: delegation,
                ..
            } => {
                let namespace = crate::iceberg::NamespaceIdent::from_vec(
                    delegation
                        .namespace()
                        .iter()
                        .map(|level| level.as_ref().to_string())
                        .collect(),
                )
                .map_err(|error| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        format!("announced load-table namespace is not usable: {error}"),
                    )
                })?;
                Ok(Self::LoadTableDelegation {
                    routing,
                    table: crate::iceberg::TableIdent::new(
                        namespace,
                        delegation.table().to_string(),
                    ),
                    expected_table_uuid,
                })
            }
        }
    }

    pub(crate) fn routing(&self) -> &CredentialRoutingContext {
        match self {
            Self::CredentialsEndpoint { routing, .. }
            | Self::LoadTableDelegation { routing, .. } => routing,
        }
    }
}

/// Acquires data credentials along one advertised path using this process's
/// own catalog principal.
///
/// The auth owner is built once and retained: a process-lived authority that
/// rebuilt it on every renewal would also repeat its OAuth2 token exchange,
/// turning one storage refresh into two remote round trips.
pub(crate) struct ExecutionNodeCredentialsEndpointRefresher {
    scope: novarocks_connector_types::StorageCredentialScope,
    catalog_name: String,
    authorization: RestAuthorization,
    runtime: IcebergCatalogRuntime,
    path: ExecutionNodeAcquisitionPath,
}

enum RestAuthorization {
    Legacy {
        non_secret_properties: Vec<(String, String)>,
        principal: IcebergRestAuthMaterial,
        owner: Mutex<Option<Arc<RestAuthOwner>>>,
    },
    Deployment(Arc<IcebergExecutionRestAuthority>),
}

#[derive(Clone)]
struct CredentialRequest {
    owner: Arc<RestAuthOwner>,
    deployment: Option<Arc<IcebergExecutionRestAuthority>>,
    routing: CredentialRoutingContext,
    load_table: bool,
}

impl CredentialRequest {
    async fn acquire(
        self,
        context: Option<RequestContext>,
    ) -> Result<
        (
            Option<String>,
            crate::rest_protocol::deferred::RestDelegation,
        ),
        ConnectorError,
    > {
        use crate::rest_protocol::endpoints::{acquire_routed, acquire_routed_with_access};
        match (context, self.deployment) {
            (None, None) => acquire_routed(&self.owner, &self.routing, self.load_table).await,
            (context, deployment) => {
                let context = context.unwrap_or_else(RequestContext::for_read);
                acquire_routed_with_access(
                    &self.owner,
                    &self.routing,
                    self.load_table,
                    &context,
                    deployment
                        .as_ref()
                        .map(|deployment| deployment.access.as_ref()),
                )
                .await
            }
        }
    }
}

impl std::fmt::Debug for ExecutionNodeCredentialsEndpointRefresher {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut rendered = formatter.debug_struct("ExecutionNodeCredentialsEndpointRefresher");
        rendered.field("catalog_name", &self.catalog_name);
        match &self.path {
            ExecutionNodeAcquisitionPath::CredentialsEndpoint { routing, .. } => {
                rendered.field("routing", routing);
            }
            ExecutionNodeAcquisitionPath::LoadTableDelegation { routing, table, .. } => {
                rendered.field("routing", routing);
                rendered.field("load_table", &table.name());
            }
        }
        rendered.finish_non_exhaustive()
    }
}

impl ExecutionNodeCredentialsEndpointRefresher {
    pub(crate) fn new(
        catalog_name: String,
        non_secret_properties: Vec<(String, String)>,
        principal: IcebergRestAuthMaterial,
        runtime: IcebergCatalogRuntime,
        path: ExecutionNodeAcquisitionPath,
        scope: novarocks_connector_types::StorageCredentialScope,
    ) -> Self {
        Self {
            scope,
            catalog_name,
            authorization: RestAuthorization::Legacy {
                non_secret_properties,
                principal,
                owner: Mutex::new(None),
            },
            runtime,
            path,
        }
    }

    pub(crate) fn for_deployment(
        deployment: Arc<IcebergExecutionRestAuthority>,
        runtime: IcebergCatalogRuntime,
        path: ExecutionNodeAcquisitionPath,
        scope: novarocks_connector_types::StorageCredentialScope,
    ) -> Self {
        Self {
            scope,
            catalog_name: deployment.handle().catalog_name().as_str().to_owned(),
            authorization: RestAuthorization::Deployment(deployment),
            runtime,
            path,
        }
    }

    /// The persistent, non-secret catalog definition the token request is
    /// derived from (L16). The principal never comes from it.
    fn persistent_properties(
        &self,
        non_secret_properties: &[(String, String)],
    ) -> Result<HashMap<String, String>, ConnectorError> {
        let configuration = parse_catalog_configuration(&self.catalog_name, non_secret_properties)
            .map_err(|error| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!("parse Iceberg catalog definition for credential acquisition: {error}"),
                )
            })?;
        if configuration.kind != IcebergCatalogKind::Rest {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "credential acquisition requires a REST Iceberg catalog definition",
            ));
        }
        let uri = configuration.rest_uri.clone().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "REST Iceberg catalog definition has no uri for credential acquisition",
            )
        })?;
        let mut properties = configuration
            .properties
            .iter()
            .filter(|(key, _)| key != "type")
            .cloned()
            .collect::<HashMap<_, _>>();
        properties.insert(
            crate::rest_protocol::wire::REST_CATALOG_PROP_URI.to_string(),
            uri,
        );
        Ok(properties)
    }

    fn legacy_owner(
        &self,
        non_secret_properties: &[(String, String)],
        principal: &IcebergRestAuthMaterial,
        owner: &Mutex<Option<Arc<RestAuthOwner>>>,
    ) -> Result<Arc<RestAuthOwner>, ConnectorError> {
        let mut slot = owner.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(owner) = slot.as_ref() {
            return Ok(Arc::clone(owner));
        }
        let persistent = PersistentRestConfig::from_properties(
            &self.persistent_properties(non_secret_properties)?,
        )
        .map_err(|error| ConnectorError::new(ConnectorErrorKind::InvalidRequest, error))?;
        let http = crate::rest_protocol::http::RestHttpClient::new()
            .map_err(|error| ConnectorError::new(ConnectorErrorKind::Internal, error))?;
        let owner = RestAuthOwner::backend(Some(principal.clone()), persistent, http)
            .map_err(|error| ConnectorError::new(ConnectorErrorKind::InvalidRequest, error))?;
        *slot = Some(Arc::clone(&owner));
        Ok(owner)
    }

    fn request(&self) -> Result<CredentialRequest, ConnectorError> {
        let (owner, deployment) = match &self.authorization {
            RestAuthorization::Legacy {
                non_secret_properties,
                principal,
                owner,
            } => (
                self.legacy_owner(non_secret_properties, principal, owner)?,
                None,
            ),
            RestAuthorization::Deployment(deployment) => {
                deployment.require_route(self.path.routing())?;
                (Arc::clone(&deployment.owner), Some(Arc::clone(deployment)))
            }
        };
        Ok(CredentialRequest {
            owner,
            deployment,
            routing: self.path.routing().clone(),
            load_table: matches!(
                self.path,
                ExecutionNodeAcquisitionPath::LoadTableDelegation { .. }
            ),
        })
    }
}

impl ConnectorVendedS3CredentialLeaseRefresher for ExecutionNodeCredentialsEndpointRefresher {
    fn refresh_vended_s3_credentials(
        &self,
        policy: VendedS3CredentialRefreshCallPolicy,
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        let request = self.request()?;
        let (observed_uuid, delegation) = crate::loaded_table::run_vended_renewal_with_policy(
            &self.runtime,
            policy,
            ACQUISITION_OPERATION,
            move || request.clone().acquire(None),
        )?;
        self.project_refresh(observed_uuid, delegation)
    }

    fn refresh_vended_s3_credentials_async<'a>(
        &'a self,
        policy: VendedS3CredentialRefreshCallPolicy,
        request: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'a, Result<VendedS3CredentialLeaseRefresh, ConnectorError>>
    {
        Box::pin(async move {
            let call = self.request()?;
            let context = RequestContext::from_connector(&request);
            let (uuid, delegation) = crate::loaded_table::run_vended_renewal_with_policy_async(
                policy,
                ACQUISITION_OPERATION,
                move || call.clone().acquire(Some(context.clone())),
            )
            .await?;
            self.project_refresh(uuid, delegation)
        })
    }
}

impl ExecutionNodeCredentialsEndpointRefresher {
    fn project_refresh(
        &self,
        observed_uuid: Option<String>,
        delegation: crate::rest_protocol::deferred::RestDelegation,
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        // D11b: only the table identity is read from the response, and only to
        // compare it; no metadata reaches any plan, cache or table state here.
        if let ExecutionNodeAcquisitionPath::LoadTableDelegation {
            expected_table_uuid,
            ..
        } = &self.path
        {
            let observed = observed_uuid
                .as_deref()
                .and_then(|uuid| uuid::Uuid::parse_str(uuid).ok());
            if observed != Some(*expected_table_uuid) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::PermissionDenied,
                    "load-table credential acquisition answered for a different table",
                ));
            }
        }
        if delegation.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::PermissionDenied,
                "credential acquisition returned static access delegation",
            ));
        }
        let seed = match parse_rest_delegation(delegation)? {
            IcebergAccessDelegation::Vended(seed) => seed,
            IcebergAccessDelegation::Static => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::PermissionDenied,
                    "credential acquisition returned static access delegation",
                ));
            }
        };
        let endpoint = match &self.path {
            ExecutionNodeAcquisitionPath::LoadTableDelegation { .. } => None,
            ExecutionNodeAcquisitionPath::CredentialsEndpoint { routing, .. } => {
                Some(routing.url())
            }
        };
        seed.refresh(&self.scope, endpoint)
    }
}

#[cfg(test)]
mod tests {
    //! The execution node's acquisition along a frozen routing context
    //! (spec 5.4, L17): its own identity, the coordinator's exact route, no
    //! `/v1/config`, only the UUID and credentials decoded. Each test owns a
    //! loopback scripted server; Drop joins it.
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use novarocks_connector_api::connector::{
        CredentialRenewalPath, CredentialRoutingContext, CredentialTableIdentity,
        VendedS3CredentialRefreshSend, VendedS3CredentialRefreshSendGuard,
    };

    use super::*;
    use crate::catalog_config::{
        IcebergDeploymentText, IcebergOAuth2DeploymentInput, IcebergRestCredentialOrigins,
        IcebergRestDeploymentAuthentication, IcebergRestDeploymentInput,
        prepare_role_rest_deployment_configuration,
    };
    use crate::rest_protocol::test_server::{Reply, Script, TestServer};

    const TABLE_UUID: &str = "8f1d0c6e-0000-4000-8000-000000000001";
    const OTHER_TABLE_UUID: &str = "8f1d0c6e-0000-4000-8000-0000000000ff";
    const TABLE_PATH: &str = "/v1/p1/namespaces/sales/tables/orders";

    struct PermittedSend;

    impl VendedS3CredentialRefreshSendGuard for PermittedSend {
        fn connector_send(&self) -> VendedS3CredentialRefreshSend {
            VendedS3CredentialRefreshSend::Permitted
        }
    }

    fn not_after() -> String {
        (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("wall clock")
            .as_millis()
            + 3_600_000)
            .to_string()
    }

    fn credentials() -> serde_json::Value {
        serde_json::json!([{
            "prefix": "s3://warehouse/sales/orders",
            "config": {
                "s3.access-key-id": "AKIA-node",
                "s3.secret-access-key": "secret",
                "s3.session-token": "session",
                "s3.session-token-expires-at-ms": not_after(),
            },
        }])
    }

    fn load_response(uuid: &str) -> Reply {
        Reply::json(
            200,
            &serde_json::json!({
                "metadata-location": "s3://warehouse/sales/orders/metadata/1.json",
                "metadata": {"table-uuid": uuid, "snapshots": []},
                "storage-credentials": credentials(),
            }),
        )
    }

    fn credential_table() -> novarocks_connector_api::connector::CredentialTableIdentity {
        novarocks_connector_api::connector::CredentialTableIdentity::try_new(
            vec![std::sync::Arc::from("sales")],
            std::sync::Arc::from("orders"),
            std::sync::Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
        )
        .expect("table identity")
    }

    fn routing(server: &TestServer, path: &str) -> CredentialRoutingContext {
        CredentialRoutingContext::try_new(
            format!("{}{path}", server.url()),
            [(Arc::from("x-tenant"), Arc::from("t1"))],
        )
        .expect("routing context")
        .with_session_policy(
            novarocks_connector_api::connector::CredentialSessionPolicy {
                timeout_ms: 0,
                refresh: true,
                exchange: true,
                expires_in_ms: None,
                scope: Some("effective".into()),
                audience: Some("worker".into()),
                resource: None,
                catalog_uri_override: None,
            },
        )
    }

    fn load_table_path(server: &TestServer, uuid: &str) -> ExecutionNodeAcquisitionPath {
        ExecutionNodeAcquisitionPath::project(&CredentialRenewalPath::LoadTableDelegation {
            routing: routing(server, TABLE_PATH),
            table: CredentialTableIdentity::try_new(
                vec![Arc::from("sales")],
                Arc::from("orders"),
                Arc::from(uuid),
            )
            .expect("delegation"),
        })
        .expect("projected path")
    }

    fn endpoint_path(server: &TestServer) -> ExecutionNodeAcquisitionPath {
        ExecutionNodeAcquisitionPath::project(&CredentialRenewalPath::CredentialsEndpoint {
            routing: routing(server, "/credentials"),
            table: credential_table(),
        })
        .expect("projected path")
    }

    fn refresher(
        server: &TestServer,
        runtime: &tokio::runtime::Runtime,
        principal: IcebergRestAuthMaterial,
        path: ExecutionNodeAcquisitionPath,
    ) -> ExecutionNodeCredentialsEndpointRefresher {
        ExecutionNodeCredentialsEndpointRefresher::new(
            "warehouse".to_string(),
            vec![
                ("iceberg.catalog.type".to_string(), "rest".to_string()),
                ("uri".to_string(), server.url()),
            ],
            principal,
            IcebergCatalogRuntime::new(runtime.handle().clone()),
            path,
            novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                "s3://warehouse/sales/orders",
            )
            .unwrap(),
        )
    }

    fn bearer() -> IcebergRestAuthMaterial {
        IcebergRestAuthMaterial::Bearer {
            token: novarocks_fs::SecretValue::new("execution-node-token"),
        }
    }

    fn policy(attempts: u8) -> VendedS3CredentialRefreshCallPolicy {
        VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_secs(10),
            std::num::NonZeroU8::new(attempts).expect("attempts"),
            Duration::from_millis(1),
            Arc::new(PermittedSend),
        )
        .expect("policy")
    }

    fn deployment(
        role: ClusterRole,
        server: &TestServer,
        allowed: Option<&TestServer>,
    ) -> PreparedIcebergRestDeployment {
        let uri = server.url();
        let token_url = format!("{uri}/idp/token");
        prepare_role_rest_deployment_configuration(IcebergRestDeploymentInput {
            role,
            uri: Some(IcebergDeploymentText {
                value: &uri,
                sensitive: false,
            }),
            warehouse: None,
            prefix: None,
            http_headers: None,
            server_routing_headers: None,
            allowed_credential_origins: allowed
                .map(|server| IcebergRestCredentialOrigins::parse(&server.url()).unwrap())
                .unwrap_or_default(),
            session: None,
            session_timeout: None,
            vended_credentials_enabled: true,
            authentication: IcebergRestDeploymentAuthentication::OAuth2(
                IcebergOAuth2DeploymentInput {
                    credential: Some("be-local-secret"),
                    token: Some("be-local-input"),
                    server_uri: Some(IcebergDeploymentText {
                        value: &token_url,
                        sensitive: false,
                    }),
                    ..Default::default()
                },
            ),
        })
        .unwrap()
    }

    fn exact_handle() -> CatalogHandle {
        use novarocks_connector_types::{CatalogName, CatalogVersion};
        CatalogHandle::new(
            CatalogName::parse("warehouse").unwrap(),
            CatalogVersion::from_bytes([7; 32]),
        )
    }

    #[test]
    fn prepared_be_renews_its_parent_and_selects_local_input_for_opaque_responses() {
        let server = TestServer::start(
            Script::new()
                .on_sequence("POST", "/idp/token", vec![
                    Reply::json(200, &serde_json::json!({
                        "access_token": "first-be-token", "token_type": "Bearer", "expires_in": 1,
                    })),
                    Reply::token("next-be-token"),
                ])
                .on("GET", "/credentials", Reply::json(200, &serde_json::json!({
                    "storage-credentials": credentials(),
                })))
                .on("GET", TABLE_PATH, load_response(TABLE_UUID)),
        );
        let prepared = deployment(ClusterRole::Worker, &server, None);
        let generation = IcebergExecutionRestAuthority::for_deployment(exact_handle(), &prepared)
            .unwrap()
            .unwrap();
        assert_eq!(generation.handle(), &exact_handle());
        assert!(server.requests().is_empty());

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let runtime = IcebergCatalogRuntime::new(runtime.handle().clone());
        let endpoint = ExecutionNodeCredentialsEndpointRefresher::for_deployment(
            generation.clone(),
            runtime.clone(),
            endpoint_path(&server),
            novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                "s3://warehouse/sales/orders",
            )
            .unwrap(),
        );
        let load_table = ExecutionNodeCredentialsEndpointRefresher::for_deployment(
            generation,
            runtime,
            load_table_path(&server, TABLE_UUID),
            novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                "s3://warehouse/sales/orders",
            )
            .unwrap(),
        );

        let first = endpoint.refresh_vended_s3_credentials(policy(1)).unwrap();
        assert_eq!(first.entries().len(), 1);
        let first_load = load_table.refresh_vended_s3_credentials(policy(1)).unwrap();
        assert_eq!(first_load.entries().len(), 1);
        assert_eq!(server.count("POST", "/idp/token"), 1);
        std::thread::sleep(Duration::from_millis(1050));
        let renewed = load_table.refresh_vended_s3_credentials(policy(1)).unwrap();
        assert_eq!(renewed.entries().len(), 1);
        let renewed_endpoint = endpoint.refresh_vended_s3_credentials(policy(1)).unwrap();
        assert_eq!(renewed_endpoint.entries().len(), 1);
        assert_eq!(server.count("POST", "/idp/token"), 2);
        assert_eq!(server.count("GET", "/v1/config"), 0);

        for path in ["/credentials", TABLE_PATH] {
            let requests = server.requests_to("GET", path);
            assert_eq!(requests.len(), 2);
            assert_eq!(
                requests[0].header("authorization"),
                Some("Bearer be-local-input")
            );
            assert_eq!(
                requests[1].header("authorization"),
                Some("Bearer be-local-input")
            );
            assert!(
                requests
                    .iter()
                    .all(|request| request.header("x-tenant") == Some("t1"))
            );
        }
        let oauth = server.requests_to("POST", "/idp/token");
        assert_eq!(
            oauth[0].header("authorization"),
            Some("Bearer be-local-input")
        );
        assert!(
            !oauth[0]
                .form()
                .contains(&("scope".into(), "effective".into()))
        );
        assert!(
            oauth[1]
                .form()
                .contains(&("scope".into(), "effective".into()))
        );
        assert!(
            oauth[1]
                .form()
                .contains(&("audience".into(), "worker".into()))
        );
        assert!(
            server
                .requests()
                .iter()
                .all(|request| request.header("x-iceberg-access-delegation")
                    == Some("vended-credentials"))
        );
        assert!(
            oauth[0]
                .form()
                .contains(&("client_secret".to_string(), "be-local-secret".to_string()))
        );
        assert!(
            oauth[1]
                .form()
                .contains(&("subject_token".to_string(), "first-be-token".to_string()))
        );
    }

    #[test]
    fn prepared_be_checks_each_frozen_origin_before_token_or_route_requests() {
        let catalog = TestServer::start(Script::new().on(
            "POST",
            "/idp/token",
            Reply::token("be-local-token"),
        ));
        let routed = TestServer::start(
            Script::new()
                .on(
                    "GET",
                    "/credentials",
                    Reply::json(
                        200,
                        &serde_json::json!({
                            "storage-credentials": credentials(),
                        }),
                    ),
                )
                .on("GET", TABLE_PATH, load_response(TABLE_UUID)),
        );
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let runtime = IcebergCatalogRuntime::new(runtime.handle().clone());
        for allow in [false, true] {
            let prepared = deployment(ClusterRole::Worker, &catalog, allow.then_some(&routed));
            let generation =
                IcebergExecutionRestAuthority::for_deployment(exact_handle(), &prepared)
                    .unwrap()
                    .unwrap();
            for path in [endpoint_path(&routed), load_table_path(&routed, TABLE_UUID)] {
                let refresher = ExecutionNodeCredentialsEndpointRefresher::for_deployment(
                    generation.clone(),
                    runtime.clone(),
                    path,
                    novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                        "s3://warehouse/sales/orders",
                    )
                    .unwrap(),
                );
                let result = refresher.refresh_vended_s3_credentials(policy(3));
                if allow {
                    assert_eq!(result.unwrap().entries().len(), 1);
                } else {
                    let error = match result {
                        Err(error) => error,
                        Ok(_) => panic!("out-of-origin route was admitted"),
                    };
                    assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
                    assert!(!error.retryable_before_progress());
                }
            }
            if !allow {
                assert!(catalog.requests().is_empty());
                assert!(routed.requests().is_empty());
            }
        }
        assert_eq!(catalog.count("POST", "/idp/token"), 1);
        assert_eq!(catalog.count("GET", "/v1/config"), 0);
        for path in ["/credentials", TABLE_PATH] {
            let requests = routed.requests_to("GET", path);
            assert_eq!(requests.len(), 1);
            assert_eq!(
                requests[0].header("authorization"),
                Some("Bearer be-local-input")
            );
        }
    }

    #[test]
    fn prepared_be_refuses_protected_route_headers_before_authentication() {
        let server = TestServer::start(Script::new());
        let prepared = deployment(ClusterRole::Worker, &server, None);
        let generation = IcebergExecutionRestAuthority::for_deployment(exact_handle(), &prepared)
            .unwrap()
            .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let runtime = IcebergCatalogRuntime::new(runtime.handle().clone());

        for name in ["authorization", "cookie", "host", "content-length"] {
            let routing = CredentialRoutingContext::try_new(
                format!("{}/credentials", server.url()),
                [(Arc::from(name), Arc::from("invalid"))],
            )
            .unwrap();
            let path = ExecutionNodeAcquisitionPath::project(
                &CredentialRenewalPath::CredentialsEndpoint {
                    routing,
                    table: credential_table(),
                },
            )
            .unwrap();
            let refresher = ExecutionNodeCredentialsEndpointRefresher::for_deployment(
                generation.clone(),
                runtime.clone(),
                path,
                novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                    "s3://warehouse/sales/orders",
                )
                .unwrap(),
            );
            let failure = match refresher.refresh_vended_s3_credentials(policy(3)) {
                Err(error) => error,
                Ok(_) => panic!("protected routing header was accepted"),
            };
            assert_eq!(failure.kind(), ConnectorErrorKind::InvalidRequest, "{name}");
            assert!(!failure.retryable_before_progress(), "{name}");
            assert!(server.requests().is_empty(), "{name}");
        }
    }

    #[test]
    fn prepared_be_revocation_keeps_actual_route_status_and_stops_retries() {
        let server = TestServer::start(
            Script::new()
                .on("POST", "/idp/token", Reply::token("be-local-token"))
                .on_sequence(
                    "GET",
                    "/credentials",
                    vec![
                        Reply::json(
                            200,
                            &serde_json::json!({"storage-credentials": credentials()}),
                        ),
                        Reply::status(419),
                    ],
                ),
        );
        let prepared = deployment(ClusterRole::Worker, &server, None);
        let generation = IcebergExecutionRestAuthority::for_deployment(exact_handle(), &prepared)
            .unwrap()
            .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let refresher = ExecutionNodeCredentialsEndpointRefresher::for_deployment(
            generation,
            IcebergCatalogRuntime::new(runtime.handle().clone()),
            endpoint_path(&server),
            novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                "s3://warehouse/sales/orders",
            )
            .unwrap(),
        );
        assert_eq!(
            refresher
                .refresh_vended_s3_credentials(policy(3))
                .unwrap()
                .entries()
                .len(),
            1
        );
        let failure = match refresher.refresh_vended_s3_credentials(policy(3)) {
            Err(error) => error,
            Ok(_) => panic!("revoked role received credentials"),
        };
        assert_eq!(failure.kind(), ConnectorErrorKind::PermissionDenied);
        assert!(failure.to_string().contains("HTTP 419"));
        assert!(!failure.retryable_before_progress());
        assert_eq!(server.count("POST", "/idp/token"), 0);
        assert_eq!(server.count("GET", "/credentials"), 2);
    }

    #[test]
    fn a_be_rest_authority_rejects_fe_deployment_provenance() {
        let server = TestServer::start(Script::new());
        let fe = deployment(ClusterRole::Coordinator, &server, None);
        assert!(matches!(
            IcebergExecutionRestAuthority::for_deployment(exact_handle(), &fe),
            Err(error) if error.kind() == ConnectorErrorKind::InvalidRequest
        ));
        assert!(server.requests().is_empty());
    }

    #[test]
    fn a_cold_node_acquires_along_the_frozen_load_table_route_without_a_session() {
        // `/v1/config` would now name another prefix; the node never asks.
        let server = TestServer::start(
            Script::new()
                .on(
                    "GET",
                    "/v1/config",
                    Reply::config(&[("prefix", "p2")], &[], None),
                )
                .on("GET", TABLE_PATH, load_response(TABLE_UUID)),
        );
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let refresher = refresher(
            &server,
            &runtime,
            bearer(),
            load_table_path(&server, TABLE_UUID),
        );

        let Ok(refresh) = refresher.refresh_vended_s3_credentials(policy(1)) else {
            panic!("the node acquires on first use");
        };
        drop(refresh);

        assert_eq!(server.count("GET", "/v1/config"), 0);
        let loads = server.requests_to("GET", TABLE_PATH);
        assert_eq!(loads.len(), 1);
        assert_eq!(
            loads[0].header("authorization"),
            Some("Bearer execution-node-token")
        );
        assert_eq!(loads[0].header("x-tenant"), Some("t1"));
        assert_eq!(
            loads[0].header("x-iceberg-access-delegation"),
            Some("vended-credentials")
        );
    }

    #[test]
    fn credential_routes_use_delegation_on_independent_gets() {
        let server = TestServer::start(
            Script::new()
                .on("POST", "/v1/oauth/tokens", Reply::token("node-token"))
                .on(
                    "GET",
                    "/credentials",
                    Reply::json(
                        200,
                        &serde_json::json!({"storage-credentials": credentials()}),
                    ),
                ),
        );
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let principal = IcebergRestAuthMaterial::Oauth2 {
            client_id: "executor".to_string(),
            client_secret: novarocks_fs::SecretValue::new("secret"),
        };
        let refresher = refresher(&server, &runtime, principal, endpoint_path(&server));

        assert!(refresher.refresh_vended_s3_credentials(policy(1)).is_ok());
        assert!(refresher.refresh_vended_s3_credentials(policy(1)).is_ok());

        assert_eq!(server.count("POST", "/v1/oauth/tokens"), 1, "token kept");
        let renewals = server.requests_to("GET", "/credentials");
        assert_eq!(renewals.len(), 2);
        assert!(renewals.iter().all(|request| {
            request.header("authorization") == Some("Bearer node-token")
                && request.header("x-iceberg-access-delegation") == Some("vended-credentials")
        }));
    }

    #[test]
    fn a_response_for_another_table_or_without_credentials_is_refused() {
        for (reply, expected) in [
            (load_response(OTHER_TABLE_UUID), "different table"),
            (
                Reply::json(
                    200,
                    &serde_json::json!({
                        "metadata-location": "s3://warehouse/sales/orders/metadata/1.json",
                        "metadata": {"table-uuid": TABLE_UUID},
                    }),
                ),
                "static access delegation",
            ),
        ] {
            let server = TestServer::start(Script::new().on("GET", TABLE_PATH, reply));
            let runtime = tokio::runtime::Runtime::new().expect("runtime");
            let refresher = refresher(
                &server,
                &runtime,
                bearer(),
                load_table_path(&server, TABLE_UUID),
            );
            let Err(error) = refresher.refresh_vended_s3_credentials(policy(1)) else {
                panic!("{expected} must be refused");
            };
            assert_eq!(
                error.kind(),
                ConnectorErrorKind::PermissionDenied,
                "{expected}"
            );
            assert!(error.message().contains(expected), "{}", error.message());
        }
    }

    #[test]
    fn request_layer_failures_are_retryable_and_never_a_denial() {
        // A 401 after the node's token expired must not close the authority
        // while its material is still valid (L17).
        let server = TestServer::start(Script::new().on("GET", TABLE_PATH, Reply::status(401)));
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let refresher = refresher(
            &server,
            &runtime,
            bearer(),
            load_table_path(&server, TABLE_UUID),
        );
        let Err(error) = refresher.refresh_vended_s3_credentials(policy(2)) else {
            panic!("a 401 is not material");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
        assert!(error.retryable_before_progress());
        assert_eq!(server.requests_to("GET", TABLE_PATH).len(), 2, "retried");

        let closed = TestServer::start(Script::new());
        let unreachable = load_table_path(&closed, TABLE_UUID);
        drop(closed.shut_down());
        let refresher = ExecutionNodeCredentialsEndpointRefresher::new(
            "warehouse".to_string(),
            vec![
                ("iceberg.catalog.type".to_string(), "rest".to_string()),
                ("uri".to_string(), "http://127.0.0.1:9".to_string()),
            ],
            bearer(),
            IcebergCatalogRuntime::new(runtime.handle().clone()),
            unreachable,
            novarocks_connector_types::StorageCredentialScope::try_from_prefix(
                "s3://warehouse/sales/orders",
            )
            .unwrap(),
        );
        let Err(error) = refresher.refresh_vended_s3_credentials(policy(1)) else {
            panic!("an unreachable catalog yields no material");
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
        assert!(error.retryable_before_progress());
    }

    #[test]
    fn a_non_canonical_announced_address_is_refused() {
        let routing = CredentialRoutingContext::try_new(
            "http://127.0.0.1:1/v1/namespaces/a/tables/b?x=1",
            std::iter::empty(),
        )
        .expect("syntactically valid");
        let error =
            ExecutionNodeAcquisitionPath::project(&CredentialRenewalPath::CredentialsEndpoint {
                routing,
                table: credential_table(),
            })
            .expect_err("a query string is not a route");
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
    }
}
