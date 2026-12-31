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

//! The public routing context the coordinator freezes for an execution node
//! (L15), and the admission that refuses a vended read an execution node could
//! not acquire for (L25).
//!
//! The context is a projection of the generation's one session binding: the
//! complete request address and the public routing headers. Public means a
//! header of the persistent catalog definition, or a server-supplied one the
//! definition explicitly declares. Authentication material never enters it;
//! every node authenticates with its own identity.

use std::collections::BTreeSet;
use std::sync::Arc;

use novarocks_connector_api::connector::{
    CredentialRoutingContext, CredentialTableIdentity, MAX_CREDENTIALS_ENDPOINT_BYTES,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

use crate::catalog_config::{IcebergRestDeploymentAccess, REST_SERVER_ROUTING_HEADERS_PROPERTY};
use crate::iceberg::TableIdent;
use crate::rest_protocol::binding::{HeaderProvenance, SessionBinding};

/// Where an execution node acquires.
pub(crate) enum RouteTarget<'a> {
    /// The credentials endpoint the server advertised in a load response.
    CredentialsEndpoint(&'a str),
    /// The delegated load of this table on the bound session.
    LoadTable(&'a TableIdent),
}

/// What admission needs to know besides the binding.
pub(crate) struct RouteAdmission<'a> {
    /// Whether the catalog definition declares a `DataCredentialVending`
    /// binding: without it no execution node can acquire.
    pub(crate) vending_declared: bool,
    /// The server-supplied header names the definition declares public.
    pub(crate) declared_headers: &'a BTreeSet<String>,
    pub(crate) deployment_access: Option<&'a IcebergRestDeploymentAccess>,
}

/// One public routing header as it is forwarded: lowercase name and value.
type RouteHeader = (Arc<str>, Arc<str>);

pub(crate) fn credential_table_identity(
    table: &TableIdent,
    uuid: uuid::Uuid,
) -> Result<CredentialTableIdentity, ConnectorError> {
    CredentialTableIdentity::try_new(
        table
            .namespace()
            .as_ref()
            .iter()
            .map(|level| Arc::from(level.as_str()))
            .collect(),
        Arc::from(table.name()),
        Arc::from(uuid.to_string()),
    )
}

/// Check everything about a route that does not depend on the response:
/// the execution node's acquisition identity and every bound header. CTAS
/// runs this before it stages, so a configuration error is refused before any
/// side effect.
pub(crate) fn preflight_route(
    binding: &SessionBinding,
    admission: &RouteAdmission<'_>,
) -> Result<Vec<RouteHeader>, ConnectorError> {
    if !admission.vending_declared {
        return Err(refusal(
            "a vended Iceberg REST read needs execution nodes that acquire storage credentials \
             themselves, but the catalog definition declares no DataCredentialVending credential \
             binding; add one for the execution nodes' catalog identity"
                .to_string(),
        ));
    }
    let mut headers = Vec::with_capacity(binding.headers().len());
    for header in binding.headers() {
        let name = header.name().as_str();
        let public = match header.provenance() {
            HeaderProvenance::Persistent => {
                if admission
                    .deployment_access
                    .is_some_and(|access| access.header_is_private(header.name()))
                {
                    return Err(refusal(format!(
                        "Iceberg REST request header `{name}` uses a private deployment value and cannot be sent to execution nodes"
                    )));
                }
                true
            }
            HeaderProvenance::Server => admission.declared_headers.contains(name),
        };
        if !public {
            return Err(refusal(format!(
                "the REST catalog server sent request header `{name}` through /v1/config, and \
                 execution nodes cannot send it unless the catalog definition declares it public; \
                 add `{name}` to the `{REST_SERVER_ROUTING_HEADERS_PROPERTY}` catalog property"
            )));
        }
        let value = header.value().to_str().map_err(|_| {
            refusal(format!(
                "REST catalog request header `{name}` cannot be forwarded to execution nodes"
            ))
        })?;
        headers.push((Arc::from(name), Arc::from(value)));
    }
    Ok(headers)
}

/// Form the frozen routing context for one acquisition path, or refuse the
/// vended read before anything is sent (L25).
// Design: ADR-0175 (docs/adr/ADR-0175-iceberg-rest-session-authority-and-mutation-evidence.md)
pub(crate) fn route_for_lease(
    binding: &SessionBinding,
    admission: &RouteAdmission<'_>,
    target: RouteTarget<'_>,
) -> Result<CredentialRoutingContext, ConnectorError> {
    let headers = preflight_route(binding, admission)?;
    let url = match target {
        RouteTarget::CredentialsEndpoint(endpoint) => credential_url(binding, endpoint)?,
        RouteTarget::LoadTable(table) => {
            if let Some(property) = admission
                .deployment_access
                .and_then(|access| binding.private_path_property(access))
            {
                return Err(refusal(format!(
                    "Iceberg REST load-table route uses the private deployment property `{property}` and cannot be sent to execution nodes"
                )));
            }
            binding.table_url(table)?
        }
    };
    let url = parse_route_url(&url)?;
    if let Some(access) = admission.deployment_access {
        require_deployment_credential_origin(access, &url)?;
    }
    CredentialRoutingContext::try_new(url.to_string(), headers)
        .map(|route| match &binding.policy {
            Some(policy) => route.with_session_policy(policy.clone()),
            None => route,
        })
        .map_err(|error| {
            refusal(format!(
                "the REST routing context for execution nodes exceeds its bounds: {}",
                error.message()
            ))
        })
}

pub(crate) fn credential_url(
    binding: &SessionBinding,
    endpoint: &str,
) -> Result<String, ConnectorError> {
    if endpoint.starts_with("v1/") {
        return canonical_route_url(&format!(
            "{}/{}",
            binding.uri().trim_end_matches('/'),
            endpoint
        ));
    }
    canonical_route_url(endpoint)
}

/// The address an execution node sends to, as the HTTP client will send it:
/// http or https with a host, and no user information, query or fragment.
/// Binding has already encoded the resource path. Preserve that encoding.
pub(crate) fn canonical_route_url(raw: &str) -> Result<String, ConnectorError> {
    parse_route_url(raw).map(|url| url.into())
}

fn parse_route_url(raw: &str) -> Result<url::Url, ConnectorError> {
    let parsed = url::Url::parse(raw)
        .map_err(|_| refusal("the REST routing address is not a valid URL".to_string()))?;
    if !matches!(parsed.scheme(), "https" | "http")
        || parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(refusal(
            "the REST routing address must be http or https with a host and no user information, \
             query or fragment"
                .to_string(),
        ));
    }
    if parsed.as_str().len() > MAX_CREDENTIALS_ENDPOINT_BYTES {
        return Err(refusal(format!(
            "the REST routing address exceeds {MAX_CREDENTIALS_ENDPOINT_BYTES} bytes"
        )));
    }
    Ok(parsed)
}

pub(crate) fn require_deployment_credential_origin(
    access: &IcebergRestDeploymentAccess,
    url: &url::Url,
) -> Result<(), ConnectorError> {
    if !access.allows_credential_request(url) {
        return Err(refusal(
            "Iceberg REST credential route origin is outside the local deployed URI and `iceberg.rest.allowed-credential-origins`".to_string(),
        ));
    }
    Ok(())
}

fn refusal(message: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

#[cfg(test)]
mod tests {
    //! Admission of a vended read (L25) against bindings captured through a
    //! real session on a scripted server.
    use std::collections::{BTreeSet, HashMap};
    use std::sync::Arc;

    use novarocks_cluster_types::ClusterRole;

    use super::{RouteAdmission, RouteTarget, preflight_route, route_for_lease};
    use crate::catalog_config::{
        IcebergDeploymentText, IcebergRestCredentialOrigins, IcebergRestDeploymentAuthentication,
        IcebergRestDeploymentHeaders, IcebergRestDeploymentInput,
        prepare_role_rest_deployment_configuration,
    };
    use crate::iceberg::{NamespaceIdent, TableIdent};
    use crate::rest_protocol::auth::{PersistentRestConfig, RestAuthOwner};
    use crate::rest_protocol::binding::SessionBinding;
    use crate::rest_protocol::endpoints::RestEndpoints;
    use crate::rest_protocol::http::RestHttpClient;
    use crate::rest_protocol::test_server::{Reply, Script, TestServer};

    async fn binding(defaults: &[(&str, &str)]) -> (Arc<SessionBinding>, TestServer) {
        let server = TestServer::start(Script::new().on(
            "GET",
            "/v1/config",
            Reply::config(defaults, &[], None),
        ));
        let endpoints = crate::catalog_runtime::build_vended_rest_generation_for_test(
            HashMap::from([
                ("uri".to_string(), server.url()),
                ("header.x-tenant".to_string(), "t1".to_string()),
            ]),
            None,
            crate::iceberg::Runtime::try_current().expect("test runtime"),
        )
        .await
        .expect("REST generation");
        (endpoints.binding().await.expect("session"), server)
    }

    fn table() -> TableIdent {
        TableIdent::new(
            NamespaceIdent::from_vec(vec!["sales".into(), "eu".into()]).unwrap(),
            "orders".into(),
        )
    }

    #[tokio::test]
    async fn a_route_carries_public_headers_and_the_canonical_table_address() {
        let (binding, server) = binding(&[("prefix", "p1"), ("header.x-region", "r1")]).await;
        let declared = BTreeSet::from(["x-region".to_string()]);
        let admission = RouteAdmission {
            vending_declared: true,
            declared_headers: &declared,
            deployment_access: None,
        };
        let route =
            route_for_lease(&binding, &admission, RouteTarget::LoadTable(&table())).unwrap();
        // The U+001F separator is percent-encoded exactly as the client sends it.
        assert_eq!(
            route.url(),
            format!("{}/v1/p1/namespaces/sales%1Feu/tables/orders", server.url())
        );
        let special = TableIdent::new(NamespaceIdent::new("Mixed +".into()), "a+b%2B".into());
        let special_route =
            route_for_lease(&binding, &admission, RouteTarget::LoadTable(&special)).unwrap();
        assert_eq!(
            special_route.url(),
            format!(
                "{}/v1/p1/namespaces/Mixed%20%2B/tables/a%2Bb%252B",
                server.url()
            )
        );
        let headers: Vec<_> = route
            .headers()
            .iter()
            .map(|header| (header.name().to_string(), header.value().to_string()))
            .collect();
        assert_eq!(
            headers,
            [
                ("x-region".to_string(), "r1".to_string()),
                ("x-tenant".to_string(), "t1".to_string()),
            ]
        );
        assert!(!format!("{route:?}").contains("t1"));
    }

    #[tokio::test]
    async fn an_undeclared_server_header_or_a_missing_vending_identity_is_refused() {
        let (binding, _server) = binding(&[("header.x-region", "r1")]).await;
        let none = BTreeSet::new();
        let error = preflight_route(
            &binding,
            &RouteAdmission {
                vending_declared: true,
                declared_headers: &none,
                deployment_access: None,
            },
        )
        .expect_err("undeclared server header");
        assert!(error.message().contains("x-region"));
        assert!(
            error
                .message()
                .contains("iceberg.rest.server-routing-headers")
        );
        assert!(!error.message().contains("r1"));

        let declared = BTreeSet::from(["x-region".to_string()]);
        let error = preflight_route(
            &binding,
            &RouteAdmission {
                vending_declared: false,
                declared_headers: &declared,
                deployment_access: None,
            },
        )
        .expect_err("no execution-node identity");
        assert!(error.message().contains("DataCredentialVending"));
    }

    #[tokio::test]
    async fn addresses_and_header_bounds_are_checked() {
        let (binding, _server) = binding(&[]).await;
        let none = BTreeSet::new();
        let admission = RouteAdmission {
            vending_declared: true,
            declared_headers: &none,
            deployment_access: None,
        };
        for endpoint in [
            "https://user:pw@catalog.example/credentials",
            "https://catalog.example/credentials?x=1",
            "ftp://catalog.example/credentials",
        ] {
            assert!(
                route_for_lease(
                    &binding,
                    &admission,
                    RouteTarget::CredentialsEndpoint(endpoint)
                )
                .is_err(),
                "{endpoint}"
            );
        }
        let many: Vec<(String, String)> = (0..17)
            .map(|i| (format!("header.x-h{i:02}"), "v".to_string()))
            .collect();
        let refs: Vec<(&str, &str)> = many.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        let (binding, _server) = binding_with(&refs).await;
        let declared: BTreeSet<String> = (0..17).map(|i| format!("x-h{i:02}")).collect();
        let error = route_for_lease(
            &binding,
            &RouteAdmission {
                vending_declared: true,
                declared_headers: &declared,
                deployment_access: None,
            },
            RouteTarget::CredentialsEndpoint("https://catalog.example/credentials"),
        )
        .expect_err("more than 16 routing headers");
        assert!(error.message().contains("bounds"));
    }

    async fn binding_with(defaults: &[(&str, &str)]) -> (Arc<SessionBinding>, TestServer) {
        binding(defaults).await
    }

    fn deployed_endpoints(
        uri: &str,
        uri_private: bool,
        prefix_private: bool,
        headers: Option<IcebergRestDeploymentHeaders<'_>>,
        allowed_origins: IcebergRestCredentialOrigins,
    ) -> RestEndpoints {
        let prepared = prepare_role_rest_deployment_configuration(IcebergRestDeploymentInput {
            role: ClusterRole::Coordinator,
            uri: Some(IcebergDeploymentText {
                value: uri,
                sensitive: uri_private,
            }),
            prefix: Some(IcebergDeploymentText {
                value: "tenant-private",
                sensitive: prefix_private,
            }),
            warehouse: None,
            http_headers: headers,
            server_routing_headers: None,
            allowed_credential_origins: allowed_origins,
            session: None,
            session_timeout: None,
            vended_credentials_enabled: true,
            authentication: IcebergRestDeploymentAuthentication::None,
        })
        .unwrap();
        let properties: HashMap<_, _> = prepared.catalog.properties.into_iter().collect();
        let persistent = PersistentRestConfig::from_properties(&properties).unwrap();
        let owner = RestAuthOwner::for_deployment(
            &prepared.access,
            persistent,
            RestHttpClient::new().unwrap(),
            None,
        )
        .unwrap();
        RestEndpoints::new(
            Arc::new(properties),
            owner,
            crate::iceberg::Runtime::try_current().unwrap(),
            None,
            BTreeSet::new(),
            true,
        )
        .with_deployment_access(prepared.access)
    }

    #[tokio::test]
    async fn private_path_components_are_refused_only_when_a_route_carries_them() {
        let catalog = TestServer::start(Script::new().on(
            "GET",
            "/private-base/v1/config",
            Reply::config(&[], &[], None),
        ));
        let uri = format!("{}/private-base", catalog.url());
        let endpoint = format!("{}/public-credentials", catalog.url());
        for (uri_private, prefix_private, property) in [
            (true, false, "iceberg.rest-catalog.uri"),
            (false, true, "iceberg.rest-catalog.prefix"),
        ] {
            let endpoints =
                deployed_endpoints(&uri, uri_private, prefix_private, None, Default::default());
            let binding = endpoints.binding().await.unwrap();
            let admission = endpoints.route_admission();
            let error = route_for_lease(&binding, &admission, RouteTarget::LoadTable(&table()))
                .unwrap_err();
            assert!(error.message().contains(property));
            assert!(!error.message().contains("private-base"));
            assert!(!error.message().contains("tenant-private"));
            let allowed = route_for_lease(
                &binding,
                &admission,
                RouteTarget::CredentialsEndpoint(&endpoint),
            )
            .unwrap();
            assert_eq!(allowed.url(), endpoint);
        }
    }

    #[tokio::test]
    async fn private_headers_are_refused_when_the_endpoint_is_public() {
        let catalog =
            TestServer::start(Script::new().on("GET", "/v1/config", Reply::config(&[], &[], None)));
        let value = "x-tenant:tenant-private";
        let endpoints = deployed_endpoints(
            &catalog.url(),
            false,
            false,
            Some(IcebergRestDeploymentHeaders {
                value,
                private_ranges: std::slice::from_ref(&("x-tenant:".len()..value.len())),
            }),
            Default::default(),
        );
        let binding = endpoints.binding().await.unwrap();
        let endpoint = format!("{}/public-credentials", catalog.url());
        let error = route_for_lease(
            &binding,
            &endpoints.route_admission(),
            RouteTarget::CredentialsEndpoint(&endpoint),
        )
        .unwrap_err();
        assert!(error.message().contains("x-tenant"));
        assert!(!error.message().contains("tenant-private"));
    }

    #[tokio::test]
    async fn the_server_override_cannot_authorize_a_credential_destination() {
        let destination = TestServer::start(Script::new());
        let remote = destination.url();
        let catalog = TestServer::start(Script::new().on(
            "GET",
            "/v1/config",
            Reply::config(&[], &[("uri", remote.as_str())], None),
        ));
        let endpoint = format!("{remote}/credentials");
        let endpoints = deployed_endpoints(&catalog.url(), false, false, None, Default::default());
        let binding = endpoints.binding().await.unwrap();
        let admission = endpoints.route_admission();
        for target in [
            RouteTarget::CredentialsEndpoint(&endpoint),
            RouteTarget::LoadTable(&table()),
        ] {
            let error = route_for_lease(&binding, &admission, target).unwrap_err();
            assert!(
                error
                    .message()
                    .contains("iceberg.rest.allowed-credential-origins")
            );
        }
        assert!(endpoints.load_table(&table(), true).await.is_err());
        assert!(endpoints.load_credentials(&endpoint).await.is_err());
        assert!(endpoints.load_table_credentials(&table()).await.is_err());
        assert!(destination.requests().is_empty());

        let allowed = IcebergRestCredentialOrigins::parse(&remote).unwrap();
        let endpoints = deployed_endpoints(&catalog.url(), false, false, None, allowed);
        let binding = endpoints.binding().await.unwrap();
        let admission = endpoints.route_admission();
        let route = route_for_lease(
            &binding,
            &admission,
            RouteTarget::CredentialsEndpoint(&endpoint),
        )
        .unwrap();
        assert_eq!(route.url(), endpoint);
        let route =
            route_for_lease(&binding, &admission, RouteTarget::LoadTable(&table())).unwrap();
        assert!(route.url().starts_with(&remote));
    }
}
