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

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use novarocks_cluster_types::ClusterRole;
use novarocks_resource_api::NetworkServiceOrigin;
use reqwest::header::{HeaderName, HeaderValue};
use url::Url;

use super::declarations::{
    DEFAULT_SESSION_TIMEOUT, REST_SESSION, REST_SESSION_TIMEOUT, rest_session, session_timeout_ms,
};
use super::{
    DeploymentSensitivity, IcebergCatalogConfiguration, IcebergDeploymentText,
    IcebergOAuth2Identity, IcebergOAuth2IdentityError, IcebergRestCredentialOrigins,
    REST_HEADER_PROPERTY_PREFIX, REST_SERVER_ROUTING_HEADERS_PROPERTY, RestUriSource,
    normalize_rest_configuration, parse_server_routing_headers,
};
use crate::rest_protocol::binding::{is_authentication_header, is_protocol_header};

/// Trino's catalog session mode is independent of the authentication scheme.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergRestSession {
    None,
    User,
}

/// One role's resolved inputs, paired with their original route provenance.
pub struct IcebergRestDeploymentInput<'a> {
    pub role: ClusterRole,
    pub uri: Option<IcebergDeploymentText<'a>>,
    pub warehouse: Option<IcebergDeploymentText<'a>>,
    pub prefix: Option<IcebergDeploymentText<'a>>,
    pub http_headers: Option<IcebergRestDeploymentHeaders<'a>>,
    pub server_routing_headers: Option<&'a str>,
    pub allowed_credential_origins: IcebergRestCredentialOrigins,
    pub session: Option<&'a str>,
    pub session_timeout: Option<&'a str>,
    pub vended_credentials_enabled: bool,
    pub authentication: IcebergRestDeploymentAuthentication<'a>,
}

pub struct IcebergRestDeploymentHeaders<'a> {
    pub value: &'a str,
    /// UTF-8 byte ranges emitted by private references in the resolved text.
    /// Empty ranges retain the origin of an empty substitution.
    pub private_ranges: &'a [Range<usize>],
}

pub enum IcebergRestDeploymentAuthentication<'a> {
    None,
    OAuth2(IcebergOAuth2DeploymentInput<'a>),
}

#[derive(Default)]
pub struct IcebergOAuth2DeploymentInput<'a> {
    pub credential: Option<&'a str>,
    pub token: Option<&'a str>,
    pub server_uri: Option<IcebergDeploymentText<'a>>,
    pub scope: Option<&'a str>,
    pub token_refresh_enabled: Option<bool>,
    pub token_exchange_enabled: Option<bool>,
}

#[derive(Clone)]
struct TokenEndpoint {
    initial: Url,
    relative_path: Option<String>,
    private: bool,
}

impl TokenEndpoint {
    fn parse(
        uri: IcebergDeploymentText<'_>,
        catalog_uri: &IcebergDeploymentText<'_>,
    ) -> Result<Self, Error> {
        let value = uri.value;
        if value.is_empty()
            || value.starts_with('/')
            || value.contains('\\')
            || value.chars().any(|ch| ch.is_ascii_control() || ch == ' ')
        {
            return Err(Error::InvalidOAuthServerUri);
        }
        if value.starts_with("http://") || value.starts_with("https://") {
            return Ok(Self {
                initial: local_http_url(value).ok_or(Error::InvalidOAuthServerUri)?,
                relative_path: None,
                private: uri.sensitive,
            });
        }
        if value
            .split(['/', '?'])
            .next()
            .is_some_and(|part| part.contains(':'))
        {
            return Err(Error::InvalidOAuthServerUri);
        }
        Ok(Self {
            initial: relative_endpoint(catalog_uri.value, value)?,
            relative_path: Some(value.to_owned()),
            private: uri.sensitive || catalog_uri.sensitive,
        })
    }
}

#[derive(Clone)]
pub struct IcebergOAuth2Deployment {
    identity: IcebergOAuth2Identity,
    server_uri: Option<TokenEndpoint>,
    token_refresh_enabled: bool,
    token_exchange_enabled: bool,
}

impl IcebergOAuth2Deployment {
    pub const fn identity(&self) -> &IcebergOAuth2Identity {
        &self.identity
    }

    /// The explicitly configured endpoint resolved for initial discovery.
    pub fn server_uri(&self) -> Option<&Url> {
        self.server_uri.as_ref().map(|uri| &uri.initial)
    }

    /// Resolve against the catalog URI authorized for this phase. A catalog
    /// URI may change during discovery, but an absolute token endpoint may not.
    pub fn server_uri_for(
        &self,
        catalog_uri: &str,
    ) -> Result<Url, IcebergRestDeploymentPreflightError> {
        match &self.server_uri {
            Some(endpoint) => match &endpoint.relative_path {
                Some(path) => relative_endpoint(catalog_uri, path),
                None => Ok(endpoint.initial.clone()),
            },
            None => relative_endpoint(catalog_uri, "v1/oauth/tokens"),
        }
    }

    pub fn server_uri_is_private(&self) -> bool {
        self.server_uri.as_ref().is_some_and(|uri| uri.private)
    }

    pub const fn token_refresh_enabled(&self) -> bool {
        self.token_refresh_enabled
    }

    pub const fn token_exchange_enabled(&self) -> bool {
        self.token_exchange_enabled
    }
}

impl fmt::Debug for IcebergOAuth2Deployment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IcebergOAuth2Deployment")
            .field("server_uri_configured", &self.server_uri.is_some())
            .field("server_uri_private", &self.server_uri_is_private())
            .field("token_refresh_enabled", &self.token_refresh_enabled)
            .field("token_exchange_enabled", &self.token_exchange_enabled)
            .finish_non_exhaustive()
    }
}

/// Credentials, authorization policy, and source evidence of one role.
/// Persisted catalog properties and distributed routes do not own this type.
#[derive(Clone)]
pub struct IcebergRestDeploymentAccess {
    role: ClusterRole,
    catalog_name: Option<Arc<str>>,
    session: IcebergRestSession,
    session_timeout_ms: u64,
    pub(crate) client: RestClientSettings,
    deployed_origin: Option<NetworkServiceOrigin>,
    uri_private: bool,
    prefix_private: bool,
    private_headers: BTreeSet<String>,
    allowed_credential_origins: IcebergRestCredentialOrigins,
    vended_credentials_enabled: bool,
    oauth2: Option<IcebergOAuth2Deployment>,
    pub(crate) signing: Option<std::sync::Arc<super::RestSigning>>,
    pub(crate) max_retries: u32,
    pub(crate) server_location: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RestClientSettings {
    pub nested: bool,
    pub insensitive: bool,
    pub ttl: std::time::Duration,
    pub mappings: usize,
    pub cache_lists: bool,
    pub list_weight: usize,
    pub connection: Option<std::time::Duration>,
    pub socket: Option<std::time::Duration>,
}
impl Default for RestClientSettings {
    fn default() -> Self {
        Self {
            nested: false,
            insensitive: false,
            ttl: std::time::Duration::from_secs(60),
            mappings: 10_000,
            cache_lists: true,
            list_weight: 10_000,
            connection: None,
            socket: None,
        }
    }
}
impl PreparedIcebergRestDeployment {
    pub fn configure_names_and_timeouts<'a>(
        &mut self,
        value: impl Fn(&'static str) -> Option<&'a str>,
    ) -> Result<(), (&'static str, &'static str)> {
        use super::declarations::*;
        use std::time::Duration;
        let flag = |key, default| {
            value(key).map_or(Ok(default), |v| {
                novarocks_config_value::parse_boolean(v)
                    .map_err(|_| (key, "requires true or false"))
            })
        };
        let count = |key, default| {
            value(key).map_or(Ok(default), |v| {
                v.parse::<i32>()
                    .ok()
                    .filter(|n| *n >= 1)
                    .ok_or((key, "requires a positive integer"))
            })
        };
        let duration = |key| {
            value(key)
                .map(|v| {
                    session_timeout_ms(v)
                        .map(Duration::from_millis)
                        .ok_or((key, "requires a non-negative duration"))
                })
                .transpose()
        };
        if self.access.vended_credentials_enabled && self.catalog.register_table_enabled {
            return Err((
                super::REGISTER_TABLE_ENABLED,
                "cannot be enabled with REST vended credentials",
            ));
        }
        let defaults = RestClientSettings::default();
        self.access.client = RestClientSettings {
            nested: flag(REST_NESTED, defaults.nested)?,
            insensitive: flag(REST_MATCH, defaults.insensitive)?,
            ttl: duration(REST_CACHE_TTL)?.unwrap_or(defaults.ttl),
            mappings: count(REST_CACHE_MAX, defaults.mappings as i32)? as usize,
            cache_lists: flag(REST_LIST_CACHE, defaults.cache_lists)?,
            list_weight: count(REST_LIST_MAX, defaults.list_weight as i32)? as usize,
            connection: duration(REST_CONNECT)?,
            socket: duration(REST_SOCKET)?,
        };
        Ok(())
    }
}

impl IcebergRestDeploymentAccess {
    pub(crate) fn with_catalog_name(mut self, name: &str) -> Self {
        self.catalog_name = Some(Arc::from(name));
        self
    }

    pub(crate) fn catalog_name(&self) -> Option<&str> {
        self.catalog_name.as_deref()
    }

    pub const fn session(&self) -> IcebergRestSession {
        self.session
    }

    pub const fn session_timeout_ms(&self) -> u64 {
        self.session_timeout_ms
    }

    pub const fn role(&self) -> ClusterRole {
        self.role
    }

    pub fn deployed_origin(&self) -> Option<&NetworkServiceOrigin> {
        self.deployed_origin.as_ref()
    }

    pub fn allows_credential_request(&self, url: &Url) -> bool {
        self.deployed_origin
            .as_ref()
            .is_some_and(|origin| self.allowed_credential_origins.permits(origin, url))
    }

    pub const fn vended_credentials_enabled(&self) -> bool {
        self.vended_credentials_enabled
    }

    pub fn oauth2(&self) -> Option<&IcebergOAuth2Deployment> {
        self.oauth2.as_ref()
    }

    pub const fn uri_is_private(&self) -> bool {
        self.uri_private
    }

    pub const fn prefix_is_private(&self) -> bool {
        self.prefix_private
    }

    pub fn header_is_private(&self, name: &HeaderName) -> bool {
        self.private_headers.contains(name.as_str())
    }
}

impl fmt::Debug for IcebergRestDeploymentAccess {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IcebergRestDeploymentAccess")
            .field(
                "deployed_origin_configured",
                &self.deployed_origin.is_some(),
            )
            .field("uri_private", &self.uri_private)
            .field("prefix_private", &self.prefix_private)
            .field("private_header_count", &self.private_headers.len())
            .field(
                "vended_credentials_enabled",
                &self.vended_credentials_enabled,
            )
            .field("oauth2", &self.oauth2)
            .finish_non_exhaustive()
    }
}

/// Preserve the local normalized catalog together with its access policy.
#[derive(Clone, Debug)]
pub struct PreparedIcebergRestDeployment {
    pub catalog: IcebergCatalogConfiguration,
    pub access: IcebergRestDeploymentAccess,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IcebergRestDeploymentPreflightError {
    MissingUri,
    InvalidUri,
    InvalidHeaders,
    PrivateHeaderName,
    InvalidServerRoutingHeaders,
    MissingOAuthIdentity,
    InvalidOAuthCredential,
    InvalidOAuthToken,
    OAuthTokenWithScope,
    InvalidOAuthServerUri,
    InvalidSession,
    InvalidSessionTimeout,
    InvalidConfiguration,
}

impl IcebergRestDeploymentPreflightError {
    pub const fn property_key(self) -> &'static str {
        match self {
            Self::MissingUri | Self::InvalidUri | Self::InvalidConfiguration => {
                "iceberg.rest-catalog.uri"
            }
            Self::InvalidHeaders | Self::PrivateHeaderName => "iceberg.rest-catalog.http-headers",
            Self::InvalidServerRoutingHeaders => REST_SERVER_ROUTING_HEADERS_PROPERTY,
            Self::MissingOAuthIdentity | Self::InvalidOAuthCredential => {
                "iceberg.rest-catalog.oauth2.credential"
            }
            Self::InvalidOAuthToken => "iceberg.rest-catalog.oauth2.token",
            Self::OAuthTokenWithScope => "iceberg.rest-catalog.oauth2.scope",
            Self::InvalidOAuthServerUri => "iceberg.rest-catalog.oauth2.server-uri",
            Self::InvalidSession => REST_SESSION,
            Self::InvalidSessionTimeout => REST_SESSION_TIMEOUT,
        }
    }
}

impl fmt::Display for IcebergRestDeploymentPreflightError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingUri => "Iceberg REST catalog requires an endpoint for this role",
            Self::InvalidUri => "Iceberg REST catalog requires an HTTP or HTTPS base endpoint",
            Self::InvalidHeaders => {
                "Iceberg REST catalog requires distinct Name:value request headers"
            }
            Self::PrivateHeaderName => "Iceberg REST request header names must be public literals",
            Self::InvalidServerRoutingHeaders => "Invalid Iceberg REST server routing header list",
            Self::MissingOAuthIdentity => "Iceberg OAuth2 requires a credential or a token",
            Self::InvalidOAuthCredential => "Iceberg OAuth2 credential requires a nonempty secret",
            Self::InvalidOAuthToken => "Iceberg OAuth2 requires a nonempty bearer token",
            Self::OAuthTokenWithScope => "Iceberg OAuth2 scope cannot be configured with a token",
            Self::InvalidOAuthServerUri => {
                "Iceberg OAuth2 requires an HTTP(S) URI or a relative token endpoint path"
            }
            Self::InvalidSession => "Iceberg REST session supports NONE or USER",
            Self::InvalidSessionTimeout => {
                "Iceberg REST session timeout requires a nonnegative duration"
            }
            Self::InvalidConfiguration => "Invalid Iceberg REST catalog configuration",
        })
    }
}

impl std::error::Error for IcebergRestDeploymentPreflightError {}

type Error = IcebergRestDeploymentPreflightError;

/// Construct the local definition before starting a REST session or acquiring
/// credentials. Only roles that can contact REST consume its URI and OAuth
/// inputs. The FE alone supplies the initial warehouse, prefix, and headers.
pub fn prepare_role_rest_deployment_configuration(
    input: IcebergRestDeploymentInput<'_>,
) -> Result<PreparedIcebergRestDeployment, IcebergRestDeploymentPreflightError> {
    let session =
        rest_session(input.session.unwrap_or("NONE")).map_err(|_| Error::InvalidSession)?;
    let session_timeout_ms =
        session_timeout_ms(input.session_timeout.unwrap_or(DEFAULT_SESSION_TIMEOUT))
            .ok_or(Error::InvalidSessionTimeout)?;
    let coordinator = input.role == ClusterRole::Coordinator;
    let (uri, deployed_origin, oauth2) = if coordinator || input.vended_credentials_enabled {
        let uri = input.uri.ok_or(Error::MissingUri)?;
        let endpoint = local_http_url(uri.value)
            .filter(|endpoint| endpoint.query().is_none())
            .ok_or(Error::InvalidUri)?;
        let origin =
            NetworkServiceOrigin::from_selected_url(&endpoint).map_err(|_| Error::InvalidUri)?;
        let oauth2 = match input.authentication {
            IcebergRestDeploymentAuthentication::None => None,
            IcebergRestDeploymentAuthentication::OAuth2(oauth2) => {
                Some(prepare_oauth2(oauth2, &uri)?)
            }
        };
        (Some(uri), Some(origin), oauth2)
    } else {
        (None, None, None)
    };
    let mut properties = HashMap::new();
    let mut private_headers = BTreeSet::new();
    let mut warehouse_private = false;
    let mut prefix_private = false;
    if coordinator {
        if let Some(warehouse) = input.warehouse {
            warehouse_private = warehouse.sensitive;
            properties.insert("warehouse".to_owned(), warehouse.value.to_owned());
        }
        if let Some(prefix) = input.prefix {
            prefix_private = prefix.sensitive;
            properties.insert("prefix".to_owned(), prefix.value.to_owned());
        }
        if let Some(headers) = input.http_headers {
            for (name, header) in parse_headers(headers)? {
                properties.insert(
                    format!("{REST_HEADER_PROPERTY_PREFIX}{name}"),
                    header.value.to_owned(),
                );
                if header.private {
                    private_headers.insert(name);
                }
            }
        }
        if let Some(names) = input.server_routing_headers {
            parse_server_routing_headers(names).map_err(|_| Error::InvalidServerRoutingHeaders)?;
            properties.insert(
                REST_SERVER_ROUTING_HEADERS_PROPERTY.to_owned(),
                names.to_owned(),
            );
        }
    }
    let uri_private = uri.as_ref().is_some_and(|uri| uri.sensitive);
    let mut catalog = normalize_rest_configuration(
        properties,
        None,
        None,
        RestUriSource::RoleLocal(uri.map(|uri| uri.value.to_owned())),
    )
    .map_err(|_| Error::InvalidConfiguration)?;
    catalog.deployment_sensitivity = DeploymentSensitivity {
        uri: uri_private,
        warehouse: warehouse_private,
    };
    Ok(PreparedIcebergRestDeployment {
        catalog,
        access: IcebergRestDeploymentAccess {
            role: input.role,
            catalog_name: None,
            session,
            session_timeout_ms,
            client: RestClientSettings::default(),
            deployed_origin,
            uri_private,
            prefix_private,
            private_headers,
            allowed_credential_origins: input.allowed_credential_origins,
            vended_credentials_enabled: input.vended_credentials_enabled,
            oauth2,
            signing: None,
            max_retries: 5,
            server_location: false,
        },
    })
}

fn prepare_oauth2(
    input: IcebergOAuth2DeploymentInput<'_>,
    catalog_uri: &IcebergDeploymentText<'_>,
) -> Result<IcebergOAuth2Deployment, Error> {
    let identity = IcebergOAuth2Identity::try_new(input.credential, input.token, input.scope)
        .map_err(|error| match error {
            IcebergOAuth2IdentityError::MissingCredentialOrToken => Error::MissingOAuthIdentity,
            IcebergOAuth2IdentityError::TokenWithScope => Error::OAuthTokenWithScope,
        })?;
    if identity.credential().is_some_and(|credential| {
        credential.client_secret().expose_secret().is_empty()
            || credential
                .client_id()
                .is_some_and(|id| id.expose_secret().is_empty())
    }) {
        return Err(Error::InvalidOAuthCredential);
    }
    if input
        .token
        .is_some_and(|token| token.trim().is_empty() || HeaderValue::from_str(token).is_err())
    {
        return Err(Error::InvalidOAuthToken);
    }
    let server_uri = input
        .server_uri
        .map(|uri| TokenEndpoint::parse(uri, catalog_uri))
        .transpose()?;
    Ok(IcebergOAuth2Deployment {
        identity,
        server_uri,
        token_refresh_enabled: input.token_refresh_enabled.unwrap_or(true),
        token_exchange_enabled: input.token_exchange_enabled.unwrap_or(true),
    })
}

// Iceberg HTTPRequest appends the relative path to the full catalog URI.
// URL resolution would replace the final path segment on a slashless base.
fn relative_endpoint(catalog_uri: &str, path: &str) -> Result<Url, Error> {
    let base = catalog_uri.trim_end_matches('/');
    let path = path.trim_end_matches('/');
    local_http_url(&format!("{base}/{path}")).ok_or(Error::InvalidOAuthServerUri)
}

fn local_http_url(value: &str) -> Option<Url> {
    let url = Url::parse(value).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.host().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none())
    .then_some(url)
}

struct DeploymentHeader<'a> {
    value: &'a str,
    private: bool,
}

fn parse_headers(
    input: IcebergRestDeploymentHeaders<'_>,
) -> Result<BTreeMap<String, DeploymentHeader<'_>>, Error> {
    let text = input.value;
    if input.private_ranges.iter().any(|range| {
        range.start > range.end
            || !text.is_char_boundary(range.start)
            || !text.is_char_boundary(range.end)
    }) || input
        .private_ranges
        .windows(2)
        .any(|pair| pair[0].end > pair[1].start)
    {
        return Err(Error::InvalidHeaders);
    }
    let mut headers = BTreeMap::new();
    let mut start = 0;
    for entry in text.split(',') {
        let end = start + entry.len();
        let trimmed = entry.trim();
        if !trimmed.is_empty() {
            let (name, value) = trimmed.split_once(':').ok_or(Error::InvalidHeaders)?;
            let name_start = end - entry.trim_start().len();
            let colon = name_start + name.len();
            if has_private_source(input.private_ranges, name_start..colon) {
                return Err(Error::PrivateHeaderName);
            }
            let private = has_private_source(input.private_ranges, colon + 1..end);
            let name =
                HeaderName::from_bytes(name.as_bytes()).map_err(|_| Error::InvalidHeaders)?;
            if is_authentication_header(name.as_str()) || is_protocol_header(name.as_str()) {
                return Err(Error::InvalidHeaders);
            }
            HeaderValue::from_str(value).map_err(|_| Error::InvalidHeaders)?;
            if headers
                .insert(
                    name.as_str().to_owned(),
                    DeploymentHeader { value, private },
                )
                .is_some()
            {
                return Err(Error::InvalidHeaders);
            }
        }
        start = end.saturating_add(1);
    }
    Ok(headers)
}

fn has_private_source(ranges: &[Range<usize>], span: Range<usize>) -> bool {
    let first = ranges.partition_point(|private| private.end < span.start);
    ranges[first..]
        .iter()
        .take_while(|private| private.start <= span.end)
        .any(|private| {
            if private.is_empty() {
                span.start <= private.start && private.start <= span.end
            } else {
                private.start < span.end && span.start < private.end
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &str) -> Option<IcebergDeploymentText<'_>> {
        Some(IcebergDeploymentText {
            value,
            sensitive: false,
        })
    }

    fn private(value: &str) -> Option<IcebergDeploymentText<'_>> {
        Some(IcebergDeploymentText {
            value,
            sensitive: true,
        })
    }

    fn input(role: ClusterRole) -> IcebergRestDeploymentInput<'static> {
        IcebergRestDeploymentInput {
            role,
            uri: text("https://lake.example/service"),
            warehouse: None,
            prefix: None,
            http_headers: None,
            server_routing_headers: None,
            allowed_credential_origins: IcebergRestCredentialOrigins::default(),
            session: None,
            session_timeout: None,
            vended_credentials_enabled: false,
            authentication: IcebergRestDeploymentAuthentication::None,
        }
    }

    #[tokio::test]
    async fn rest_signing_uses_catalog_inputs_without_projecting_private_material() {
        use crate::catalog_config::declarations::{
            REST_MAX_RETRIES, REST_SERVER_LOCATION, RestSecurity,
        };
        let mut deployment =
            prepare_role_rest_deployment_configuration(input(ClusterRole::Coordinator)).unwrap();
        let access = &mut deployment.access;
        assert!(
            access
                .configure_client(RestSecurity::SigV4, |_| None)
                .is_err()
        );
        access
            .configure_client(RestSecurity::SigV4, |key| match key {
                "s3.region" => Some("us-east-1"),
                "s3.aws-access-key" => Some("rest-catalog-id"),
                "s3.aws-secret-key" => Some("rest-secret-canary"),
                _ => None,
            })
            .unwrap();
        let signing = access.signing.as_ref().unwrap();
        assert_eq!(signing.name, "execute-api");
        assert_eq!(signing.region, "us-east-1");
        let credentials = signing.identity().await.credentials().await.unwrap();
        assert_eq!(credentials.access_key_id(), "rest-catalog-id");
        assert_eq!(access.max_retries, 5);
        assert!(!access.server_location);
        let rendered = format!("{deployment:?}");
        assert!(!rendered.contains("rest-secret-canary"));
        assert!(!rendered.contains("rest-catalog-id"));
        let mut access =
            prepare_role_rest_deployment_configuration(input(ClusterRole::Coordinator))
                .unwrap()
                .access;
        for invalid in ["0", "-1", "2147483648", "1.5"] {
            assert!(
                access
                    .configure_client(RestSecurity::None, |key| (key == REST_MAX_RETRIES)
                        .then_some(invalid))
                    .is_err()
            );
        }
        access
            .configure_client(RestSecurity::None, |key| match key {
                REST_MAX_RETRIES => Some("1"),
                REST_SERVER_LOCATION => Some("true"),
                _ => None,
            })
            .unwrap();
        assert!(access.signing.is_none());
        assert_eq!(access.max_retries, 1);
        assert!(access.server_location);
    }

    #[test]
    fn rest_client_applies_the_declared_limits_and_rejects_invalid_values() {
        use crate::catalog_config::declarations::*;
        let mut prepared =
            prepare_role_rest_deployment_configuration(input(ClusterRole::Coordinator)).unwrap();
        prepared
            .configure_names_and_timeouts(|key| match key {
                REST_NESTED | REST_MATCH => Some("true"),
                REST_CACHE_TTL | REST_SOCKET => Some("0ms"),
                REST_LIST_CACHE => Some("false"),
                REST_CONNECT => Some("1500ms"),
                _ => None,
            })
            .unwrap();
        let client = prepared.access.client;
        assert!(client.insensitive && client.nested && !client.cache_lists);
        assert!(client.ttl.is_zero());
        assert_eq!(client.socket, Some(std::time::Duration::ZERO));
        assert_eq!(
            client.connection,
            Some(std::time::Duration::from_millis(1500))
        );
        for key in [REST_CACHE_MAX, REST_LIST_MAX] {
            assert_eq!(
                prepared
                    .configure_names_and_timeouts(|k| (k == key).then_some("0"))
                    .unwrap_err()
                    .0,
                key
            );
        }
    }

    #[test]
    fn only_the_role_that_uses_rest_requires_its_endpoint() {
        for (role, vending) in [
            (ClusterRole::Coordinator, false),
            (ClusterRole::Worker, true),
        ] {
            let mut settings = input(role);
            settings.vended_credentials_enabled = vending;
            settings.uri = None;
            assert_eq!(
                prepare_role_rest_deployment_configuration(settings).unwrap_err(),
                Error::MissingUri
            );
        }
        let mut settings = input(ClusterRole::Worker);
        settings.uri = None;
        settings.warehouse = private("unused-warehouse");
        settings.prefix = private("unused-prefix");
        settings.http_headers = Some(IcebergRestDeploymentHeaders {
            value: "unused-invalid-header",
            private_ranges: &[],
        });
        settings.authentication = IcebergRestDeploymentAuthentication::OAuth2(Default::default());
        let result = prepare_role_rest_deployment_configuration(settings).unwrap();
        assert!(result.catalog.rest_uri.is_none());
        assert!(result.catalog.warehouse_uri.is_empty());
        assert!(
            result
                .catalog
                .rest_persistent_definition()
                .unwrap()
                .headers()
                .is_empty()
        );
        assert!(result.access.deployed_origin().is_none());
        assert!(result.access.oauth2().is_none());
        assert!(!result.access.prefix_is_private());
    }

    #[test]
    fn coordinator_retains_optional_settings_and_each_header_source() {
        let mut settings = input(ClusterRole::Coordinator);
        settings.uri = private("https://private-lake.example/v1");
        settings.prefix = private("private-prefix");
        let headers = "X-Public: literal:with:colon, X-Private:redact-value, X-Blank:";
        let private_value = headers.find("redact-value").unwrap();
        let ranges = [
            private_value..private_value + "redact-value".len(),
            headers.len()..headers.len(),
        ];
        settings.http_headers = Some(IcebergRestDeploymentHeaders {
            value: headers,
            private_ranges: &ranges,
        });
        settings.server_routing_headers = Some("x-from-server");
        let prepared = prepare_role_rest_deployment_configuration(settings).unwrap();
        assert!(prepared.catalog.warehouse_uri.is_empty());
        assert!(prepared.access.uri_is_private());
        assert!(prepared.access.prefix_is_private());
        for (name, expected) in [("x-public", false), ("x-private", true), ("x-blank", true)] {
            assert_eq!(
                prepared
                    .access
                    .header_is_private(&HeaderName::from_static(name)),
                expected
            );
        }
        let definition = prepared.catalog.rest_persistent_definition().unwrap();
        assert_eq!(
            definition.headers(),
            &[
                ("x-blank".into(), "".into()),
                ("x-private".into(), "redact-value".into()),
                ("x-public".into(), " literal:with:colon".into()),
            ]
        );
        assert!(
            definition
                .server_routing_headers()
                .contains("x-from-server")
        );
        assert!(
            prepared
                .catalog
                .properties
                .iter()
                .any(|(key, value)| key == "prefix" && value == "private-prefix")
        );
        let diagnostic = format!("{prepared:?}");
        for marker in ["private-lake", "private-prefix", "redact-value"] {
            assert!(!diagnostic.contains(marker));
        }
    }

    #[test]
    fn header_admission_rejects_private_names_duplicates_and_protocol_authorship() {
        for (header, ranges, expected) in [
            (
                "X-Private-name:ordinary",
                Some(2..10),
                Error::PrivateHeaderName,
            ),
            (
                "X-Private-name:ordinary",
                Some(3..3),
                Error::PrivateHeaderName,
            ),
            ("X-Valid:ordinary", Some(100..100), Error::InvalidHeaders),
            ("X-One:a, x-one:b", None, Error::InvalidHeaders),
            ("X-One", None, Error::InvalidHeaders),
            ("Authorization:bearer", None, Error::InvalidHeaders),
            ("Accept:application/json", None, Error::InvalidHeaders),
        ] {
            let mut settings = input(ClusterRole::Coordinator);
            settings.http_headers = Some(IcebergRestDeploymentHeaders {
                value: header,
                private_ranges: ranges.as_slice(),
            });
            let error = prepare_role_rest_deployment_configuration(settings).unwrap_err();
            assert_eq!(error, expected);
            assert_eq!(error.property_key(), "iceberg.rest-catalog.http-headers");
            assert!(!error.to_string().contains(header));
        }
    }

    #[test]
    fn credential_recipients_come_only_from_this_roles_deployment() {
        let mut settings = input(ClusterRole::Worker);
        settings.vended_credentials_enabled = true;
        settings.uri = private("https://BE-local.example:443/runtime");
        settings.allowed_credential_origins =
            IcebergRestCredentialOrigins::parse("https://credentials.example:10443").unwrap();
        let prepared = prepare_role_rest_deployment_configuration(settings).unwrap();
        assert_eq!(
            prepared.access.deployed_origin().unwrap().as_str(),
            "https://be-local.example"
        );
        assert!(prepared.access.vended_credentials_enabled());
        for (url, expected) in [
            ("https://be-local.example/table", true),
            ("https://credentials.example:10443/refresh", true),
            ("https://credentials.example/refresh", false),
            ("https://fe-local.example/table", false),
            ("http://be-local.example/table", false),
        ] {
            assert_eq!(
                prepared
                    .access
                    .allows_credential_request(&Url::parse(url).unwrap()),
                expected
            );
        }
    }

    #[test]
    fn oauth_keeps_a_credential_and_bearer_with_independent_renewal_switches() {
        let mut settings = input(ClusterRole::Coordinator);
        settings.authentication =
            IcebergRestDeploymentAuthentication::OAuth2(IcebergOAuth2DeploymentInput {
                credential: Some("private-secret"),
                token: Some("private-bearer"),
                server_uri: private("https://token-private.example/local"),
                token_exchange_enabled: Some(false),
                ..Default::default()
            });
        let prepared = prepare_role_rest_deployment_configuration(settings).unwrap();
        let oauth2 = prepared.access.oauth2().unwrap();
        assert!(oauth2.token_refresh_enabled());
        assert!(!oauth2.token_exchange_enabled());
        let credential = oauth2.identity().credential().unwrap();
        assert!(credential.client_id().is_none());
        assert_eq!(credential.client_secret().expose_secret(), "private-secret");
        assert_eq!(
            oauth2.identity().token().unwrap().expose_secret(),
            "private-bearer"
        );
        assert!(oauth2.server_uri_is_private());
        assert_eq!(
            oauth2.server_uri().unwrap().as_str(),
            "https://token-private.example/local"
        );
        let diagnostic = format!("{prepared:?}");
        for marker in ["private-secret", "private-bearer", "token-private"] {
            assert!(!diagnostic.contains(marker));
            assert!(
                !prepared
                    .catalog
                    .properties
                    .iter()
                    .any(|(_, value)| value.contains(marker))
            );
        }
        let mut settings = input(ClusterRole::Coordinator);
        settings.authentication =
            IcebergRestDeploymentAuthentication::OAuth2(IcebergOAuth2DeploymentInput {
                credential: Some("client:secret"),
                scope: Some("scoped"),
                token_refresh_enabled: Some(false),
                ..Default::default()
            });
        let result = prepare_role_rest_deployment_configuration(settings).unwrap();
        let oauth2 = result.access.oauth2().unwrap();
        assert!(!oauth2.token_refresh_enabled());
        assert!(oauth2.token_exchange_enabled());
        assert_eq!(
            oauth2
                .identity()
                .credential()
                .unwrap()
                .client_id()
                .unwrap()
                .expose_secret(),
            "client"
        );
    }

    #[test]
    fn malformed_oauth_settings_get_property_diagnostics_without_values() {
        for (oauth, expected, key) in [
            (
                IcebergOAuth2DeploymentInput::default(),
                Error::MissingOAuthIdentity,
                "credential",
            ),
            (
                IcebergOAuth2DeploymentInput {
                    credential: Some("named-client:"),
                    ..Default::default()
                },
                Error::InvalidOAuthCredential,
                "credential",
            ),
            (
                IcebergOAuth2DeploymentInput {
                    token: Some("malformed\nbearer"),
                    ..Default::default()
                },
                Error::InvalidOAuthToken,
                "token",
            ),
            (
                IcebergOAuth2DeploymentInput {
                    token: Some("bearer"),
                    scope: Some("private-scope"),
                    ..Default::default()
                },
                Error::OAuthTokenWithScope,
                "scope",
            ),
            (
                IcebergOAuth2DeploymentInput {
                    token: Some("bearer"),
                    server_uri: private("https://name:private-password@issuer.example/token"),
                    ..Default::default()
                },
                Error::InvalidOAuthServerUri,
                "server-uri",
            ),
        ] {
            let mut settings = input(ClusterRole::Coordinator);
            settings.authentication = IcebergRestDeploymentAuthentication::OAuth2(oauth);
            let error = prepare_role_rest_deployment_configuration(settings).unwrap_err();
            assert_eq!(error, expected);
            assert_eq!(
                error.property_key(),
                format!("iceberg.rest-catalog.oauth2.{key}")
            );
            assert!(!error.to_string().contains("private"));
        }
    }
}
