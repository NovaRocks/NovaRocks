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

//! Connector-private physical table state captured by a catalog load.

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, RwLock};

use novarocks_catalog_types::naming::normalize_identifier;
use novarocks_connector_api::connector::{
    ConnectorVendedS3CredentialLeaseRefresher, VendedS3CredentialLeaseEntry,
    VendedS3CredentialLeaseRefresh, VendedS3CredentialRefreshCallPolicy,
    VendedS3CredentialRefreshSend,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, StorageCredentialScope};
use novarocks_fs::{ObjectStoreSecretMaterial, SecretValue};

const S3_ACCESS_KEY_ID: &str = "s3.access-key-id";
const S3_SECRET_ACCESS_KEY: &str = "s3.secret-access-key";
const S3_SESSION_TOKEN: &str = "s3.session-token";
const S3_SESSION_TOKEN_EXPIRES_AT_MS: &str = "s3.session-token-expires-at-ms";
const CLIENT_REFRESH_CREDENTIALS_ENABLED: &str = "client.refresh-credentials-enabled";
const CLIENT_REFRESH_CREDENTIALS_ENDPOINT: &str = "client.refresh-credentials-endpoint";

/// Response-local access delegation from one REST load/create result.
///
/// The vended arm is deliberately move-only.  It is neither a table attribute
/// nor a cache entry: a later query-attempt owner must consume it before any
/// table/FileIO/plan/handle can outlive this response.
pub(crate) enum IcebergAccessDelegation {
    Static,
    Vended(IcebergVendedCredentialLeaseSeed),
}

impl IcebergAccessDelegation {
    pub(crate) fn static_binding() -> Self {
        Self::Static
    }

    pub(crate) fn into_vended_lease_seed(self) -> Option<IcebergVendedCredentialLeaseSeed> {
        match self {
            Self::Static => None,
            Self::Vended(seed) => Some(seed),
        }
    }
}

/// A table materialized by the catalog plus response-local access facts.
///
/// This owns the delegation until a query-attempt lease source takes it.  It
/// intentionally has no `Clone`, and its table accessor never embeds the
/// delegation in Iceberg's `Table`/`FileIO` values.
pub(crate) struct IcebergLoadedTable {
    pub(crate) glue: Option<Arc<crate::catalog::glue::GlueBaseline>>,
    materialization: IcebergLoadedTableMaterialization,
    access_delegation: IcebergAccessDelegation,
}

/// The one place a catalog-load response can defer FileIO construction.
///
/// Static catalogs already own a fully materialized table.  A REST-vended
/// response intentionally does not: its companion lease must enter the
/// query-attempt collector before a request-scoped storage resolver can build
/// FileIO.  This enum is connector-private and move-only so neither branch can
/// leak into a physical-table cache.
pub(crate) enum IcebergLoadedTableMaterialization {
    Materialized(crate::iceberg::table::Table),
    DeferredRest(Box<crate::rest_protocol::deferred::FrozenLoadTable>),
}

impl IcebergLoadedTable {
    pub(crate) fn new(
        table: crate::iceberg::table::Table,
        access_delegation: IcebergAccessDelegation,
    ) -> Self {
        Self {
            materialization: IcebergLoadedTableMaterialization::Materialized(table),
            access_delegation,
            glue: None,
        }
    }

    pub(crate) fn deferred_rest(
        materialization: crate::rest_protocol::deferred::FrozenLoadTable,
        access_delegation: IcebergAccessDelegation,
    ) -> Self {
        Self {
            materialization: IcebergLoadedTableMaterialization::DeferredRest(Box::new(
                materialization,
            )),
            access_delegation,
            glue: None,
        }
    }

    /// Catalog control may inspect immutable identity without collecting any
    /// storage delegation or constructing request-scoped FileIO.
    pub(crate) fn metadata(&self) -> &crate::iceberg::spec::TableMetadata {
        self.materialization.metadata()
    }
    pub(crate) fn metadata_location(&self) -> Option<&str> {
        match &self.materialization {
            IcebergLoadedTableMaterialization::Materialized(table) => table.metadata_location(),
            IcebergLoadedTableMaterialization::DeferredRest(table) => table.metadata_location(),
        }
    }

    pub(crate) fn into_parts(self) -> (IcebergLoadedTableMaterialization, IcebergAccessDelegation) {
        (self.materialization, self.access_delegation)
    }
}

impl Debug for IcebergLoadedTable {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        // Test helpers require `Result<IcebergLoadedTable, _>: Debug`; keep
        // the confidential companion opaque even on that diagnostic path.
        formatter
            .debug_struct("IcebergLoadedTable")
            .field(
                "materialization",
                &match &self.materialization {
                    IcebergLoadedTableMaterialization::Materialized(_) => "materialized",
                    IcebergLoadedTableMaterialization::DeferredRest(_) => "deferred-rest",
                },
            )
            .field("access_delegation", &"<confidential>")
            .finish()
    }
}

impl IcebergLoadedTableMaterialization {
    pub(crate) fn metadata(&self) -> &crate::iceberg::spec::TableMetadata {
        match self {
            Self::Materialized(table) => table.metadata(),
            Self::DeferredRest(table) => table.metadata(),
        }
    }

    pub(crate) fn identifier(&self) -> &crate::iceberg::TableIdent {
        match self {
            Self::Materialized(table) => table.identifier(),
            Self::DeferredRest(table) => table.identifier(),
        }
    }

    /// Bind a table's immutable response metadata to the exact request-local
    /// resolver after its vended lease has entered the attempt collector.
    pub(crate) fn materialize_for_request(
        self,
        binding: crate::access_binding::IcebergReadBinding,
    ) -> Result<crate::iceberg::table::Table, ConnectorError> {
        match self {
            Self::Materialized(table) => Ok(table),
            Self::DeferredRest(frozen) => frozen
                .materialize(crate::fs_io::metadata_file_io("", binding))
                .map_err(|error| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        format!("materialize request-scoped REST Iceberg table: {error}"),
                    )
                }),
        }
    }

    /// Materialize a static catalog response. A deferred REST response must
    /// never take this path: it has no catalog-global FileIO fallback.
    pub(crate) fn into_static_table(self) -> Result<crate::iceberg::table::Table, ConnectorError> {
        match self {
            Self::Materialized(table) => Ok(table),
            Self::DeferredRest(_) => Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "REST-vended Iceberg table requires a query-attempt storage resolver",
            )),
        }
    }
}

/// Connector-private, redacted source for one vended S3 query lease.
///
/// Secret values can be consumed only by the in-process lifecycle/FS owner.
/// No raw REST map, `Clone`, `Serialize`, or `Debug` implementation is
/// available here.
pub(crate) struct IcebergVendedCredentialLeaseSeed {
    pub(crate) credentials: Vec<IcebergVendedS3Credential>,
}

use novarocks_connector_api::connector::{CredentialSetBinding, CredentialSource};
use novarocks_connector_types::CredentialSetId;

// Design: ADR-0471 (docs/adr/ADR-0471-bind-iceberg-storage-credentials-to-the-table-access.md)
/// The immutable part of an observation. Secrets remain in the local
/// refresher and never enter the frozen table or execution descriptor.
#[derive(Clone)]
pub(crate) struct IcebergVendedSet {
    pub(crate) id: CredentialSetId,
    pub(crate) routes: Vec<IcebergVendedS3RenewalCapability>,
}

#[derive(Clone)]
pub(crate) struct IcebergVendedS3RefreshScope {
    prefix: StorageCredentialScope,
    endpoint: Arc<str>,
}

#[derive(Clone)]
pub(crate) struct IcebergVendedS3LoadTableScope {
    prefix: StorageCredentialScope,
}

#[derive(Clone)]
pub(crate) enum IcebergVendedS3RenewalCapability {
    CredentialsEndpoint(IcebergVendedS3RefreshScope),
    LoadTableDelegation(IcebergVendedS3LoadTableScope),
}

impl IcebergVendedS3RenewalCapability {
    fn prefix(&self) -> &StorageCredentialScope {
        match self {
            Self::CredentialsEndpoint(scope) => &scope.prefix,
            Self::LoadTableDelegation(scope) => &scope.prefix,
        }
    }

    fn endpoint(&self) -> Option<&Arc<str>> {
        match self {
            Self::CredentialsEndpoint(scope) => Some(&scope.endpoint),
            Self::LoadTableDelegation(_) => None,
        }
    }
}

impl IcebergVendedS3Credential {
    pub(crate) fn route(&self) -> IcebergVendedS3RenewalCapability {
        match &self.refresh_endpoint {
            Some(endpoint) => {
                IcebergVendedS3RenewalCapability::CredentialsEndpoint(IcebergVendedS3RefreshScope {
                    prefix: self.prefix.clone(),
                    endpoint: endpoint.clone(),
                })
            }
            None => IcebergVendedS3RenewalCapability::LoadTableDelegation(
                IcebergVendedS3LoadTableScope {
                    prefix: self.prefix.clone(),
                },
            ),
        }
    }

    pub(crate) fn binding(&self, set_id: CredentialSetId, ordinal: u64) -> CredentialSetBinding {
        let source = match self
            .endpoint_auth
            .as_ref()
            .filter(|_| self.refresh_endpoint.is_some())
            .map(|auth| auth.source)
        {
            Some(EndpointAuthSource::Prefix) => CredentialSource::Prefix,
            Some(EndpointAuthSource::Table) => CredentialSource::Table,
            _ => CredentialSource::RoleLocal,
        };
        CredentialSetBinding {
            set_id,
            ordinal,
            refresh_enabled: self.refresh_enabled,
            source,
        }
    }

    pub(crate) fn into_entry(self) -> Result<VendedS3CredentialLeaseEntry, ConnectorError> {
        let ObjectStoreSecretMaterial {
            access_key_id,
            access_key_secret,
            session_token,
        } = self.material;
        VendedS3CredentialLeaseEntry::try_new(
            self.prefix,
            self.not_after_unix_ms,
            access_key_id,
            access_key_secret,
            session_token
                .ok_or_else(|| invalid("vended S3 credential is missing a session token"))?,
        )
    }
}

impl IcebergVendedCredentialLeaseSeed {
    pub(crate) fn freeze(&self, id: CredentialSetId) -> IcebergVendedSet {
        IcebergVendedSet {
            id,
            routes: self
                .credentials
                .iter()
                .map(IcebergVendedS3Credential::route)
                .collect(),
        }
    }

    /// Another attempt can receive different coverage. An omitted endpoint
    /// retains the original route for the same scope, or a common endpoint
    /// when the original observation had only one acquisition path.
    pub(crate) fn reacquire(&mut self, original: &IcebergVendedSet) -> Result<(), ConnectorError> {
        for item in &mut self.credentials {
            let prior = original
                .routes
                .iter()
                .find(|route| route.prefix() == &item.prefix)
                .or_else(|| {
                    original.routes.first().filter(|first| {
                        original
                            .routes
                            .iter()
                            .all(|route| route.endpoint() == first.endpoint())
                    })
                });
            if let Some(route) = prior {
                if item.refresh_endpoint.is_some()
                    && item.refresh_endpoint.as_ref() != route.endpoint()
                {
                    return Err(invalid(
                        "vended REST acquisition changed its renewal endpoint",
                    ));
                }
                item.refresh_endpoint = route.endpoint().cloned();
            }
        }
        Ok(())
    }

    pub(crate) fn refresh(
        self,
        prefix: &StorageCredentialScope,
        endpoint: Option<&str>,
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        let mut item = self
            .credentials
            .into_iter()
            .find(|item| {
                &item.prefix == prefix
                    || (endpoint.is_some()
                        && matches!(prefix, StorageCredentialScope::Root)
                        && item.prefix.prefix() == Some("s3://"))
            })
            .ok_or_else(|| invalid("vended REST credential refresh omitted the requested scope"))?;
        if item.refresh_endpoint.is_some() && item.refresh_endpoint.as_deref() != endpoint {
            return Err(invalid(
                "vended REST credential refresh changed acquisition path",
            ));
        }
        item.prefix = prefix.clone();
        VendedS3CredentialLeaseRefresh::try_new(vec![item.into_entry()?])
    }

    #[cfg(test)]
    fn load_table_refresh_scope(&self) -> IcebergVendedS3LoadTableScope {
        let IcebergVendedS3RenewalCapability::LoadTableDelegation(scope) =
            self.credentials[0].route()
        else {
            panic!("expected table delegation")
        };
        scope
    }

    #[cfg(test)]
    fn refresh_scope(&self) -> Option<IcebergVendedS3RefreshScope> {
        match self.credentials.first()?.route() {
            IcebergVendedS3RenewalCapability::CredentialsEndpoint(scope) => Some(scope),
            _ => None,
        }
    }

    pub(crate) fn select_for_location(
        &self,
        location: &str,
    ) -> Result<&IcebergVendedS3Credential, ConnectorError> {
        novarocks_connector_types::select_s3_scope(
            location,
            self.credentials
                .iter()
                .enumerate()
                .map(|(i, item)| (&item.prefix, i as u64, item)),
        )
        .ok_or_else(|| invalid("vended S3 credential has no matching prefix"))
    }
}

impl IcebergVendedS3RefreshScope {
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

pub(crate) struct IcebergRestVendedS3LeaseRefresher {
    auth: Option<EndpointAuth>,
    endpoints: Arc<crate::rest_protocol::endpoints::RestEndpoints>,
    runtime: crate::resources::IcebergCatalogRuntime,
    scope: IcebergVendedS3RefreshScope,
}

impl IcebergRestVendedS3LeaseRefresher {
    pub(crate) fn with_auth(mut self, auth: Option<EndpointAuth>) -> Self {
        self.auth = auth;
        self
    }
    pub(crate) fn new(
        endpoints: Arc<crate::rest_protocol::endpoints::RestEndpoints>,
        runtime: crate::resources::IcebergCatalogRuntime,
        scope: IcebergVendedS3RefreshScope,
    ) -> Self {
        Self {
            auth: None,
            endpoints,
            runtime,
            scope,
        }
    }
}

impl ConnectorVendedS3CredentialLeaseRefresher for IcebergRestVendedS3LeaseRefresher {
    fn refresh_vended_s3_credentials(
        &self,
        policy: VendedS3CredentialRefreshCallPolicy,
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        let auth = self.auth.clone();
        let endpoints = Arc::clone(&self.endpoints);
        let endpoint = Arc::clone(&self.scope.endpoint);
        let delegation = run_vended_renewal_with_policy(
            &self.runtime,
            policy,
            "Iceberg REST credential refresh",
            move || {
                let endpoints = Arc::clone(&endpoints);
                let endpoint = Arc::clone(&endpoint);
                let context = crate::rest_protocol::http::RequestContext::for_read()
                    .for_credentials(auth.clone());
                async move {
                    endpoints
                        .load_credentials_in(endpoint.as_ref(), &context)
                        .await
                }
            },
        )?;
        self.project_refresh(delegation)
    }

    fn refresh_vended_s3_credentials_async<'a>(
        &'a self,
        policy: VendedS3CredentialRefreshCallPolicy,
        request: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'a, Result<VendedS3CredentialLeaseRefresh, ConnectorError>>
    {
        Box::pin(async move {
            let endpoints = Arc::clone(&self.endpoints);
            let endpoint = Arc::clone(&self.scope.endpoint);
            let context = crate::rest_protocol::http::RequestContext::from_connector(&request)
                .for_credentials(self.auth.clone());
            let delegation = run_vended_renewal_with_policy_async(
                policy,
                "Iceberg REST credential refresh",
                move || {
                    let endpoints = Arc::clone(&endpoints);
                    let endpoint = Arc::clone(&endpoint);
                    let context = context.clone();
                    async move {
                        endpoints
                            .load_credentials_in(endpoint.as_ref(), &context)
                            .await
                    }
                },
            )
            .await?;
            self.project_refresh(delegation)
        })
    }
}

/// FE-local renewal path for REST catalogs that vend credentials only from
/// `load_table` responses.
///
/// Only the table UUID and the credentials are decoded from the response, and
/// the UUID serves solely to verify the exact object identity. No metadata
/// location or snapshot ever replaces the logical execution's frozen binding.
pub(crate) struct IcebergRestLoadTableVendedS3LeaseRefresher {
    credentials: Option<novarocks_connector_types::CatalogCredentials>,
    user: Option<novarocks_connector_api::connector::CredentialUserContext>,
    endpoints: Arc<crate::rest_protocol::endpoints::RestEndpoints>,
    runtime: crate::resources::IcebergCatalogRuntime,
    table: crate::iceberg::TableIdent,
    expected_table_uuid: uuid::Uuid,
    scope: IcebergVendedS3LoadTableScope,
}

impl IcebergRestLoadTableVendedS3LeaseRefresher {
    pub(crate) fn with_reader(
        mut self,
        user: Option<novarocks_connector_api::connector::CredentialUserContext>,
        credentials: Option<novarocks_connector_types::CatalogCredentials>,
    ) -> Self {
        self.user = user;
        self.credentials = credentials;
        self
    }
    pub(crate) fn new(
        endpoints: Arc<crate::rest_protocol::endpoints::RestEndpoints>,
        runtime: crate::resources::IcebergCatalogRuntime,
        table: crate::iceberg::TableIdent,
        expected_table_uuid: uuid::Uuid,
        scope: IcebergVendedS3LoadTableScope,
    ) -> Self {
        Self {
            user: None,
            credentials: None,
            endpoints,
            runtime,
            table,
            expected_table_uuid,
            scope,
        }
    }
}

impl ConnectorVendedS3CredentialLeaseRefresher for IcebergRestLoadTableVendedS3LeaseRefresher {
    fn refresh_vended_s3_credentials(
        &self,
        policy: VendedS3CredentialRefreshCallPolicy,
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        let user = self.user.clone();
        let credentials = self.credentials.clone();
        let endpoints = Arc::clone(&self.endpoints);
        let table = self.table.clone();
        let (observed_uuid, delegation) = run_vended_renewal_with_policy(
            &self.runtime,
            policy,
            "Iceberg REST load-table credential refresh",
            move || {
                let endpoints = Arc::clone(&endpoints);
                let table = table.clone();
                let context = crate::rest_protocol::http::RequestContext::for_read()
                    .for_table_credentials(user.clone())
                    .with_catalog_credentials(credentials.clone());
                async move { endpoints.load_table_credentials_in(&table, &context).await }
            },
        )?;
        self.project_refresh((observed_uuid, delegation))
    }

    fn refresh_vended_s3_credentials_async<'a>(
        &'a self,
        policy: VendedS3CredentialRefreshCallPolicy,
        request: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> futures::future::BoxFuture<'a, Result<VendedS3CredentialLeaseRefresh, ConnectorError>>
    {
        Box::pin(async move {
            let endpoints = Arc::clone(&self.endpoints);
            let table = self.table.clone();
            let context = crate::rest_protocol::http::RequestContext::from_connector(&request)
                .for_table_credentials(self.user.clone())
                .with_catalog_credentials(self.credentials.clone());
            let observed = run_vended_renewal_with_policy_async(
                policy,
                "Iceberg REST load-table credential refresh",
                move || {
                    let endpoints = Arc::clone(&endpoints);
                    let table = table.clone();
                    let context = context.clone();
                    async move { endpoints.load_table_credentials_in(&table, &context).await }
                },
            )
            .await?;
            self.project_refresh(observed)
        })
    }
}

/// Execute an idempotent connector call under one call-local deadline.
///
/// The timeout owns the actual future, rather than an outer blocking-job
/// handle. Dropping that future therefore stops waiting for its request and
/// response body before the synchronous bridge returns its Connector permit.
/// The call classifies its own failures: only an error marked retryable before
/// progress is retried.
pub(crate) fn run_vended_renewal_with_policy<T, F, Fut>(
    runtime: &crate::resources::IcebergCatalogRuntime,
    policy: VendedS3CredentialRefreshCallPolicy,
    operation: &'static str,
    call: F,
) -> Result<T, ConnectorError>
where
    T: Send + 'static,
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T, ConnectorError>> + Send + 'static,
{
    runtime
        .block_on(run_vended_renewal_with_policy_async(
            policy, operation, call,
        ))
        .map_err(|error| unavailable(format!("run {operation}: {error}")))?
}

fn refresh_deadline_exhausted(operation: &'static str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::DeadlineExceeded,
        format!("{operation} exhausted its connector-call deadline"),
    )
}

fn refresh_send_fenced(operation: &'static str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Cancelled,
        format!("{operation} retry send was fenced by its terminated attempt"),
    )
}

pub(crate) struct IcebergVendedS3Credential {
    pub(crate) prefix: StorageCredentialScope,
    pub(crate) material: ObjectStoreSecretMaterial,
    pub(crate) not_after_unix_ms: Option<i64>,
    pub(crate) refresh_endpoint: Option<Arc<str>>,
    pub(crate) refresh_enabled: bool,
    pub(crate) endpoint_auth: Option<EndpointAuth>,
}

/// Authentication for the standalone credentials GET only. A table grant
/// for REST object operations has a different selection rule and lifetime.
#[derive(Clone)]
pub(crate) struct EndpointAuth {
    pub(crate) source: EndpointAuthSource,
    pub(crate) value: EndpointAuthValue,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EndpointAuthSource {
    Catalog,
    Table,
    Prefix,
}

#[derive(Clone)]
pub(crate) enum EndpointAuthValue {
    Token(SecretValue),
    Credential(SecretValue),
}

/// Use the CREATE response first. Only a *published* table with no grant
/// can be read by name, and that read supplies credentials, never metadata.
pub(crate) async fn create_delegation(
    catalog: &crate::rest_protocol::endpoints::RestEndpoints,
    table: &IcebergLoadedTableMaterialization,
    delegation: crate::rest_protocol::deferred::RestDelegation,
    immediate: bool,
    request: &novarocks_connector_api::connector::ConnectorRequestContext,
) -> Result<IcebergVendedCredentialLeaseSeed, ConnectorError> {
    use crate::rest_protocol::deferred::RestDelegation;
    use crate::rest_protocol::http::RequestContext;

    let (properties, entries) = delegation.into_parts();
    let binding = catalog
        .established_binding()
        .ok_or_else(|| invalid("Missing REST creation session"))?;
    let defaults = FileProperties {
        catalog: &binding.file_defaults,
        catalog_has_token: false,
        table: &properties,
        prefix: None,
    };
    let has_material = entries.len() != 0
        || [
            S3_ACCESS_KEY_ID,
            S3_SECRET_ACCESS_KEY,
            S3_SESSION_TOKEN,
            S3_SESSION_TOKEN_EXPIRES_AT_MS,
        ]
        .iter()
        .any(|key| defaults.get(key).is_some());
    let context = RequestContext::from_connector(request);
    let seed = |access: IcebergAccessDelegation| {
        access
            .into_vended_lease_seed()
            .ok_or_else(|| invalid("Missing REST file grant"))
    };
    if !catalog.owner().is_signed() || has_material {
        return seed(catalog.parse_table_delegation(
            RestDelegation::new(entries).with_file_properties(properties),
        )?);
    }
    let refresh = defaults.refresh_enabled()?;
    if let Some(endpoint) = defaults.get(CLIENT_REFRESH_CREDENTIALS_ENDPOINT) {
        let auth = defaults.endpoint_auth();
        let credentials = catalog
            .load_credentials_in(endpoint, &context.for_credentials(auth.clone()))
            .await?;
        // A GET must return complete new keys. Keep the initial route and
        // its authorization, even if the endpoint suggests a different one.
        let mut acquired = seed(parse_rest_delegation(credentials)?)?;
        for item in &mut acquired.credentials {
            item.refresh_endpoint = Some(Arc::from(endpoint));
            item.endpoint_auth = auth.clone();
            item.refresh_enabled &= refresh;
        }
        return Ok(acquired);
    }
    if !immediate {
        return Err(invalid(
            "Unpublished REST table did not provide file credentials or a credentials endpoint",
        ));
    }
    let (observed, delegation) = catalog
        .initial_table_grant(table.identifier(), &context)
        .await?;
    if observed.metadata().uuid() != table.metadata().uuid()
        || observed.metadata().location() != table.metadata().location()
    {
        return Err(invalid(
            "REST table identity changed before initial file credential acquisition",
        ));
    }
    let mut acquired = seed(catalog.parse_table_delegation(delegation)?)?;
    if !refresh {
        for item in &mut acquired.credentials {
            item.refresh_enabled = false;
        }
    }
    Ok(acquired)
}

/// Parse without any ambient defaults. In particular the standalone endpoint
/// must supply all S3 signing material itself.
pub(crate) fn parse_rest_delegation(
    delegation: crate::rest_protocol::deferred::RestDelegation,
) -> Result<IcebergAccessDelegation, ConnectorError> {
    parse_rest_delegation_with_defaults(delegation, &HashMap::new(), false)
}

pub(crate) fn parse_rest_delegation_with_defaults(
    delegation: crate::rest_protocol::deferred::RestDelegation,
    catalog: &HashMap<String, String>,
    catalog_has_token: bool,
) -> Result<IcebergAccessDelegation, ConnectorError> {
    use std::collections::hash_map::Entry;

    use crate::rest_protocol::minimal_view::StorageCredentials;

    let (table, entries) = delegation.into_parts();
    let defaults = FileProperties {
        catalog,
        catalog_has_token,
        table: &table,
        prefix: None,
    };
    let mut credentials = Vec::new();
    if defaults.has_signing_keys() {
        credentials.push(defaults.candidate(StorageCredentialScope::Root)?);
    }
    if let StorageCredentials::Present(entries) = entries {
        let mut positions = HashMap::new();
        for entry in entries {
            let (raw, config) = entry.into_parts();
            if !raw.starts_with("s3://") && !raw.starts_with("s3a://") && !raw.starts_with("s3n://")
            {
                continue;
            }
            let scope = StorageCredentialScope::try_from_prefix(&raw)?;
            let properties = FileProperties {
                prefix: Some(&config),
                ..defaults
            };
            let candidate = properties.candidate(scope.clone())?;
            // Last value wins, retaining the first position of the raw prefix.
            match positions.entry(scope) {
                Entry::Occupied(position) => credentials[*position.get()] = candidate,
                Entry::Vacant(position) => {
                    position.insert(credentials.len());
                    credentials.push(candidate);
                }
            }
        }
    }
    if credentials.is_empty() {
        return Err(invalid(
            "vended REST Iceberg response has no S3 credentials",
        ));
    }
    Ok(IcebergAccessDelegation::Vended(
        IcebergVendedCredentialLeaseSeed { credentials },
    ))
}

/// Borrow the layers separately to avoid copying catalog secrets into each
/// prefix map and to retain the source of the selected GET authorization.
struct FileProperties<'a> {
    catalog: &'a HashMap<String, String>,
    catalog_has_token: bool,
    table: &'a HashMap<String, String>,
    prefix: Option<&'a std::collections::BTreeMap<String, String>>,
}

impl FileProperties<'_> {
    fn property(&self, key: &str) -> Option<(EndpointAuthSource, &str)> {
        if let Some(value) = self.prefix.and_then(|properties| properties.get(key)) {
            return Some((EndpointAuthSource::Prefix, value));
        }
        if let Some(value) = self.table.get(key) {
            return Some((EndpointAuthSource::Table, value));
        }
        self.catalog
            .get(key)
            .map(|value| (EndpointAuthSource::Catalog, value.as_str()))
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.property(key).map(|(_, value)| value)
    }

    fn endpoint_auth(&self) -> Option<EndpointAuth> {
        if let Some((source, token)) = self.property("token") {
            return Some(EndpointAuth {
                source,
                value: EndpointAuthValue::Token(SecretValue::new(token)),
            });
        }
        // The deployment token stays inside the role-local client. It wins
        // over credentials at all three levels, just like a map token.
        if self.catalog_has_token {
            return None;
        }
        let (source, credential) = self.property("credential")?;
        (!credential.is_empty()).then(|| EndpointAuth {
            source,
            value: EndpointAuthValue::Credential(SecretValue::new(credential)),
        })
    }

    fn has_signing_keys(&self) -> bool {
        [S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN]
            .iter()
            .all(|key| self.get(key).is_some())
    }

    fn refresh_enabled(&self) -> Result<bool, ConnectorError> {
        let refresh_enabled = match self.get(CLIENT_REFRESH_CREDENTIALS_ENABLED) {
            None => true,
            Some(value) if value.eq_ignore_ascii_case("true") => true,
            Some(value) if value.eq_ignore_ascii_case("false") => false,
            Some(_) => return Err(invalid("vended S3 credential refresh setting")),
        };
        Ok(refresh_enabled)
    }

    fn candidate(
        &self,
        prefix: StorageCredentialScope,
    ) -> Result<IcebergVendedS3Credential, ConnectorError> {
        let required = |key| {
            self.get(key)
                .filter(|value| !value.is_empty())
                .map(SecretValue::new)
                .ok_or_else(|| invalid("vended S3 credential is missing a required config value"))
        };
        let not_after_unix_ms = self
            .get(S3_SESSION_TOKEN_EXPIRES_AT_MS)
            .map(str::parse::<i64>)
            .transpose()
            .map_err(|_| invalid("vended S3 credential expiration"))?;
        let refresh_enabled = self.refresh_enabled()?;
        Ok(IcebergVendedS3Credential {
            prefix,
            material: ObjectStoreSecretMaterial {
                access_key_id: required(S3_ACCESS_KEY_ID)?,
                access_key_secret: required(S3_SECRET_ACCESS_KEY)?,
                session_token: Some(required(S3_SESSION_TOKEN)?),
            },
            not_after_unix_ms,
            refresh_endpoint: self.get(CLIENT_REFRESH_CREDENTIALS_ENDPOINT).map(Arc::from),
            refresh_enabled,
            endpoint_auth: self.endpoint_auth(),
        })
    }
}

fn invalid(subject: &'static str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        format!("invalid {subject}"),
    )
}

fn unavailable(message: String) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Unavailable, message)
}

#[derive(Clone)]
pub struct IcebergPhysicalTable {
    pub(crate) glue: Option<Arc<crate::catalog::glue::GlueBaseline>>,
    pub table: crate::iceberg::table::Table,
    attempt_access: Option<IcebergVendedSet>,
}

/// Connector-private, resource-free retry recipe. It retains the exact table
/// identity and metadata selected during preparation, but never that request's
/// FileIO, cancellation scope, storage resolver, or resource ledger.
#[derive(Clone)]
pub(crate) struct IcebergAttemptTableAccess {
    // A resolved REST identifier may have different case and multiple levels.
    // Keep the spelling admitted by SQL for frame comparisons only.
    sql_name: Option<crate::iceberg::TableIdent>,
    pub(crate) glue: Option<Arc<crate::catalog::glue::GlueBaseline>>,
    identifier: crate::iceberg::TableIdent,
    metadata: crate::iceberg::spec::TableMetadataRef,
    metadata_location: Option<String>,
    readonly: bool,
    renewal: Option<IcebergVendedSet>,
}

impl IcebergAttemptTableAccess {
    pub(crate) fn validate_observed_uuid(&self, uuid: uuid::Uuid) -> Result<(), ConnectorError> {
        if self.metadata.uuid() != uuid {
            return Err(invalid(
                "vended REST acquisition returned a different table UUID",
            ));
        }
        Ok(())
    }

    pub(crate) fn with_routes(&self, routes: IcebergVendedSet) -> Self {
        Self {
            renewal: Some(routes),
            ..self.clone()
        }
    }
    pub(crate) fn with_authorized_access(&self, authorized: &Self) -> Self {
        Self {
            renewal: authorized.renewal.clone(),
            readonly: authorized.readonly,
            ..self.clone()
        }
    }

    pub(crate) fn freeze(table: IcebergPhysicalTable) -> Self {
        Self {
            sql_name: None,
            identifier: table.table.identifier().clone(),
            metadata: table.table.metadata_ref(),
            metadata_location: table.table.metadata_location().map(str::to_owned),
            readonly: table.table.readonly(),
            renewal: table.attempt_access_if_vended(),
            glue: table.glue,
        }
    }

    pub(crate) fn identifier(&self) -> &crate::iceberg::TableIdent {
        &self.identifier
    }

    pub(crate) fn bind_sql_name(mut self, namespace: &str, table: &str) -> Self {
        let id = crate::iceberg::TableIdent::new(
            crate::iceberg::NamespaceIdent::new(namespace.to_owned()),
            table.to_owned(),
        );
        self.sql_name = (id != self.identifier).then_some(id);
        self
    }
    pub(crate) fn sql_name(&self) -> &crate::iceberg::TableIdent {
        self.sql_name.as_ref().unwrap_or(&self.identifier)
    }

    pub(crate) fn metadata_location(&self) -> Option<&str> {
        self.metadata_location.as_deref()
    }

    pub(crate) fn renewal(&self) -> Option<IcebergVendedSet> {
        self.renewal.clone()
    }

    pub(crate) fn metadata(&self) -> &crate::iceberg::spec::TableMetadata {
        &self.metadata
    }

    /// Non-secret identity of the frozen metadata view used to scope one
    /// attempt-local physical-table cache entry.
    ///
    /// The location is already an immutable fact of the frozen table access;
    /// it does not carry an access capability or a credential. Two references
    /// to one table may share request-local FileIO only when they name this
    /// same frozen metadata view and request-local reacquisition result.
    pub(crate) fn request_cache_identity(&self) -> String {
        let location = self
            .metadata_location
            .as_deref()
            .unwrap_or_else(|| self.metadata.location());
        format!("{:?}:{location}", self.credential_set_id())
    }

    pub(crate) fn credential_set_id(&self) -> Option<CredentialSetId> {
        self.renewal.as_ref().map(|set| set.id)
    }

    pub(crate) fn reacquired_request_scoped(
        &self,
        binding: crate::access_binding::IcebergReadBinding,
        runtime: crate::iceberg::Runtime,
    ) -> Result<IcebergPhysicalTable, ConnectorError> {
        let binding = match self.credential_set_id() {
            Some(id) => binding.with_credential_set(id),
            None => binding,
        };
        let file_io_location = self
            .metadata_location
            .as_deref()
            .unwrap_or_else(|| self.metadata.location());
        let mut builder = crate::iceberg::table::Table::builder()
            .runtime(runtime)
            .identifier(self.identifier.clone())
            .metadata(Arc::clone(&self.metadata))
            .readonly(self.readonly)
            .file_io(crate::fs_io::metadata_file_io(file_io_location, binding));
        if let Some(metadata_location) = &self.metadata_location {
            builder = builder.metadata_location(metadata_location.clone());
        }
        builder
            .build()
            .map(|table| {
                let mut physical = IcebergPhysicalTable::new(table);
                physical.glue = self.glue.clone();
                physical
            })
            .map(|table| match &self.renewal {
                Some(renewal) => table.with_attempt_access(renewal.clone()),
                None => table,
            })
            .map_err(|error| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!("rebuild request-scoped Iceberg table: {error}"),
                )
            })
    }

    pub(crate) fn with_complete_metadata(
        mut self,
        metadata: crate::iceberg::spec::TableMetadataRef,
    ) -> Self {
        self.metadata = metadata;
        self
    }
}

impl Debug for IcebergPhysicalTable {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IcebergPhysicalTable")
            .field("table", &self.table)
            .field(
                "attempt_access",
                &self.attempt_access.as_ref().map(|set| set.routes.len()),
            )
            .finish()
    }
}

impl IcebergPhysicalTable {
    pub fn new(table: crate::iceberg::table::Table) -> Self {
        Self {
            table,
            attempt_access: None,
            glue: None,
        }
    }

    pub(crate) fn with_attempt_access(mut self, capability: IcebergVendedSet) -> Self {
        self.attempt_access = Some(capability);
        self
    }

    pub(crate) fn attempt_access_if_vended(&self) -> Option<IcebergVendedSet> {
        self.attempt_access.clone()
    }

    pub(crate) fn credential_set_id(&self) -> Option<CredentialSetId> {
        self.attempt_access.as_ref().map(|set| set.id)
    }

    pub fn into_table(self) -> crate::iceberg::table::Table {
        self.table
    }
}

/// Per-control-generation cache of connector-private physical table state.
/// SQL table projections deliberately do not enter this cache.
#[derive(Clone, Default)]
pub struct IcebergPhysicalTableCache {
    entries: Arc<RwLock<HashMap<(String, String), IcebergPhysicalTable>>>,
}

impl IcebergPhysicalTableCache {
    pub fn get(
        &self,
        namespace_name: &str,
        table_name: &str,
    ) -> Result<Option<IcebergPhysicalTable>, String> {
        let key = cache_key(namespace_name, table_name)?;
        let entries = match self.entries.read() {
            Ok(entries) => entries,
            Err(poisoned) => {
                let message = format!("table cache lock: {poisoned}");
                drop(poisoned.into_inner());
                self.entries.clear_poison();
                if let Ok(mut entries) = self.entries.write() {
                    entries.clear();
                }
                return Err(message);
            }
        };
        Ok(entries.get(&key).cloned())
    }

    pub fn insert(
        &self,
        namespace_name: &str,
        table_name: &str,
        physical: IcebergPhysicalTable,
    ) -> Result<(), String> {
        let key = cache_key(namespace_name, table_name)?;
        let mut entries = self
            .entries
            .write()
            .map_err(|error| format!("table cache lock: {error}"))?;
        entries.insert(key, physical);
        Ok(())
    }

    pub fn invalidate(&self, namespace_name: &str, table_name: &str) {
        let Ok(key) = cache_key(namespace_name, table_name) else {
            return;
        };
        if let Ok(mut entries) = self.entries.write() {
            entries.remove(&key);
        }
    }
}

fn cache_key(namespace_name: &str, table_name: &str) -> Result<(String, String), String> {
    Ok((
        novarocks_catalog_types::naming::normalize_namespace(namespace_name)?,
        normalize_identifier(table_name)?,
    ))
}

impl IcebergRestVendedS3LeaseRefresher {
    fn project_refresh(
        &self,
        delegation: crate::rest_protocol::deferred::RestDelegation,
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        let refreshed = match parse_rest_delegation(delegation)? {
            IcebergAccessDelegation::Vended(seed) => seed,
            IcebergAccessDelegation::Static => {
                return Err(invalid(
                    "vended REST credential refresh returned static access delegation",
                ));
            }
        };
        refreshed.refresh(&self.scope.prefix, Some(self.scope.endpoint()))
    }
}

impl IcebergRestLoadTableVendedS3LeaseRefresher {
    fn project_refresh(
        &self,
        (observed_uuid, delegation): (
            Option<String>,
            crate::rest_protocol::deferred::RestDelegation,
        ),
    ) -> Result<VendedS3CredentialLeaseRefresh, ConnectorError> {
        let observed_uuid = observed_uuid
            .as_deref()
            .and_then(|uuid| uuid::Uuid::parse_str(uuid).ok())
            .ok_or_else(|| invalid("vended REST load-table refresh returned no table UUID"))?;
        if observed_uuid != self.expected_table_uuid {
            return Err(invalid(
                "vended REST load-table refresh returned a different table UUID",
            ));
        }
        let refreshed = match self.endpoints.parse_table_delegation(delegation)? {
            IcebergAccessDelegation::Vended(seed) => seed,
            IcebergAccessDelegation::Static => {
                return Err(invalid(
                    "vended REST load-table refresh returned static access delegation",
                ));
            }
        };
        refreshed.refresh(&self.scope.prefix, None)
    }
}

pub(crate) async fn run_vended_renewal_with_policy_async<T, F, Fut>(
    policy: VendedS3CredentialRefreshCallPolicy,
    operation: &'static str,
    call: F,
) -> Result<T, ConnectorError>
where
    F: Fn() -> Fut + Send,
    Fut: std::future::Future<Output = Result<T, ConnectorError>> + Send,
{
    let deadline = tokio::time::Instant::now() + policy.remaining();
    let mut attempts = 0_u8;
    loop {
        if policy.connector_send() == VendedS3CredentialRefreshSend::Fenced {
            return Err(refresh_send_fenced(operation));
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(refresh_deadline_exhausted(operation));
        }
        attempts = attempts.saturating_add(1);
        let outcome = tokio::time::timeout(remaining, call()).await;
        match outcome {
            Err(_) => return Err(refresh_deadline_exhausted(operation)),
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => {
                if !error.retryable_before_progress() || attempts >= policy.max_attempts().get() {
                    return Err(error);
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining <= policy.retry_backoff() {
                    return Err(refresh_deadline_exhausted(operation));
                }
                tokio::time::sleep(policy.retry_backoff()).await;
                if policy.connector_send() == VendedS3CredentialRefreshSend::Fenced {
                    return Err(refresh_send_fenced(operation));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    mod credentials;

    use std::collections::{BTreeMap, HashMap};
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::num::NonZeroU8;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
    use std::thread::JoinHandle;
    use std::time::Duration;

    use super::{
        CLIENT_REFRESH_CREDENTIALS_ENABLED, CLIENT_REFRESH_CREDENTIALS_ENDPOINT,
        IcebergAccessDelegation, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN,
        S3_SESSION_TOKEN_EXPIRES_AT_MS, parse_rest_delegation, run_vended_renewal_with_policy,
        unavailable,
    };
    use novarocks_connector_api::connector::{
        VendedS3CredentialRefreshCallPolicy, VendedS3CredentialRefreshSend,
        VendedS3CredentialRefreshSendGuard,
    };
    use novarocks_connector_types::ConnectorError;
    use novarocks_connector_types::ConnectorErrorKind;

    /// Drive the renewal policy loop with an upstream-client call, the way
    /// the loop's deadline and retry behavior is easiest to exercise: an
    /// `Unexpected` (request-layer) error is retryable before progress.
    fn run_vended_refresh_with_policy<T, F, Fut>(
        runtime: &crate::resources::IcebergCatalogRuntime,
        policy: VendedS3CredentialRefreshCallPolicy,
        operation: &'static str,
        call: F,
    ) -> Result<T, ConnectorError>
    where
        T: Send + 'static,
        F: Fn() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = crate::iceberg::Result<T>> + Send + 'static,
    {
        run_vended_renewal_with_policy(runtime, policy, operation, move || {
            let call = call();
            async move {
                call.await.map_err(|error| {
                    let retryable = matches!(error.kind(), crate::iceberg::ErrorKind::Unexpected);
                    let error = unavailable(format!("{operation}: {error}"));
                    if retryable {
                        error.with_retryable_before_progress()
                    } else {
                        error
                    }
                })
            }
        })
    }

    struct PermittedSend;

    impl VendedS3CredentialRefreshSendGuard for PermittedSend {
        fn connector_send(&self) -> VendedS3CredentialRefreshSend {
            VendedS3CredentialRefreshSend::Permitted
        }
    }

    struct ToggleSend(Arc<AtomicBool>);

    impl VendedS3CredentialRefreshSendGuard for ToggleSend {
        fn connector_send(&self) -> VendedS3CredentialRefreshSend {
            if self.0.load(Ordering::SeqCst) {
                VendedS3CredentialRefreshSend::Permitted
            } else {
                VendedS3CredentialRefreshSend::Fenced
            }
        }
    }

    #[derive(Clone, Copy)]
    enum LoopbackResponse {
        ServiceUnavailable,
        Hold,
    }

    struct LoopbackHttpServer {
        address: SocketAddr,
        accepted: Arc<AtomicBool>,
        requests: Arc<AtomicU8>,
        shutdown: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    }

    impl LoopbackHttpServer {
        fn start(response: LoopbackResponse) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback HTTP server");
            listener
                .set_nonblocking(true)
                .expect("make loopback HTTP server nonblocking");
            let address = listener.local_addr().expect("read loopback HTTP address");
            let accepted = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(AtomicU8::new(0));
            let shutdown = Arc::new(AtomicBool::new(false));
            let thread_accepted = Arc::clone(&accepted);
            let thread_requests = Arc::clone(&requests);
            let thread_shutdown = Arc::clone(&shutdown);
            let thread = std::thread::spawn(move || {
                while !thread_shutdown.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            thread_accepted.store(true, Ordering::SeqCst);
                            // Accepted sockets inherit the nonblocking listener
                            // mode on the supported platforms, and a read timeout
                            // means nothing on a nonblocking socket. Left
                            // inherited, the request read below returns WouldBlock
                            // before the client has written anything, this server
                            // drops the connection, and the caller observes a
                            // transport failure instead of the response behavior
                            // under test.
                            let _ = stream.set_nonblocking(false);
                            stream
                                .set_read_timeout(Some(Duration::from_secs(1)))
                                .expect("bound loopback request read");
                            let mut request = [0_u8; 1024];
                            if stream.read(&mut request).unwrap_or(0) == 0 {
                                continue;
                            }
                            thread_requests.fetch_add(1, Ordering::SeqCst);
                            match response {
                                LoopbackResponse::ServiceUnavailable => {
                                    stream
                                        .write_all(
                                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                                        )
                                        .expect("write retryable loopback response");
                                }
                                LoopbackResponse::Hold => {
                                    while !thread_shutdown.load(Ordering::SeqCst) {
                                        std::thread::sleep(Duration::from_millis(1));
                                    }
                                }
                            }
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => panic!("accept loopback HTTP connection: {error}"),
                    }
                }
            });
            Self {
                address,
                accepted,
                requests,
                shutdown,
                thread: Some(thread),
            }
        }

        fn endpoint(&self) -> String {
            format!("http://{}/credentials", self.address)
        }
    }

    impl Drop for LoopbackHttpServer {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::SeqCst);
            let _ = TcpStream::connect(self.address);
            if let Some(thread) = self.thread.take() {
                // A server thread that panicked is worth reporting, but never
                // from a destructor that is already unwinding. Rust turns a
                // panic raised there into a non-unwinding panic and aborts the
                // test binary, which destroys every other test's result and
                // buries the failure being reported.
                assert!(
                    thread.join().is_ok() || std::thread::panicking(),
                    "join loopback HTTP server"
                );
            }
        }
    }

    async fn retryable_loopback_get(
        client: reqwest::Client,
        endpoint: String,
    ) -> crate::iceberg::Result<()> {
        let response = client.get(endpoint).send().await.map_err(|error| {
            crate::iceberg::Error::new(
                crate::iceberg::ErrorKind::Unexpected,
                format!("loopback credential request failed: {error}"),
            )
        })?;
        if response.status().is_server_error() {
            return Err(crate::iceberg::Error::new(
                crate::iceberg::ErrorKind::Unexpected,
                "loopback credential request received retryable HTTP status",
            ));
        }
        Ok(())
    }

    struct RestCredentialInput {
        prefix: String,
        config: BTreeMap<String, String>,
    }

    fn input(prefix: &str, expiration: u64, suffix: &str) -> RestCredentialInput {
        RestCredentialInput {
            prefix: prefix.to_string(),
            config: BTreeMap::from([
                (S3_ACCESS_KEY_ID.to_string(), format!("access-{suffix}")),
                (S3_SECRET_ACCESS_KEY.to_string(), format!("secret-{suffix}")),
                (S3_SESSION_TOKEN.to_string(), format!("token-{suffix}")),
                (
                    S3_SESSION_TOKEN_EXPIRES_AT_MS.to_string(),
                    expiration.to_string(),
                ),
                (
                    CLIENT_REFRESH_CREDENTIALS_ENABLED.to_string(),
                    "true".to_string(),
                ),
                (
                    CLIENT_REFRESH_CREDENTIALS_ENDPOINT.to_string(),
                    "https://catalog.example.test/v1/credentials".to_string(),
                ),
            ]),
        }
    }

    fn seed(inputs: Vec<RestCredentialInput>) -> super::IcebergVendedCredentialLeaseSeed {
        use crate::rest_protocol::deferred::RestDelegation;
        use crate::rest_protocol::minimal_view::{RawStorageCredential, StorageCredentials};

        let entries = inputs
            .into_iter()
            .map(|input| RawStorageCredential::from_decoded(input.prefix, input.config))
            .collect();
        let delegation = RestDelegation::new(StorageCredentials::Present(entries));
        match parse_rest_delegation(delegation).expect("valid vended response") {
            IcebergAccessDelegation::Vended(seed) => seed,
            IcebergAccessDelegation::Static => panic!("vended response must create a seed"),
        }
    }

    fn physical_table(
        metadata_location: &str,
        owner: &tokio::runtime::Runtime,
        runtime: crate::iceberg::Runtime,
    ) -> super::IcebergPhysicalTable {
        let binding = fresh_binding(owner);
        let schema = crate::iceberg::spec::Schema::builder()
            .with_fields(vec![Arc::new(crate::iceberg::spec::NestedField::required(
                1,
                "id",
                crate::iceberg::spec::Type::Primitive(crate::iceberg::spec::PrimitiveType::Long),
            ))])
            .build()
            .expect("schema");
        let metadata = crate::iceberg::spec::TableMetadataBuilder::new(
            schema,
            crate::iceberg::spec::PartitionSpec::unpartition_spec(),
            crate::iceberg::spec::SortOrder::unsorted_order(),
            "s3://warehouse/data/table".to_string(),
            crate::iceberg::spec::FormatVersion::V2,
            HashMap::new(),
        )
        .expect("metadata builder")
        .build()
        .expect("metadata")
        .metadata;
        let table = crate::iceberg::table::Table::builder()
            .runtime(runtime)
            .identifier(crate::iceberg::TableIdent::from_strs(["db", "t"]).expect("identifier"))
            .file_io(crate::fs_io::build_file_io_for_location(
                "s3://warehouse/data/table",
                binding,
            ))
            .metadata(metadata)
            .metadata_location(metadata_location.to_string())
            .build()
            .expect("table");
        super::IcebergPhysicalTable::new(table)
    }

    fn fresh_binding(
        runtime: &tokio::runtime::Runtime,
    ) -> crate::access_binding::IcebergReadBinding {
        let handle = runtime.handle().clone();
        crate::access_binding::IcebergReadBinding::new(
            None,
            novarocks_fs::FsAccessResolver::new(),
            Arc::new(novarocks_fs::TokioFileIoRuntime::new(handle.clone())),
            novarocks_fs::TokioRefreshExecutor::shared(handle.clone()),
            Arc::new(novarocks_fs::TokioFileIoSpawner::new(handle)),
        )
    }

    fn table_with_metadata_location(
        source: &super::IcebergPhysicalTable,
        metadata_location: &str,
        runtime: crate::iceberg::Runtime,
    ) -> crate::iceberg::table::Table {
        crate::iceberg::table::Table::builder()
            .runtime(runtime)
            .identifier(source.table.identifier().clone())
            .file_io(source.table.file_io().clone())
            .metadata(source.table.metadata_ref())
            .metadata_location(metadata_location.to_string())
            .build()
            .expect("table")
    }

    fn catalog_runtime() -> (
        tokio::runtime::Runtime,
        crate::resources::IcebergCatalogRuntime,
    ) {
        let owner = tokio::runtime::Runtime::new().expect("runtime");
        let runtime = crate::resources::IcebergCatalogRuntime::new(owner.handle().clone());
        (owner, runtime)
    }

    #[test]
    fn vended_refresh_retries_one_unavailable_read_inside_its_call_budget() {
        let (_owner, runtime) = catalog_runtime();
        let attempts = Arc::new(AtomicU8::new(0));
        let observed = Arc::clone(&attempts);
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(100),
            NonZeroU8::new(2).expect("nonzero attempts"),
            Duration::from_millis(1),
            Arc::new(PermittedSend),
        )
        .expect("bounded policy");

        let value = run_vended_refresh_with_policy(&runtime, policy, "test refresh", move || {
            let observed = Arc::clone(&observed);
            async move {
                if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(crate::iceberg::Error::new(
                        crate::iceberg::ErrorKind::Unexpected,
                        "transient read failure",
                    ))
                } else {
                    Ok(7_u8)
                }
            }
        })
        .expect("second GET succeeds inside the budget");

        assert_eq!(value, 7);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn vended_refresh_times_out_the_connector_future_not_its_outer_worker() {
        let (_owner, runtime) = catalog_runtime();
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(10),
            NonZeroU8::new(1).expect("nonzero attempts"),
            Duration::ZERO,
            Arc::new(PermittedSend),
        )
        .expect("single-attempt policy permits no retry delay");

        let error = run_vended_refresh_with_policy::<(), _, _>(
            &runtime,
            policy,
            "test refresh",
            || async { std::future::pending::<crate::iceberg::Result<()>>().await },
        )
        .expect_err("the connector future must obey its own deadline");

        assert_eq!(error.kind(), ConnectorErrorKind::DeadlineExceeded);
    }

    #[test]
    fn vended_refresh_deadline_covers_real_loopback_connect_failures_and_retries() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
        let endpoint = format!(
            "http://{}/credentials",
            listener.local_addr().expect("read reserved loopback port")
        );
        drop(listener);

        let (_owner, runtime) = catalog_runtime();
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback HTTP client");
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(50),
            NonZeroU8::new(u8::MAX).expect("nonzero attempts"),
            Duration::from_millis(5),
            Arc::new(PermittedSend),
        )
        .expect("bounded policy");

        let error = run_vended_refresh_with_policy(&runtime, policy, "test refresh", move || {
            retryable_loopback_get(client.clone(), endpoint.clone())
        })
        .expect_err("connect failures must consume the call-local deadline");

        assert_eq!(error.kind(), ConnectorErrorKind::DeadlineExceeded);
    }

    #[test]
    fn vended_refresh_deadline_covers_a_real_response_read_hold() {
        let server = LoopbackHttpServer::start(LoopbackResponse::Hold);
        let endpoint = server.endpoint();
        let (_owner, runtime) = catalog_runtime();
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback HTTP client");
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(50),
            NonZeroU8::new(1).expect("nonzero attempts"),
            Duration::ZERO,
            Arc::new(PermittedSend),
        )
        .expect("single-attempt policy");

        let error = run_vended_refresh_with_policy(&runtime, policy, "test refresh", move || {
            retryable_loopback_get(client.clone(), endpoint.clone())
        })
        .expect_err("a response read hold must not outlive the call-local deadline");

        assert_eq!(error.kind(), ConnectorErrorKind::DeadlineExceeded);
        assert!(server.accepted.load(Ordering::SeqCst));
        assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn vended_refresh_deadline_covers_real_retryable_http_responses() {
        let server = LoopbackHttpServer::start(LoopbackResponse::ServiceUnavailable);
        let endpoint = server.endpoint();
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback HTTP client");
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(50),
            NonZeroU8::new(u8::MAX).expect("nonzero attempts"),
            Duration::from_millis(5),
            Arc::new(PermittedSend),
        )
        .expect("bounded policy");

        // Keep loopback scheduling outside the virtual retry clock. Tokio
        // suspends automatic time jumps while a blocking task drives the GET.
        let error = super::run_vended_renewal_with_policy_async(policy, "test refresh", || {
            let client = client.clone();
            let endpoint = endpoint.clone();
            async move {
                let response = tokio::task::spawn_blocking(move || {
                    tokio::runtime::Handle::current().block_on(client.get(endpoint).send())
                })
                .await
                .expect("join loopback GET")
                .expect("receive a real HTTP response");
                assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
                Err::<(), _>(
                    unavailable("loopback HTTP 503".to_owned()).with_retryable_before_progress(),
                )
            }
        })
        .await
        .expect_err("retryable HTTP responses must not escape the call-local deadline");

        assert_eq!(error.kind(), ConnectorErrorKind::DeadlineExceeded);
        assert!(server.requests.load(Ordering::SeqCst) >= 2);
    }

    #[test]
    fn vended_refresh_does_not_retry_a_nonretryable_connector_read_failure() {
        let (_owner, runtime) = catalog_runtime();
        let attempts = Arc::new(AtomicU8::new(0));
        let observed = Arc::clone(&attempts);
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(100),
            NonZeroU8::new(2).expect("nonzero attempts"),
            Duration::from_millis(1),
            Arc::new(PermittedSend),
        )
        .expect("bounded policy");

        let error = run_vended_refresh_with_policy::<(), _, _>(
            &runtime,
            policy,
            "test refresh",
            move || {
                let observed = Arc::clone(&observed);
                async move {
                    observed.fetch_add(1, Ordering::SeqCst);
                    Err(crate::iceberg::Error::new(
                        crate::iceberg::ErrorKind::DataInvalid,
                        "malformed credential response",
                    ))
                }
            },
        )
        .expect_err("nonretryable response must stop at one call");

        assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
        assert!(!error.retryable_before_progress());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn vended_refresh_fences_retry_after_the_first_connector_request_returns_retryable() {
        let (_owner, runtime) = catalog_runtime();
        let attempts = Arc::new(AtomicU8::new(0));
        let observed = Arc::clone(&attempts);
        let permit = Arc::new(AtomicBool::new(true));
        let revoked = Arc::clone(&permit);
        let policy = VendedS3CredentialRefreshCallPolicy::try_new(
            Duration::from_millis(100),
            NonZeroU8::new(2).expect("nonzero attempts"),
            Duration::from_millis(1),
            Arc::new(ToggleSend(Arc::clone(&permit))),
        )
        .expect("bounded policy");

        let error = run_vended_refresh_with_policy::<(), _, _>(
            &runtime,
            policy,
            "test refresh",
            move || {
                let observed = Arc::clone(&observed);
                let revoked = Arc::clone(&revoked);
                async move {
                    let call = observed.fetch_add(1, Ordering::SeqCst);
                    if call == 0 {
                        revoked.store(false, Ordering::SeqCst);
                        Err(crate::iceberg::Error::new(
                            crate::iceberg::ErrorKind::Unexpected,
                            "first request is retryable",
                        ))
                    } else {
                        Ok(())
                    }
                }
            },
        )
        .expect_err("a terminal attempt must fence the retry send");

        assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn vended_seed_selects_the_longest_matching_prefix() {
        let seed = seed(vec![
            input("s3://warehouse/", 600, "root-canary"),
            input("s3://warehouse/data", 700, "data-canary"),
            input("s3://warehouse/data/delete", 800, "delete-canary"),
        ]);

        let selected = seed
            .select_for_location("s3://warehouse/data/delete/part-0.parquet")
            .expect("longest prefix");
        assert_eq!(selected.prefix.prefix(), Some("s3://warehouse/data/delete"));
        assert_eq!(selected.not_after_unix_ms, Some(800));
        assert!(selected.refresh_enabled);
    }

    #[test]
    fn load_table_refresh_is_a_closed_acquisition_path() {
        let mut load_only = input("s3://warehouse/data", 600, "load-only");
        load_only.config.remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let load_only = seed(vec![load_only]);
        let routes = load_only.freeze(super::CredentialSetId::new());
        assert!(matches!(
            routes.routes[0],
            super::IcebergVendedS3RenewalCapability::LoadTableDelegation(_)
        ));
        let mut endpoint = seed(vec![input("s3://warehouse/data", 700, "independent")]);
        assert!(endpoint.reacquire(&routes).is_err());
    }

    #[test]
    fn load_table_reacquisition_keeps_the_frozen_metadata_binding() {
        let (owner, runtime) = catalog_runtime();
        let mut delegation = input("s3://warehouse/data", 600, "same-object");
        delegation
            .config
            .remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let delegation = seed(vec![delegation]);
        let frozen = physical_table(
            "s3://warehouse/data/table/metadata/v1.json",
            &owner,
            runtime.iceberg_runtime().clone(),
        )
        .with_attempt_access(delegation.freeze(super::CredentialSetId::new()));
        let observed = table_with_metadata_location(
            &frozen,
            "s3://warehouse/data/table/metadata/v2.json",
            runtime.iceberg_runtime().clone(),
        );
        let access = super::IcebergAttemptTableAccess::freeze(frozen.clone());

        access
            .validate_observed_uuid(observed.metadata().uuid())
            .expect("same UUID and original resource scope");
        assert_eq!(
            frozen.table.metadata_location(),
            Some("s3://warehouse/data/table/metadata/v1.json")
        );

        let different_object = physical_table(
            "s3://warehouse/data/table/metadata/v3.json",
            &owner,
            runtime.iceberg_runtime().clone(),
        );
        let error = access
            .validate_observed_uuid(different_object.table.metadata().uuid())
            .expect_err("a same-name table with a different UUID must be rejected");
        assert!(error.to_string().contains("different table UUID"));

        let mut broader_scope = input("s3://warehouse/", 600, "broader-scope");
        broader_scope
            .config
            .remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let mut broader_scope = seed(vec![broader_scope]);
        broader_scope
            .reacquire(&access.renewal().unwrap())
            .expect("a later attempt may receive a different scope that covers frozen resources");

        let mut outside_scope = input("s3://other/data", 600, "wrong-scope");
        outside_scope
            .config
            .remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let mut outside_scope = seed(vec![outside_scope]);
        outside_scope.reacquire(&access.renewal().unwrap()).unwrap();
        assert!(
            outside_scope
                .select_for_location("s3://warehouse/data/table/file")
                .is_err()
        );
    }

    #[test]
    fn credentials_endpoint_reacquisition_adopts_new_covering_prefixes() {
        let initial = seed(vec![input("s3://warehouse/data/", 600, "initial")]);
        let original_scope = initial.refresh_scope().expect("initial refresh scope");
        let mut broader = input("s3://warehouse/", 900, "replacement");
        broader.config.remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let mut broader = seed(vec![broader]);
        let routes = initial.freeze(super::CredentialSetId::new());
        broader.reacquire(&routes).unwrap();
        let replacement_scope = broader.refresh_scope().unwrap();
        assert_ne!(replacement_scope.prefix, original_scope.prefix);
        assert_eq!(
            replacement_scope.endpoint(),
            "https://catalog.example.test/v1/credentials"
        );

        let mut changed_endpoint = input("s3://warehouse/", 900, "changed-endpoint");
        changed_endpoint.config.insert(
            CLIENT_REFRESH_CREDENTIALS_ENDPOINT.to_string(),
            "https://other.example.test/v1/credentials".to_string(),
        );
        assert!(seed(vec![changed_endpoint]).reacquire(&routes).is_err());
    }

    #[test]
    fn credentials_endpoint_attempt_acquisition_keeps_frozen_metadata() {
        let (owner, runtime) = catalog_runtime();
        let initial = seed(vec![input("s3://warehouse/data/", 600, "initial")]);
        let frozen = physical_table(
            "s3://warehouse/data/table/metadata/v1.json",
            &owner,
            runtime.iceberg_runtime().clone(),
        )
        .with_attempt_access(initial.freeze(super::CredentialSetId::new()));
        let observed = table_with_metadata_location(
            &frozen,
            "s3://warehouse/data/table/metadata/v2.json",
            runtime.iceberg_runtime().clone(),
        );
        let access = super::IcebergAttemptTableAccess::freeze(frozen);
        let mut replacement = seed(vec![input("s3://warehouse/", 900, "replacement")]);
        access
            .validate_observed_uuid(observed.metadata().uuid())
            .unwrap();
        let original = access.renewal().unwrap();
        replacement.reacquire(&original).unwrap();
        let rebound = access.with_routes(replacement.freeze(original.id));
        assert_eq!(
            rebound.metadata_location(),
            Some("s3://warehouse/data/table/metadata/v1.json")
        );

        let different_table = physical_table(
            "s3://warehouse/data/table/metadata/v3.json",
            &owner,
            runtime.iceberg_runtime().clone(),
        );
        assert!(
            access
                .validate_observed_uuid(different_table.table.metadata().uuid())
                .is_err()
        );
    }

    #[test]
    fn reacquired_request_scope_rebinds_access_without_changing_frozen_metadata() {
        let (owner, runtime) = catalog_runtime();
        let mut delegation = input("s3://warehouse/data", 600, "first-attempt");
        delegation
            .config
            .remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let delegation = seed(vec![delegation]);
        let frozen = physical_table(
            "s3://warehouse/data/table/metadata/v1.json",
            &owner,
            runtime.iceberg_runtime().clone(),
        )
        .with_attempt_access(delegation.freeze(super::CredentialSetId::new()));
        let old_file_io = frozen.table.file_io() as *const _;
        let access = super::IcebergAttemptTableAccess::freeze(frozen.clone());

        let reacquired = access
            .reacquired_request_scoped(fresh_binding(&owner), runtime.iceberg_runtime().clone())
            .expect("a new request scope can bind the frozen object");

        assert_eq!(
            reacquired.table.metadata_location(),
            frozen.table.metadata_location()
        );
        assert_eq!(
            reacquired.table.metadata().uuid(),
            frozen.table.metadata().uuid()
        );
        assert_eq!(
            reacquired.table.metadata().current_snapshot_id(),
            frozen.table.metadata().current_snapshot_id()
        );
        assert_ne!(
            reacquired.table.file_io() as *const _,
            old_file_io,
            "the replacement attempt must own a newly rebound FileIO"
        );
    }

    #[test]
    fn vended_scope_equality_ignores_rotated_material_and_expiration() {
        let first = seed(vec![input("s3://warehouse/data", 600, "first")]);
        let second = seed(vec![input("s3://warehouse/data", 900, "second")]);
        assert!(first.credentials[0].prefix == second.credentials[0].prefix);
        assert_eq!(
            second.credentials[0].refresh_endpoint.as_deref(),
            Some("https://catalog.example.test/v1/credentials")
        );
    }

    #[test]
    fn vended_refresh_scope_retains_initial_endpoint_when_response_omits_it() {
        let initial = seed(vec![input("s3://warehouse/data", 600, "initial")]);
        let scope = initial.refresh_scope().expect("initial refresh scope");

        let mut omitted_endpoint = input("s3://warehouse/data", 900, "rotated");
        omitted_endpoint
            .config
            .remove(CLIENT_REFRESH_CREDENTIALS_ENDPOINT);
        let omitted_endpoint = seed(vec![omitted_endpoint]);
        assert!(
            omitted_endpoint
                .refresh(&scope.prefix, Some(scope.endpoint()))
                .is_ok()
        );

        let mut changed_endpoint = input("s3://warehouse/data", 900, "changed");
        changed_endpoint.config.insert(
            CLIENT_REFRESH_CREDENTIALS_ENDPOINT.to_string(),
            "https://other.example.test/v1/credentials".to_string(),
        );
        let changed_endpoint = seed(vec![changed_endpoint]);
        assert!(
            changed_endpoint
                .refresh(&scope.prefix, Some(scope.endpoint()))
                .is_err()
        );
    }

    #[test]
    fn refresh_replaces_only_the_requested_scope() {
        let refreshed = seed(vec![
            input("s3://warehouse/a", 600, "a"),
            input("s3://warehouse/c", 700, "c"),
        ]);
        let a = refreshed.credentials[0].prefix.clone();
        let selected = refreshed
            .refresh(&a, Some("https://catalog.example.test/v1/credentials"))
            .unwrap()
            .into_entries();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].prefix(), &a);
    }

    /// FE renewal through the generation's REST endpoints (L27): both paths
    /// acquire with NovaRocks requests on the generation's one session, and
    /// a 401 stays a retryable request-layer failure (L17).
    mod rest_renewal {
        use std::collections::{BTreeMap, HashMap};
        use std::num::NonZeroU8;
        use std::sync::Arc;
        use std::time::Duration;

        use novarocks_connector_api::connector::{
            ConnectorVendedS3CredentialLeaseRefresher, VendedS3CredentialRefreshCallPolicy,
        };
        use novarocks_connector_types::ConnectorErrorKind;

        use super::PermittedSend;
        use crate::loaded_table::{
            IcebergAccessDelegation, IcebergRestLoadTableVendedS3LeaseRefresher,
            IcebergRestVendedS3LeaseRefresher, parse_rest_delegation,
        };
        use crate::rest_protocol::deferred::RestDelegation;
        use crate::rest_protocol::endpoints::RestEndpoints;
        use crate::rest_protocol::minimal_view::{RawStorageCredential, StorageCredentials};
        use crate::rest_protocol::test_server::{Reply, Script, TestServer};

        const PREFIX: &str = "s3://warehouse/db/t";
        const TABLE_UUID: &str = "6f0b1b2e-9c4a-4d2e-8f6a-0a1b2c3d4e5f";

        fn far_future_ms() -> String {
            (std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
                + 3_600_000)
                .to_string()
        }

        fn credential_config(refresh_endpoint: Option<&str>) -> BTreeMap<String, String> {
            let mut config = BTreeMap::from([
                ("s3.access-key-id".to_string(), "AKIA-renewed".to_string()),
                ("s3.secret-access-key".to_string(), "secret".to_string()),
                ("s3.session-token".to_string(), "session".to_string()),
                (
                    "s3.session-token-expires-at-ms".to_string(),
                    far_future_ms(),
                ),
            ]);
            if let Some(endpoint) = refresh_endpoint {
                config.insert(
                    "client.refresh-credentials-endpoint".to_string(),
                    endpoint.to_string(),
                );
            }
            config
        }

        fn seed(
            refresh_endpoint: Option<&str>,
        ) -> crate::loaded_table::IcebergVendedCredentialLeaseSeed {
            let delegation = RestDelegation::new(StorageCredentials::Present(vec![
                RawStorageCredential::from_decoded(
                    PREFIX.to_string(),
                    credential_config(refresh_endpoint),
                ),
            ]));
            match parse_rest_delegation(delegation).expect("vended seed") {
                IcebergAccessDelegation::Vended(seed) => seed,
                IcebergAccessDelegation::Static => panic!("static delegation"),
            }
        }

        fn credentials_json(refresh_endpoint: Option<&str>) -> serde_json::Value {
            serde_json::json!([{"prefix": PREFIX, "config": credential_config(refresh_endpoint)}])
        }

        fn policy() -> VendedS3CredentialRefreshCallPolicy {
            VendedS3CredentialRefreshCallPolicy::try_new(
                Duration::from_secs(5),
                NonZeroU8::new(2).expect("nonzero attempts"),
                Duration::from_millis(1),
                Arc::new(PermittedSend),
            )
            .expect("bounded policy")
        }

        fn generation(owner: &tokio::runtime::Runtime, server: &TestServer) -> Arc<RestEndpoints> {
            owner.block_on(async {
                crate::catalog_runtime::build_vended_rest_generation_for_test(
                    HashMap::from([("uri".to_string(), server.url())]),
                    None,
                    crate::iceberg::Runtime::try_current().expect("runtime"),
                )
                .await
                .expect("REST generation")
            })
        }

        #[test]
        fn separate_refresher_instances_keep_the_original_generation_acquisition_identity() {
            let server = TestServer::start(Script::new().on(
                "GET",
                "/v1/config",
                Reply::config(&[], &[], None),
            ));
            let endpoint = format!("{}/credentials", server.url());
            let (owner, runtime) = super::catalog_runtime();
            let endpoints = generation(&owner, &server);
            // A production lease follows a read on this original session.
            // Establish that same session in the fixture before routing its lease.
            let binding = owner
                .block_on(endpoints.binding())
                .expect("original REST session");
            let routed = crate::rest_protocol::routing::route_for_lease(
                &binding,
                &endpoints.route_admission(),
                crate::rest_protocol::routing::RouteTarget::CredentialsEndpoint(&endpoint),
            )
            .unwrap();
            let original_path =
                novarocks_connector_api::connector::CredentialRenewalPath::CredentialsEndpoint {
                    routing: routed,
                    table: novarocks_connector_api::connector::CredentialTableIdentity::try_new(
                        vec![std::sync::Arc::from("sales")],
                        std::sync::Arc::from("orders"),
                        std::sync::Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
                    )
                    .unwrap(),
                };
            let make = || {
                let observed = seed(Some(&endpoint));
                let scope = observed.refresh_scope().unwrap();
                let item = observed.credentials.into_iter().next().unwrap();
                let contribution = novarocks_connector_api::connector::VendedS3CredentialLeaseContribution::try_new(
                    item.binding(novarocks_connector_types::CredentialSetId::new(),0),vec![item.into_entry().unwrap()],None)
                    .unwrap()
                    .with_renewal_path(original_path.clone())
                    .with_refresher(
                        endpoints.acquisition_owner(),
                        Arc::new(IcebergRestVendedS3LeaseRefresher::new(
                            Arc::clone(&endpoints),
                            runtime.clone(),
                            scope,
                        )),
                    )
                    .unwrap();
                contribution.into_parts_with_refresher().2.unwrap()
            };
            let first = make();
            let second = make();
            assert!(!Arc::ptr_eq(first.refresher(), second.refresher()));
            assert_eq!(first.identity(), second.identity());
            assert_eq!(first.identity().renewal_path(), Some(&original_path));
            assert_eq!(first.identity().prefixes().len(), 1);
            assert_eq!(first.identity().prefixes()[0].prefix(), Some(PREFIX));
            assert_eq!(
                endpoints.acquisition_owner(),
                Arc::clone(&endpoints).acquisition_owner()
            );
            let another_generation_owner = generation(&owner, &server);
            assert_ne!(
                endpoints.acquisition_owner(),
                another_generation_owner.acquisition_owner()
            );
            assert_eq!(
                server.count("GET", "/credentials"),
                0,
                "forming keys does not acquire"
            );
        }

        #[test]
        fn credentials_endpoint_renewal_uses_the_generation_session() {
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on(
                        "GET",
                        "/credentials",
                        Reply::json(
                            200,
                            &serde_json::json!({"storage-credentials": credentials_json(None)}),
                        ),
                    ),
            );
            let endpoint = format!("{}/credentials", server.url());
            let (owner, runtime) = super::catalog_runtime();
            let endpoints = generation(&owner, &server);
            let scope = seed(Some(&endpoint))
                .refresh_scope()
                .expect("refresh scope");
            let refresher = IcebergRestVendedS3LeaseRefresher::new(endpoints, runtime, scope);

            refresher
                .refresh_vended_s3_credentials(policy())
                .expect("renewed");

            let renewals = server.requests_to("GET", "/credentials");
            assert_eq!(renewals.len(), 1);
            assert_eq!(
                renewals[0].header("x-iceberg-access-delegation"),
                Some("vended-credentials")
            );
            assert_eq!(server.count("GET", "/v1/config"), 1);
        }

        #[test]
        fn load_table_renewal_checks_the_uuid_from_the_minimal_view() {
            let metadata = serde_json::json!({"table-uuid": TABLE_UUID, "snapshots": []});
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on(
                        "GET",
                        "/v1/namespaces/db/tables/t",
                        Reply::json(
                            200,
                            &serde_json::json!({
                                "metadata-location": "s3://warehouse/db/t/metadata/1.json",
                                "metadata": metadata,
                                "storage-credentials": credentials_json(None),
                            }),
                        ),
                    ),
            );
            let (owner, runtime) = super::catalog_runtime();
            let endpoints = generation(&owner, &server);
            let table = crate::iceberg::TableIdent::new(
                crate::iceberg::NamespaceIdent::new("db".to_string()),
                "t".to_string(),
            );
            let scope = seed(None).load_table_refresh_scope();

            IcebergRestLoadTableVendedS3LeaseRefresher::new(
                Arc::clone(&endpoints),
                runtime.clone(),
                table.clone(),
                uuid::Uuid::parse_str(TABLE_UUID).unwrap(),
                scope,
            )
            .refresh_vended_s3_credentials(policy())
            .expect("renewed");
            let Err(other) = IcebergRestLoadTableVendedS3LeaseRefresher::new(
                endpoints,
                runtime,
                table,
                uuid::Uuid::new_v4(),
                seed(None).load_table_refresh_scope(),
            )
            .refresh_vended_s3_credentials(policy()) else {
                panic!("another table incarnation must be refused");
            };
            assert!(!other.retryable_before_progress());

            let loads = server.requests_to("GET", "/v1/namespaces/db/tables/t");
            assert_eq!(loads.len(), 2);
            assert!(loads.iter().all(|request| {
                request.header("x-iceberg-access-delegation") == Some("vended-credentials")
            }));
        }

        #[test]
        fn a_401_renewal_is_retried_and_stays_a_request_layer_failure() {
            let server = TestServer::start(
                Script::new()
                    .on("GET", "/v1/config", Reply::config(&[], &[], None))
                    .on("GET", "/credentials", Reply::status(401)),
            );
            let endpoint = format!("{}/credentials", server.url());
            let (owner, runtime) = super::catalog_runtime();
            let endpoints = generation(&owner, &server);
            let scope = seed(Some(&endpoint))
                .refresh_scope()
                .expect("refresh scope");

            let Err(error) = IcebergRestVendedS3LeaseRefresher::new(endpoints, runtime, scope)
                .refresh_vended_s3_credentials(policy())
            else {
                panic!("a 401 renewal must fail");
            };

            assert_eq!(error.kind(), ConnectorErrorKind::Unavailable);
            assert!(error.retryable_before_progress());
            assert_eq!(
                server.count("GET", "/credentials"),
                2,
                "retried within the policy"
            );
        }
    }
}
