// SPDX-License-Identifier: Apache-2.0

//! Exact local installation. Only a coordinator owns HMS clients and policies.
// Design: ADR-0484 (docs/adr/ADR-0484-bind-hive-discovery-to-the-installed-catalog.md)
use crate::{CONNECTOR_NAME, properties::Config};
use futures::future::BoxFuture;
use novarocks_access_control::ConnectorAccessControl;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogProperties,
    ConnectorControlRuntimeId, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use novarocks_hive_metastore::Client;
use std::{collections::BTreeMap, sync::Arc};
fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "Hive table scans are not supported",
    )
}
impl ConnectorScanPlanning for Catalog {
    fn catalog_name(&self) -> &CatalogName {
        &self.key.catalog_name
    }
    fn begin_scan(
        &self,
        _table: &ConnectorTableHandle,
        _request: ConnectorBeginScanRequest,
    ) -> Result<ConnectorScan, ConnectorError> {
        Err(unsupported())
    }
    fn plan_splits(
        &self,
        _scan: &ConnectorScanHandle,
        _request: ConnectorSplitPlanningRequest,
    ) -> Result<ConnectorSplitPlanningResult, ConnectorError> {
        Err(unsupported())
    }
}

impl ConnectorExecutionDistribution for Catalog {
    fn declaration(
        &self,
        context: &ConnectorRequestContext,
    ) -> Result<LocalConnectorBinding, ConnectorError> {
        context.original_operation_control().check_active()?;
        LocalConnectorBinding::try_new(
            connector_name(),
            self.key.catalog_name(),
            self.key.incarnation(),
            "default",
        )
    }
}

pub(crate) struct Catalog {
    pub(crate) key: LocalConnectorBindingKey,
    pub(crate) runtime: ConnectorControlRuntimeId,
    pub(crate) client: Arc<Client>,
    pub(crate) precision: &'static str,
}

#[derive(Clone, Default)]
pub struct Factory {
    pub catalogs: BTreeMap<CatalogHandle, Arc<Config>>,
    pub policies: BTreeMap<CatalogHandle, Arc<dyn ConnectorAccessControl>>,
}

impl Factory {
    fn config(&self, p: &CatalogProperties) -> Result<Arc<Config>, ConnectorMaterializationError> {
        self.catalogs
            .get(p.handle())
            .filter(|_| {
                p.connector_name().as_str() == CONNECTOR_NAME
                    && p.execution_properties().is_empty()
                    && p.credential_bindings().is_empty()
            })
            .cloned()
            .ok_or_else(|| invalid_definition("Hive requires an exact role-local static catalog"))
    }
}
impl ConnectorExecutionRoleBindingFactory for Factory {
    fn connector_name(&self) -> ConnectorName {
        connector_name()
    }
    fn bind(
        &self,
        p: &NormalizedCatalogProperties,
    ) -> Result<ConnectorExecutionRoleBinding, ConnectorMaterializationError> {
        self.config(p.as_catalog_properties())?;
        ConnectorExecutionRoleBinding::try_new(p.clone(), None, None).map_err(Into::into)
    }
}
impl ConnectorControlRoleBindingFactory for Factory {
    fn connector_name(&self) -> ConnectorName {
        connector_name()
    }
    fn normalize_and_validate(
        &self,
        p: CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        self.config(&p)?;
        NormalizedCatalogProperties::try_new(p).map_err(invalid_definition)
    }
    fn open_catalog(
        &self,
        _identity: CatalogScopeIdentity,
    ) -> Arc<dyn ConnectorCatalogControlFactory> {
        Arc::new(self.clone())
    }
}
impl ConnectorCatalogControlFactory for Factory {
    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        context: MaterializationContext,
    ) -> BoxFuture<'static, Result<ConnectorControlRoleBinding, ConnectorMaterializationError>>
    {
        let this = self.clone();
        Box::pin(async move {
            context.check_active()?;
            let properties_ref = properties.as_catalog_properties();
            let config = this.config(properties_ref)?;
            let incarnation =
                LocalConnectorBindingEpoch::from_bytes(uuid::Uuid::now_v7().into_bytes());
            let runtime = ConnectorControlRuntimeId::from_bytes(uuid::Uuid::now_v7().into_bytes());
            let descriptor = descriptor(properties_ref.handle());
            let policy = this
                .policies
                .get(properties_ref.handle())
                .cloned()
                .ok_or_else(|| invalid_definition("Missing Hive catalog policy"))?;
            let catalog = Arc::new(Catalog {
                key: LocalConnectorBindingKey {
                    catalog_name: descriptor.catalog_name.clone(),
                    incarnation,
                },
                runtime,
                precision: config.precision,
                client: config
                    .client
                    .clone()
                    .ok_or_else(|| invalid_definition("Missing Hive metastore client"))?,
            });
            let control = ConnectorControlBinding::try_new(
                descriptor,
                incarnation,
                runtime,
                catalog.clone(),
                catalog.clone(),
                catalog,
                None,
            )?
            .with_session_defaults(config.session_defaults())
            .with_catalog_properties(properties_ref.clone())?;
            ConnectorControlRoleBinding::try_new(policy, properties, Arc::new(control), None, None)
                .map_err(Into::into)
        })
    }
}
fn descriptor(handle: &CatalogHandle) -> CatalogConnectorBinding {
    CatalogConnectorBinding {
        connector_name: connector_name(),
        catalog_name: handle.catalog_name().clone(),
    }
}

fn connector_name() -> ConnectorName {
    ConnectorName::parse(CONNECTOR_NAME).expect("static Hive connector identity")
}

fn invalid_definition(detail: impl AsRef<str>) -> ConnectorMaterializationError {
    ConnectorMaterializationError::new(
        ConnectorMaterializationErrorClass::InvalidDefinition,
        ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
        detail,
    )
}
