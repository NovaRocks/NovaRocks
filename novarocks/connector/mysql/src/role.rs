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

//! Static deployments are installed by exact catalog generation on each role.
use crate::read::{Planning, Runtime, codec::Codec, pages};
use crate::{CONNECTOR_NAME, config::Config, metadata::Catalog};
use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::adapter::{
    PageSourceProviderFactoryAdapter, ReadRuntimeAdapter,
};
use novarocks_connector_api::connector::*;
use novarocks_connector_types::ConnectorReadBinding;
use novarocks_connector_types::{
    CatalogConnectorBinding, CatalogHandle, CatalogName, CatalogProperties,
    ConnectorControlRuntimeId, ConnectorError, ConnectorErrorKind, ConnectorName,
    ConnectorScanHandle, ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
    LocalConnectorBindingKey,
};
use std::{collections::BTreeMap, sync::Arc};
fn unsupported() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "MySQL requires typed connector reads",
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

#[derive(Default, Clone)]
pub struct Factory(pub Arc<BTreeMap<CatalogHandle, Arc<Config>>>);
impl Factory {
    fn config(&self, p: &CatalogProperties) -> Result<Arc<Config>, ConnectorMaterializationError> {
        self.0
            .get(p.handle())
            .filter(|_| {
                p.connector_name().as_str() == CONNECTOR_NAME
                    && p.execution_properties().is_empty()
                    && p.credential_bindings().is_empty()
            })
            .cloned()
            .ok_or_else(|| invalid_definition("MySQL requires an exact role-local static catalog"))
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
        let properties = p.as_catalog_properties();
        let config = self.config(properties)?;
        let adapter = ReadRuntimeAdapter::new(Arc::new(Runtime {
            binding: ConnectorReadBinding::new(properties.handle().clone(), connector_name()),
            catalog: None,
        }));
        let write = crate::write::execution(properties.handle(), config.clone());
        let read = ConnectorExecutionReadBinding::new(
            Arc::new(PageSourceProviderFactoryAdapter::new(
                adapter.clone(),
                Arc::new(pages::Factory {
                    config,
                    handle: properties.handle().clone(),
                }),
            )),
            Arc::new(Codec(adapter)),
        );
        ConnectorExecutionRoleBinding::try_new(p.clone(), Some(read), Some(write))
            .map_err(Into::into)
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
            let types = config.types;
            let mut defaults = config.pushdown.defaults();
            defaults.extend([
                (
                    "non_transactional_insert",
                    Public(Boolean(config.non_transactional_insert)),
                ),
                (
                    "non_transactional_merge",
                    Public(Boolean(config.non_transactional_merge)),
                ),
                ("write_batch_size", Public(Integer(config.batch_size))),
                ("write_parallelism", Public(Integer(config.parallelism))),
            ]);
            let catalog = Arc::new(Catalog::new(
                properties_ref.handle().clone(),
                LocalConnectorBindingKey {
                    catalog_name: descriptor.catalog_name.clone(),
                    incarnation,
                },
                runtime,
                config,
            ));
            use ConnectorSessionDefault::Public;
            use ConnectorSessionDefaultValue::{Boolean, Enum, Integer};
            let adapter = Arc::new(ReadRuntimeAdapter::new(Arc::new(Runtime {
                binding: ConnectorReadBinding::new(
                    properties_ref.handle().clone(),
                    connector_name(),
                ),
                catalog: Some(catalog.clone()),
            })));
            let read = ConnectorControlReadBinding::new(
                adapter.clone(),
                adapter.clone(),
                Some(Arc::new(Planning(adapter.clone()))),
                Arc::new(Codec((*adapter).clone())),
            );
            defaults.extend([
                ("decimal_mapping", Public(Enum(types.decimals))),
                ("decimal_default_scale", Public(Integer(types.scale.into()))),
                ("decimal_rounding_mode", Public(Enum(types.rounding))),
                ("unsupported_type_handling", Public(Enum(types.unsupported))),
            ]);
            let ddl = Arc::new(crate::ddl::Mutation::new(
                descriptor.clone(),
                catalog.clone(),
            ));
            let writer =
                crate::write::Control::new(properties_ref.handle(), catalog.clone(), ddl.clone());
            let write = writer.binding();
            let control = ConnectorControlBinding::try_new_with_all_capabilities_and_staged_create(
                descriptor,
                incarnation,
                runtime,
                catalog.clone(),
                catalog.clone(),
                catalog,
                Some(ddl),
                None,
                None,
                Some(writer.clone()),
                Some(writer),
                None,
            )?
            .with_session_defaults(defaults)
            .with_catalog_properties(properties_ref.clone())?;
            ConnectorControlRoleBinding::try_new(
                Arc::new(novarocks_access_control_rules::AllowAll),
                properties,
                Arc::new(control),
                Some(read),
                Some(write),
            )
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
    ConnectorName::parse(CONNECTOR_NAME).expect("static MySQL connector identity")
}

fn invalid_definition(detail: impl AsRef<str>) -> ConnectorMaterializationError {
    ConnectorMaterializationError::new(
        ConnectorMaterializationErrorClass::InvalidDefinition,
        ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
        detail,
    )
}
