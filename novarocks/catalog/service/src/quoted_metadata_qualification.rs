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

//! Statement-local observation and planning-pin custody for quoted metadata.

use std::collections::BTreeMap;

use crate::{
    CatalogApplicationError, CatalogApplicationErrorKind, CatalogApplicationPort,
    CatalogConfigurationAdmission, CatalogConfigurationObservation, CatalogRuntimeObservation,
};
use novarocks_connector_api::connector::{ConnectorControlPlanningPin, ConnectorControlResolver};
use novarocks_connector_types::{CatalogName, ConnectorError, LocalConnectorBindingKey};

/// The first observation of one demanded catalog within the original statement.
/// A readiness answer only establishes eligibility for the pure SQL collector.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum CatalogQualificationObservation {
    Absent,
    Unavailable,
    Ready(QualifiedCatalogRead),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QualifiedCatalogRead {
    pub(crate) can_redirect: bool,
    runtime: CatalogRuntimeObservation,
    binding: LocalConnectorBindingKey,
}

#[derive(Debug)]
pub(crate) enum CatalogReadFenceError {
    Catalog(CatalogApplicationError),
    Connector(ConnectorError),
}

#[derive(Default)]
pub(crate) struct CatalogQualificationBook {
    observations: BTreeMap<CatalogName, CatalogQualificationObservation>,
}

impl CatalogQualificationBook {
    /// Call only for exact candidates from the SQL prepass, using its resolved
    /// catalog ID. The same book serves the root and all stored definitions.
    /// Absence and unavailability remain frozen even if the runtime later
    /// becomes ready. This method does not retain a planning pin or enter a connector.
    pub(crate) fn observe(
        &mut self,
        selected_catalog_name: &CatalogName,
        catalogs: Option<&dyn CatalogApplicationPort>,
    ) -> Result<&CatalogQualificationObservation, CatalogApplicationError> {
        use std::collections::btree_map::Entry;
        Ok(
            match self.observations.entry(selected_catalog_name.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let observation = match catalogs
                        .map(|app| app.admit_catalog_configuration(selected_catalog_name))
                    {
                        Some(CatalogConfigurationAdmission::Ready(observation)) => {
                            CatalogQualificationObservation::Ready(
                                QualifiedCatalogRead::from_observation(
                                    selected_catalog_name,
                                    observation,
                                )?,
                            )
                        }
                        Some(CatalogConfigurationAdmission::Absent) => {
                            CatalogQualificationObservation::Absent
                        }
                        Some(CatalogConfigurationAdmission::Unavailable { .. }) | None => {
                            CatalogQualificationObservation::Unavailable
                        }
                    };
                    entry.insert(observation)
                }
            },
        )
    }

    pub(crate) fn contains(&self, selected_catalog_name: &CatalogName) -> bool {
        self.observations.contains_key(selected_catalog_name)
    }

    pub(crate) fn selected_read(
        &self,
        binding: &LocalConnectorBindingKey,
    ) -> Result<&QualifiedCatalogRead, CatalogApplicationError> {
        match self.observations.get(&binding.catalog_name) {
            Some(CatalogQualificationObservation::Ready(read)) if &read.binding == binding => {
                Ok(read)
            }
            _ => Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Conflict,
                "metadata alias qualification differs from the statement's first catalog observation",
            )),
        }
    }
}

pub(crate) fn can_redirect(
    defaults: &novarocks_connector_api::connector::ConnectorSessionDefaults,
) -> bool {
    use novarocks_connector_api::connector::{
        ConnectorSessionDefault as D, ConnectorSessionDefaultValue::RedirectCatalog,
    };
    defaults.values().any(|default| {
        matches!(
            default,
            D::Public(RedirectCatalog(_)) | D::Private(RedirectCatalog(_))
        )
    })
}

impl QualifiedCatalogRead {
    fn from_observation(
        selected_catalog_name: &CatalogName,
        observation: CatalogConfigurationObservation,
    ) -> Result<Self, CatalogApplicationError> {
        if observation.runtime.catalog_name != *selected_catalog_name
            || observation.binding_key.catalog_name != *selected_catalog_name
        {
            return Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Internal,
                "catalog configuration observation returned another catalog",
            ));
        }
        Ok(Self {
            can_redirect: can_redirect(&observation.session_defaults),
            runtime: observation.runtime,
            binding: observation.binding_key,
        })
    }

    pub(crate) fn sql_qualification(&self) -> novarocks_sql::compiler::CatalogQualification {
        novarocks_sql::compiler::CatalogQualification::Ready {
            connector: self.runtime.connector_name.clone(),
            binding: self.binding.clone(),
        }
    }

    /// Keep this exact pin for the ConnectorReadAlias request and the completed
    /// binding. A connector loader called with this pin has no acquire step.
    pub(crate) fn acquire_for_read(
        &self,
        bind: impl FnOnce(&CatalogRuntimeObservation) -> Result<(), &'static str>,
        catalogs: &dyn CatalogApplicationPort,
        controls: &dyn ConnectorControlResolver,
    ) -> Result<ConnectorControlPlanningPin, CatalogReadFenceError> {
        self.verify_current(catalogs)
            .map_err(CatalogReadFenceError::Catalog)?;
        // Only a selected alias, redirection probe or table_changes call binds the
        // catalog. The SQL prepass can also observe names it never uses.
        bind(&self.runtime).map_err(|message| {
            CatalogReadFenceError::Catalog(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Conflict,
                message,
            ))
        })?;
        let pin = controls
            .acquire_current(&self.runtime.catalog_name)
            .map_err(CatalogReadFenceError::Connector)?;
        self.verify_pin(&pin)
            .map_err(CatalogReadFenceError::Catalog)?;
        self.verify_current(catalogs)
            .map_err(CatalogReadFenceError::Catalog)?;
        Ok(pin)
    }

    /// A memoized success borrows its original pin and runs the same check
    /// without acquiring a new pin. Failed memos keep their original cause.
    pub(crate) fn verify_pin(
        &self,
        pin: &ConnectorControlPlanningPin,
    ) -> Result<(), CatalogApplicationError> {
        let descriptor = pin.binding().descriptor();
        if descriptor.catalog_name != self.runtime.catalog_name
            || descriptor.connector_name != self.runtime.connector_name
            || pin.binding().incarnation() != self.binding.incarnation
        {
            return Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Conflict,
                "metadata alias planning pin differs from the selected catalog binding",
            ));
        }
        Ok(())
    }

    /// Call again after the original owner accepts a successful materialization.
    /// Failures from the original connector read retain their original ordering.
    pub(crate) fn verify_current(
        &self,
        catalogs: &dyn CatalogApplicationPort,
    ) -> Result<(), CatalogApplicationError> {
        let selected_catalog_name = &self.runtime.catalog_name;
        let current = Self::from_observation(
            selected_catalog_name,
            catalogs
                .admit_catalog_configuration(selected_catalog_name)
                .require_ready(selected_catalog_name)?,
        )?;
        if &current != self {
            return Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Conflict,
                "catalog generation changed while resolving a metadata alias",
            ));
        }
        Ok(())
    }
}
