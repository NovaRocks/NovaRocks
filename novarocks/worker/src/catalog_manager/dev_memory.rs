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

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use novarocks_connector_api::connector::{
    DevMemoryCatalogDefinition, DevMemoryCatalogDefinitionError,
};
use novarocks_connector_types::{CatalogHandle, CatalogProperties};
use novarocks_execution_types::CatalogManagementMode;

/// The exact uncredentialed definitions for one admitted development
/// Participation. Validate the entire set before acquiring any Ready lease or
/// calling a Provider for a cold binding.
pub struct DevMemoryCatalogDefinitions(BTreeMap<CatalogHandle, DevMemoryCatalogDefinition>);

impl DevMemoryCatalogDefinitions {
    pub fn try_new(
        local_mode: CatalogManagementMode,
        required: &BTreeSet<CatalogHandle>,
        definitions: impl IntoIterator<Item = CatalogProperties>,
    ) -> Result<Self, DevMemoryCatalogSetError> {
        if !cfg!(novarocks_dev_controls) || local_mode != CatalogManagementMode::DevMemory {
            return Err(DevMemoryCatalogSetError::DisallowedMode);
        }
        let mut checked = BTreeMap::new();
        for raw in definitions {
            let handle = required
                .get(raw.handle())
                .ok_or(DevMemoryCatalogSetError::UnexpectedHandle)?;
            let entry = DevMemoryCatalogDefinition::try_new(handle, raw)
                .map_err(DevMemoryCatalogSetError::InvalidDefinition)?;
            if checked.insert(handle.clone(), entry).is_some() {
                return Err(DevMemoryCatalogSetError::DuplicateHandle);
            }
        }
        if checked.len() != required.len() {
            return Err(DevMemoryCatalogSetError::MissingHandle);
        }
        Ok(Self(checked))
    }

    pub fn into_install_properties(self) -> impl ExactSizeIterator<Item = CatalogProperties> {
        self.0
            .into_values()
            .map(DevMemoryCatalogDefinition::into_properties)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DevMemoryCatalogSetError {
    DisallowedMode,
    UnexpectedHandle,
    DuplicateHandle,
    MissingHandle,
    InvalidDefinition(DevMemoryCatalogDefinitionError),
}

impl fmt::Display for DevMemoryCatalogSetError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DisallowedMode => {
                formatter.write_str("This backend does not admit development catalog definitions")
            }
            Self::UnexpectedHandle => {
                formatter.write_str("Development catalog definition has an unexpected handle")
            }
            Self::DuplicateHandle => {
                formatter.write_str("Development catalog definition repeats a handle")
            }
            Self::MissingHandle => {
                formatter.write_str("Development catalog definition is missing a required handle")
            }
            Self::InvalidDefinition(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for DevMemoryCatalogSetError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(novarocks_dev_controls)]
    fn properties(version: u8, poison: bool) -> CatalogProperties {
        use novarocks_connector_types::{
            CatalogProperty, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
        };
        let mut properties = vec![
            CatalogProperty::new("iceberg.catalog.type", "rest").unwrap(),
            CatalogProperty::new("uri", "http://rest.example").unwrap(),
        ];
        if poison {
            properties.push(CatalogProperty::new("rest.auth.type", "NONE").unwrap());
        }
        CatalogProperties::new(
            CatalogHandle::new(
                ConnectorInstanceId::parse("shared-name").unwrap(),
                CatalogVersion::from_bytes([version; 32]),
            ),
            ConnectorProviderId::parse("iceberg").unwrap(),
            1,
            properties,
            Vec::new(),
        )
        .unwrap()
    }

    #[test]
    fn static_role_denies_development_definition_input_before_processing_it() {
        let invalid =
            std::iter::once_with(|| panic!("static role inspected a development definition"));
        assert_eq!(
            DevMemoryCatalogDefinitions::try_new(
                CatalogManagementMode::Static,
                &BTreeSet::new(),
                invalid
            )
            .err(),
            Some(DevMemoryCatalogSetError::DisallowedMode),
        );
    }

    #[cfg(not(novarocks_dev_controls))]
    #[test]
    fn release_build_denies_development_mode_before_processing_it() {
        let invalid =
            std::iter::once_with(|| panic!("release build inspected a development definition"));
        assert_eq!(
            DevMemoryCatalogDefinitions::try_new(
                CatalogManagementMode::DevMemory,
                &BTreeSet::new(),
                invalid
            )
            .err(),
            Some(DevMemoryCatalogSetError::DisallowedMode),
        );
    }

    #[cfg(novarocks_dev_controls)]
    #[test]
    fn requires_all_exact_definitions_before_enabling_installation() {
        let old = properties(1, false);
        let new = properties(2, false);
        let poisoned = properties(3, true);
        let expected = BTreeSet::from([old.handle().clone(), new.handle().clone()]);
        let admitted = DevMemoryCatalogDefinitions::try_new(
            CatalogManagementMode::DevMemory,
            &expected,
            [new.clone(), old.clone()],
        )
        .unwrap();
        assert_eq!(
            admitted.into_install_properties().collect::<Vec<_>>(),
            [old.clone(), new.clone()]
        );
        assert_eq!(
            DevMemoryCatalogDefinitions::try_new(
                CatalogManagementMode::DevMemory,
                &expected,
                [old.clone(), old.clone()],
            )
            .err(),
            Some(DevMemoryCatalogSetError::DuplicateHandle),
        );
        assert_eq!(
            DevMemoryCatalogDefinitions::try_new(
                CatalogManagementMode::DevMemory,
                &expected,
                [old.clone()],
            )
            .err(),
            Some(DevMemoryCatalogSetError::MissingHandle),
        );
        assert_eq!(
            DevMemoryCatalogDefinitions::try_new(
                CatalogManagementMode::DevMemory,
                &expected,
                [old.clone(), poisoned.clone()],
            )
            .err(),
            Some(DevMemoryCatalogSetError::UnexpectedHandle),
        );
        let expected = BTreeSet::from([old.handle().clone(), poisoned.handle().clone()]);
        assert_eq!(
            DevMemoryCatalogDefinitions::try_new(
                CatalogManagementMode::DevMemory,
                &expected,
                [old, poisoned],
            )
            .err(),
            Some(DevMemoryCatalogSetError::InvalidDefinition(
                DevMemoryCatalogDefinitionError::UnadmittedProperty
            )),
        );
    }
}
