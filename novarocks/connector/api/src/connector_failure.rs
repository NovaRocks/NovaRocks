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

//! Projection of this crate's frozen Connector contract failures.
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use std::num::NonZeroU16;

#[repr(u16)]
enum ContractReason {
    DuplicateManifest = 140,
    EmptyManifestEntry = 141,
    DuplicateDefinition = 142,
    MissingDefinition = 143,
    UnexpectedDefinition = 144,
    CapabilityMismatch = 145,
    MissingConnector = 146,
    ReadUnavailable = 147,
    WriteUnavailable = 148,
}

fn fact(reason: ContractReason, class: FailureClass) -> FailureFact {
    FailureFact::new(
        class,
        FailureReason::new(domain::CONNECTOR, NonZeroU16::new(reason as u16).unwrap()),
    )
}

impl FailureProjection for crate::PureConnectorCatalogError {
    fn failure_fact(&self) -> FailureFact {
        use crate::PureConnectorCatalogError as E;
        match self {
            E::Control(source) => source.failure_fact(),
            E::DuplicateManifest(_) => {
                fact(ContractReason::DuplicateManifest, FailureClass::Invariant)
            }
            E::EmptyManifestEntry(_) => {
                fact(ContractReason::EmptyManifestEntry, FailureClass::Invariant)
            }
            E::DuplicateDefinition(_) => {
                fact(ContractReason::DuplicateDefinition, FailureClass::Invariant)
            }
            E::MissingDefinition(_) => {
                fact(ContractReason::MissingDefinition, FailureClass::Invariant)
            }
            E::UnexpectedDefinition(_) => fact(
                ContractReason::UnexpectedDefinition,
                FailureClass::Invariant,
            ),
            E::CapabilityMismatch(_) => {
                fact(ContractReason::CapabilityMismatch, FailureClass::Invariant)
            }
            E::MissingConnector(_) => {
                fact(ContractReason::MissingConnector, FailureClass::Dependency)
            }
            E::ReadUnavailable(_) => {
                fact(ContractReason::ReadUnavailable, FailureClass::Unsupported)
            }
            E::WriteUnavailable(_) | E::WriteLayoutUnavailable(_) => {
                fact(ContractReason::WriteUnavailable, FailureClass::Unsupported)
            }
        }
    }
}
impl<E: std::error::Error + FailureProjection + 'static> FailureProjection
    for crate::PureConnectorProgramError<E>
{
    fn failure_fact(&self) -> FailureFact {
        match self {
            Self::Catalog(source) => source.failure_fact(),
            Self::Contract(source) => source.failure_fact(),
            Self::Connector(source) => source.failure_fact(),
            Self::Control(source) => source.failure_fact(),
        }
    }
}
#[cfg(test)]
mod pure_connector_projection_tests {
    use super::*;
    use std::{convert::Infallible, error::Error};
    #[test]
    fn absent_connector_remains_dependency_while_declared_capability_refusals_keep_their_reasons() {
        let connector = novarocks_connector_types::ConnectorName::parse("iceberg").unwrap();
        for (source, class, code) in [
            (
                crate::PureConnectorCatalogError::MissingConnector(connector.clone()),
                FailureClass::Dependency,
                146,
            ),
            (
                crate::PureConnectorCatalogError::ReadUnavailable(connector.clone()),
                FailureClass::Unsupported,
                147,
            ),
            (
                crate::PureConnectorCatalogError::WriteUnavailable(connector),
                FailureClass::Unsupported,
                148,
            ),
        ] {
            let fact = source.failure_fact();
            assert_eq!(fact.class(), class);
            assert_eq!(fact.reason().code(), code);
            let wrapper = crate::PureConnectorProgramError::<Infallible>::Catalog(source);
            assert_eq!(wrapper.failure_fact(), fact);
            assert!(
                wrapper
                    .source()
                    .unwrap()
                    .is::<crate::PureConnectorCatalogError>()
            );
        }
    }

    #[test]
    fn installed_catalog_invariant_and_unavailable_connector_are_distinct_original_facts() {
        let connector = novarocks_connector_types::ConnectorName::parse("iceberg").unwrap();
        for source in [
            crate::PureConnectorCatalogError::MissingDefinition(connector.clone()),
            crate::PureConnectorCatalogError::MissingConnector(connector),
        ] {
            let expected = source.failure_fact();
            let invariant = matches!(
                source,
                crate::PureConnectorCatalogError::MissingDefinition(_)
            );
            let error = crate::PureConnectorProgramError::<Infallible>::Catalog(source);
            assert_eq!(error.failure_fact(), expected);
            assert_eq!(
                expected.class(),
                if invariant {
                    FailureClass::Invariant
                } else {
                    FailureClass::Dependency
                }
            );
            assert!(
                error
                    .source()
                    .unwrap()
                    .is::<crate::PureConnectorCatalogError>()
            );
        }
        let original = novarocks_scalar_types::CompileControlError::Cancelled;
        let error = novarocks_connector_types::PureConnectorCompileError::<Infallible>::Control(
            original.clone(),
        );
        assert_eq!(error.failure_fact(), original.failure_fact());
        assert_eq!(error.source().unwrap().downcast_ref(), Some(&original));
    }
}
