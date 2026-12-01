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

//! Immutable catalog permissions for one Participation and its Tasks.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use novarocks_execution_contract::failure::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_execution_contract::{CatalogManagementMode, CodecOwnedContent, TaskFailureCategory};
use novarocks_proto_codec::FieldPath;
use novarocks_proto_codec::catalog::ParticipationCatalogAssignment;
use novarocks_spi::connector::{
    CatalogHandle, CatalogProperties, ConnectorError, ConnectorErrorKind, ConnectorStorageResolver,
    CredentialLeaseDescriptor, ResolvedVendedS3Access, StorageAccessRequest,
};
use novarocks_task_codec::domain::CatalogBindingWire;
use novarocks_worker::{DevMemoryCatalogDefinitions, HostRejection, StaticCatalogDefinitionError};

pub(super) enum CatalogInstallation {
    Legacy(Vec<CatalogProperties>),
    Static(Arc<[CatalogHandle]>),
    DevMemory(Arc<[CatalogHandle]>, DevMemoryCatalogDefinitions),
}

impl CatalogInstallation {
    pub(super) fn decode(
        payload: &dyn CodecOwnedContent,
        local_mode: Option<CatalogManagementMode>,
    ) -> Result<Self, HostRejection> {
        let catalog = CatalogBindingWire::from_content(payload)
            .ok_or_else(|| rejection(CatalogAuthorityFailure::Carrier))?;
        match (local_mode, catalog) {
            (None, CatalogBindingWire::Legacy(_)) => {
                crate::task_shared_facts::catalog_bindings(payload).map(Self::Legacy)
            }
            (Some(local_mode), CatalogBindingWire::Managed(raw)) => {
                let assigned = ParticipationCatalogAssignment::from_proto(
                    raw,
                    FieldPath::root("catalog_assignment"),
                )
                .map_err(|error| {
                    HostRejection::from_domain(TaskFailureCategory::Protocol, error)
                })?;
                if assigned.mode() != local_mode {
                    return Err(rejection(CatalogAuthorityFailure::Mode));
                }
                match assigned {
                    ParticipationCatalogAssignment::Static(handles) => {
                        Ok(Self::Static(handles.into()))
                    }
                    ParticipationCatalogAssignment::DevMemory {
                        required,
                        definitions,
                    } => {
                        let expected = required.iter().cloned().collect::<BTreeSet<_>>();
                        let definitions = DevMemoryCatalogDefinitions::try_new(
                            local_mode,
                            &expected,
                            definitions
                                .into_iter()
                                .map(|definition| definition.into_properties()),
                        )
                        .map_err(|_| rejection(CatalogAuthorityFailure::DevelopmentDefinition))?;
                        Ok(Self::DevMemory(required.into(), definitions))
                    }
                }
            }
            _ => Err(rejection(CatalogAuthorityFailure::Mode)),
        }
    }

    pub(super) fn authority(&self) -> Option<CatalogAuthority> {
        match self {
            Self::Legacy(_) => None,
            Self::Static(handles) => Some(CatalogAuthority {
                mode: CatalogManagementMode::Static,
                handles: Arc::clone(handles),
            }),
            Self::DevMemory(handles, _) => Some(CatalogAuthority {
                mode: CatalogManagementMode::DevMemory,
                handles: Arc::clone(handles),
            }),
        }
    }
}

#[derive(Clone)]
pub(super) struct CatalogAuthority {
    pub(super) mode: CatalogManagementMode,
    pub(super) handles: Arc<[CatalogHandle]>,
}

impl CatalogAuthority {
    pub(super) fn validate_credential_owners(
        &self,
        leases: &[CredentialLeaseDescriptor],
    ) -> Result<(), HostRejection> {
        if (self.mode == CatalogManagementMode::DevMemory && !leases.is_empty())
            || leases
                .iter()
                .any(|lease| self.handles.binary_search(lease.owner()).is_err())
        {
            return Err(rejection(CatalogAuthorityFailure::CredentialOwner));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) enum CatalogAuthorityFailure {
    Carrier,
    Mode,
    DevelopmentDefinition,
    CredentialOwner,
    Static(StaticCatalogDefinitionError),
    TaskSubset,
    CompiledBindings,
}

impl fmt::Display for CatalogAuthorityFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Carrier => formatter.write_str("Participation catalog binding is not codec-produced"),
            Self::Mode => formatter.write_str("Participation catalog assignment mode differs from the backend's deployment"),
            Self::DevelopmentDefinition => formatter.write_str("Participation contains an inadmissible development catalog definition"),
            Self::CredentialOwner => formatter.write_str("A credential lease owner is outside this Participation's catalog authority"),
            Self::Static(cause) => cause.fmt(formatter),
            Self::TaskSubset => formatter.write_str("Task catalog handles are absent or outside their Participation's authority"),
            Self::CompiledBindings => formatter.write_str("Task catalog handles differ from its compiled scan, writer or write layout bindings"),
        }
    }
}

impl std::error::Error for CatalogAuthorityFailure {}
impl FailureProjection for CatalogAuthorityFailure {
    fn failure_fact(&self) -> FailureFact {
        let code = match self {
            Self::Static(
                StaticCatalogDefinitionError::Missing(_)
                | StaticCatalogDefinitionError::VersionMismatch { .. },
            ) => {
                return FailureFact::new(
                    FailureClass::Dependency,
                    novarocks_execution_contract::descriptor::CATALOG_NOT_AVAILABLE_REASON,
                );
            }
            Self::Carrier => 9016,
            Self::Mode => 9017,
            Self::DevelopmentDefinition => 9018,
            Self::CredentialOwner => 9019,
            Self::Static(_) => 9020,
            Self::TaskSubset => 9021,
            Self::CompiledBindings => 9022,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::NATIVE, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

pub(super) fn rejection(source: CatalogAuthorityFailure) -> HostRejection {
    let category = if matches!(
        &source,
        CatalogAuthorityFailure::Static(
            StaticCatalogDefinitionError::Missing(_)
                | StaticCatalogDefinitionError::VersionMismatch { .. }
        )
    ) {
        TaskFailureCategory::Execution
    } else {
        TaskFailureCategory::Protocol
    };
    HostRejection::from_domain(category, source)
}

pub(super) fn validate_compiled_task_catalogs(
    program: &novarocks_local_program::LocalProgram,
    declared: &[CatalogHandle],
) -> Result<(), HostRejection> {
    use novarocks_local_program::ProgramNodeKind;

    let mut actual = BTreeSet::new();
    for node in program.graph().nodes() {
        match node.kind() {
            ProgramNodeKind::Scan { source, .. } => {
                if let Some(recipe) = source.compiled() {
                    actual.insert(recipe.frozen().scan().recipe().binding().catalog_handle());
                }
            }
            ProgramNodeKind::WriteLayoutKey { recipe, .. } => {
                actual.insert(recipe.draft().binding().catalog_handle());
            }
            _ => {}
        }
    }
    for recipe in program.write_recipes().values() {
        actual.insert(recipe.draft().binding().catalog_handle());
    }
    if !actual.into_iter().eq(declared.iter()) {
        return Err(rejection(CatalogAuthorityFailure::CompiledBindings));
    }
    Ok(())
}

pub(super) struct TaskCatalogStorageResolver {
    pub(super) handles: Arc<[CatalogHandle]>,
    pub(super) participation: Arc<dyn ConnectorStorageResolver>,
}

impl ConnectorStorageResolver for TaskCatalogStorageResolver {
    fn resolve_vended_s3(
        &self,
        request: &StorageAccessRequest,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        if self.handles.binary_search(request.owner()).is_err() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "vended storage access is unavailable for this Task's catalog",
            ));
        }
        self.participation.resolve_vended_s3(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_proto_models::catalog::{
        CatalogHandles, CatalogSet, ParticipationCatalogAssignment as WireAssignment,
        participation_catalog_assignment::Mode,
    };
    use novarocks_spi::connector::{CatalogVersion, ConnectorInstanceId};
    use novarocks_task_codec::domain::{MANAGED_CATALOG_DOMAIN_TAG, WireContent};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn handle(name: &str, version: u8) -> CatalogHandle {
        CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical(name).unwrap(),
            CatalogVersion::from_bytes([version; 32]),
        )
    }

    #[test]
    fn managed_and_legacy_catalog_modes_are_explicit() {
        let static_assignment = WireContent::new(
            MANAGED_CATALOG_DOMAIN_TAG,
            WireAssignment {
                mode: Some(Mode::StaticHandles(CatalogHandles::default())),
            },
        );
        let incumbent = WireContent::new(b"incumbent-test", CatalogSet::default());
        assert!(CatalogInstallation::decode(&incumbent, None).is_ok());
        assert!(CatalogInstallation::decode(&static_assignment, None).is_err());
        assert!(
            CatalogInstallation::decode(&incumbent, Some(CatalogManagementMode::Static)).is_err()
        );
        assert!(
            CatalogInstallation::decode(&static_assignment, Some(CatalogManagementMode::DevMemory))
                .is_err()
        );
        let binding =
            CatalogInstallation::decode(&static_assignment, Some(CatalogManagementMode::Static))
                .unwrap();
        assert!(binding.authority().unwrap().handles.is_empty());
    }

    #[test]
    fn a_task_rejects_neighbour_catalog_and_wrong_generation_before_storage_resolve() {
        struct CountingResolver(Arc<AtomicUsize>);
        impl ConnectorStorageResolver for CountingResolver {
            fn resolve_vended_s3(
                &self,
                _request: &StorageAccessRequest,
            ) -> Result<ResolvedVendedS3Access, ConnectorError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Err(ConnectorError::new(
                    ConnectorErrorKind::Unavailable,
                    "test resolver reached",
                ))
            }
        }
        let alpha = handle("alpha", 1);
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = TaskCatalogStorageResolver {
            handles: Arc::from([alpha.clone()]),
            participation: Arc::new(CountingResolver(Arc::clone(&calls))),
        };
        let request =
            |owner| StorageAccessRequest::try_new(owner, "s3://bucket/table/file.parquet").unwrap();
        assert!(
            resolver
                .resolve_vended_s3(&request(handle("beta", 1)))
                .is_err()
        );
        assert!(
            resolver
                .resolve_vended_s3(&request(handle("alpha", 2)))
                .is_err()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            resolver
                .resolve_vended_s3(&request(alpha))
                .unwrap_err()
                .to_string()
                .contains("test resolver reached")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
