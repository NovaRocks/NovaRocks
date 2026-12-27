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

//! Immutable catalog permissions for one NodeExecution and its Tasks.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use crate::HostRejection;
use novarocks_connector_api::connector::{
    ConnectorStorageResolver, CredentialLeaseDescriptor, ResolvedVendedS3Access,
    StorageAccessRequest,
};
use novarocks_connector_types::{CatalogHandle, ConnectorError, ConnectorErrorKind};
use novarocks_execution_types::failure::{
    FailureClass, FailureFact, FailureProjection, FailureReason, domain,
};
use novarocks_execution_types::{CatalogManagementMode, CodecOwnedContent, TaskFailureCategory};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment;
use novarocks_rpc_codec::domain::stored_message;
use novarocks_worker::{DevMemoryCatalogDefinitions, StaticCatalogDefinitionError};

pub(super) enum CatalogInstallation {
    #[cfg(test)]
    Fixture(Vec<novarocks_connector_types::CatalogProperties>),
    Static(Arc<[CatalogHandle]>),
    DevMemory(Arc<[CatalogHandle]>, DevMemoryCatalogDefinitions),
}

impl CatalogInstallation {
    pub(super) fn decode(
        payload: &dyn CodecOwnedContent,
        local_mode: Option<CatalogManagementMode>,
    ) -> Result<Self, HostRejection> {
        #[cfg(test)]
        if local_mode.is_none()
            && stored_message::<novarocks_proto::catalog::CatalogSet>(payload).is_some()
        {
            return crate::task_shared_facts::catalog_bindings(payload).map(Self::Fixture);
        }
        let raw =
            stored_message::<novarocks_proto::catalog::NodeExecutionCatalogAssignment>(payload)
                .ok_or_else(|| rejection(CatalogAuthorityFailure::Carrier))?;
        let local_mode = local_mode.ok_or_else(|| rejection(CatalogAuthorityFailure::Mode))?;
        let assigned =
            NodeExecutionCatalogAssignment::from_proto(raw, FieldPath::root("catalog_assignment"))
                .map_err(|error| {
                    HostRejection::from_domain(TaskFailureCategory::Protocol, error)
                })?;
        if assigned.mode() != local_mode {
            return Err(rejection(CatalogAuthorityFailure::Mode));
        }
        match assigned {
            NodeExecutionCatalogAssignment::Static(handles) => Ok(Self::Static(handles.into())),
            NodeExecutionCatalogAssignment::DevMemory {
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

    pub(super) fn authority(&self) -> Option<CatalogAuthority> {
        match self {
            #[cfg(test)]
            Self::Fixture(_) => None,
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
    /// Check the Task subset against the authorization and the local pinned definitions.
    pub(super) fn validate_task_catalogs(
        &self,
        handles: &[CatalogHandle],
        installed: impl Fn(&CatalogHandle) -> bool,
    ) -> Result<(), HostRejection> {
        for handle in handles {
            if self.handles.binary_search(handle).is_err() {
                return Err(rejection(CatalogAuthorityFailure::TaskSubset));
            }
            if !installed(handle) {
                let failure = if self.mode == CatalogManagementMode::Static {
                    CatalogAuthorityFailure::Static(StaticCatalogDefinitionError::Missing(
                        handle.clone(),
                    ))
                } else {
                    CatalogAuthorityFailure::TaskSubset
                };
                return Err(rejection(failure));
            }
        }
        Ok(())
    }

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
}

impl fmt::Display for CatalogAuthorityFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Carrier => {
                formatter.write_str("NodeExecution catalog binding is not codec-produced")
            }
            Self::Mode => formatter.write_str(
                "NodeExecution catalog assignment mode differs from the backend's deployment",
            ),
            Self::DevelopmentDefinition => formatter
                .write_str("NodeExecution contains an inadmissible development catalog definition"),
            Self::CredentialOwner => formatter.write_str(
                "A credential lease owner is outside this NodeExecution's catalog authority",
            ),
            Self::Static(cause) => cause.fmt(formatter),
            Self::TaskSubset => formatter.write_str(
                "Task catalog handles are absent or outside their NodeExecution's authority",
            ),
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
                    novarocks_execution_types::descriptor::CATALOG_NOT_AVAILABLE_REASON,
                );
            }
            Self::Carrier => 9016,
            Self::Mode => 9017,
            Self::DevelopmentDefinition => 9018,
            Self::CredentialOwner => 9019,
            Self::Static(_) => 9020,
            Self::TaskSubset => 9021,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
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

pub(super) fn compiled_task_catalogs(
    program: &novarocks_local_program::LocalProgram,
) -> Arc<[CatalogHandle]> {
    use novarocks_local_program::ProgramNodeKind;

    let mut actual = BTreeSet::new();
    for node in program.graph().nodes() {
        match node.kind() {
            ProgramNodeKind::Scan { source, .. } => {
                actual.insert(source.frozen().scan().recipe().binding().catalog_handle());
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
    actual.into_iter().cloned().collect()
}

pub(super) struct TaskCatalogStorageResolver {
    pub(super) handles: Arc<[CatalogHandle]>,
    pub(super) node_execution: Arc<dyn ConnectorStorageResolver>,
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
        self.node_execution.resolve_vended_s3(request)
    }
}

#[cfg(test)]
mod tests;
