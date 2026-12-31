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

//! Freeze one creation header per selected worker with its exact catalog,
//! credential, filter and query settings.
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use novarocks_connector_api::connector::{CredentialLeaseDescriptor, DevMemoryCatalogDefinition};
use novarocks_connector_types::{OperationIdentity, QueryCredentials};
use novarocks_coordination::header::HeaderInputs;
use novarocks_execution_types::CatalogManagementMode;
use novarocks_execution_types::domain::{CodecOwnedContent, CredentialDomainId, CredentialEpoch};
use novarocks_execution_types::identity::NodeExecutionRef;
use novarocks_execution_types::operation::{CredentialUpdate, NodeExecutionTiming};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment;

use novarocks_cluster_types::WorkerProcessId;
#[cfg(any(test, feature = "test-support"))]
use novarocks_proto::catalog::CatalogSet;
use novarocks_proto::novarocks::{QueryOptions, RuntimeFilterContribution};
use novarocks_rpc_codec::domain::{MANAGED_CATALOG_DOMAIN_TAG, WireContent, WireCredential};
use novarocks_rpc_codec::lifecycle::encode_credential_lease_descriptor;
use novarocks_rpc_codec::operation::{
    CREATION_HEADER_FILTER_DOMAIN_TAG, CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
};

use novarocks_coordination::error::TaskExecutionError;

use novarocks_coordination::{
    creation::GraphError,
    header::{NodeExecutionCreationHeaderFacts, NodeExecutionCreationHeaderSource},
};

/// Check a complete development catalog set at the original projection point.
pub fn project_catalogs(
    catalogs: Vec<novarocks_connector_types::CatalogProperties>,
) -> Result<Arc<[novarocks_connector_types::CatalogProperties]>, String> {
    let set = novarocks_rpc_codec::catalog::CatalogSet::new(catalogs).map_err(|e| e.to_string())?;
    set.catalogs().map(Arc::from).map_err(|e| e.to_string())
}

/// The credential domain every attempt installs.
///
/// One node execution has exactly one, so the value only has to be stable and
/// nonzero. It is the protocol's own numbering, unrelated to a vended lease's
/// sixteen-byte storage identity.
const ATTEMPT_CREDENTIAL_DOMAIN: CredentialDomainId = CredentialDomainId::new(1);

/// The shared facts one attempt establishes on every backend it scheduled.
///
/// The catalog set and the credential table are query-wide; the runtime-filter
/// contribution is not. A filter deployment gives each backend the role
/// bindings its own tasks play, so handing one backend another's contribution
/// would install the wrong producer and consumer identities. That is why this
/// is keyed by backend and why a scheduled backend with no contribution is an
/// error rather than an empty install.
pub struct AttemptCreationHeaderFacts {
    identity: novarocks_connector_types::OperationIdentity,
    catalogs: CatalogCreationHeaderFacts,
    filters: BTreeMap<WorkerProcessId, Arc<dyn CodecOwnedContent>>,
    query_options: Arc<dyn CodecOwnedContent>,
    query_deadline: Option<std::time::Instant>,
    timing: NodeExecutionTiming,
}

struct CatalogCreationHeaderBinding {
    catalog: Arc<dyn CodecOwnedContent>,
    credential: CredentialUpdate,
}

enum CatalogCreationHeaderFacts {
    #[cfg(any(test, feature = "test-support"))]
    Fixture(CatalogCreationHeaderBinding),
    Managed(BTreeMap<NodeExecutionRef, CatalogCreationHeaderBinding>),
}

impl fmt::Debug for AttemptCreationHeaderFacts {
    /// Renders only the shape: this transitively holds credential material.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AttemptCreationHeaderFacts")
            .field("backends", &self.filters.len())
            .field("query_options", &self.query_options.fingerprint())
            .finish()
    }
}

impl AttemptCreationHeaderFacts {
    /// Build a header for a fixture with no vended credentials.
    #[cfg(any(test, feature = "test-support"))]
    pub fn freeze(
        catalog_set: CatalogSet,
        filters: impl IntoIterator<Item = (WorkerProcessId, RuntimeFilterContribution)>,
        query_options: QueryOptions,
    ) -> Result<Self, TaskExecutionError> {
        let handles = novarocks_rpc_codec::catalog::CatalogSet::parse(catalog_set)
            .and_then(|set| set.catalogs())
            .map_err(|error| TaskExecutionError::Schedule(error.to_string()))?
            .into_iter()
            .map(|definition| definition.handle().clone())
            .collect();
        let catalog = Arc::new(WireContent::new(
            MANAGED_CATALOG_DOMAIN_TAG,
            NodeExecutionCatalogAssignment::Static(handles).into_proto(),
        ));
        let credential = freeze_credential(std::iter::empty(), QueryCredentials::default())?;
        Ok(Self::new(
            CatalogCreationHeaderFacts::Fixture(CatalogCreationHeaderBinding {
                catalog,
                credential,
            }),
            filters,
            query_options,
            novarocks_connector_types::testkit::statement_operation_identity(),
            novarocks_execution_types::testkit::node_execution_timing(),
        ))
    }

    pub fn freeze_managed(
        input: HeaderInputs<'_, RuntimeFilterContribution>,
    ) -> Result<Self, TaskExecutionError> {
        let HeaderInputs {
            mode,
            required: required_by_node_execution,
            catalogs: development_catalogs,
            filters,
            options: query_options,
            descriptors: leases,
            query_credentials,
            identity,
            deadline,
            timing,
        } = input;
        let definitions = if mode == CatalogManagementMode::DevMemory {
            development_catalogs
                .iter()
                .cloned()
                .map(|definition| (definition.handle().clone(), definition))
                .collect::<BTreeMap<_, _>>()
        } else {
            BTreeMap::new()
        };
        let mut managed = BTreeMap::new();
        for (node_execution, required) in required_by_node_execution {
            let local_leases = leases
                .iter()
                .filter(|descriptor| required.contains(descriptor.owner()));
            if mode == CatalogManagementMode::DevMemory && local_leases.clone().next().is_some() {
                return Err(TaskExecutionError::Schedule(
                    "Development catalogs cannot authorize credential leases".into(),
                ));
            }
            let overrides = QueryCredentials::new(
                required
                    .iter()
                    .filter_map(|handle| {
                        query_credentials
                            .get(handle)
                            .map(|fields| (handle.clone(), fields.clone()))
                    })
                    .collect(),
            );
            if !overrides.is_empty()
                && (mode != CatalogManagementMode::Static
                    || !matches!(identity, OperationIdentity::Statement(_)))
            {
                return Err(TaskExecutionError::Schedule(
                    "Query credentials require a statement and static catalogs".into(),
                ));
            }
            let credential = freeze_credential(local_leases, overrides)?;
            let required = required.into_iter().collect::<Vec<_>>();
            let catalog = match mode {
                CatalogManagementMode::Static => NodeExecutionCatalogAssignment::Static(required),
                CatalogManagementMode::DevMemory => {
                    let definitions = required
                        .iter()
                        .map(|handle| {
                            let definition = definitions.get(handle).cloned().ok_or_else(|| {
                                TaskExecutionError::Schedule(format!(
                                    "Task catalog {} has no original development definition",
                                    handle.catalog_name().as_str()
                                ))
                            })?;
                            DevMemoryCatalogDefinition::try_new(handle, definition)
                                .map_err(|error| TaskExecutionError::Schedule(error.to_string()))
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    NodeExecutionCatalogAssignment::DevMemory {
                        required,
                        definitions,
                    }
                }
            };
            let catalog = Arc::new(WireContent::new(
                MANAGED_CATALOG_DOMAIN_TAG,
                catalog.into_proto(),
            ));
            managed.insert(
                node_execution,
                CatalogCreationHeaderBinding {
                    catalog,
                    credential,
                },
            );
        }
        Ok(Self::new(
            CatalogCreationHeaderFacts::Managed(managed),
            filters,
            crate::query_options::encode_query_options(query_options),
            identity,
            timing,
        )
        .with_query_deadline(deadline))
    }

    fn new(
        catalogs: CatalogCreationHeaderFacts,
        filters: impl IntoIterator<Item = (WorkerProcessId, RuntimeFilterContribution)>,
        query_options: QueryOptions,
        identity: novarocks_connector_types::OperationIdentity,
        timing: NodeExecutionTiming,
    ) -> Self {
        Self {
            identity,
            catalogs,
            filters: filters
                .into_iter()
                .map(|(backend, contribution)| {
                    let content = Arc::new(WireContent::new(
                        CREATION_HEADER_FILTER_DOMAIN_TAG,
                        contribution,
                    )) as Arc<dyn CodecOwnedContent>;
                    (backend, content)
                })
                .collect(),
            query_options: Arc::new(WireContent::new(
                CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
                query_options,
            )),
            query_deadline: None,
            timing,
        }
    }

    pub fn with_query_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.query_deadline = deadline;
        self
    }
}

fn freeze_credential<'a>(
    leases: impl Iterator<Item = &'a CredentialLeaseDescriptor>,
    query_credentials: QueryCredentials,
) -> Result<CredentialUpdate, TaskExecutionError> {
    let descriptors = leases
        .map(encode_credential_lease_descriptor)
        .collect::<Vec<_>>();
    let material = WireCredential::decode(&descriptors, FieldPath::root("initial_credential"))
        .map_err(|error| {
            TaskExecutionError::Schedule(format!(
                "credential announcement is not installable: {error}"
            ))
        })?;
    // Each NodeExecution has one credential domain. Its original leases retain
    // their own identities as the refresh owner advances the table epoch.
    Ok(CredentialUpdate::new(
        ATTEMPT_CREDENTIAL_DOMAIN,
        CredentialEpoch::FIRST,
        Arc::new(material.with_query_credentials(query_credentials)),
    ))
}

impl NodeExecutionCreationHeaderSource for AttemptCreationHeaderFacts {
    fn facts_for(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<NodeExecutionCreationHeaderFacts, GraphError> {
        let backend = node_execution.worker_process_id();
        let initial_runtime_filter = self.filters.get(&backend).cloned().ok_or_else(|| {
            GraphError::Schedule(format!(
                "backend {backend} hosts tasks but this attempt compiled no runtime filter \
                 contribution for it"
            ))
        })?;
        let binding = match &self.catalogs {
            #[cfg(any(test, feature = "test-support"))]
            CatalogCreationHeaderFacts::Fixture(binding) => binding,
            CatalogCreationHeaderFacts::Managed(bindings) => {
                bindings.get(&node_execution).ok_or_else(|| {
                    GraphError::Schedule(format!(
                        "NodeExecution {node_execution} has no frozen Task catalog assignment"
                    ))
                })?
            }
        };
        Ok(NodeExecutionCreationHeaderFacts {
            identity: self.identity.clone(),
            query_deadline: self.query_deadline,
            catalog_binding: Arc::clone(&binding.catalog),
            initial_runtime_filter,
            query_options: Arc::clone(&self.query_options),
            initial_credential: binding.credential.clone(),
            timing: self.timing,
        })
    }
}

pub struct RpcActivationEncoding;

impl novarocks_coordination::header::ActivationEncoding for RpcActivationEncoding {
    type Contribution = RuntimeFilterContribution;
    type Header = AttemptCreationHeaderFacts;

    fn filters(
        view: novarocks_coordination::runtime_filter::schedule::RuntimeFilterScheduledView<'_>,
    ) -> Result<
        novarocks_coordination::header::FilterDeployment<Self::Contribution>,
        novarocks_coordination::runtime_filter::DeploymentError,
    > {
        Ok(
            crate::runtime_filter::compiler::compile_scheduled_runtime_filter_deployment(view)?
                .into_deployment(),
        )
    }

    fn project_catalogs(
        catalogs: Vec<novarocks_connector_types::CatalogProperties>,
    ) -> Result<Arc<[novarocks_connector_types::CatalogProperties]>, String> {
        project_catalogs(catalogs)
    }

    fn header(
        input: novarocks_coordination::header::HeaderInputs<'_, Self::Contribution>,
    ) -> Result<Self::Header, TaskExecutionError> {
        AttemptCreationHeaderFacts::freeze_managed(input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(5, 6),
            AttemptId::new(1).expect("attempt one is nonzero"),
        )
        .expect("a nonzero query id")
    }

    #[test]
    fn each_backend_establishes_its_own_filter_contribution() {
        use novarocks_execution_types::identity::NodeExecutionRef;
        use novarocks_rpc_codec::domain::stored_message;

        // A filter deployment gives each backend the role bindings its own
        // tasks play. Handing one backend another's contribution would install
        // the wrong producer and consumer identities, and nothing downstream
        // would notice until a filter reached the wrong place.
        let first = novarocks_cluster_types::testkit::worker_process_id();
        let second = novarocks_cluster_types::testkit::worker_process_id();
        let query_options = QueryOptions {
            query_memory_limit_per_node_bytes: Some(4096),
            task_concurrency: Some(4),
            ..QueryOptions::default()
        };
        let facts = AttemptCreationHeaderFacts::freeze(
            CatalogSet::default(),
            vec![
                (
                    first,
                    RuntimeFilterContribution {
                        participant_id: 11,
                        ..Default::default()
                    },
                ),
                (
                    second,
                    RuntimeFilterContribution {
                        participant_id: 22,
                        ..Default::default()
                    },
                ),
            ],
            query_options,
        )
        .expect("a legal attempt");

        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        for (backend, expected) in [(first, 11), (second, 22)] {
            let node_execution = NodeExecutionRef::new(execution_id(), coordinator, backend);
            let established = facts
                .facts_for(node_execution)
                .expect("a scheduled backend");
            let contribution = stored_message::<RuntimeFilterContribution>(
                established.initial_runtime_filter.as_ref(),
            )
            .expect("this codec produced it");
            assert_eq!(contribution.participant_id, expected);
            assert_eq!(
                stored_message::<QueryOptions>(established.query_options.as_ref())
                    .expect("the creation header owns its exact query options"),
                &query_options
            );
        }

        // A backend that hosts tasks but compiled no contribution is a
        // disagreement between the filter compiler and the scheduler, not an
        // empty install.
        let stranger = NodeExecutionRef::new(
            execution_id(),
            coordinator,
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        assert!(facts.facts_for(stranger).is_err());
    }

    #[test]
    fn managed_creation_header_announces_only_its_catalogs_and_descriptor_owners() {
        use novarocks_connector_api::connector::{CredentialLeaseId, CredentialLeaseProvider};
        use novarocks_connector_types::{
            CatalogHandle, CatalogName, CatalogVersion, LoginOverride, StorageAccessDomainId,
            StorageCredentialScope,
        };
        use novarocks_proto::catalog::{self, node_execution_catalog_assignment::Mode};
        use novarocks_rpc_codec::domain::{stored_credential, stored_message};

        let handle = |name| {
            CatalogHandle::new(
                CatalogName::try_from_canonical(name).unwrap(),
                CatalogVersion::from_bytes([7; 32]),
            )
        };
        let alpha = handle("alpha");
        let beta = handle("beta");
        let lease = |id, owner, prefix| {
            CredentialLeaseDescriptor::try_new(
                CredentialLeaseId::try_from_bytes([id; 16]).unwrap(),
                1,
                owner,
                CredentialLeaseProvider::S3,
                novarocks_connector_api::connector::CredentialSetBinding {
                    set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes(
                        [6; 16],
                    ),
                    ordinal: 0,
                    refresh_enabled: true,
                    source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
                },
                vec![StorageCredentialScope::try_from_prefix(prefix).unwrap()],
                Some(1),
                None,
                StorageAccessDomainId::from_bytes([id; 32]),
            )
            .unwrap()
        };
        let leases = [
            lease(1, alpha.clone(), "s3://bucket/alpha"),
            lease(2, beta.clone(), "s3://bucket/beta"),
        ];
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let node_execution = || {
            NodeExecutionRef::new(
                execution_id(),
                coordinator,
                novarocks_cluster_types::testkit::worker_process_id(),
            )
        };
        let overrides = QueryCredentials::new(BTreeMap::from([
            (
                alpha.clone(),
                LoginOverride {
                    user: Some("restricted".into()),
                    password: None,
                },
            ),
            (
                handle("unused"),
                LoginOverride {
                    user: None,
                    password: Some("discard".into()),
                },
            ),
        ]));
        let tasks = [
            (node_execution(), Some(alpha)),
            (node_execution(), Some(beta)),
            (node_execution(), None),
        ];
        let required = tasks
            .iter()
            .map(|(node_execution, catalog)| (*node_execution, catalog.iter().cloned().collect()))
            .collect();
        let facts = AttemptCreationHeaderFacts::freeze_managed(HeaderInputs {
            mode: CatalogManagementMode::Static,
            required,
            catalogs: &[],
            filters: tasks
                .iter()
                .map(|(node_execution, _)| {
                    (
                        node_execution.worker_process_id(),
                        RuntimeFilterContribution::default(),
                    )
                })
                .collect(),
            options: &novarocks_execution_types::query_options::QueryOptions::default(),
            descriptors: &leases,
            query_credentials: &overrides,
            identity: novarocks_connector_types::testkit::statement_operation_identity(),
            deadline: None,
            timing: novarocks_execution_types::testkit::node_execution_timing(),
        })
        .unwrap();
        for (node_execution, handle) in tasks {
            let facts = facts.facts_for(node_execution).unwrap();
            let payload = stored_message::<catalog::NodeExecutionCatalogAssignment>(
                facts.catalog_binding.as_ref(),
            )
            .unwrap();
            let Some(Mode::StaticHandles(projected)) = &payload.mode else {
                panic!("the static carrier must contain only handles");
            };
            let projected = novarocks_rpc_codec::catalog::decode_catalog_handles(
                projected,
                FieldPath::root("catalog"),
            )
            .unwrap();
            assert_eq!(projected, handle.iter().cloned().collect::<Vec<_>>());
            let credential =
                stored_credential(facts.initial_credential.material().as_ref()).unwrap();
            assert_eq!(
                credential
                    .query_credentials()
                    .iter()
                    .map(|(owner, _)| owner)
                    .collect::<Vec<_>>(),
                handle
                    .iter()
                    .filter(|owner| overrides.get(owner).is_some())
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                credential
                    .leases()
                    .iter()
                    .map(|lease| lease.owner())
                    .collect::<Vec<_>>(),
                handle.iter().collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn the_credential_domain_is_frozen_into_every_creation_header() {
        use novarocks_execution_types::identity::NodeExecutionRef;

        // Every node execution is established with the attempt's one credential
        // domain. The refresh owner that used to read it here is gone with the
        // rotation it drove (CAD-1 C14); the domain itself still has to be
        // exactly what each creation header installs.
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let facts = AttemptCreationHeaderFacts::freeze(
            CatalogSet::default(),
            vec![(backend, RuntimeFilterContribution::default())],
            QueryOptions::default(),
        )
        .expect("a legal attempt");
        let node_execution = NodeExecutionRef::new(
            execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        );
        let established = facts.facts_for(node_execution).expect("its own backend");

        assert_eq!(
            established.initial_credential.credential_domain_id(),
            ATTEMPT_CREDENTIAL_DOMAIN
        );

        // And nothing about the facts renders the material.
        assert!(!format!("{facts:?}").contains("secret"));
    }
}
