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

//! Where one attempt's frozen facts come from.
//!
//! The graph builder and the node execution owners ask for facts by identity; this is
//! the one place that answers from what the planner and encoder already
//! produced. Nothing here plans, schedules, or encodes: it indexes sealed
//! output so a builder never has to know which artifact a fact came from.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use novarocks_connector_api::connector::{CredentialLeaseDescriptor, DevMemoryCatalogDefinition};
use novarocks_connector_types::CatalogHandle;
use novarocks_execution::task_execution::domain::{
    CodecOwnedContent, CredentialDomainId, CredentialEpoch,
};
use novarocks_execution::task_execution::identity::NodeExecutionRef;
use novarocks_execution::task_execution::operation::CredentialUpdate;
use novarocks_execution_types::CatalogManagementMode;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::catalog::NodeExecutionCatalogAssignment;

use novarocks_cluster_types::WorkerProcessId;
#[cfg(test)]
use novarocks_proto::catalog::CatalogSet;
use novarocks_proto::novarocks::{QueryOptions, RuntimeFilterContribution};
use novarocks_rpc_codec::domain::{MANAGED_CATALOG_DOMAIN_TAG, WireContent, WireCredential};
use novarocks_rpc_codec::lifecycle::encode_credential_lease_descriptor;
use novarocks_rpc_codec::operation::{
    CREATION_HEADER_FILTER_DOMAIN_TAG, CREATION_HEADER_QUERY_OPTIONS_DOMAIN_TAG,
};

use crate::query_execution::artifact::FragmentId;

use crate::query_execution::artifact::{TaskManifestBinding, ValidatedSubmission};
#[cfg(test)]
use crate::query_execution::lifecycle_plan::QueryCredentialLeases;
use crate::task_execution::error::TaskExecutionError;
use crate::task_execution::graph::{TaskPlanFacts, TaskPlanSource};

/// The shared facts a creation header installs atomically.
///
/// All four are codec-owned content: the coordinator can size and pass them
/// along, and cannot walk them. The credential never reaches a comparable or
/// printable form at all.
#[derive(Clone)]
pub struct NodeExecutionCreationHeaderFacts {
    pub identity: novarocks_connector_types::OperationIdentity,
    pub query_deadline: Option<std::time::Instant>,
    pub requires_task_catalogs: bool,
    pub catalog_binding: Arc<dyn CodecOwnedContent>,
    pub initial_runtime_filter: Arc<dyn CodecOwnedContent>,
    pub query_options: Arc<dyn CodecOwnedContent>,
    pub initial_credential: CredentialUpdate,
}

impl std::fmt::Debug for NodeExecutionCreationHeaderFacts {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NodeExecutionCreationHeaderFacts")
            .field("catalog_binding", &self.catalog_binding.fingerprint())
            .field(
                "initial_runtime_filter",
                &self.initial_runtime_filter.fingerprint(),
            )
            .field("query_options", &self.query_options.fingerprint())
            .field("initial_credential", &self.initial_credential)
            .finish()
    }
}

/// Where the creation header facts of one node execution come from.
pub trait NodeExecutionCreationHeaderSource: Send {
    fn facts_for(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<NodeExecutionCreationHeaderFacts, TaskExecutionError>;
}

/// The sealed submissions of one attempt, indexed the way the graph asks.
///
/// The encoder emits one submission per fragment instance, each holding its
/// fragment's shared frozen plan and that instance's own assignment. Nothing
/// here parses a plan: the frozen fragment already carries the typed facts
/// the graph binds with. The graph builder asks by
/// `(fragment_id, instance_index)`, and the schedule is what maps an index to
/// the instance identity a submission names, so the two are correlated here
/// once rather than at every lookup.
#[derive(Debug)]
pub struct SubmissionTaskPlans {
    plans: BTreeMap<(FragmentId, usize), TaskPlanFacts>,
}

impl SubmissionTaskPlans {
    /// Indexes sealed plans against the exact Task manifest without consulting
    /// the scheduling plan that preceded it.
    pub(crate) fn index_manifest(
        submissions: Vec<ValidatedSubmission>,
        manifest: &TaskManifestBinding,
    ) -> Result<Self, TaskExecutionError> {
        let expected = manifest
            .tasks()
            .iter()
            .map(|task| (task.task_key(), (task.fragment_id(), task.instance_index())))
            .collect::<BTreeMap<_, _>>();
        let mut plans = BTreeMap::new();
        for submission in submissions {
            let task_key = submission.task_key();
            let fragment_id = submission.fragment_id();
            let &(scheduled_fragment, instance_index) = expected.get(&task_key).ok_or_else(|| {
                TaskExecutionError::Schedule(format!(
                    "fragment {fragment_id} submission names instance {task_key} absent from the Task manifest"
                ))
            })?;
            if scheduled_fragment != fragment_id {
                return Err(TaskExecutionError::Schedule(format!(
                    "manifest instance {task_key} belongs to fragment {scheduled_fragment} but its submission names {fragment_id}"
                )));
            }
            let execution = submission.execution_id();
            let (fragment, assignment) = submission.into_creation_parts();
            manifest
                .validate_submission_fragment(execution, &fragment)
                .map_err(|error| TaskExecutionError::Schedule(error.to_string()))?;
            if plans
                .insert(
                    (fragment_id, instance_index),
                    TaskPlanFacts {
                        fragment,
                        assignment,
                    },
                )
                .is_some()
            {
                return Err(TaskExecutionError::Schedule(format!(
                    "manifest fragment {fragment_id} instance {instance_index} was submitted twice"
                )));
            }
        }
        if plans.len() != expected.len() {
            return Err(TaskExecutionError::Schedule(format!(
                "the Task manifest contains {} tasks but {} plans were submitted",
                expected.len(),
                plans.len()
            )));
        }
        Ok(Self { plans })
    }
}

impl TaskPlanSource for SubmissionTaskPlans {
    fn take_plan(
        &mut self,
        fragment_id: FragmentId,
        instance_index: usize,
    ) -> Result<TaskPlanFacts, TaskExecutionError> {
        self.plans
            .remove(&(fragment_id, instance_index))
            .ok_or_else(|| {
                TaskExecutionError::Schedule(format!(
                    "fragment {fragment_id} instance {instance_index} has no submitted plan"
                ))
            })
    }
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
}

struct CatalogCreationHeaderBinding {
    catalog: Arc<dyn CodecOwnedContent>,
    credential: CredentialUpdate,
}

enum CatalogCreationHeaderFacts {
    #[cfg(test)]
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
    /// Freezes one attempt's shared facts.
    ///
    /// The credential progression token names the lease whose rotation this
    /// update represents; an initial install carries the whole table at its
    /// starting epochs, so the token is the lowest lease id present. An
    /// attempt with no vended credential carries an empty table rather than a
    /// missing one, because the backend installs what it is given and an
    /// absent domain would be a different statement.
    #[cfg(test)]
    pub fn freeze(
        catalog_set: CatalogSet,
        filters: impl IntoIterator<Item = (WorkerProcessId, RuntimeFilterContribution)>,
        query_options: QueryOptions,
        leases: &QueryCredentialLeases,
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
        let credential = freeze_credential(leases.leases().iter().map(|lease| lease.descriptor()))?;
        Ok(Self::new(
            CatalogCreationHeaderFacts::Fixture(CatalogCreationHeaderBinding {
                catalog,
                credential,
            }),
            filters,
            query_options,
            novarocks_connector_types::testkit::statement_operation_identity(),
        ))
    }

    pub(crate) fn freeze_managed<'a>(
        mode: CatalogManagementMode,
        required_by_node_execution: BTreeMap<NodeExecutionRef, BTreeSet<CatalogHandle>>,
        development_catalogs: &novarocks_rpc_codec::catalog::CatalogSet,
        filters: impl IntoIterator<Item = (WorkerProcessId, RuntimeFilterContribution)>,
        query_options: QueryOptions,
        leases: impl IntoIterator<Item = &'a CredentialLeaseDescriptor>,
        identity: novarocks_connector_types::OperationIdentity,
    ) -> Result<Self, TaskExecutionError> {
        let leases = leases.into_iter().collect::<Vec<_>>();
        let definitions = if mode == CatalogManagementMode::DevMemory {
            development_catalogs
                .catalogs()
                .map_err(|error| TaskExecutionError::Schedule(error.to_string()))?
                .into_iter()
                .map(|definition| (definition.handle().clone(), definition))
                .collect::<BTreeMap<_, _>>()
        } else {
            BTreeMap::new()
        };
        let mut managed = BTreeMap::new();
        for (node_execution, required) in required_by_node_execution {
            let local_leases = leases
                .iter()
                .copied()
                .filter(|descriptor| required.contains(descriptor.owner()));
            if mode == CatalogManagementMode::DevMemory && local_leases.clone().next().is_some() {
                return Err(TaskExecutionError::Schedule(
                    "Development catalogs cannot authorize credential leases".into(),
                ));
            }
            let credential = freeze_credential(local_leases)?;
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
            query_options,
            identity,
        ))
    }

    fn new(
        catalogs: CatalogCreationHeaderFacts,
        filters: impl IntoIterator<Item = (WorkerProcessId, RuntimeFilterContribution)>,
        query_options: QueryOptions,
        identity: novarocks_connector_types::OperationIdentity,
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
        }
    }

    pub(crate) fn with_query_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.query_deadline = deadline;
        self
    }
}

fn freeze_credential<'a>(
    leases: impl Iterator<Item = &'a CredentialLeaseDescriptor>,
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
        Arc::new(material),
    ))
}

impl NodeExecutionCreationHeaderSource for AttemptCreationHeaderFacts {
    fn facts_for(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<NodeExecutionCreationHeaderFacts, TaskExecutionError> {
        let backend = node_execution.worker_process_id();
        let initial_runtime_filter = self.filters.get(&backend).cloned().ok_or_else(|| {
            TaskExecutionError::Schedule(format!(
                "backend {backend} hosts tasks but this attempt compiled no runtime filter \
                 contribution for it"
            ))
        })?;
        let binding = match &self.catalogs {
            #[cfg(test)]
            CatalogCreationHeaderFacts::Fixture(binding) => binding,
            CatalogCreationHeaderFacts::Managed(bindings) => {
                bindings.get(&node_execution).ok_or_else(|| {
                    TaskExecutionError::Schedule(format!(
                        "NodeExecution {node_execution} has no frozen Task catalog assignment"
                    ))
                })?
            }
        };
        Ok(NodeExecutionCreationHeaderFacts {
            identity: self.identity.clone(),
            query_deadline: self.query_deadline,
            requires_task_catalogs: matches!(
                &self.catalogs,
                CatalogCreationHeaderFacts::Managed(_)
            ),
            catalog_binding: Arc::clone(&binding.catalog),
            initial_runtime_filter,
            query_options: Arc::clone(&self.query_options),
            initial_credential: binding.credential.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::num::NonZeroUsize;

    use novarocks_cluster_types::UniqueId;
    use novarocks_execution::runtime::endpoint::RuntimeEndpoint;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_physical_plan::PipelineDopDomain;

    use crate::query_execution::artifact::PlacementAssignment;
    use crate::query_execution::schedule::{SchedulingPlan, TaskPlacement};
    use crate::rpc::fragment_encoder::frozen::FragmentArtifact;

    const ROOT: FragmentId = 1;
    const LEAF: FragmentId = 2;

    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(5, 6),
            AttemptId::new(1).expect("attempt one is nonzero"),
        )
        .expect("a nonzero query id")
    }

    fn task_key(fragment_id: FragmentId, instance_index: usize) -> UniqueId {
        // The fixture schedules one root first, followed by its leaf tasks.
        let (stage, id) = match fragment_id {
            ROOT => (1, 1),
            LEAF => (2, 2 + u32::try_from(instance_index).unwrap()),
            _ => panic!("unknown fixture fragment"),
        };
        execution_id().task_key(
            novarocks_execution_types::StageId::new(stage).unwrap(),
            novarocks_execution_types::TaskId::new(id).unwrap(),
        )
    }

    fn placement(fragment_id: FragmentId, instance_index: usize) -> TaskPlacement {
        TaskPlacement {
            fragment_id,
            instance_index,
            task_key: task_key(fragment_id, instance_index),
            worker_index: instance_index,
            endpoint: RuntimeEndpoint::new("127.0.0.1", 9000 + instance_index as i32)
                .expect("a valid endpoint"),
            scan_ranges: BTreeMap::new(),
        }
    }

    /// One root instance and `leaves` leaf instances.
    fn schedule(leaves: usize) -> SchedulingPlan {
        let mut by_fragment = BTreeMap::new();
        by_fragment.insert(ROOT, vec![placement(ROOT, 0)]);
        by_fragment.insert(
            LEAF,
            (0..leaves).map(|index| placement(LEAF, index)).collect(),
        );
        SchedulingPlan {
            root_fragment_id: ROOT,
            by_fragment,
            root_task_key: task_key(ROOT, 0),
            root_worker_index: 0,
        }
    }

    fn artifact(fragment_id: FragmentId) -> Arc<FragmentArtifact> {
        crate::rpc::fragment_encoder::frozen::tests::frozen_package(
            fragment_id,
            0,
            [1; 16],
            PipelineDopDomain {
                min: 1,
                max: 16,
                requires_power_of_two: false,
            },
            None,
            0,
        )
    }

    fn submission_of(
        fragment: &Arc<FragmentArtifact>,
        instance_index: usize,
    ) -> ValidatedSubmission {
        let fragment_id = fragment.facts().fragment_id();
        ValidatedSubmission::new(
            instance_index,
            task_key(fragment_id, instance_index),
            execution_id(),
            Arc::clone(fragment),
            PlacementAssignment::new(
                instance_index as u32,
                NonZeroUsize::new(2).expect("nonzero"),
                BTreeMap::new(),
            ),
        )
    }

    fn submission_fixture(
        leaves: usize,
    ) -> (
        Vec<ValidatedSubmission>,
        TaskManifestBinding,
        Arc<FragmentArtifact>,
    ) {
        let root = artifact(ROOT);
        let leaf = artifact(LEAF);
        let schedule = schedule(leaves);
        let mut processes = BTreeMap::new();
        for placement in schedule.by_fragment.values().flatten() {
            processes
                .entry(placement.worker_index)
                .or_insert_with(novarocks_cluster_types::testkit::worker_process_id);
        }
        let manifest = TaskManifestBinding::protocol_fixture_for_test(
            execution_id(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            &schedule,
            &[],
            &processes,
            [(ROOT, Arc::clone(&root)), (LEAF, Arc::clone(&leaf))].into(),
        )
        .expect("bind the original finite manifest");
        let mut all = vec![submission_of(&root, 0)];
        all.extend((0..leaves).map(|index| submission_of(&leaf, index)));
        (all, manifest, leaf)
    }

    #[test]
    fn each_instance_is_indexed_under_its_own_placement() {
        // Every instance of one fragment shares that fragment's frozen plan
        // and carries only its own assignment. Taking an instance moves its
        // facts out, so the index keeps no second copy of what a task owns.
        let (submissions, manifest, _) = submission_fixture(3);
        let mut plans =
            SubmissionTaskPlans::index_manifest(submissions, &manifest).expect("a full index");

        let first = plans.take_plan(LEAF, 0).expect("instance zero");
        let second = plans.take_plan(LEAF, 1).expect("instance one");
        assert!(
            Arc::ptr_eq(&first.fragment, &second.fragment),
            "two instances of one fragment share one frozen plan"
        );
        assert_eq!(first.assignment.instance_ordinal(), 0);
        assert_eq!(second.assignment.instance_ordinal(), 1);
        assert_eq!(first.assignment.pipeline_dop().get(), 2);
        assert!(
            plans.take_plan(LEAF, 0).is_err(),
            "a taken instance is gone"
        );
        assert!(plans.take_plan(LEAF, 3).is_err(), "there is no fourth leaf");
    }

    #[test]
    fn a_submission_the_schedule_never_placed_is_refused() {
        // Catching this at indexing time is the point: a submission for an
        // unplaced instance means the encoder and the scheduler disagree, and
        // a graph built from it would address a task no backend was told to
        // expect.
        let (mut submissions, manifest, leaf) = submission_fixture(2);
        submissions.push(submission_of(&leaf, 7));
        let error = SubmissionTaskPlans::index_manifest(submissions, &manifest)
            .expect_err("an unplaced instance is refused");
        let TaskExecutionError::Schedule(error) = error else {
            panic!("unplaced submission keeps the original schedule error category");
        };
        assert_eq!(
            error,
            format!(
                "fragment {LEAF} submission names instance {} absent from the Task manifest",
                task_key(LEAF, 7),
            ),
        );
    }

    #[test]
    fn a_placement_with_no_submission_is_refused() {
        // The opposite direction, and the more dangerous one: a missing
        // submission would silently produce a graph short one task, and the
        // query would wait forever for output nobody was asked to produce.
        let (mut submissions, manifest, _) = submission_fixture(3);
        submissions.truncate(2);
        let error = SubmissionTaskPlans::index_manifest(submissions, &manifest)
            .expect_err("a missing submission is refused");
        let TaskExecutionError::Schedule(error) = error else {
            panic!("missing submission keeps the original schedule error category");
        };
        assert_eq!(
            error,
            "the Task manifest contains 4 tasks but 2 plans were submitted",
        );
    }

    #[test]
    fn each_backend_establishes_its_own_filter_contribution() {
        use novarocks_execution::task_execution::identity::NodeExecutionRef;
        use novarocks_rpc_codec::domain::stored_message;

        use crate::query_execution::lifecycle_plan::QueryCredentialLeases;

        // A filter deployment gives each backend the role bindings its own
        // tasks play. Handing one backend another's contribution would install
        // the wrong producer and consumer identities, and nothing downstream
        // would notice until a filter reached the wrong place.
        let first = novarocks_cluster_types::testkit::worker_process_id();
        let second = novarocks_cluster_types::testkit::worker_process_id();
        let query_options = QueryOptions {
            query_memory_limit_per_node_bytes: Some(4096),
            pipeline_dop: 3,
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
            &QueryCredentialLeases::empty(),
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
            CatalogName, CatalogVersion, StorageAccessDomainId, StorageCredentialScopePrefix,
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
                vec![StorageCredentialScopePrefix::try_from_normalized(prefix).unwrap()],
                1,
                true,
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
        let tasks = [
            (node_execution(), Some(alpha)),
            (node_execution(), Some(beta)),
            (node_execution(), None),
        ];
        let required = tasks
            .iter()
            .map(|(node_execution, catalog)| (*node_execution, catalog.iter().cloned().collect()))
            .collect();
        let facts = AttemptCreationHeaderFacts::freeze_managed(
            CatalogManagementMode::Static,
            required,
            &novarocks_rpc_codec::catalog::CatalogSet::new([]).unwrap(),
            tasks.iter().map(|(node_execution, _)| {
                (
                    node_execution.worker_process_id(),
                    RuntimeFilterContribution::default(),
                )
            }),
            QueryOptions::default(),
            &leases,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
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
        use novarocks_execution::task_execution::identity::NodeExecutionRef;

        use crate::query_execution::lifecycle_plan::QueryCredentialLeases;

        // Every node execution is established with the attempt's one credential
        // domain. The refresh owner that used to read it here is gone with the
        // rotation it drove (CAD-1 C14); the domain itself still has to be
        // exactly what each creation header installs.
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let facts = AttemptCreationHeaderFacts::freeze(
            CatalogSet::default(),
            vec![(backend, RuntimeFilterContribution::default())],
            QueryOptions::default(),
            &QueryCredentialLeases::empty(),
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
