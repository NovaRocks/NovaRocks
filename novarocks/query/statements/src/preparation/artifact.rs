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

//! Opaque owned handoffs and neutral scheduling projections.

pub mod submission;
#[allow(
    dead_code,
    reason = "The dormant-attempt binding is consumed through the Execution adapter."
)]
mod task_manifest_binding;

#[allow(
    unused_imports,
    reason = "These move-only bindings form the internal RPC adapter contract."
)]
pub use task_manifest_binding::{BoundWriterCohort, FrozenAttemptTopology, TaskManifestBinding};

pub use submission::{SubmissionAttachment, SubmissionEncodingView, SubmissionKey};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use novarocks_connector_types::{CatalogHandle, CatalogProperties};

use crate::preparation::lifecycle_plan::{QueryCatalogPin, QueryInitOptions};
use novarocks_cluster_types::{UniqueId, WorkerProcessId};

use novarocks_coordination::placement::{SchedulingPlan, TaskPlacement};
use novarocks_coordination::{LiveWorkerTarget, WorkerTopologySnapshot};

use novarocks_execution_types::RuntimeEndpoint;

use crate::preparation::attempt_plan_facts::PlanOutputColumn;
use crate::preparation::contract::{DistributedQueryError, DistributedQueryErrorKind};
use crate::preparation::frozen::FragmentAttachment;
use crate::preparation::lifecycle_plan::{CatalogProjection, MaterializedCatalogs};
use crate::preparation::runtime_filter_view::RuntimeFilterDeploymentFactsView;
use novarocks_execution_types::QueryExecutionId;

pub type FragmentId = u32;

fn contract_error(message: impl Into<String>) -> DistributedQueryError {
    DistributedQueryError::new(DistributedQueryErrorKind::ContractViolation, message)
}

/// Opaque identity minted with a sealed prepared handoff. Role crates can
/// compare it and pass it back to Core, but cannot construct a replacement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeFilterArtifactId(u64);

pub struct RuntimeFilterDeploymentAttachment<Contribution> {
    artifact_id: RuntimeFilterArtifactId,
    execution_id: QueryExecutionId,
    contributions: BTreeMap<usize, Contribution>,
}

impl<Contribution> RuntimeFilterDeploymentAttachment<Contribution> {
    fn matches(
        &self,
        artifact_id: RuntimeFilterArtifactId,
        execution_id: QueryExecutionId,
    ) -> bool {
        self.artifact_id == artifact_id && self.execution_id == execution_id
    }
}

/// Static plan/projection shared by every attempt of one logical
/// execution. It owns no Connector access capability or planning pin.
pub struct PreparedDistributedTemplate {
    identity: PreparedDistributedTemplateIdentity,
    plan_facts: Arc<crate::preparation::attempt_plan_facts::AttemptPlanFacts>,
    compiled_template: Arc<FragmentAttachment>,
}

struct PreparedDistributedTemplateAffinity;

/// Private identity shared only by the two siblings minted from one prepared
/// logical execution. Scalar equality is insufficient: the pointer identity
/// prevents an access factory from being spliced onto an isomorphic
/// template assembled elsewhere.
#[derive(Clone)]
struct PreparedDistributedTemplateIdentity {
    handoff_id: u64,
    plan: novarocks_coordination::PlanSeal,
    affinity: Arc<PreparedDistributedTemplateAffinity>,
}

impl PreparedDistributedTemplateIdentity {
    fn new(handoff_id: u64, plan: novarocks_coordination::PlanSeal) -> Self {
        Self {
            handoff_id,
            plan,
            affinity: Arc::new(PreparedDistributedTemplateAffinity),
        }
    }

    fn exactly_matches(&self, other: &Self) -> bool {
        self.handoff_id == other.handoff_id
            && self.plan == other.plan
            && Arc::ptr_eq(&self.affinity, &other.affinity)
    }
}

#[cfg(any(test, feature = "test-support"))]
fn validate_prepared_template_affinity(
    distributed_template: &PreparedDistributedTemplateIdentity,
    access: &PreparedDistributedTemplateIdentity,
) -> Result<(), DistributedQueryError> {
    if distributed_template.exactly_matches(access) {
        Ok(())
    } else {
        Err(contract_error(
            "Connector attempt access belongs to another prepared Template",
        ))
    }
}

impl PreparedDistributedTemplate {
    /// Which plan this template was built from.
    pub const fn plan(&self) -> novarocks_coordination::PlanSeal {
        self.identity.plan
    }

    pub fn plan_facts(&self) -> &crate::preparation::attempt_plan_facts::AttemptPlanFacts {
        &self.plan_facts
    }

    /// The fragments this template has an encoded payload for.
    pub fn fragment_ids(&self) -> impl Iterator<Item = FragmentId> + '_ {
        self.compiled_template.fragment_ids()
    }

    /// What the owner that places tasks reads about this plan.
    ///
    /// Projected from the attempt's own plan facts, so the answer does not
    /// depend on which representation produced the plan; the seal it carries
    /// is what keeps it from being joined to another plan's.
    pub fn attempt_scheduling_facts(
        &self,
    ) -> Result<novarocks_coordination::ExecutionSchedulingFacts, String> {
        self.plan_facts
            .scheduling()
            .attempt_scheduling_facts(self.identity.plan)
    }

    /// Bind the static template to the exact move-only attempt request
    /// while the request is still available. The resulting typestate is what
    /// the dormant owner carries into activation after `request.bind` consumes
    /// the Query Application ticket.
    fn fork_for_attempt(&self) -> Self {
        Self {
            identity: self.identity.clone(),
            plan_facts: Arc::clone(&self.plan_facts),
            compiled_template: Arc::clone(&self.compiled_template),
        }
    }

    fn bind_request(
        self,
        request: &crate::api::AttemptPreparationRequest,
        affinity: Arc<PreparedDistributedAttemptAffinity>,
    ) -> Result<RequestBoundTemplate, DistributedQueryError> {
        validate_request_match(request.matches_plan_seal(self.plan()))?;
        Ok(RequestBoundTemplate {
            execution: request.execution(),
            template: self,
            affinity,
        })
    }
}

struct PreparedDistributedAttemptAffinity;

/// Move-only proof that one template was checked against the exact
/// Query Application attempt request before that request was consumed.
pub struct RequestBoundTemplate {
    execution: QueryExecutionId,
    template: PreparedDistributedTemplate,
    affinity: Arc<PreparedDistributedAttemptAffinity>,
}

/// Per-attempt Connector access owner minted beside the request-bound
/// template. It is reusable within that attempt, but cannot be paired with a
/// sibling from another attempt or logical template.
pub struct PreparedDistributedAttemptAccessOwner {
    execution: QueryExecutionId,
    template_identity: PreparedDistributedTemplateIdentity,
    affinity: Arc<PreparedDistributedAttemptAffinity>,
    attempt_access: Arc<crate::preparation::attempt_access::ConnectorAttemptAccessPlan>,
}

impl PreparedDistributedAttemptAccessOwner {
    pub fn instantiate(
        &self,
        manifest: &TaskManifestBinding,
    ) -> Result<PreparedDistributedQuery, DistributedQueryError> {
        let distributed_template = manifest.request_bound();
        validate_bound_attempt_affinity(distributed_template, self)?;
        Ok(project_static_attempt(
            &distributed_template.template,
            &self.attempt_access,
        ))
    }
}

/// Project the original static fragments after the caller has checked the
/// applicable template or request-bound affinity. This pure projection creates
/// no request ticket, execution identity, manifest or activation authority.
fn project_static_attempt(
    distributed_template: &PreparedDistributedTemplate,
    attempt_access: &Arc<crate::preparation::attempt_access::ConnectorAttemptAccessPlan>,
) -> PreparedDistributedQuery {
    PreparedDistributedQuery {
        handoff_id: distributed_template.identity.handoff_id,
        plan_facts: Arc::clone(&distributed_template.plan_facts),
        bundle: Arc::clone(&distributed_template.compiled_template),
        attempt_access: Arc::clone(attempt_access),
    }
}

/// One request-bound attempt handoff. Consuming it separates the dormant
/// owner from the exact Connector access owner without exposing Clone
/// on either capability.
pub struct PreparedDistributedBoundAttempt {
    distributed_template: RequestBoundTemplate,
    access: PreparedDistributedAttemptAccessOwner,
}

impl PreparedDistributedBoundAttempt {
    pub fn into_and_access(self) -> (RequestBoundTemplate, PreparedDistributedAttemptAccessOwner) {
        (self.distributed_template, self.access)
    }
}

/// Dormant inputs bound to the exact topology snapshot used to expose
/// eligible backend identities to Query Application scheduling.
///
/// The snapshot projection remains move-only until activation consumes it
/// together with the request-bound template. A caller cannot pass a
/// replacement snapshot to manifest binding later.
pub struct SnapshotBoundDormantAttemptInputs {
    distributed_template: RequestBoundTemplate,
    access: PreparedDistributedAttemptAccessOwner,
    topology: FrozenAttemptTopology,
}

impl std::fmt::Debug for SnapshotBoundDormantAttemptInputs {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SnapshotBoundDormantAttemptInputs")
            .field("execution", &self.distributed_template.execution)
            .field("topology", &self.topology)
            .finish_non_exhaustive()
    }
}

impl SnapshotBoundDormantAttemptInputs {
    pub fn capture(
        template: &PreparedDistributedAttemptTemplate,
        request: &crate::api::AttemptPreparationRequest,
        snapshot: WorkerTopologySnapshot,
    ) -> Result<Self, DistributedQueryError> {
        let topology = FrozenAttemptTopology::capture(snapshot)?;
        let bound = template.bind_attempt(request)?;
        let (distributed_template, access) = bound.into_and_access();
        Ok(Self {
            distributed_template,
            access,
            topology,
        })
    }

    pub fn eligible_backends(&self) -> &[WorkerProcessId] {
        self.topology.eligible_backends()
    }

    pub fn catalog_placement(&self) -> Option<novarocks_coordination::CatalogPlacementFacts<'_>> {
        self.topology.catalog_placement()
    }

    pub fn bind_manifest(
        self,
        schedule: &novarocks_coordination::AttemptSchedule,
    ) -> Result<ManifestBoundAttemptInputs, DistributedQueryError> {
        let manifest =
            TaskManifestBinding::bind(self.distributed_template, schedule, self.topology)?;
        Ok(ManifestBoundAttemptInputs {
            original: Some(ManifestBoundAttemptOriginals {
                manifest: Arc::new(manifest),
                access: self.access,
            }),
        })
    }
}

/// Exact activation inputs after the Query Application schedule has been
/// joined to its originating topology and template.
pub struct ManifestBoundAttemptOriginals {
    manifest: Arc<TaskManifestBinding>,
    access: PreparedDistributedAttemptAccessOwner,
}

/// The same dormant shell remains stable while its concrete original inputs
/// transfer once to the installed AP Source. An empty shell grants no access.
pub struct ManifestBoundAttemptInputs {
    original: Option<ManifestBoundAttemptOriginals>,
}

impl std::fmt::Debug for ManifestBoundAttemptInputs {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManifestBoundAttemptInputs")
            .field(
                "manifest",
                &self.original.as_ref().map(|original| &original.manifest),
            )
            .finish_non_exhaustive()
    }
}

impl ManifestBoundAttemptInputs {
    pub fn manifest(&self) -> &Arc<TaskManifestBinding> {
        &self
            .original
            .as_ref()
            .expect("original backend inputs have not transferred to their Source")
            .manifest
    }

    pub fn take_for_source(&mut self) -> ManifestBoundAttemptOriginals {
        self.original
            .take()
            .expect("one original manifest and access transfer to its Source")
    }

    pub fn eligible_backends(&self) -> &[WorkerProcessId] {
        self.manifest().eligible_backends()
    }

    pub fn execution_id(&self) -> QueryExecutionId {
        self.manifest().execution()
    }

    /// Starts a borrowed activation transaction.
    ///
    /// The exact manifest and Connector access capability remain in this
    /// dormant owner while fallible Task runtime assembly runs. Only the
    /// derived prepared view can be committed into the active behavior, so an
    /// error, cancellation, or unwind cannot strand the sole dormant inputs.
    pub fn begin_activation(
        &mut self,
    ) -> Result<ManifestBoundAttemptActivation<'_>, DistributedQueryError> {
        let original = self
            .original
            .as_mut()
            .expect("activation retains original backend inputs");
        let prepared = original.access.instantiate(&original.manifest)?;
        Ok(ManifestBoundAttemptActivation {
            inputs: self,
            prepared: Some(prepared),
        })
    }
}

/// Borrowed activation transaction over one exact manifest-bound owner.
///
/// Dropping this value simply drops the derived prepared view. The manifest
/// and access owner were never moved, which is the rollback path for every
/// early return and panic during activation.
pub struct ManifestBoundAttemptActivation<'a> {
    inputs: &'a mut ManifestBoundAttemptInputs,
    prepared: Option<PreparedDistributedQuery>,
}

impl std::fmt::Debug for ManifestBoundAttemptActivation<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ManifestBoundAttemptActivation")
            .field("manifest", self.inputs.manifest())
            .field("prepared_available", &self.prepared.is_some())
            .finish()
    }
}

impl<'a> ManifestBoundAttemptActivation<'a> {
    pub fn into_prepared_and_manifest(
        mut self,
    ) -> (PreparedDistributedQuery, &'a Arc<TaskManifestBinding>) {
        let prepared = self
            .prepared
            .take()
            .expect("one manifest activation can project only once");
        let inputs = self.inputs;
        (prepared, inputs.manifest())
    }
}

fn validate_bound_attempt_affinity(
    distributed_template: &RequestBoundTemplate,
    access: &PreparedDistributedAttemptAccessOwner,
) -> Result<(), DistributedQueryError> {
    validate_bound_attempt_identity(
        distributed_template.execution,
        &distributed_template.template.identity,
        &distributed_template.affinity,
        access.execution,
        &access.template_identity,
        &access.affinity,
    )
}

fn validate_bound_attempt_identity(
    execution: QueryExecutionId,
    compiled_template: &PreparedDistributedTemplateIdentity,
    affinity: &Arc<PreparedDistributedAttemptAffinity>,
    access_execution: QueryExecutionId,
    access_template: &PreparedDistributedTemplateIdentity,
    access_affinity: &Arc<PreparedDistributedAttemptAffinity>,
) -> Result<(), DistributedQueryError> {
    if execution == access_execution
        && compiled_template.exactly_matches(access_template)
        && Arc::ptr_eq(affinity, access_affinity)
    {
        Ok(())
    } else {
        Err(contract_error(
            "Connector attempt access belongs to another request-bound Attempt",
        ))
    }
}

fn validate_request_match(matches: bool) -> Result<(), DistributedQueryError> {
    if matches {
        Ok(())
    } else {
        Err(contract_error(
            "attempt Template belongs to another sealed preparation plan",
        ))
    }
}

/// Logical-execution owner that can materialize the Connector access view for
/// an attempt. Keeping it separate prevents a pure task manifest from retaining
/// catalog control leases or becoming a resource owner.
pub struct PreparedDistributedAttemptAccessFactory {
    identity: PreparedDistributedTemplateIdentity,
    attempt_access: Arc<crate::preparation::attempt_access::ConnectorAttemptAccessPlan>,
}

impl PreparedDistributedAttemptAccessFactory {
    fn fork_for_attempt(&self) -> Self {
        Self {
            identity: self.identity.clone(),
            attempt_access: Arc::clone(&self.attempt_access),
        }
    }
}

/// Immutable logical-execution owner of both static facts and the
/// separately held attempt-resource factory.
pub struct PreparedDistributedAttemptTemplate {
    distributed_template: PreparedDistributedTemplate,
    access: PreparedDistributedAttemptAccessFactory,
}

impl PreparedDistributedAttemptTemplate {
    pub fn from_encoding_with_candidate(
        encoded: crate::preparation::physical_encoding::EncodedCompletedPlan,
        version: novarocks_physical_plan::PlanVersionId,
    ) -> (Self, crate::preparation::CompletedPhysicalPlanCandidate) {
        let candidate = encoded.semantic_candidate.clone();
        (Self::from_encoding(encoded, version), candidate)
    }

    /// Hand this encoding to the owner that runs attempts of it.
    ///
    /// Everything an attempt reads is already here and already keyed to this
    /// encoding; the template is where the plan facts, the encoded fragments
    /// and the read capabilities stop being separate values. Opening a read
    /// takes both, and the round that opens it asks the template for the
    /// pair, exactly as it does for a sealed plan.
    pub fn from_encoding(
        encoded: crate::preparation::physical_encoding::EncodedCompletedPlan,
        plan: novarocks_physical_plan::PlanVersionId,
    ) -> Self {
        Self::for_completed_plan(
            novarocks_coordination::PlanSeal::Version(plan),
            encoded.plan_facts,
            encoded.compiled_fragments,
            encoded.access,
        )
    }
}

impl PreparedDistributedAttemptTemplate {
    /// The same template, for a plan that was completed rather than sealed.
    ///
    /// The encoding produces the fragments and scheduling facts
    /// together; the scheduling facts carry this template's handoff identity,
    /// and the single completed-plan owner moves both products here.
    pub fn for_completed_plan(
        plan: novarocks_coordination::PlanSeal,
        plan_facts: crate::preparation::attempt_plan_facts::AttemptPlanFacts,
        compiled_template: FragmentAttachment,
        attempt_access: crate::preparation::attempt_access::ConnectorAttemptAccessPlan,
    ) -> Self {
        let identity =
            PreparedDistributedTemplateIdentity::new(plan_facts.scheduling().handoff_id, plan);
        Self {
            distributed_template: PreparedDistributedTemplate {
                identity: identity.clone(),
                plan_facts: Arc::new(plan_facts),
                compiled_template: Arc::new(compiled_template),
            },
            access: PreparedDistributedAttemptAccessFactory {
                identity,
                attempt_access: Arc::new(attempt_access),
            },
        }
    }

    pub const fn manifest_template(&self) -> &PreparedDistributedTemplate {
        &self.distributed_template
    }

    /// What the owner that places tasks reads about this plan.
    pub fn attempt_scheduling_facts(
        &self,
    ) -> Result<novarocks_coordination::ExecutionSchedulingFacts, String> {
        self.distributed_template.attempt_scheduling_facts()
    }

    /// Exercise only static-fragment sharing at the encoding unit boundary.
    /// Production attempts still require the exact QA request and manifest;
    /// this fixture does not mint or bypass either of those authorities.
    #[cfg(any(test, feature = "test-support"))]
    pub fn instantiate_static_fragment_fixture(&self) -> PreparedDistributedQuery {
        validate_prepared_template_affinity(
            &self.distributed_template.identity,
            &self.access.identity,
        )
        .expect("one encoded template retains its exact sibling affinity");
        project_static_attempt(&self.distributed_template, &self.access.attempt_access)
    }

    /// Bind both owners to the same original request and template affinity.
    pub fn bind_attempt(
        &self,
        request: &crate::api::AttemptPreparationRequest,
    ) -> Result<PreparedDistributedBoundAttempt, DistributedQueryError> {
        let affinity = Arc::new(PreparedDistributedAttemptAffinity);
        let distributed_template = self
            .distributed_template
            .fork_for_attempt()
            .bind_request(request, Arc::clone(&affinity))?;
        let access_factory = self.access.fork_for_attempt();
        let access = PreparedDistributedAttemptAccessOwner {
            execution: request.execution(),
            template_identity: access_factory.identity,
            affinity,
            attempt_access: access_factory.attempt_access,
        };
        Ok(PreparedDistributedBoundAttempt {
            distributed_template,
            access,
        })
    }
}

/// One attempt's owned prepared/typestate. It can only be instantiated
/// from the logical execution's immutable attempt template.
///
/// Its payload is the template's own, shared: an attempt holds the
/// static plans the completed plan froze and never a copy of them.
pub struct PreparedDistributedQuery {
    handoff_id: u64,
    plan_facts: Arc<crate::preparation::attempt_plan_facts::AttemptPlanFacts>,
    bundle: Arc<FragmentAttachment>,
    attempt_access: Arc<crate::preparation::attempt_access::ConnectorAttemptAccessPlan>,
}

impl PreparedDistributedQuery {
    /// Whether two attempts create their tasks from the same frozen plans.
    #[cfg(any(test, feature = "test-support"))]
    pub fn shares_fragments_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.bundle, &other.bundle)
    }

    pub fn statement_detail_nodes(
        &self,
    ) -> Option<Arc<crate::preparation::attempt_plan_facts::StatementDetailNodes>> {
        self.plan_facts.detail_nodes()
    }

    /// Every connector scan this round must enumerate splits for.
    ///
    /// Preparation deliberately never calls a split manager: enumeration is
    /// lazy and belongs to the execution round, which owns the sources it
    /// opens and closes them when the round ends.
    pub fn connector_scans(&self) -> impl Iterator<Item = (FragmentId, i32)> + '_ {
        self.plan_facts
            .scans()
            .iter()
            .map(|scan| (scan.fragment_id, scan.plan_node_id))
    }

    pub fn required_aggregate_scope_scans(
        &self,
    ) -> impl Iterator<Item = (u32, novarocks_coordination::split::ScanNodeKey)> + '_ {
        self.plan_facts
            .runtime_filters()
            .deployment_bindings()
            .iter()
            .filter(|binding| binding.required_scope)
            .map(|binding| {
                (
                    binding.channel_id,
                    novarocks_coordination::split::ScanNodeKey::new(
                        binding.fragment_id,
                        binding.node_id,
                    ),
                )
            })
    }

    /// Resolve one exact scan from the immutable logical execution.
    ///
    /// Attempt initialization uses this borrowed view only to clone the
    /// secret-free fields of one scan into a blocking-call recipe. The
    /// immutable artifact itself remains owned by the actor.
    /// The plan facts one exact scan was frozen with.
    ///
    /// Attempt initialization joins these to the capability it holds for that
    /// scan; the facts themselves carry no capability and no lease.
    pub fn scan_facts(
        &self,
        fragment_id: FragmentId,
        node_id: i32,
    ) -> Option<&crate::preparation::attempt_plan_facts::AttemptScanFacts> {
        self.plan_facts.scan(fragment_id, node_id)
    }

    pub fn rewritten_target_fact(
        &self,
    ) -> Result<
        Option<
            &novarocks_connector_api::connector::read_stack::runtime::ConnectorRewrittenTargetFact,
        >,
        String,
    > {
        self.attempt_access.rewritten_target_fact()
    }

    pub fn share_connector_attempt_access(
        &self,
        fragment_id: FragmentId,
        node_id: i32,
    ) -> Option<Arc<crate::preparation::attempt_access::ConnectorAttemptAccessEntry>> {
        self.attempt_access.share(fragment_id, node_id)
    }

    /// Project the exact application-owned Task manifest into the existing
    /// carrier encoder input. This is a one-way representation change:
    /// every placement, scan unit and exchange route is copied from the
    /// manifest, and no scheduler or live topology capability is consulted.
    pub fn schedule_from_manifest(
        &self,
        manifest: &TaskManifestBinding,
    ) -> Result<ValidatedFragmentSchedule, DistributedQueryError> {
        if self.handoff_id != manifest.request_bound().template.identity.handoff_id {
            return Err(contract_error(
                "Task manifest belongs to another prepared Query",
            ));
        }

        Self::project_schedule(manifest)
    }

    fn project_schedule(
        manifest: &TaskManifestBinding,
    ) -> Result<ValidatedFragmentSchedule, DistributedQueryError> {
        let mut frozen_live_backends = BTreeMap::new();
        let mut backend_by_process = BTreeMap::new();
        for node_execution in manifest.node_executions() {
            let backend = node_execution.backend();
            backend_by_process.insert(backend.process_id(), backend);
            match frozen_live_backends.insert(backend.worker_index(), backend.target().clone()) {
                Some(previous) if previous != *backend.target() => {
                    return Err(contract_error(format!(
                        "Task manifest backend ordinal {} names conflicting frozen targets",
                        backend.worker_index()
                    )));
                }
                _ => {}
            }
        }

        let mut by_fragment = BTreeMap::<FragmentId, Vec<TaskPlacement>>::new();
        let mut task_location = BTreeMap::new();
        for task in manifest.tasks() {
            let backend = backend_by_process
                .get(&task.identity().worker_process_id())
                .copied()
                .ok_or_else(|| {
                    contract_error(format!(
                        "Task manifest task {} has no frozen backend context",
                        task.identity()
                    ))
                })?;
            let placements = by_fragment.entry(task.fragment_id()).or_default();
            if placements.len() != task.instance_index() {
                return Err(contract_error(format!(
                    "Task manifest fragment {} instance order is not contiguous at {}",
                    task.fragment_id(),
                    task.instance_index()
                )));
            }
            let placement = TaskPlacement::from_manifest(task, backend);
            task_location.insert(
                task.identity(),
                (placement.fragment_id, placement.instance_index),
            );
            placements.push(placement);
        }

        let (root_fragment_id, root_instance_index) = task_location
            .get(&manifest.root())
            .copied()
            .ok_or_else(|| contract_error("Task manifest root has no placement"))?;
        let root_task_key = by_fragment[&root_fragment_id][root_instance_index].task_key;
        let root_worker_index = by_fragment[&root_fragment_id][root_instance_index].worker_index;
        Ok(ValidatedFragmentSchedule {
            catalog_mode: manifest.catalog_management_mode(),
            handoff_id: manifest.request_bound().template.identity.handoff_id,
            execution_id: manifest.execution(),
            inner: SchedulingPlan {
                root_fragment_id,
                by_fragment,
                root_task_key,
                root_worker_index,
            },
            frozen_live_backends,
        })
    }

    pub fn bind_schedule(
        self,
        schedule: ValidatedFragmentSchedule,
    ) -> Result<ScheduleBoundDistributedQuery, DistributedQueryError> {
        if self.handoff_id != schedule.handoff_id {
            return Err(contract_error(
                "validated fragment schedule belongs to a different prepared query handoff",
            ));
        }
        Ok(ScheduleBoundDistributedQuery {
            handoff_id: self.handoff_id,
            plan_facts: self.plan_facts,
            bundle: self.bundle,
            // Leave access and the planning pins with the original dormant
            // owner. Only development catalogs need read definitions.
            read_catalogs: if schedule.catalog_mode
                == Some(novarocks_execution_types::CatalogManagementMode::Static)
            {
                Vec::new()
            } else {
                self.attempt_access
                    .iter()
                    .map(|(_, _, read)| read.catalog_properties().clone())
                    .collect()
            },
            schedule,
        })
    }
}

/// A core artifact bound to one validated schedule. Query initialization/control
/// readiness and the connector install/ACK barrier must first complete.
pub struct ScheduleBoundDistributedQuery {
    handoff_id: u64,
    /// Carried only so the submission encoder at the end of this
    /// chain can read it; nothing in between reads the plan through it.
    plan_facts: Arc<crate::preparation::attempt_plan_facts::AttemptPlanFacts>,
    bundle: Arc<FragmentAttachment>,
    schedule: ValidatedFragmentSchedule,
    read_catalogs: Vec<CatalogProperties>,
}

impl ScheduleBoundDistributedQuery {
    /// Protocol fixtures already have the exact placed template and no
    /// Connector access. Use the same projection as an initialized source.
    #[cfg(all(any(test, feature = "test-support"), novarocks_dev_controls))]
    pub fn protocol_fixture(manifest: &TaskManifestBinding) -> Self {
        let template = &manifest.request_bound().template;
        Self {
            handoff_id: template.identity.handoff_id,
            plan_facts: template.plan_facts.clone(),
            bundle: template.compiled_template.clone(),
            schedule: PreparedDistributedQuery::project_schedule(manifest).unwrap(),
            read_catalogs: Vec::new(),
        }
    }

    pub fn runtime_filter_scheduled_view(
        &self,
    ) -> Result<RuntimeFilterScheduledView<'_>, DistributedQueryError> {
        let frozen_live_backends = self
            .schedule
            .frozen_live_backends
            .values()
            .map(|target| {
                Ok(RuntimeFilterWorkerTopologyEntry {
                    worker_index: target.worker_index(),
                    endpoint: target.endpoint().map_err(|error| {
                        contract_error(format!(
                            "runtime filter frozen backend {} has invalid endpoint: {error}",
                            target.worker_index()
                        ))
                    })?,
                    process_id: target.process_id().map_err(|error| {
                        contract_error(format!(
                            "runtime filter frozen backend {} has invalid process identity: {error}",
                            target.worker_index()
                        ))
                    })?,
                })
            })
            .collect::<Result<Vec<_>, DistributedQueryError>>()?;
        Ok(RuntimeFilterScheduledView {
            artifact_id: RuntimeFilterArtifactId(self.schedule.handoff_id),
            execution_id: self.schedule.execution_id,
            scheduled_backend_ids: self.schedule.backend_ids(),
            frozen_live_backend_ids: self.schedule.frozen_live_backend_ids(),
            frozen_live_backends,
            has_runtime_filter_channels: self.plan_facts.runtime_filters().has_channels(),
            deployment_facts: RuntimeFilterDeploymentFactsView::new(
                self.plan_facts.runtime_filters(),
                self.schedule.planning_schedule(),
            ),
            _private: std::marker::PhantomData,
        })
    }

    pub fn seal_runtime_filter_deployment<Contribution>(
        &self,
        contributions: impl IntoIterator<Item = (usize, Contribution)>,
    ) -> Result<RuntimeFilterDeploymentAttachment<Contribution>, DistributedQueryError> {
        self.runtime_filter_scheduled_view()?.seal(contributions)
    }

    pub fn attach_runtime_filter_deployment<Contribution>(
        self,
        attachment: RuntimeFilterDeploymentAttachment<Contribution>,
    ) -> Result<RuntimeFilterDeploymentReadyDistributedQuery<Contribution>, DistributedQueryError>
    {
        if !attachment.matches(
            RuntimeFilterArtifactId(self.schedule.handoff_id),
            self.schedule.execution_id,
        ) {
            return Err(contract_error(
                "runtime filter deployment attachment belongs to a different attempt schedule",
            ));
        }
        Ok(RuntimeFilterDeploymentReadyDistributedQuery {
            handoff_id: self.handoff_id,
            plan_facts: self.plan_facts,
            bundle: self.bundle,
            schedule: self.schedule,
            runtime_filter_contributions: attachment.contributions,
            read_catalogs: self.read_catalogs,
        })
    }
}

/// Coordinator-only schedule/topology facts. It has no constructor and exposes no
/// mutable schedule, graph, or SQL planner type.
#[derive(Clone)]
pub struct RuntimeFilterScheduledView<'a> {
    artifact_id: RuntimeFilterArtifactId,
    execution_id: QueryExecutionId,
    scheduled_backend_ids: Vec<usize>,
    frozen_live_backend_ids: Vec<usize>,
    frozen_live_backends: Vec<RuntimeFilterWorkerTopologyEntry>,
    has_runtime_filter_channels: bool,
    deployment_facts: RuntimeFilterDeploymentFactsView<'a>,
    _private: std::marker::PhantomData<&'a ()>,
}

impl<'a> RuntimeFilterScheduledView<'a> {
    pub fn artifact_id(self) -> RuntimeFilterArtifactId {
        self.artifact_id
    }

    pub fn query_id(self) -> novarocks_execution_types::QueryId {
        self.execution_id.query_id()
    }

    pub fn deployment_epoch(self) -> u64 {
        self.execution_id.attempt_id().get()
    }

    pub fn scheduled_backend_ids(self) -> impl ExactSizeIterator<Item = usize> + 'a {
        self.scheduled_backend_ids.into_iter()
    }

    pub fn frozen_live_backend_ids(self) -> impl ExactSizeIterator<Item = usize> + 'a {
        self.frozen_live_backend_ids.into_iter()
    }

    pub fn frozen_live_backends(
        self,
    ) -> impl ExactSizeIterator<Item = RuntimeFilterWorkerTopologyEntry> + 'a {
        self.frozen_live_backends.into_iter()
    }

    /// A sealed graph-level fact only. It deliberately exposes neither the
    /// SQL graph nor a reconstruction handle; Coordinator uses it to preserve
    /// the distinct empty-graph lifecycle contract.
    pub fn has_runtime_filter_channels(&self) -> bool {
        self.has_runtime_filter_channels
    }

    /// The deployment owner receives immutable planner and schedule facts,
    /// never a SQL graph, placement draft, or compiler handle.
    pub fn deployment_facts(&self) -> RuntimeFilterDeploymentFactsView<'a> {
        self.deployment_facts
    }

    pub fn seal<Contribution>(
        self,
        contributions: impl IntoIterator<Item = (usize, Contribution)>,
    ) -> Result<RuntimeFilterDeploymentAttachment<Contribution>, DistributedQueryError> {
        let mut by_backend = BTreeMap::new();
        for (worker_index, contribution) in contributions {
            if by_backend.insert(worker_index, contribution).is_some() {
                return Err(contract_error(format!(
                    "runtime filter deployment attachment repeats backend {worker_index}"
                )));
            }
        }
        if !by_backend.is_empty() {
            let expected = self
                .frozen_live_backend_ids
                .iter()
                .copied()
                .collect::<BTreeSet<_>>();
            let actual = by_backend.keys().copied().collect::<BTreeSet<_>>();
            if actual != expected {
                let missing = expected.difference(&actual).copied().collect::<Vec<_>>();
                let unknown = actual.difference(&expected).copied().collect::<Vec<_>>();
                return Err(contract_error(format!(
                    "runtime filter deployment attachment backend set mismatch: missing={missing:?} unknown={unknown:?}"
                )));
            }
        }
        Ok(RuntimeFilterDeploymentAttachment {
            artifact_id: self.artifact_id,
            execution_id: self.execution_id,
            contributions: by_backend,
        })
    }
}

/// One backend of the frozen live topology, addressed by its round-local
/// scheduling ordinal. Runtime-filter deployment turns these into participants.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuntimeFilterWorkerTopologyEntry {
    worker_index: usize,
    endpoint: RuntimeEndpoint,
    process_id: WorkerProcessId,
}

impl RuntimeFilterWorkerTopologyEntry {
    pub const fn worker_index(&self) -> usize {
        self.worker_index
    }

    pub const fn endpoint(&self) -> &RuntimeEndpoint {
        &self.endpoint
    }

    pub const fn process_id(&self) -> WorkerProcessId {
        self.process_id
    }
}

/// Only this typestate represents a fully bound RF query. Its generic Init
/// entrypoint is intentionally introduced separately from the legacy
/// transition entrypoint while owner-local deployment compilation migrates.
pub struct RuntimeFilterDeploymentReadyDistributedQuery<Contribution> {
    handoff_id: u64,
    /// Carried only so the submission encoder at the end of this
    /// chain can read it; nothing in between reads the plan through it.
    plan_facts: Arc<crate::preparation::attempt_plan_facts::AttemptPlanFacts>,
    bundle: Arc<FragmentAttachment>,
    schedule: ValidatedFragmentSchedule,
    runtime_filter_contributions: BTreeMap<usize, Contribution>,
    read_catalogs: Vec<CatalogProperties>,
}

impl<Contribution> RuntimeFilterDeploymentReadyDistributedQuery<Contribution> {
    /// Freeze this attempt's shared facts for the task protocol.
    ///
    /// It performs the same admission the lifecycle path performs before it
    /// may encode a submission -- the execution-id check and the query-wide
    /// catalog freeze -- and deliberately stops there: on the task path a
    /// node execution is established by the substrate itself, so there is no
    /// barrier to enter and no participant manifest to compile.
    pub fn prepare_task_execution(
        self,
        options: QueryInitOptions,
        catalog_management_mode: Option<novarocks_execution_types::CatalogManagementMode>,
        project: CatalogProjection,
    ) -> Result<TaskExecutionPreparedQuery<Contribution>, DistributedQueryError> {
        if options.execution_id().query_id() != self.schedule.execution_id.query_id()
            || options.execution_id().attempt_id().get()
                != self.schedule.execution_id.attempt_id().get()
        {
            return Err(contract_error(
                "task execution preparation execution id does not match validated schedule",
            ));
        }
        let (options, catalog_pin) = if catalog_management_mode
            == Some(novarocks_execution_types::CatalogManagementMode::Static)
        {
            // Static work carries only handles. The dormant owner retains FE pins.
            (options, None)
        } else {
            let pin =
                freeze_query_catalog_lease(&self.read_catalogs, options.catalog_set(), project)?;
            (
                options.with_catalog_set(pin.catalog_set().clone()),
                Some(pin),
            )
        };
        Ok(TaskExecutionPreparedQuery {
            handoff_id: self.handoff_id,
            plan_facts: self.plan_facts,
            bundle: self.bundle,
            schedule: self.schedule,
            options,
            _catalog_pin: catalog_pin,
            runtime_filter_contributions: self.runtime_filter_contributions,
        })
    }
}

/// One attempt's frozen inputs for the task protocol.
///
/// It exists so that the execution-id check, the query-wide catalog freeze and
/// the retained planning pins are done once here rather than duplicated at
/// the call site. A node execution is established by the substrate itself, so
/// this value goes straight from frozen facts to task creation: there is no
/// barrier between the two for it to sit behind.
pub struct TaskExecutionPreparedQuery<Contribution> {
    handoff_id: u64,
    plan_facts: Arc<crate::preparation::attempt_plan_facts::AttemptPlanFacts>,
    bundle: Arc<FragmentAttachment>,
    schedule: ValidatedFragmentSchedule,
    options: QueryInitOptions,
    /// Held, never read: the FE control leases inside it are released when it
    /// drops, and this value is what keeps them alive for the whole attempt.
    /// A backend still resolving a catalog through one of them must not find
    /// its planning ownership already gone.
    _catalog_pin: Option<QueryCatalogPin>,
    runtime_filter_contributions: BTreeMap<usize, Contribution>,
}

impl<Contribution> TaskExecutionPreparedQuery<Contribution> {
    /// Stable placement identity facts for the owner-local submission
    /// mapper, exactly as the lifecycle path's own typestate exposes them.
    pub fn submission_view(&self) -> Result<SubmissionEncodingView<'_>, DistributedQueryError> {
        submission_encoding_view(
            self.handoff_id,
            self.schedule.execution_id,
            self.plan_facts.submission(),
            &self.bundle,
            &self.schedule.inner,
            self.options.submission_options(),
        )
    }

    /// The query-wide catalog contribution every node execution establishes.
    pub fn catalog_set(&self) -> &MaterializedCatalogs {
        self.options.catalog_set()
    }

    /// The runtime-filter contribution each scheduled backend establishes.
    ///
    /// Keyed by backend index because that is what the compiler produced; the
    /// caller translates to process identity through the same ownership map
    /// the graph is built with, so a contribution can never be established on
    /// a process the schedule did not name.
    pub const fn runtime_filter_contributions(&self) -> &BTreeMap<usize, Contribution> {
        &self.runtime_filter_contributions
    }

    pub const fn init_options(&self) -> &QueryInitOptions {
        &self.options
    }

    /// Consume a matching submission attachment.
    ///
    /// The attachment is validated against this exact handoff for the same
    /// reason the lifecycle path validates it: a submission set produced for
    /// another artifact would place tasks this schedule never admitted.
    pub fn seal_task_submission(
        &self,
        attachment: SubmissionAttachment,
    ) -> Result<TaskExecutionSubmission, DistributedQueryError> {
        if !attachment.matches(self.handoff_id, self.schedule.execution_id) {
            return Err(contract_error(
                "submission attachment does not belong to this task execution handoff",
            ));
        }
        let (submissions, root_fetch) = attachment.into_parts();
        Ok(TaskExecutionSubmission {
            submissions,
            root_fetch,
        })
    }
}

/// Everything the coordinator needs after the encoder has run.
///
/// The catalog lease deliberately does not travel with it: it stays on
/// [`TaskExecutionPreparedQuery<Contribution>`], which the coordinator keeps alive for the
/// whole attempt. Dropping the FE control leases while tasks are running would
/// release planning ownership of a catalog the backends are still reading
/// through.
pub struct TaskExecutionSubmission {
    submissions: Vec<ValidatedSubmission>,
    root_fetch: RootFetchMetadata,
}

impl TaskExecutionSubmission {
    pub fn into_parts(self) -> (Vec<ValidatedSubmission>, RootFetchMetadata) {
        (self.submissions, self.root_fetch)
    }
}

/// Freeze every catalog required by connector reads into the exact query-wide Init
/// contribution. `MaterializedCatalogs` is the sole BE materialization input: never
/// recover these values from the current FE control host after query assembly
/// has started.
/// Merge read definitions into the frozen writer set for development catalogs.
/// The original Connector access still retains the FE planning pins.
fn freeze_query_catalog_lease(
    read_catalogs: &[CatalogProperties],
    existing: &MaterializedCatalogs,
    project: CatalogProjection,
) -> Result<QueryCatalogPin, DistributedQueryError> {
    let connector_reads = read_catalogs
        .iter()
        .map(|catalog| {
            catalog.backend_execution_projection().map_err(|error| {
                contract_error(format!(
                    "project catalog generation for backend execution: {error}"
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let catalog_set = merge_catalog_properties(existing, project, connector_reads)?;
    Ok(QueryCatalogPin::new(catalog_set, Vec::new()))
}

/// Add the original sealed writer's BE materialization input without resolving
/// a current catalog or acquiring another generation. Typed reads merge through
/// this same conflict-checking author during task preparation.
pub fn merge_write_session_catalog(
    existing: &MaterializedCatalogs,
    project: CatalogProjection,
    writer: &CatalogProperties,
) -> Result<MaterializedCatalogs, DistributedQueryError> {
    let writer = writer.backend_execution_projection().map_err(|error| {
        contract_error(format!(
            "project write catalog for backend execution: {error}"
        ))
    })?;
    merge_catalog_properties(existing, project, [writer])
}

pub fn merge_catalog_properties(
    existing: &MaterializedCatalogs,
    project: CatalogProjection,
    additional: impl IntoIterator<Item = CatalogProperties>,
) -> Result<MaterializedCatalogs, DistributedQueryError> {
    let mut by_handle: BTreeMap<CatalogHandle, CatalogProperties> = existing
        .iter()
        .cloned()
        .map(|properties| (properties.handle().clone(), properties))
        .collect();
    for properties in additional {
        let handle = properties.handle().clone();
        match by_handle.get(&handle) {
            Some(existing) if existing != &properties => {
                return Err(contract_error(
                    "connector scans freeze conflicting materialization inputs for one catalog handle",
                ));
            }
            Some(_) => {}
            None => {
                by_handle.insert(handle, properties);
            }
        }
    }
    project(by_handle.into_values().collect())
        .map_err(|error| contract_error(format!("invalid query catalog set: {error}")))
}

/// Core-validated schedule. It cannot be cloned, deconstructed, or created
/// without the immutable view from the same prepared handoff.
pub struct ValidatedFragmentSchedule {
    catalog_mode: Option<novarocks_execution_types::CatalogManagementMode>,
    handoff_id: u64,
    execution_id: QueryExecutionId,
    inner: SchedulingPlan,
    /// The live-backend topology this schedule was frozen against, keyed by
    /// the round-local scheduling ordinal. Runtime-filter deployment reads it
    /// to decide which backends a contribution set must cover.
    frozen_live_backends: BTreeMap<usize, LiveWorkerTarget>,
}

impl ValidatedFragmentSchedule {
    /// Where each fragment's instances were admitted.
    ///
    /// Deliberately narrower than the whole plan: split assignment needs only
    /// the placements, and handing out the plan would let a caller re-derive
    /// routing decisions this schedule already froze.
    pub fn fragment_placements(
        &self,
    ) -> &BTreeMap<FragmentId, Vec<novarocks_coordination::placement::TaskPlacement>> {
        &self.inner.by_fragment
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    pub fn backend_ids(&self) -> Vec<usize> {
        self.inner
            .by_fragment
            .values()
            .flatten()
            .map(|placement| placement.worker_index)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn frozen_live_backend_ids(&self) -> Vec<usize> {
        self.frozen_live_backends.keys().copied().collect()
    }

    /// Return the immutable placement result used to freeze a connector write
    /// manifest before the binding-install barrier.  The schedule remains
    /// sealed: callers can inspect it for control planning but cannot alter
    /// placements after writer identities have been derived.
    pub const fn planning_schedule(&self) -> &SchedulingPlan {
        &self.inner
    }
}

pub struct ValidatedSubmission {
    worker_index: usize,
    task_key: UniqueId,
    execution_id: QueryExecutionId,
    fragment: Arc<crate::preparation::frozen::FragmentArtifact>,
    pipeline_dop: std::num::NonZeroUsize,
}

impl ValidatedSubmission {
    pub fn new(
        worker_index: usize,
        submission_task_key: UniqueId,
        execution_id: QueryExecutionId,
        fragment: Arc<crate::preparation::frozen::FragmentArtifact>,
        pipeline_dop: std::num::NonZeroUsize,
    ) -> Self {
        Self {
            worker_index,
            task_key: submission_task_key,
            execution_id,
            fragment,
            pipeline_dop,
        }
    }

    pub const fn worker_index(&self) -> usize {
        self.worker_index
    }

    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }

    pub fn fragment_id(&self) -> FragmentId {
        self.fragment.facts().fragment_id()
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    /// Retain the shared package until the graph binds the task's topology.
    pub fn into_creation_parts(
        self,
    ) -> (
        Arc<crate::preparation::frozen::FragmentArtifact>,
        std::num::NonZeroUsize,
    ) {
        (self.fragment, self.pipeline_dop)
    }
}

#[derive(Clone)]
pub struct RootFetchMetadata {
    fragment_id: FragmentId,
    worker_index: usize,
    task_key: UniqueId,
    uses_result_buffer: bool,
}

impl RootFetchMetadata {
    pub const fn fragment_id(&self) -> FragmentId {
        self.fragment_id
    }

    pub const fn worker_index(&self) -> usize {
        self.worker_index
    }

    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }

    pub const fn uses_result_buffer(&self) -> bool {
        self.uses_result_buffer
    }
}

fn submission_encoding_view<'a>(
    handoff_id: u64,
    execution_id: QueryExecutionId,
    plan: &'a crate::preparation::submission::SubmissionPlanFacts,
    bundle: &'a FragmentAttachment,
    schedule: &'a SchedulingPlan,
    options: &'a novarocks_execution_types::query_options::QueryOptions,
) -> Result<SubmissionEncodingView<'a>, DistributedQueryError> {
    validate_artifact_fragment_sets(&plan.fragment_ids(), bundle, schedule)
        .map_err(contract_error)?;
    validate_scheduling_placements(schedule).map_err(contract_error)?;
    let keys = schedule
        .by_fragment
        .iter()
        .flat_map(|(&fragment_id, placements)| {
            placements.iter().map(move |placement| {
                SubmissionKey::new(placement.worker_index, fragment_id, placement.task_key)
            })
        })
        .collect::<Vec<_>>();
    let root = SubmissionKey::new(
        schedule.root_worker_index,
        schedule.root_fragment_id,
        schedule.root_task_key,
    );
    let plan_root = plan.fragment(schedule.root_fragment_id).ok_or_else(|| {
        contract_error(format!(
            "scheduled execution root fragment {} is absent from the plan",
            schedule.root_fragment_id
        ))
    })?;
    let root_fetch = RootFetchMetadata {
        fragment_id: schedule.root_fragment_id,
        worker_index: schedule.root_worker_index,
        task_key: schedule.root_task_key,
        uses_result_buffer: plan_root.role().uses_result_buffer(),
    };
    validate_root_output_columns(plan_root.output_columns())?;
    SubmissionEncodingView::new(
        handoff_id,
        execution_id,
        keys,
        root,
        plan.clone(),
        bundle,
        schedule,
        options,
        root_fetch,
    )
}

pub fn validate_root_output_columns(
    outputs: &[PlanOutputColumn],
) -> Result<(), DistributedQueryError> {
    u32::try_from(outputs.len()).map_err(|_| contract_error("too many root output columns"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryId};
    #[test]
    fn attempt_template_affinity_rejects_cross_assembly_splice() {
        let plan_seal = novarocks_coordination::PlanSeal::Version(
            novarocks_physical_plan::PlanVersionId::try_new([41; 16]).expect("plan version"),
        );
        let identity = PreparedDistributedTemplateIdentity::new(41, plan_seal);
        let exact_access_identity = identity.clone();
        let foreign_access_identity = PreparedDistributedTemplateIdentity::new(41, plan_seal);

        validate_prepared_template_affinity(&identity, &exact_access_identity)
            .expect("siblings minted together retain the same private token");
        let error = validate_prepared_template_affinity(&identity, &foreign_access_identity)
            .expect_err("equal scalar identities from separate assemblies must be rejected");
        assert!(error.message().contains("another prepared Template"));
    }

    #[test]
    fn request_binding_rejects_a_foreign_plan_seal_match() {
        validate_request_match(true).expect("an exact request seal match is accepted");
        let error = validate_request_match(false)
            .expect_err("a foreign request seal must not produce a bound typestate");
        assert!(error.message().contains("another sealed preparation plan"));
    }

    #[test]
    fn attempt_access_rejects_a_cross_attempt_backend_splice() {
        let query_id = QueryId::new(43, 79);
        let first_execution =
            QueryExecutionId::new(query_id, AttemptId::new(1).expect("valid first attempt"))
                .expect("valid first execution");
        let second_execution =
            QueryExecutionId::new(query_id, AttemptId::new(2).expect("valid second attempt"))
                .expect("valid second execution");
        let plan_seal = novarocks_coordination::PlanSeal::Version(
            novarocks_physical_plan::PlanVersionId::try_new([47; 16]).expect("plan version"),
        );
        let template = PreparedDistributedTemplateIdentity::new(47, plan_seal);
        let exact_template = template.clone();
        let affinity = Arc::new(PreparedDistributedAttemptAffinity);
        let exact_affinity = Arc::clone(&affinity);
        let foreign_affinity = Arc::new(PreparedDistributedAttemptAffinity);

        validate_bound_attempt_identity(
            first_execution,
            &template,
            &affinity,
            first_execution,
            &exact_template,
            &exact_affinity,
        )
        .expect("siblings minted for one request bind are accepted");
        let error = validate_bound_attempt_identity(
            first_execution,
            &template,
            &affinity,
            second_execution,
            &exact_template,
            &foreign_affinity,
        )
        .expect_err("access from another attempt must not splice onto the Owner");
        assert!(error.message().contains("another request-bound Attempt"));
    }

    #[test]
    fn runtime_filter_deployment_attachment_is_bound_to_one_attempt() {
        let query_id = QueryId::new(41, 74);
        let first_attempt =
            QueryExecutionId::new(query_id, AttemptId::new(1).expect("valid attempt"))
                .expect("valid execution id");
        let second_attempt =
            QueryExecutionId::new(query_id, AttemptId::new(2).expect("valid attempt"))
                .expect("valid execution id");
        let artifact_id = RuntimeFilterArtifactId(17);
        let attachment = RuntimeFilterDeploymentAttachment::<()> {
            artifact_id,
            execution_id: first_attempt,
            contributions: BTreeMap::new(),
        };

        assert!(attachment.matches(artifact_id, first_attempt));
        assert!(!attachment.matches(artifact_id, second_attempt));
        assert!(!attachment.matches(RuntimeFilterArtifactId(18), first_attempt));
    }
}
pub fn validate_artifact_fragment_sets(
    expected: &BTreeSet<FragmentId>,
    bundle: &FragmentAttachment,
    scheduling: &SchedulingPlan,
) -> Result<(), String> {
    let compiled_fragment_ids = bundle.fragment_ids().collect::<BTreeSet<_>>();
    if &compiled_fragment_ids != expected {
        return Err(fragment_set_mismatch(
            "native",
            expected,
            &compiled_fragment_ids,
        ));
    }
    let scheduled = scheduling.fragment_ids().collect::<BTreeSet<_>>();
    if &scheduled != expected {
        return Err(fragment_set_mismatch("scheduled", expected, &scheduled));
    }
    Ok(())
}

fn fragment_set_mismatch(
    label: &str,
    expected: &BTreeSet<FragmentId>,
    actual: &BTreeSet<FragmentId>,
) -> String {
    let missing = expected.difference(actual).copied().collect::<Vec<_>>();
    let unknown = actual.difference(expected).copied().collect::<Vec<_>>();
    format!(
        "{label} fragment ids mismatch: expected={expected:?} actual={actual:?} missing={missing:?} unknown={unknown:?}"
    )
}

pub fn validate_scheduling_placements(plan: &SchedulingPlan) -> Result<(), String> {
    for (&fragment_id, placements) in &plan.by_fragment {
        if placements.is_empty() {
            return Err(format!(
                "scheduling plan fragment {fragment_id} has no placements"
            ));
        }
        for (placement_index, placement) in placements.iter().enumerate() {
            if placement.fragment_id != fragment_id {
                return Err(format!(
                    "scheduling plan map key {fragment_id} does not match placement \
                     {placement_index} fragment_id {}",
                    placement.fragment_id
                ));
            }
        }
    }
    Ok(())
}
