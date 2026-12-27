// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Actual AP protocol recipe bound to QA's original schedule and request.
//! This recipe has no catalog preparation, Ready or manifest-access
//! owner. Its real protocol Sources use the sole production installer.

use novarocks_coordination::placement::{SchedulingPlan, TaskPlacement};
use novarocks_coordination::{
    activation::{AttemptActivationInputs, AttemptPlanPolicy},
    header::CreationHeaderMaterialPreparation,
};
use novarocks_coordinator_rpc::creation_header::AttemptCreationHeaderFacts;
use novarocks_coordinator_rpc::task_result_transport::{RpcTaskResultTransport, TaskReadGrace};
pub(crate) mod split;

use super::CoordinatorFixture;
#[cfg(novarocks_dev_controls)]
use super::drive_until_with_original_clock;
use crate::coordination::install::Process;
use crate::fixtures::static_fragments::frozen_package;
use crate::query_execution::internal_consumer::attempt_handoff::{
    AttemptHandoffProducer, AttemptHandoffResources,
};
use crate::rpc::data_runtime::CoordinatorDataRuntime;
use crate::task_execution::clock::ManualClock;
use novarocks_attempt::ids::IdSeed;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::delivery::{RootRelayBinding, RootRelayFrontier};
use novarocks_coordination::{
    AttemptSchedule, ExecutionSchedulingFacts, FragmentSchedulingFacts, PlanSeal,
};
use novarocks_coordination_types::ExecutionEffect;
use novarocks_execution_types::TaskIdentity;
use novarocks_execution_types::WorkerProcessDescriptor;
use novarocks_physical_plan::PipelineDopDomain;
use novarocks_proto::{
    catalog::CatalogSet,
    novarocks::{QueryOptions, RuntimeFilterContribution},
};
use novarocks_query::api::{
    ActivatedAttempt, AttemptActivationFuture, AttemptConvergenceFuture, AttemptPreparationError,
    AttemptPreparationPort, AttemptPreparationWork, DormantAttemptOwner,
};
use novarocks_query::cancellation::deadlines::{CancellationView, StatementContext};
use novarocks_query::preparation::artifact::{TaskManifestBinding, ValidatedSubmission};
use novarocks_query::preparation::manifest_projection::ManifestAttemptInputs;
use novarocks_query_results::ResultWindowAlias;
use novarocks_result_types::{RootOutputKind, RootProfileId};
use novarocks_rpc_codec::TransportBudget;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::Duration};

/// Passive snapshot of the SAME installed protocol graph. TaskNode is ids
/// only; StageNode/EdgeNode retain only frozen values. No creation seed,
/// descriptor, fragment bytes, Work, Scope or factory is retained here.
#[derive(Clone, Debug)]
pub(crate) struct RecipeGraphSnapshot {
    pub(crate) plan: PlanSeal,
    pub(crate) root: TaskIdentity,
    pub(crate) tasks: Vec<novarocks_coordination::graph::TaskNode>,
    pub(crate) edges: Vec<novarocks_coordination::graph::EdgeNode>,
}
impl RecipeGraphSnapshot {
    fn capture(plan: PlanSeal, original: &novarocks_coordination::graph::TaskGraph) -> Self {
        Self {
            plan,
            root: original.root_identity(),
            tasks: original.tasks().cloned().collect(),
            edges: original.edges().cloned().collect(),
        }
    }
}

#[derive(Default)]
pub(crate) struct RecipeObservation {
    pub(crate) scans: std::sync::OnceLock<Box<[novarocks_execution_types::PlanNodeId]>>,
    pub(crate) split: Mutex<Option<Arc<split::OriginalSplitObservation>>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) handoff_binding_gate: Mutex<Option<Arc<OriginalHandoffBindingGate>>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) protocol:
        Mutex<Option<novarocks_coordination::protocol_facts::AttemptProtocolObservation>>,
    /// Passive same-watch alias only; it never keeps an AP/LP Source alive.
    pub(crate) profile_observer:
        Mutex<Option<crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver>>,
    /// The original statement that receives counters and operator details.
    pub(crate) statement: Mutex<
        Option<novarocks_query::preparation::manifest_projection::StatementExecutionProjection>,
    >,
    pub(crate) graph_capture_requested: AtomicBool,
    pub(crate) graph_capture: Mutex<Option<RecipeGraphSnapshot>>,
    #[cfg(novarocks_dev_controls)]
    pub(crate) credentials_requested: AtomicBool,
    #[cfg(novarocks_dev_controls)]
    pub(crate) credentials: Mutex<
        Option<
            std::sync::Weak<novarocks_query::preparation::credentials::AttemptCredentialStorage>,
        >,
    >,
    pub(crate) root: Mutex<Option<TaskIdentity>>,
    pub(crate) tasks: Mutex<Vec<TaskIdentity>>,
    pub(crate) node_executions: Mutex<Vec<novarocks_execution_types::NodeExecutionRef>>,
    pub(crate) activation: Mutex<Option<novarocks_coordination_types::AttemptActivationIdentity>>,
    pub(crate) root_port: Mutex<
        Option<Arc<novarocks_coordinator_rpc::task_result_transport::RpcBoundedRootReadPort>>,
    >,
    /// Holds the release of the attempt's own materials.
    pub(crate) disposal_gate: Mutex<Option<Arc<HoldGate>>>,
    /// Hold activation before its materials are prepared instead of after.
    pub(crate) hold_unprepared: AtomicBool,
    pub(crate) lifecycle:
        Arc<novarocks_query::lifecycle_diagnostics::CoordinatorLifecycleDiagnostics>,
    released: AtomicBool,
    changed: tokio::sync::Notify,
    configured: tokio::sync::Notify,
}

/// Passive values copied from the SAME activation action at its original
/// stage/bind boundary. These values grant no Ready source or capacity.
#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy)]
pub(crate) struct OriginalHandoffStage {
    pub(crate) activation: novarocks_coordination_types::AttemptActivationIdentity,
    pub(crate) root: TaskIdentity,
    pub(crate) plan: PlanSeal,
}
#[cfg(novarocks_dev_controls)]
#[derive(Default)]
pub(crate) struct OriginalHandoffBindingGate {
    entered: Mutex<Option<OriginalHandoffStage>>,
    released: AtomicBool,
    changed: tokio::sync::Notify,
}
#[cfg(novarocks_dev_controls)]
impl OriginalHandoffBindingGate {
    pub(crate) fn entered(&self) -> Option<OriginalHandoffStage> {
        *self.entered.lock().unwrap()
    }
    pub(crate) fn release(&self) {
        self.released.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }
    async fn wait(&self, stage: OriginalHandoffStage) {
        assert!(self.entered.lock().unwrap().replace(stage).is_none());
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.released.load(Ordering::Acquire) {
                return;
            }
            changed.await;
        }
    }
}

/// Blocks the caller of `wait` until the test releases it.
#[derive(Default)]
pub(crate) struct HoldGate {
    entered: AtomicBool,
    calls: std::sync::atomic::AtomicUsize,
    released: Mutex<bool>,
    changed: std::sync::Condvar,
}
impl HoldGate {
    pub(crate) fn entered(&self) -> bool {
        self.entered.load(Ordering::Acquire)
    }
    pub(crate) fn calls(&self) -> usize {
        self.calls.load(Ordering::Acquire)
    }
    pub(crate) fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
    pub(crate) fn release_guard(self: &Arc<Self>) -> HoldRelease {
        HoldRelease(self.clone())
    }
    pub(crate) fn wait(&self) {
        self.calls.fetch_add(1, Ordering::AcqRel);
        self.entered.store(true, Ordering::Release);
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.changed.wait(released).unwrap();
        }
    }
}
pub(crate) struct HoldRelease(Arc<HoldGate>);
impl Drop for HoldRelease {
    fn drop(&mut self) {
        self.0.release();
    }
}
impl RecipeObservation {
    pub(crate) fn release_activation(&self) {
        self.released.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }
    pub(crate) async fn wait_activated(&self) {
        self.configured.notify_one();
        loop {
            let changed = self.changed.notified();
            if self.activation.lock().unwrap().is_some() {
                return;
            }
            changed.await;
        }
    }
    async fn hold(&self, activation: novarocks_coordination_types::AttemptActivationIdentity) {
        *self.activation.lock().unwrap() = Some(activation);
        self.changed.notify_waiters();
        self.wait_release().await;
    }
    async fn wait_release(&self) {
        loop {
            let notified = self.changed.notified();
            if self.released.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }
}

/// Explicit static operands of this finite protocol recipe. Encoded roots
/// preserve the original completed candidate's private wire domain and seal.
#[derive(Debug)]
pub(crate) enum RecipeRoot {
    EmptyCountOnly,
    EmptyClientRows,
    Encoded(EncodedRecipeRoot),
    ProtocolChain(ProtocolChainRecipe),
}
#[derive(Debug)]
pub(crate) struct EncodedRecipeRoot {
    fragment: Arc<novarocks_query::preparation::frozen::FragmentArtifact>,
    kind: RootOutputKind,
    plan: PlanSeal,
}
#[derive(Debug)]
pub(crate) struct ProtocolChainRecipe {
    root: u32,
    predecessors: [u32; 2],
    plan: PlanSeal,
    kind: RootOutputKind,
    fragments: BTreeMap<u32, Arc<novarocks_query::preparation::frozen::FragmentArtifact>>,
    edges: Vec<novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts>,
    write_roles: Option<RecipeWriteProtocolRoles>,
}

/// These are the original component's frozen protocol declarations, not a
/// TableWriter/Router factory or evidence that any BE writer actually ran.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RecipeWriteProtocolRoles {
    UpstreamWriters,
    IndependentSummarySource,
    WriterCountsAndSeparateVerification,
}
impl RecipeRoot {
    /// Seal the complete original no-expression component program through the
    /// existing pure package author. This is neither SQL semantics nor a
    /// Worker/TableWriter implementation; no SQL source journal is invented.
    #[cfg(test)]
    pub(crate) fn from_structural_component(
        candidate: &novarocks_query::preparation::CompletedPhysicalPlanCandidate,
        seal: PlanSeal,
        carrier: &novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Self, novarocks_plan_codec::physical_package_v2::PackageFreezeError> {
        use novarocks_physical_plan as p;
        use novarocks_plan_codec::physical_package_v2::PackageFreezeError;
        fn refused(error: &(dyn std::error::Error + 'static)) -> PackageFreezeError {
            // Preserve the same typed cancellation/deadline/control cause
            // through the validators' original error/source chain.
            let mut source = Some(error);
            for _ in 0..8 {
                let Some(original) = source else { break };
                if let Some(original) =
                    original.downcast_ref::<novarocks_scalar_types::CompileControlError>()
                {
                    return PackageFreezeError::Control(original.clone());
                }
                source = original.source();
            }
            PackageFreezeError::Facts(format!("pure component package refused: {error}"))
        }
        let plan = candidate.plan();
        if PlanSeal::Version(plan.version()) != seal
            || plan.fragments().len() != 1
            || !plan.edges().is_empty()
            || !plan.runtime_filters().is_empty()
        {
            return Err(PackageFreezeError::Facts(
                "pure component requires its original seal and complete single-fragment graph"
                    .into(),
            ));
        }
        let result = plan.result_port().ok_or_else(|| {
            PackageFreezeError::Facts("pure component requires its original result port".into())
        })?;
        let fragment = plan.fragments().get(&result.fragment).ok_or_else(|| {
            PackageFreezeError::Facts("pure component result fragment is missing".into())
        })?;
        let one_empty_values = fragment.nodes().len() == 1
            && fragment.nodes().get(&fragment.root()).is_some_and(
                |node| matches!(&node.kind, p::NodeKind::Values { rows } if rows.is_empty()),
            );
        if !one_empty_values
            || !fragment.values().is_empty()
            || fragment
                .nodes()
                .values()
                .any(|node| node.expressions.is_some())
            || !result.fields.is_empty()
            || !result.output.columns.is_empty()
        {
            return Err(PackageFreezeError::Facts(
                "pure component requires one original empty Values node with no values or expressions".into(),
            ));
        }
        let p::FragmentSink::RootResult(contract) = fragment.sink() else {
            return Err(PackageFreezeError::Facts(
                "pure component requires its original frozen RootResult purpose".into(),
            ));
        };
        let kind = contract.kind();
        if !matches!(
            kind,
            RootOutputKind::InternalFacts(
                novarocks_result_types::InternalResultDomain::StatisticsArtifactV1
                    | novarocks_result_types::InternalResultDomain::PreparedWriteCommitV1
            )
        ) {
            return Err(PackageFreezeError::Facts(
                "pure component requires its original Statistics or PreparedWrite domain".into(),
            ));
        }
        let id = fragment.id();

        // Full-plan extraction proves exact fragment coverage and preserves
        // the original plan's version, result, constants and parameters.
        let mut packages = p::extract_fragment_packages_input_derived(
            plan,
            &BTreeMap::new(),
            &BTreeMap::new(),
            control,
        )
        .map_err(|error| match error {
            p::FragmentPackageExtractionError::Control(original) => {
                PackageFreezeError::Control(original)
            }
            p::FragmentPackageExtractionError::Local(original) => refused(&original),
            other => refused(&other),
        })?;
        if packages.len() != plan.fragments().len() {
            return Err(PackageFreezeError::Facts(
                "pure component package extraction changed full-plan coverage".into(),
            ));
        }
        let package = packages.remove(&id).ok_or_else(|| {
            PackageFreezeError::Facts(
                "pure component package extraction lost its original fragment".into(),
            )
        })?;
        let artifact = novarocks_query::preparation::frozen::FragmentArtifact::freeze_package(
            &package,
            plan.edges(),
            carrier,
            control,
        )?;
        Ok(Self::Encoded(EncodedRecipeRoot {
            fragment: artifact,
            kind,
            plan: seal,
        }))
    }

    fn fragment_id(&self) -> u32 {
        match self {
            Self::EmptyCountOnly | Self::EmptyClientRows => 1,
            Self::Encoded(original) => original.fragment.facts().fragment_id(),
            Self::ProtocolChain(original) => original.root,
        }
    }
    fn kind(&self) -> RootOutputKind {
        match self {
            Self::EmptyCountOnly => RootOutputKind::CountOnly,
            Self::EmptyClientRows => RootOutputKind::ClientRows,
            Self::Encoded(original) => original.kind,
            Self::ProtocolChain(original) => original.kind,
        }
    }
    fn fragment(
        &self,
        plan: PlanSeal,
    ) -> Arc<novarocks_query::preparation::frozen::FragmentArtifact> {
        match self {
            Self::EmptyCountOnly | Self::EmptyClientRows => frozen_package(
                1,
                100,
                [9; 16],
                PipelineDopDomain {
                    min: 1,
                    max: 1,
                    requires_power_of_two: false,
                },
                None,
                0,
            ),
            Self::Encoded(original) => {
                assert_eq!(original.plan, plan);
                original.fragment.clone()
            }
            Self::ProtocolChain(original) => {
                assert_eq!(original.plan, plan);
                original.fragments[&original.root].clone()
            }
        }
    }
    /// A finite protocol graph, not a SQL/writer-runtime capability.
    /// The root artifact remains the caller's original frozen purpose/seal;
    /// these two checked sender packages are the existing neutral test author.
    pub(crate) fn with_three_task_protocol_chain(
        self,
        plan: PlanSeal,
        predecessors: [u32; 2],
    ) -> Self {
        self.with_three_task_protocol_chain_with_delivery(
            plan,
            predecessors,
            novarocks_execution_types::ExchangeDeliveryRequirement::DemandDriven,
        )
    }
    /// Freeze explicit component delivery in BOTH original sender packages
    /// and graph edges. Result membership alone cannot grant MustDrain.
    pub(crate) fn with_three_task_protocol_chain_with_delivery(
        self,
        plan: PlanSeal,
        predecessors: [u32; 2],
        delivery: novarocks_execution_types::ExchangeDeliveryRequirement,
    ) -> Self {
        let [leaf, middle] = predecessors;
        let root = self.fragment_id();
        assert!(leaf != middle && leaf != root && middle != root);
        let root_artifact = self.fragment(plan);
        let PlanSeal::Version(version) = plan;
        let middle_node = i32::try_from(middle).unwrap().checked_mul(100).unwrap();
        let leaf_node = i32::try_from(leaf).unwrap().checked_mul(100).unwrap();
        let root_node = root_artifact.facts().root_plan_node_id();
        let dop = PipelineDopDomain {
            min: 1,
            max: 1,
            requires_power_of_two: false,
        };
        let leaf_artifact = frozen_package(
            leaf,
            leaf_node,
            *version.as_bytes(),
            dop,
            Some((
                novarocks_physical_plan::EdgeId::new(0),
                middle,
                middle_node,
                delivery,
            )),
            0,
        );
        let middle_artifact = frozen_package(
            middle,
            middle_node,
            *version.as_bytes(),
            dop,
            Some((
                novarocks_physical_plan::EdgeId::new(1),
                root,
                root_node,
                delivery,
            )),
            0,
        );
        let edges = vec![
            novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts {
                source_fragment_id: leaf,
                target_fragment_id: middle,
                target_exchange_node_id: middle_node,
                partition_kind:
                    novarocks_query::preparation::attempt_plan_facts::AttemptPartitionKind::Hash,
                delivery,
            },
            novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts {
                source_fragment_id: middle,
                target_fragment_id: root,
                target_exchange_node_id: root_node,
                partition_kind:
                    novarocks_query::preparation::attempt_plan_facts::AttemptPartitionKind::Hash,
                delivery,
            },
        ];
        let kind = self.kind();
        Self::ProtocolChain(ProtocolChainRecipe {
            root,
            predecessors,
            write_roles: None,
            plan,
            kind,
            edges,
            fragments: [
                (leaf, leaf_artifact),
                (middle, middle_artifact),
                (root, root_artifact),
            ]
            .into(),
        })
    }
    pub(crate) fn with_write_protocol_roles(mut self, roles: RecipeWriteProtocolRoles) -> Self {
        let Self::ProtocolChain(original) = &mut self else {
            panic!("write protocol roles require the original three-task graph");
        };
        assert!(original.write_roles.replace(roles).is_none());
        self
    }
    fn bind_write_protocol_roles(&self, inputs: &mut ManifestAttemptInputs) {
        let Self::ProtocolChain(original) = self else {
            return;
        };
        let Some(roles) = original.write_roles else {
            return;
        };
        assert!(inputs.writers.is_empty());
        assert!(inputs.summary_sources.is_empty());
        let task_for = |fragment| {
            let mut tasks = inputs
                .graph
                .tasks()
                .filter(|task| task.fragment_id() == fragment)
                .map(|task| task.identity());
            let task = tasks
                .next()
                .expect("one actual scheduled Task per frozen role");
            assert!(tasks.next().is_none());
            task
        };
        let leaf = task_for(original.predecessors[0]);
        let middle = task_for(original.predecessors[1]);
        assert_ne!(leaf, middle);
        assert_ne!(leaf, inputs.graph.root_identity());
        assert_ne!(middle, inputs.graph.root_identity());
        match roles {
            RecipeWriteProtocolRoles::UpstreamWriters => {
                inputs.writers = [leaf, middle].into();
            }
            RecipeWriteProtocolRoles::WriterCountsAndSeparateVerification => {
                use novarocks_result_types::SummaryKind;
                inputs.writers = [middle].into();
                inputs
                    .summary_sources
                    .insert(SummaryKind::WriteCounts, [middle].into());
                inputs
                    .summary_sources
                    .insert(SummaryKind::DeleteVerification, [leaf].into());
            }
            RecipeWriteProtocolRoles::IndependentSummarySource => {
                inputs.writers = [middle].into();
                inputs.summary_sources.insert(
                    novarocks_result_types::SummaryKind::WriteCounts,
                    [leaf].into(),
                );
            }
        }
    }
    fn fragments_for_protocol(
        &self,
        plan: PlanSeal,
    ) -> BTreeMap<u32, Arc<novarocks_query::preparation::frozen::FragmentArtifact>> {
        match self {
            Self::ProtocolChain(original) => {
                assert_eq!(original.plan, plan);
                original.fragments.clone()
            }
            _ => [(self.fragment_id(), self.fragment(plan))].into(),
        }
    }
    fn protocol_edges(
        &self,
    ) -> Vec<novarocks_query::preparation::attempt_plan_facts::AttemptEdgeFacts> {
        match self {
            Self::ProtocolChain(original) => original.edges.clone(),
            _ => Vec::new(),
        }
    }
    fn protocol_order(&self) -> Vec<u32> {
        match self {
            Self::ProtocolChain(original) => vec![
                original.predecessors[0],
                original.predecessors[1],
                original.root,
            ],
            _ => vec![self.fragment_id()],
        }
    }
    pub(crate) fn scheduling(&self) -> ExecutionSchedulingFacts {
        let order = self.protocol_order();
        ExecutionSchedulingFacts {
            topological_fragment_order: order.clone(),
            execution_anchor_fragment_id: self.fragment_id(),
            fragments: order
                .into_iter()
                .map(|fragment_id| FragmentSchedulingFacts {
                    required_catalogs: Default::default(),
                    fragment_id,
                    placement: novarocks_physical_plan::StagePlacementPolicy::Singleton,
                    scans: Vec::new(),
                })
                .collect(),
            edges: self
                .protocol_edges()
                .into_iter()
                .enumerate()
                .map(
                    |(ordinal, edge)| novarocks_coordination::SchedulingEdgeFacts {
                        edge_id: novarocks_execution_types::ExchangeEdgeId::from_physical_ordinal(
                            u32::try_from(ordinal).expect("fixture edge ordinal"),
                        )
                        .expect("fixture exchange edge id"),
                        source_fragment_id: edge.source_fragment_id,
                        target_fragment_id: edge.target_fragment_id,
                        target_exchange_node_id: edge.target_exchange_node_id,
                        stream_kind: novarocks_coordination::SchedulingStreamKind::Partitioned,
                        hash_partitioned: true,
                    },
                )
                .collect(),
        }
    }
}

pub(crate) struct ProtocolRecipe {
    scheduling: Option<ExecutionSchedulingFacts>,
    owner: Option<Box<dyn DormantAttemptOwner>>,
}
impl std::fmt::Debug for ProtocolRecipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtocolRecipe").finish_non_exhaustive()
    }
}
impl ProtocolRecipe {
    pub(crate) fn new(owner: RecipeDormant) -> Self {
        Self {
            scheduling: Some(owner.root.scheduling()),
            owner: Some(Box::new(owner)),
        }
    }
}
impl AttemptPreparationPort for ProtocolRecipe {
    fn prepare_in(
        &mut self,
        work: &mut AttemptPreparationWork,
    ) -> Result<(), AttemptPreparationError> {
        work.bind_in(&mut self.scheduling, &mut self.owner)
            .map_err(Into::into)
    }
}

/// Frozen diagnostic operand for the SAME installed recipe. TaskResultTransport
/// supplies only its original final-info/filter I/O; Root relay keeps its
/// independent RpcBoundedRootReadPort. This creates no task/Ready/Work.
pub(crate) struct OriginalRecipeDiagnostics {
    pub(crate) transport: Arc<dyn novarocks_coordination::diagnostics::TaskResultTransport>,
}

pub(crate) struct RecipeDormant {
    pub(crate) data: CoordinatorDataRuntime,
    pub(crate) clock: Arc<dyn novarocks_coordination_types::MonotonicClock>,
    pub(crate) descriptor: WorkerProcessDescriptor,
    pub(crate) eligible: [WorkerProcessId; 1],
    pub(crate) scope: StatementContext,
    pub(crate) window: ResultWindowAlias,
    pub(crate) logical: Arc<LogicalAttemptBindingCell>,
    pub(crate) handoff: Option<AttemptHandoffProducer>,
    // Optional SAME original storage drained once by the domain credential
    // author, before activation. It is moved once into the Source handoff.
    pub(crate) original_credentials:
        Option<Arc<novarocks_query::preparation::credentials::AttemptCredentialStorage>>,
    pub(crate) plan: PlanSeal,
    pub(crate) root: RecipeRoot,
    pub(crate) diagnostics: Option<OriginalRecipeDiagnostics>,
    pub(crate) observation: Arc<RecipeObservation>,
    /// Opened here and moved to the release slot by a complete preparation.
    pub(crate) split:
        Option<crate::query_execution::split_assignment_round::RoundSplitAssignmentPlan>,
}
pub(crate) const ACTIVATION_REFUSAL: &str = "injected activation refusal";

fn refuse_activation(
    probe: &crate::coordination::supervision::probe::Probe,
) -> Result<(), novarocks_query::api::AttemptActivationFailure> {
    if probe.take(crate::coordination::supervision::probe::Fault::RefuseActivation) {
        use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
        use novarocks_query::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        return Err(novarocks_query::api::AttemptActivationFailure::new(
            novarocks_query::api::AttemptPreparationFailure::from_input(
                ExecutionFailureInput::new(
                    QueryFailureReason::PreparationProtocol.failure_fact(),
                    SafeDetail::truncating(ACTIVATION_REFUSAL),
                    ExecutionFailureSite::Coordinator,
                ),
            ),
        ));
    }
    Ok(())
}
impl std::fmt::Debug for RecipeDormant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecipeDormant").finish_non_exhaustive()
    }
}
impl DormantAttemptOwner for RecipeDormant {
    fn bind_schedule(&mut self, _: &AttemptSchedule) -> Result<(), AttemptPreparationError> {
        Ok(())
    }
    fn eligible_backends(&self) -> &[WorkerProcessId] {
        &self.eligible
    }
    fn activate<'a>(
        &'a mut self,
        activation: novarocks_coordination_types::AttemptActivationIdentity,
        actual: &'a AttemptSchedule,
        _cancellation: CancellationView,
    ) -> AttemptActivationFuture<'a> {
        Box::pin(async move {
            // Original graph and handoff probes must be set before projection.
            self.observation.configured.notified().await;
            assert_eq!(actual.execution(), activation.execution());
            let fragment_id = self.root.fragment_id();
            let kind = self.root.kind();
            let fragments = self.root.fragments_for_protocol(self.plan);
            let edges = self.root.protocol_edges();
            // This fixture schedules exactly one task in each stage.
            let keys = fragments
                .keys()
                .enumerate()
                .map(|(index, &fragment)| {
                    let ordinal = u32::try_from(index + 1).unwrap();
                    (
                        fragment,
                        actual.execution().task_key(
                            novarocks_execution_types::StageId::new(ordinal).unwrap(),
                            novarocks_execution_types::TaskId::new(ordinal).unwrap(),
                        ),
                    )
                })
                .collect::<BTreeMap<_, _>>();
            let placements = SchedulingPlan {
                root_fragment_id: fragment_id,
                by_fragment: fragments
                    .keys()
                    .copied()
                    .map(|fragment_id| {
                        (
                            fragment_id,
                            vec![TaskPlacement {
                                fragment_id,
                                instance_index: 0,
                                task_key: keys[&fragment_id],
                                worker_index: 0,
                                endpoint: self.descriptor.endpoint().clone(),
                                scan_nodes: Vec::new(),
                            }],
                        )
                    })
                    .collect(),
                root_task_key: keys[&fragment_id],
                root_worker_index: 0,
            };
            let manifest = TaskManifestBinding::protocol_fixture_with_schedule_for_test(
                actual,
                self.plan,
                &placements,
                &edges,
                &[(0, self.eligible[0])].into(),
                fragments.clone(),
                &[(0, self.descriptor.clone())].into(),
            )
            .unwrap();
            manifest.validate_schedule(actual).unwrap();
            assert_eq!(manifest.plan(), self.plan);
            let submissions = fragments
                .into_iter()
                .map(|(fragment_id, fragment)| {
                    ValidatedSubmission::new(
                        0,
                        manifest
                            .tasks()
                            .iter()
                            .find(|task| task.fragment_id() == fragment_id)
                            .unwrap()
                            .task_key(),
                        actual.execution(),
                        fragment,
                        NonZeroUsize::MIN,
                    )
                })
                .collect();
            let mut plans = manifest.index_submissions(submissions).unwrap();
            let binding = self
                .logical
                .writer_binding()
                .expect("installed before activation");
            let mut original_inputs = ManifestAttemptInputs::freeze(
                &manifest,
                &mut plans,
                novarocks_coordinator_rpc::pricing::transport_limits(TransportBudget::DEFAULT),
                &crate::task_execution::creation::CREATION,
            )
            .unwrap();
            let prices = original_inputs
                .graph
                .price_creations(
                    binding
                        .slot
                        .request
                        .wait_caps
                        .for_kind(novarocks_execution_types::OperationKind::CreateTask),
                )
                .unwrap();
            // SAME graph identities reach both FrozenAttemptPlan and the
            // existing ProtocolFacts::for_graph author before any publication.
            self.root.bind_write_protocol_roles(&mut original_inputs);
            let mut prepared = original_inputs.prepare_publications(prices).unwrap();
            #[cfg(novarocks_dev_controls)]
            let credentials = if self.original_credentials.is_none()
                && self
                    .observation
                    .credentials_requested
                    .load(Ordering::Acquire)
            {
                let original =
                    crate::query_execution::internal_consumer::test_fixture::original_credentials(
                        actual.execution(),
                    );
                *self.observation.credentials.lock().unwrap() = Some(Arc::downgrade(&original));
                Some(original)
            } else {
                None
            };
            #[cfg(not(novarocks_dev_controls))]
            let credentials = None;
            let backends: Arc<[WorkerProcessDescriptor]> = Arc::from([self.descriptor.clone()]);
            let results = Arc::new(
                RpcTaskResultTransport::new(
                    backends.clone(),
                    self.data.calls.clone(),
                    TaskReadGrace::new(Duration::from_secs(1)),
                )
                .unwrap(),
            );
            let root_port = Arc::new(
                novarocks_coordinator_rpc::task_result_transport::RpcBoundedRootReadPort::new(
                    results.clone(),
                ),
            );
            let retain_diagnostics = self.diagnostics.is_some();
            let diagnostic_results: Arc<
                dyn novarocks_coordination::diagnostics::TaskResultTransport,
            > = self
                .diagnostics
                .as_ref()
                .map(|original| original.transport.clone())
                .unwrap_or_else(|| results.clone());
            let credentials = match self.original_credentials.take() {
                Some(original) => {
                    assert!(credentials.is_none(), "one original credential author only");
                    #[cfg(novarocks_dev_controls)]
                    {
                        let previous = self
                            .observation
                            .credentials
                            .lock()
                            .unwrap()
                            .replace(Arc::downgrade(&original));
                        assert!(previous.is_none());
                    }
                    Some(original)
                }
                None => credentials,
            };
            let (profile, profile_observer) = if retain_diagnostics {
                let (profile, observer) =
                    crate::task_execution::profile_diagnostics::ProfileDiagnosticObserver::channel(
                    );
                assert!(
                    self.observation
                        .profile_observer
                        .lock()
                        .unwrap()
                        .replace(observer.clone_for_fixture())
                        .is_none()
                );
                (Some(profile), Some(observer))
            } else {
                (None, None)
            };
            let protocol = prepared.publications.protocol_facts.take().unwrap();
            #[cfg(novarocks_dev_controls)]
            {
                let observation = protocol.observation_for_fixture();
                assert!(
                    self.observation
                        .protocol
                        .lock()
                        .unwrap()
                        .replace(observation)
                        .is_none()
                );
            }
            if let Some(handoff) = &mut self.handoff {
                handoff
                    .stage(
                        actual.execution(),
                        actual.root(),
                        self.plan,
                        AttemptHandoffResources::new(protocol, credentials, profile_observer),
                    )
                    .unwrap();
                #[cfg(novarocks_dev_controls)]
                {
                    let gate = {
                        self.observation
                            .handoff_binding_gate
                            .lock()
                            .unwrap()
                            .clone()
                    };
                    if let Some(gate) = gate {
                        // The producer stays in THIS same original Dormant slot,
                        // then moves through the ordinary installer into Source
                        // originals. Only this real async action is held here.
                        gate.wait(OriginalHandoffStage {
                            activation,
                            root: actual.root(),
                            plan: self.plan,
                        })
                        .await;
                    }
                }
                handoff.bind(activation).unwrap();
            } else {
                assert_eq!(kind, RootOutputKind::ClientRows);
            }
            let creation_header = AttemptCreationHeaderFacts::freeze(
                CatalogSet::default(),
                [(self.eligible[0], RuntimeFilterContribution::default())],
                QueryOptions::default(),
            )
            .unwrap();
            let split_observation = { self.observation.split.lock().unwrap().take() };
            self.split = match split_observation.as_ref() {
                Some(observation) => Some(
                    split::original_plan(
                        actual.root(),
                        fragment_id,
                        keys[&fragment_id],
                        &self.scope,
                        &self.window,
                        &self.data,
                        observation.clone(),
                    )
                    .await,
                ),
                None => None,
            };
            if self
                .observation
                .graph_capture_requested
                .load(Ordering::Acquire)
            {
                let snapshot = RecipeGraphSnapshot::capture(manifest.plan(), prepared.graph());
                let mut target = self.observation.graph_capture.lock().unwrap();
                assert!(target.is_none(), "the same original graph is captured once");
                *target = Some(snapshot);
            }
            *self.observation.root_port.lock().unwrap() = Some(root_port.clone());
            *self.observation.root.lock().unwrap() = Some(actual.root());
            *self.observation.node_executions.lock().unwrap() = actual.node_executions().to_vec();
            *self.observation.tasks.lock().unwrap() = manifest
                .tasks()
                .iter()
                .map(|task| task.identity())
                .collect();
            if self.observation.hold_unprepared.load(Ordering::Acquire) {
                self.observation.hold(activation).await;
                refuse_activation(&binding.slot.probe)?;
            }
            let statement = self.observation.statement.lock().unwrap().take();
            let statement_observed = statement.is_some_and(|statement| {
                let observed = prepared.bind_statement_execution(&statement, None).unwrap();
                assert!(observed && binding.slot.details.set(statement.writer.clone()).is_ok());
                observed
            });
            {
                use crate::task_execution::activation::Activation;
                use novarocks_coordination_types::{
                    AttemptCompletionPolicy, AttemptLifecyclePolicy, MonotonicClock,
                };
                assert_eq!(activation, binding.activation);
                let observed = self.observation.lifecycle.observes(activation.execution());
                let request = binding.slot.request;
                let mut header = CreationHeaderMaterialPreparation::new(
                    novarocks_coordinator_rpc::pricing::price_header,
                );
                header
                    .freeze(
                        &creation_header,
                        actual.node_executions().iter().copied(),
                        request
                            .wait_caps
                            .for_kind(novarocks_execution_types::OperationKind::CreationHeader),
                    )
                    .unwrap();
                if let Some(scans) = self.observation.scans.get() {
                    binding.slot.probe.scans.set(scans.clone()).unwrap();
                }
                Activation {
                    inputs: AttemptActivationInputs {
                        identity: activation,
                        ids: IdSeed::new(1, 100),
                        initial_now: MonotonicClock::now(self.clock.as_ref()),
                        lifecycle: AttemptLifecyclePolicy {
                            completion: AttemptCompletionPolicy::AcceptedRootSuccessSeal,
                            retain_diagnostics,
                            observe_task_summaries: statement_observed,
                        },
                        observe_dev_root: false,
                        observe_lifecycle_diagnostics: observed,
                    },
                    prepared,
                    split_plan: &mut self.split,
                    header: &mut header,
                    policy: AttemptPlanPolicy {
                        retry: Default::default(),
                        wait_caps: request.wait_caps,
                        max_error_duration: request.max_error_duration,
                        statement_deadline: request.statement_deadline,
                    },
                    process: Arc::new(CurrentPeer),
                    data: &self.data,
                    clock: self.clock.clone(),
                    transport: diagnostic_results,
                    rpc: results,
                    feedback: None,
                    observation: self.logical.bind_writer_observation(activation),
                    profile,
                    #[cfg(novarocks_dev_controls)]
                    root_observer: None,
                    #[cfg(novarocks_dev_controls)]
                    filter_observer: None,
                }
                .prepare(&binding.slot)?;
                binding.slot.release.try_lock().unwrap().originals.handoff = self.handoff.take();
            }
            if !self.observation.hold_unprepared.load(Ordering::Acquire) {
                self.observation.hold(activation).await;
            }
            refuse_activation(&binding.slot.probe)?;
            binding
                .slot
                .probe
                .stop_at(crate::coordination::supervision::probe::Fault::ActivateJob);
            let held = self.observation.disposal_gate.lock().unwrap().clone();
            if let Some(gate) = held {
                binding.slot.release.lock().await.originals.disposal_gate =
                    Some(Arc::downgrade(&gate));
            }
            Ok(ActivatedAttempt::relayed_rows(
                activation,
                RootRelayBinding {
                    port: root_port,
                    frontier: RootRelayFrontier::new(
                        actual.root(),
                        RootProfileId::V1,
                        kind,
                        (kind == RootOutputKind::ClientRows).then(|| {
                            use novarocks_result_types::{ClientRowProfile, RootProfileV1};
                            ClientRowProfile::try_new(
                                RootProfileV1::SEGMENT_BYTES,
                                RootProfileV1::ROW_PAYLOAD_BYTES,
                            )
                            .unwrap()
                        }),
                    )
                    .unwrap(),
                    window: self.window.clone(),
                    max_wait: Duration::from_millis(10),
                    error_window: binding.slot.request.max_error_duration,
                },
            ))
        })
    }
    fn converge<'a>(&'a mut self, _cancellation: CancellationView) -> AttemptConvergenceFuture<'a> {
        Box::pin(async move {
            if let Some(producer) = self.handoff.as_mut() {
                producer.retire_unclaimed();
            }
            if let Some(mut unstarted) = self.split.take() {
                crate::query_execution::split_assignment_round::SourceClosing::default()
                    .run(|| unstarted.start_close())
                    .await
                    .unwrap();
            }
            let activation = *self.observation.activation.lock().unwrap();
            if let Some(activation) = activation {
                novarocks_query::api::BackendInstalledAttemptPort::resources_exited(
                    self.logical.as_ref(),
                    activation,
                )
                .await
            } else {
                // Before installation this finite protocol recipe has started no
                // connector/transport work and retains its original sync values.
                Ok(())
            }
        })
    }
}
pub(crate) fn count_description() -> (
    novarocks_query::preparation::FrozenExecutionDescription,
    PlanSeal,
) {
    empty_description(false)
}

pub(crate) fn empty_description(
    client: bool,
) -> (
    novarocks_query::preparation::FrozenExecutionDescription,
    PlanSeal,
) {
    use novarocks_physical_plan::{
        FragmentBuilder, FragmentId, FragmentSink, OutputPort, PlanBuilder, PlanVersionId,
        ResultPort,
    };
    use novarocks_query::{
        api::QueryExecutionKind,
        preparation::{
            CompletedPhysicalPlanCandidate, ExecutionResourceRequirements, FrozenCostEstimate,
            FrozenEstimateUnknownReason, FrozenExecutionDescription, OutputContract,
        },
    };
    use novarocks_result_types::FrozenRootOutput;
    let id = FragmentId::new(1);
    let mut fragment = FragmentBuilder::new(id);
    let node = fragment.reserve_node_id().unwrap();
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    if client {
        use novarocks_physical_plan::{ResultField, ResultValueDomain, ValueOrigin, ValueType};
        let ty = ValueType::new(arrow::datatypes::DataType::Int64, false);
        let value = fragment
            .add_value(
                ty.clone(),
                ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        fields.push(ResultField {
            value,
            ty,
            domain: ResultValueDomain::Plain,
            name: "value".into(),
            alias: None,
        });
        columns.push(value);
    }
    fragment
        .add_values(node, Box::default(), columns.clone().into())
        .unwrap();
    let fragment = fragment
        .finish_definition(
            node,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: true,
            },
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let version = PlanVersionId::try_new([9; 16]).unwrap();
    let mut plan = PlanBuilder::new(version);
    plan.add_fragment(fragment).unwrap();
    plan.set_result_port(ResultPort {
        fragment: id,
        output: OutputPort {
            node,
            columns: columns.into(),
        },
        fields: fields.into(),
    })
    .unwrap();
    let candidate = CompletedPhysicalPlanCandidate::for_program(
        plan.finish().unwrap(),
        &novarocks_sql::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let (kind, output) = if client {
        let render = novarocks_sql::compiler::client_render_schema(
            candidate.plan(),
            novarocks_sql::compiler::RenderFamilyRequest::TrinoJson(
                &novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
        )
        .unwrap();
        (
            QueryExecutionKind::Read,
            FrozenRootOutput::ClientRows(render),
        )
    } else {
        (QueryExecutionKind::Statistics, FrozenRootOutput::CountOnly)
    };
    let candidate = candidate.freeze_root_output(output).unwrap();
    let output = OutputContract::from_completed_candidate(kind, &candidate).unwrap();
    let description = FrozenExecutionDescription::for_completed_plan(
        kind,
        candidate,
        Vec::new(),
        output,
        ExecutionEffect::None,
        Vec::new(),
        FrozenCostEstimate::unknown(FrozenEstimateUnknownReason::NotProjected),
        ExecutionResourceRequirements::unknown(FrozenEstimateUnknownReason::NotProjected),
    )
    .unwrap();
    let description = if client {
        description
    } else {
        description.into_internal_computation().unwrap()
    };
    (description, PlanSeal::Version(version))
}

struct CurrentPeer;
impl novarocks_coordination::WorkerProcessObservationPort for CurrentPeer {}

/// The original process/control bootstrap before any Root or RPC request.
/// A caller-supplied CPU owner binds to this SAME Control before Ready. This
/// helper issues no result window, payload, child stage or computation grant.
pub(crate) struct PreparedOriginalRecipeProcess {
    pub(crate) fixture: CoordinatorFixture,
    pub(crate) process: Arc<Process>,
    pub(crate) clock: Arc<ManualClock>,
    pub(crate) workload: novarocks_query::cancellation::deadlines::StatementService,
    pub(crate) supervisor: novarocks_query::coordination::LogicalExecutionSupervisor,
    pub(crate) client: novarocks_query::api::QueryExecutionClient,
    pub(crate) capacity: novarocks_query_results::QueryResults,
    pub(crate) descriptor: WorkerProcessDescriptor,
}
pub(crate) fn prepare_original_recipe_process(
    data: &CoordinatorDataRuntime,
    descriptor: WorkerProcessDescriptor,
    cpu: Option<&mut crate::query_execution::internal_result_cpu::InternalResultCpuOwner>,
) -> PreparedOriginalRecipeProcess {
    prepare_original_recipe_process_inner(
        data,
        descriptor.clone(),
        cpu,
        OriginalRecipeProcessPolicy {
            supervisor: original_recipe_supervisor_config(None),
            namespace: novarocks_execution_types::QueryProcessNamespace::new(712),
        },
    )
}
pub(crate) fn prepare_original_recipe_process_with_budgets(
    data: &CoordinatorDataRuntime,
    descriptor: WorkerProcessDescriptor,
    cpu: Option<&mut crate::query_execution::internal_result_cpu::InternalResultCpuOwner>,
    remote: Duration,
) -> PreparedOriginalRecipeProcess {
    prepare_original_recipe_process_inner(
        data,
        descriptor.clone(),
        cpu,
        OriginalRecipeProcessPolicy {
            supervisor: original_recipe_supervisor_config(Some(remote)),
            namespace: novarocks_execution_types::QueryProcessNamespace::new(712),
        },
    )
}
/// Freeze the original QA issuer namespace and observation policy before
/// constructing its client/Root. Independent issuers never reuse guessed IDs.
pub(crate) fn prepare_original_recipe_process_with_namespace(
    data: &CoordinatorDataRuntime,
    descriptor: WorkerProcessDescriptor,
    cpu: Option<&mut crate::query_execution::internal_result_cpu::InternalResultCpuOwner>,
    namespace: novarocks_execution_types::QueryProcessNamespace,
    remote: Duration,
) -> PreparedOriginalRecipeProcess {
    prepare_original_recipe_process_inner(
        data,
        descriptor.clone(),
        cpu,
        OriginalRecipeProcessPolicy {
            supervisor: original_recipe_supervisor_config(Some(remote)),
            namespace,
        },
    )
}

fn original_recipe_supervisor_config(
    remote: Option<Duration>,
) -> novarocks_query::coordination::LogicalExecutionSupervisorConfig {
    use novarocks_query::coordination::{
        LogicalExecutionRowsConfig, LogicalExecutionSupervisorConfig,
    };
    LogicalExecutionSupervisorConfig::new(
        remote.unwrap_or(Duration::from_secs(60)),
        novarocks_execution_types::OperationWaitCaps::DEFAULT,
        LogicalExecutionRowsConfig::new(NonZeroUsize::MIN),
    )
}

/// All caller policy and exact external observation ports freeze before
/// process queues, QA issuer/client or Root exist. No lookup or fallback occurs.
pub(crate) struct OriginalRecipeProcessPolicy {
    pub(crate) supervisor: novarocks_query::coordination::LogicalExecutionSupervisorConfig,
    pub(crate) namespace: novarocks_execution_types::QueryProcessNamespace,
}
pub(crate) fn prepare_original_recipe_process_with_policy(
    data: &CoordinatorDataRuntime,
    descriptor: WorkerProcessDescriptor,
    cpu: Option<&mut crate::query_execution::internal_result_cpu::InternalResultCpuOwner>,
    policy: OriginalRecipeProcessPolicy,
) -> PreparedOriginalRecipeProcess {
    prepare_original_recipe_process_inner(data, descriptor, cpu, policy)
}

fn prepare_original_recipe_process_inner(
    data: &CoordinatorDataRuntime,
    descriptor: WorkerProcessDescriptor,
    cpu: Option<&mut crate::query_execution::internal_result_cpu::InternalResultCpuOwner>,
    policy: OriginalRecipeProcessPolicy,
) -> PreparedOriginalRecipeProcess {
    use crate::query_execution::backend_execution_adapter::CoordinatorLogicalExecutionBackendPort;
    use novarocks_query::cancellation::deadlines::StatementService;
    use novarocks_query::coordination::LogicalExecutionSupervisor;
    use novarocks_query_admission::AdmissionConfig;
    let OriginalRecipeProcessPolicy {
        supervisor: config,
        namespace,
    } = policy;
    let count = 8;
    let handle = tokio::runtime::Handle::current();
    let clock = Arc::new(ManualClock::new());
    let coordination =
        novarocks_coordination_runtime::CoordinationExecutor::for_test(handle.clone());
    let termination = novarocks_execution::runtime::termination::Termination::coordinator(
        novarocks_execution::runtime::termination::Termination::DEFAULT_TIMEOUT,
    );
    let process = Arc::new(Process {
        reaper: Arc::new(novarocks_query::query_reaper::QueryReaper::new(
            data.handle().clone(),
            termination,
            &coordination,
        )),
        coordination,
        clock: clock.clone(),
        running: Default::default(),
    });
    let fixture = CoordinatorFixture::new(process.clone());
    let mut workload = StatementService::new(
        AdmissionConfig {
            query_concurrency_limit: count,
            ..AdmissionConfig::default()
        },
        std::task::Waker::wake,
    )
    .unwrap();
    let capacity = workload.results.clone();
    let (supervisor, client) = LogicalExecutionSupervisor::with_clock(
        NonZeroUsize::new(7).unwrap(),
        handle.clone(),
        fixture.dispatcher.executor(),
        Arc::new(CoordinatorLogicalExecutionBackendPort),
        namespace,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        config,
        clock.clone(),
    );
    if let Some(cpu) = cpu {
        cpu.bind_for_test_before_ready(&mut workload).unwrap();
    }
    workload.admission.open();
    PreparedOriginalRecipeProcess {
        fixture,
        process,
        clock,
        workload,
        supervisor,
        client,
        capacity,
        descriptor,
    }
}

// Statistics keeps its original SQL/compiler development-test eligibility.
#[cfg(all(test, novarocks_dev_controls))]
#[path = "recipe/statistics.rs"]
mod statistics;
#[cfg(all(test, novarocks_dev_controls))]
pub(crate) use statistics::{
    StatisticsRecipeCase, TypedStatisticsCustody, admit_statistics_originals, original_program,
    original_statistics_body, run_actual_statistics_case,
};

/// The caller supplies the SAME configured process/client. No Root,
/// CPU, P1 or result position is created; the SAME client issues the query identity.
pub(crate) struct OriginalRecipeContext<'a> {
    pub(crate) fixture: &'a mut CoordinatorFixture,
    pub(crate) process: &'a Arc<Process>,
    pub(crate) data: &'a CoordinatorDataRuntime,
    pub(crate) descriptor: WorkerProcessDescriptor,
    pub(crate) client: novarocks_query::api::QueryExecutionClient,
}
/// Concrete caller-owned operands. In a statistics case the consumer/output
/// retain the original decoded CPU/P1 grant; this helper never substitutes it.
pub(crate) struct OriginalRecipeOperands<O> {
    pub(crate) owner: novarocks_query::cancellation::deadlines::StatementContext,
    pub(crate) binding: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    pub(crate) description: novarocks_query::preparation::FrozenExecutionDescription,
    pub(crate) plan: PlanSeal,
    pub(crate) root: RecipeRoot,
    pub(crate) consumer: Arc<dyn novarocks_query::api::InternalComputationConsumer>,
    pub(crate) offers:
        crate::query_execution::internal_consumer::attempt_handoff::AttemptHandoffOfferPort,
    pub(crate) output: O,
}
/// Shared original assembly extracted from installed_subscription_tests. Its
/// only admission is the same paid network binding and original handoff/link.
pub(crate) fn install_original_recipe<O>(
    context: OriginalRecipeContext<'_>,
    originals: OriginalRecipeOperands<O>,
) -> (ActualLogicalCase, O) {
    install_original_recipe_with_diagnostics(context, originals, None)
}

pub(crate) fn install_original_recipe_with_diagnostics<O>(
    context: OriginalRecipeContext<'_>,
    originals: OriginalRecipeOperands<O>,
    diagnostics: Option<OriginalRecipeDiagnostics>,
) -> (ActualLogicalCase, O) {
    install_original_recipe_parts(context, originals, diagnostics, None, None, None)
}

pub(crate) fn install_writer_recipe<O>(
    statement: Option<crate::query_execution::logical_execution::OriginalComputationStart>,
    context: OriginalRecipeContext<'_>,
    originals: OriginalRecipeOperands<O>,
    split: Option<Arc<split::OriginalSplitObservation>>,
    diagnostics: bool,
) -> (ActualLogicalCase, O) {
    let diagnostics = diagnostics.then(|| OriginalRecipeDiagnostics {
        transport: Arc::new(
            RpcTaskResultTransport::new(
                Arc::from([context.descriptor.clone()]),
                context.data.calls.clone(),
                TaskReadGrace::new(Duration::from_secs(1)),
            )
            .unwrap(),
        ),
    });
    let mut inputs = RecipeInput::from(originals);
    inputs.statement = statement;
    install_original_recipe_parts(context, inputs, diagnostics, None, None, split)
}

/// SAME actual assembly, using the domain's original issued reservation and
/// original storage. No query identity, source, Ready token or M is rebuilt.
#[cfg(novarocks_dev_controls)]
pub(crate) fn install_original_recipe_with_initial<O>(
    context: OriginalRecipeContext<'_>,
    originals: OriginalRecipeOperands<O>,
    initial: crate::query_execution::logical_execution::InitialComputationReservation,
    storage: Arc<novarocks_query::preparation::credentials::AttemptCredentialStorage>,
) -> (ActualLogicalCase, O) {
    let original_credentials = initial.credentials();
    original_credentials.verify_storage(&storage).unwrap();
    let execution = original_credentials.execution();
    let (reserved, transferred) = initial.into_start_parts_for_fixture();
    assert_eq!(reserved.execution(), execution);
    assert!(Arc::ptr_eq(&transferred, &original_credentials));
    // The caller's real typed custody/Session still owns this same credential
    // author and seals it at its original actual terminal boundary.
    drop((transferred, original_credentials));
    install_original_recipe_parts(
        context,
        originals,
        None,
        Some(reserved),
        Some(storage),
        None,
    )
}

use novarocks_coordination::execution::logical_runtime::LogicalRuntimeInstall;
type InstallHook = fn(crate::coordination::install::Installer) -> Arc<dyn LogicalRuntimeInstall>;

struct RecipeInput<O> {
    install: InstallHook,
    statement: Option<crate::query_execution::logical_execution::OriginalComputationStart>,
    owner: novarocks_query::cancellation::deadlines::StatementContext,
    binding: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    description: novarocks_query::preparation::FrozenExecutionDescription,
    plan: PlanSeal,
    root: RecipeRoot,
    internal: Option<(
        Arc<dyn novarocks_query::api::InternalComputationConsumer>,
        crate::query_execution::internal_consumer::attempt_handoff::AttemptHandoffOfferPort,
    )>,
    output: O,
}
impl<O> From<OriginalRecipeOperands<O>> for RecipeInput<O> {
    fn from(input: OriginalRecipeOperands<O>) -> Self {
        let OriginalRecipeOperands {
            owner,
            binding,
            description,
            plan,
            root,
            consumer,
            offers,
            output,
        } = input;
        Self {
            install: |installer| Arc::new(installer),
            statement: None,
            owner,
            binding,
            description,
            plan,
            root,
            internal: Some((consumer, offers)),
            output,
        }
    }
}

pub(crate) fn install_client_recipe(
    statement: Option<crate::query_execution::logical_execution::OriginalComputationStart>,
    context: OriginalRecipeContext<'_>,
    owner: novarocks_query::cancellation::deadlines::StatementContext,
    binding: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
) -> ActualLogicalCase {
    install_client_with(statement, context, owner, binding, |installer| {
        Arc::new(installer)
    })
}

pub(crate) fn install_client_with(
    statement: Option<crate::query_execution::logical_execution::OriginalComputationStart>,
    context: OriginalRecipeContext<'_>,
    owner: novarocks_query::cancellation::deadlines::StatementContext,
    binding: novarocks_query::admitted_query_context::QueryResultCapacityBinding,
    install: InstallHook,
) -> ActualLogicalCase {
    let (description, plan) = empty_description(true);
    install_original_recipe_parts(
        context,
        RecipeInput {
            install,
            statement,
            owner,
            binding,
            description,
            plan,
            root: RecipeRoot::EmptyClientRows,
            internal: None,
            output: (),
        },
        None,
        None,
        None,
        None,
    )
    .0
}

fn install_original_recipe_parts<O>(
    context: OriginalRecipeContext<'_>,
    originals: impl Into<RecipeInput<O>>,
    diagnostics: Option<OriginalRecipeDiagnostics>,
    reserved: Option<novarocks_query::api::ReservedExecutionIdentity>,
    original_credentials: Option<
        Arc<novarocks_query::preparation::credentials::AttemptCredentialStorage>,
    >,
    split: Option<Arc<split::OriginalSplitObservation>>,
) -> (ActualLogicalCase, O) {
    assert_eq!(reserved.is_some(), original_credentials.is_some());
    let OriginalRecipeContext {
        fixture,
        process,
        data,
        descriptor,
        client,
    } = context;
    let RecipeInput {
        install,
        statement,
        owner,
        binding: result_binding,
        description,
        plan,
        root,
        internal,
        output,
    } = originals.into();
    assert!(description.matches_plan_seal(plan));
    let scope = owner.clone();
    let window = result_binding.window_alias();
    let reserved = reserved.unwrap_or_else(|| client.reserve_identity().unwrap());
    let execution = reserved.execution();
    let mut handoff = None;
    if let Some((_, offers)) = &internal {
        offers
            .reserve_view()
            .reserve_in(execution, &mut handoff)
            .unwrap();
    }
    let probe = Arc::new(RecipeObservation::default());
    let cell = LogicalAttemptBindingCell::new(probe.lifecycle.clone());
    *probe.split.lock().unwrap() = split;
    let recipe = ProtocolRecipe::new(RecipeDormant {
        data: data.clone(),
        clock: process.clock.clone(),
        eligible: [descriptor.process_id()],
        descriptor,
        scope,
        window,
        logical: cell.clone(),
        handoff,
        original_credentials,
        plan,
        root,
        diagnostics,
        observation: probe.clone(),
        split: None,
    });
    let scope = owner.clone();
    let cancellation = scope.cancellation();
    let mut slot = Some(owner);
    let control = novarocks_query::session_control::GovernedActionContext::new(
        &scope,
        &mut slot,
        &cancellation,
        None,
        None,
    )
    .memory_control();
    let owner = slot.take().unwrap();
    let request = novarocks_query::api::QueryExecutionRequest::bind(description, recipe)
        .with_memory_control(control)
        .with_result_capacity(result_binding)
        .unwrap();
    let request = match statement {
        Some(statement) => statement.bind_fixture_request(request),
        None => request,
    };
    let request = match internal {
        Some((consumer, _)) => request.with_internal_consumer(consumer).unwrap(),
        None => request,
    };
    let request =
        request.with_logical_runtime(novarocks_query::api::LogicalRuntimeComposition::new(
            install(cell.writer_installer(process)),
            cell.clone(),
            Some(cell.clone()),
        ));
    let logical = ObservedLogicalRequest {
        client,
        request,
        reserved,
        owner,
        probe,
        binding: cell,
    }
    .install(fixture);
    (logical, output)
}

/// Stable request/receiving slots of the same common four-operation facade.
/// No ScriptExecutor or fixture-issued scheduling identity participates here.
pub(crate) struct ObservedLogicalRequest {
    pub(crate) client: novarocks_query::api::QueryExecutionClient,
    pub(crate) request: novarocks_query::api::QueryExecutionRequest,
    pub(crate) reserved: novarocks_query::api::ReservedExecutionIdentity,
    pub(crate) owner: novarocks_query::cancellation::deadlines::StatementContext,
    pub(crate) probe: Arc<RecipeObservation>,
    pub(crate) binding: Arc<LogicalAttemptBindingCell>,
}
pub(crate) struct ActualLogicalCase {
    pub(crate) input: Option<novarocks_query::coordination::OriginalLogicalStartInput>,
    pub(crate) owner: Option<novarocks_query::cancellation::deadlines::StatementContext>,
    pub(crate) ready: Option<novarocks_query::api::QueryExecutionFuture>,
    pub(crate) exit: Option<novarocks_query::coordination::LogicalExecutionExitObserver>,
    pub(crate) probe: Arc<RecipeObservation>,
    pub(crate) binding: Arc<LogicalAttemptBindingCell>,
}
impl ObservedLogicalRequest {
    fn install(self, _fixture: &mut CoordinatorFixture) -> ActualLogicalCase {
        let input = self
            .client
            .prepare_observed_start(self.request, Some(self.reserved))
            .unwrap_or_else(|(error, _, _)| panic!("original observed request rejected: {error}"));
        let mut case = ActualLogicalCase {
            input: Some(input),
            owner: Some(self.owner),
            ready: None,
            exit: None,
            probe: self.probe,
            binding: self.binding,
        };
        self.client
            .start_observed_in(
                &mut case.input,
                &mut case.owner,
                &mut case.ready,
                &mut case.exit,
            )
            .unwrap();
        case
    }
}

use crate::coordination::LogicalAttemptBindingCell;
