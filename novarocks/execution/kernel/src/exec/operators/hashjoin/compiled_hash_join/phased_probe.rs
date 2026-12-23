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

//! Installed Q workers over the one immutable paged build. Q completion is a
//! separate continuation after the driver's last output transfer.

use super::super::{
    CanonicalJoinOutput, JoinPairRow, PagedJoinGather, ProjectedJoinGather,
    build_finalize::{BuildLookup, FinalizedBuild, JoinBuildFrame},
    build_projection::IndexedBuild,
    build_state::{ProjectionDomains, build_contract},
    join_completion::{RemainingDemand, arithmetic, funded_vec},
    naa_index::{NaaCandidateStep, NaaCandidateStore, NaaCandidates, NaaProbePage, NaaRowStart},
};
use super::frame::CompiledJoinFrame;
use super::*;
use crate::exec::{
    chunk::output_batch::OutputExtent, hash_table::allocation::AggregateVec,
    operators::output_batch::BatchedOutput, pipeline::driver_step::WorkPages,
};
use crate::exec::{
    hash_table::key_index::{
        BulkMatch, BulkPresenceBatch, BulkProbeBatch, BulkWork, IndexPurpose, KeyInput, KeySpec,
        PreparedKeyBatch,
    },
    operators::compiled_expression::{
        evaluate_chunk_all, evaluate_projected_chunk_all, evaluate_projected_chunk_rows,
    },
    pipeline::{
        driver_step::StepWork,
        operator::{
            InputConstructionOwner, OperatorLifecycle, input_construction::ConstructionScratch,
        },
        shape::ControlStep,
    },
};
use novarocks_functions::KernelEvaluationControl;
use novarocks_value_arrays::reachability::ReachableRows;
use std::{alloc::Layout, ops::Range};

/// Scratch pair storage for one call, admitted by the original Work owner.
pub(super) struct PairPage<'a> {
    rows: Vec<JoinPairRow>,
    scratch: Option<ConstructionScratch<'a>>,
    owner: &'a dyn InputConstructionOwner,
}

impl<'a> PairPage<'a> {
    pub(super) fn new(owner: &'a dyn InputConstructionOwner) -> Self {
        Self {
            rows: Vec::new(),
            scratch: None,
            owner,
        }
    }

    pub(super) fn rows(&self) -> &[JoinPairRow] {
        &self.rows
    }

    pub(super) fn push(&mut self, pair: JoinPairRow) -> ExecutionResult<()> {
        if self.rows.len() == self.rows.capacity() {
            let capacity = self
                .rows
                .capacity()
                .checked_mul(2)
                .ok_or_else(arithmetic)?
                .max(1);
            let layout = Layout::array::<JoinPairRow>(capacity).map_err(|_| arithmetic())?;
            let scratch = self.owner.reserve_scratch(layout)?;
            let mut replacement = Vec::new();
            replacement.try_reserve_exact(capacity).map_err(|source| {
                ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
                    requested: layout.size(),
                    source,
                })
            })?;
            replacement.append(&mut self.rows);
            // Free the old backing before its Work reservation is returned.
            self.rows = replacement;
            self.scratch = Some(scratch);
        }
        self.rows.push(pair);
        Ok(())
    }
}

pub(crate) struct JoinProbeOperatorFactory {
    prompt: bool,
    declaration: Arc<CompiledJoinFrame>,
    error: Arc<RuntimeErrorState>,
    name: String,
}
impl JoinProbeOperatorFactory {
    pub(crate) fn with_prompt(mut self, prompt: bool) -> Self {
        self.prompt = prompt;
        self
    }

    pub(crate) fn new(declaration: Arc<CompiledJoinFrame>, error: Arc<RuntimeErrorState>) -> Self {
        Self {
            prompt: false,
            name: format!("COMPILED_JOIN_PROBE (node={})", declaration.node().index()),
            declaration,
            error,
        }
    }
}
impl OperatorFactory for JoinProbeOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        if usize::try_from(dop).ok() != Some(self.declaration.participants.probes) {
            return Err(build_contract(
                "join probe pipeline differs from its installed Q",
            ));
        }
        Ok(())
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let slot = usize::try_from(driver_id)
            .ok()
            .filter(|&id| id < self.declaration.participants.probes);
        let invalid = self.bind_pipeline_dop(dop).err().or_else(|| {
            slot.is_none()
                .then(|| build_contract("join probe has no installed Q slot"))
        });
        Box::new(Transform::hydrating(JoinProbeOperator {
            name: self.name.clone(),
            declaration: self.declaration.clone(),
            error: self.error.clone(),
            slot,
            control: RuntimeKernelControl::new(self.error.clone())
                .at_expression_node(self.declaration.node()),
            construction: None,

            frame: None,
            prepared: None,
            roots: None,
            loaded: None,
            cursor: None,
            output: BatchedOutput::new(self.prompt),
            residual_gather: None,
            prepare_failure: invalid,
            active: false,
            normal: false,
            b0_ready: false,
            awaiting_build_at_eos: false,
        }))
    }
}
struct ProbeDefinition {
    kind: JoinType,
    naa: bool,
    payload_only: bool,
    scope_keys: usize,
    key_count: usize,
    sites: Vec<ProgramRootRef>,
    bindings: Vec<FunctionValueType>,
    predicate: Option<ProgramRootRef>,
    _storage: ValueTypeStorageLifetime,
}
impl ProbeDefinition {
    fn new(
        declaration: &CompiledJoinFrame,
        owner: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    ) -> ExecutionResult<Self> {
        let node = declaration.node();
        let graph_node = &declaration.program.graph().nodes()[node.index()];
        let kind;
        let naa;
        let scope_keys;
        let key_count;
        let predicate;
        let mut sites;
        match graph_node.kind() {
            ProgramNodeKind::Join {
                join_type,
                condition,
                ..
            } => {
                kind = match join_type {
                    novarocks_local_program::JoinType::Inner => JoinType::Inner,
                    novarocks_local_program::JoinType::LeftOuter => JoinType::LeftOuter,
                    novarocks_local_program::JoinType::RightOuter => JoinType::RightOuter,
                    novarocks_local_program::JoinType::FullOuter => JoinType::FullOuter,
                    novarocks_local_program::JoinType::LeftSemi => JoinType::LeftSemi,
                    novarocks_local_program::JoinType::RightSemi => JoinType::RightSemi,
                    novarocks_local_program::JoinType::LeftAnti => JoinType::LeftAnti,
                    novarocks_local_program::JoinType::RightAnti => JoinType::RightAnti,
                    novarocks_local_program::JoinType::NullAwareLeftAnti => {
                        JoinType::NullAwareLeftAnti
                    }
                    novarocks_local_program::JoinType::LeftMark => JoinType::LeftMark,
                };
                naa = condition.is_null_aware();
                scope_keys = condition.scope_keys().len();
                key_count = scope_keys
                    .checked_add(condition.keys().len())
                    .ok_or_else(super::super::join_completion::arithmetic)?;
                sites = funded_vec(
                    owner,
                    key_count + usize::from(condition.residual_predicate().is_some()),
                )?;
                for key in condition.scope_keys() {
                    sites.push(key.probe);
                }
                sites.extend(declaration.hash_plan()?.probe_sites.iter().copied());
                predicate = condition.residual_predicate();
            }
            ProgramNodeKind::NestedLoopJoin {
                join_type,
                join_conjunct,
                ..
            } => {
                kind = match join_type {
                    novarocks_local_program::NestedLoopJoinType::Inner
                    | novarocks_local_program::NestedLoopJoinType::Cross => JoinType::Inner,
                    novarocks_local_program::NestedLoopJoinType::LeftOuter => JoinType::LeftOuter,
                    novarocks_local_program::NestedLoopJoinType::RightOuter => JoinType::RightOuter,
                    novarocks_local_program::NestedLoopJoinType::FullOuter => JoinType::FullOuter,
                    novarocks_local_program::NestedLoopJoinType::LeftSemi => JoinType::LeftSemi,
                    novarocks_local_program::NestedLoopJoinType::LeftAnti => JoinType::LeftAnti,
                    novarocks_local_program::NestedLoopJoinType::LeftMark => JoinType::LeftMark,
                    novarocks_local_program::NestedLoopJoinType::NullAwareLeftAnti => {
                        JoinType::NullAwareLeftAnti
                    }
                };
                naa = false;
                scope_keys = 0;
                key_count = 0;
                predicate = *join_conjunct;
                sites = funded_vec(owner, usize::from(predicate.is_some()))?;
            }
            _ => {
                return Err(build_contract(
                    "probe declaration is not its original join node",
                ));
            }
        }
        let mut bindings = funded_vec(owner, key_count)?;
        for &site in &sites {
            bindings.push(root_value_type(&declaration.program, site)?);
        }
        sites.extend(predicate);
        Ok(Self {
            kind,
            naa,
            payload_only: declaration.payload_only(),
            scope_keys,
            key_count,
            sites,
            bindings,
            predicate,
            _storage: owner.storage_lifetime(),
        })
    }
    fn empty_output_on_b0(&self) -> bool {
        matches!(
            self.kind,
            JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::RightOuter
                | JoinType::RightSemi
                | JoinType::RightAnti
        )
    }
    fn emits_pairs(&self) -> bool {
        matches!(
            self.kind,
            JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        )
    }
}
struct ProbePreparation {
    probe: ChunkSchemaRef,
    schemas: PreparedJoinSchemas,
    definition: ProbeDefinition,
    output: PagedJoinGather,
}
enum LoadedLookup {
    PayloadOnly,
    Ordinary(Arc<IndexedBuild>),
    Naa(NaaCandidateStore),
}
struct Loaded {
    data: Arc<FinalizedBuild>,
    lookup: LoadedLookup,
}
enum ProbeLookup {
    PayloadOnly,
    Membership(BulkPresenceBatch),
    Ordinary(BulkProbeBatch),
    Naa(NaaProbePage),
}
enum RowCandidates {
    Empty,
    Csr(Range<usize>),
    Physical(Range<usize>),
    Naa(NaaCandidates),
}
/// Original per-probe match state. Hash mark joins obtain a three-valued
/// result from the single-key presence lookup. Nested mark joins reduce the
/// complete predicate over actual build candidates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProbeMatch {
    False,
    Unknown,
    True,
}
impl ProbeMatch {
    fn value(self) -> Option<bool> {
        match self {
            Self::False => Some(false),
            Self::Unknown => None,
            Self::True => Some(true),
        }
    }
}
/// The candidate iterator may already have advanced past a pair which
/// belongs on the next evaluation page. Decided rows never re-enter it.
struct ProbeCursor {
    held: Option<JoinPairRow>,
    decided: AggregateVec<JoinPairRow>,
    next: usize,
    input: Chunk,
    lookup: ProbeLookup,
    row: usize,
    candidate: Option<RowCandidates>,
    matched: Vec<ProbeMatch>,
    _storage: ValueTypeStorageLifetime,
}
impl ProbeCursor {
    fn has_decided(&self) -> bool {
        self.next < self.decided.len()
    }

    fn emit(&mut self, pair: JoinPairRow, work: &BulkWork<'_>) -> ExecutionResult<()> {
        if self.decided.len() == self.decided.capacity() {
            work.allocator
                .reserve_operation("grow decided join pairs", || self.decided.try_reserve(1))?;
        }
        self.decided.push(pair);
        Ok(())
    }
}

struct JoinProbeOperator {
    output: BatchedOutput,
    name: String,
    declaration: Arc<CompiledJoinFrame>,
    error: Arc<RuntimeErrorState>,
    slot: Option<usize>,
    control: RuntimeKernelControl,
    construction: Option<Arc<dyn InputConstructionFactory>>,

    frame: Option<Arc<JoinBuildFrame>>,
    prepared: Option<ProbePreparation>,
    roots: Option<Vec<CompiledExpressionInstance>>,
    loaded: Option<Loaded>,
    cursor: Option<ProbeCursor>,
    residual_gather: Option<ProjectedJoinGather>,
    prepare_failure: Option<ExecutionFailure>,
    active: bool,
    normal: bool,
    b0_ready: bool,
    awaiting_build_at_eos: bool,
}
impl JoinProbeOperator {
    fn frame(&self) -> ExecutionResult<&Arc<JoinBuildFrame>> {
        if let Some(first) = &self.prepare_failure {
            return Err(first.clone());
        }
        self.frame
            .as_ref()
            .ok_or_else(|| ConstructionFailure::MissingOwner.into())
    }
    fn preparation(&self) -> ExecutionResult<&ProbePreparation> {
        self.frame()?;
        self.prepared
            .as_ref()
            .ok_or_else(|| ConstructionFailure::MissingOwner.into())
    }
    fn failure(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let cause = self.control.project_required_failure(cause);
        match (&self.frame, self.slot) {
            (Some(frame), Some(slot)) => {
                let cause = frame.fail(cause);
                frame.completion.fail_probe(slot, cause)
            }
            _ => cause,
        }
    }
    fn release(&mut self) {
        self.output.clear();
        self.cursor = None;
        self.loaded = None;
        self.roots = None;
        self.residual_gather = None;
    }
    fn settle_exit(&mut self) -> ExecutionResult<()> {
        if let (Some(frame), Some(slot)) = (&self.frame, self.slot) {
            if let Some(cause) = self.error.error() {
                self.failure(cause);
            } else {
                frame.completion.withdraw_if_pending(slot)?;
            }
        }
        self.release();
        Ok(())
    }
    fn load_if_published(&mut self) -> ExecutionResult<bool> {
        if self.loaded.is_some() {
            return Ok(true);
        }
        let Some(published) = self.frame()?.completion.published()? else {
            return Ok(false);
        };
        let definition = &self.preparation()?.definition;
        let lookup = match &published.artifact.lookup {
            BuildLookup::PayloadOnly if definition.payload_only => LoadedLookup::PayloadOnly,
            BuildLookup::Ordinary(index) if !definition.naa && !definition.payload_only => {
                LoadedLookup::Ordinary(index.clone())
            }
            BuildLookup::Naa { .. } if definition.naa => LoadedLookup::Naa(NaaCandidateStore::new(
                &published.artifact,
                definition.scope_keys..definition.key_count,
                definition.predicate.is_some(),
            )?),
            _ => {
                return Err(build_contract(
                    "probe publication differs from original join roles",
                ));
            }
        };
        self.loaded = Some(Loaded {
            data: published.artifact,
            lookup,
        });
        Ok(true)
    }
    fn normal_after_output(&mut self, ctx: &DriverStep<'_>) -> ExecutionResult<StepResult> {
        if !self.normal {
            self.frame()?.completion.normal_after_output_checked(
                self.slot
                    .ok_or_else(|| build_contract("probe has no original Q slot"))?,
                ctx.publication_memory(),
            )?;
            self.normal = true;
        }
        self.release();
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
    fn finish_after_build(&mut self, ctx: &DriverStep<'_>) -> ExecutionResult<StepResult> {
        let completion = &self.frame()?.completion;
        let observable = completion.observable();
        let observed_generation = observable.generation();
        if completion.published()?.is_none() {
            return Ok(StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Dependency,
                    observable,
                    observed_generation,
                    deadline: None,
                }),
                0,
            ));
        }
        self.awaiting_build_at_eos = false;
        self.normal_after_output(ctx)
    }
    fn step_result(
        &mut self,
        ctx: &mut DriverStep<'_>,
        result: ExecutionResult<StepResult>,
    ) -> ExecutionResult<StepResult> {
        result.map_err(|cause| {
            let cause = self.failure(cause);
            ctx.report_failure(cause.clone());
            self.release();
            cause
        })
    }
}
impl OperatorLifecycle for JoinProbeOperator {
    fn name(&self) -> &str {
        &self.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(factory.clone());
        self.construction = Some(factory);
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(first) = &self.prepare_failure {
            return Err(first.clone());
        }
        if self.prepared.is_some() {
            return Ok(());
        }
        let result = (|| -> ExecutionResult<()> {
            let factory = self
                .construction
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let probe = factory.create_compiled_chunk_schema(self.declaration.probe_layout()?)?;
            let schemas = prepare_join_schemas(
                factory.as_ref(),
                self.declaration.build_layout(),
                self.declaration.scope_layout()?,
                self.declaration.output_layout(),
            )?;
            let owner = self.control.construction_owner(&probe)?;
            let definition = ProbeDefinition::new(&self.declaration, owner.as_ref())?;
            let side = match definition.kind {
                JoinType::LeftSemi | JoinType::LeftAnti | JoinType::NullAwareLeftAnti => {
                    CanonicalJoinOutput::Probe
                }
                JoinType::RightSemi | JoinType::RightAnti => CanonicalJoinOutput::Build,
                JoinType::LeftMark => CanonicalJoinOutput::ProbeMark,
                _ => CanonicalJoinOutput::Pairs,
            };
            let output = PagedJoinGather::new_canonical(
                schemas.output.clone(),
                &probe,
                &schemas.build,
                side,
                owner.as_ref(),
            )
            .map_err(JoinGatherError::into_execution)?;
            let work = BulkWork {
                owner: owner.as_ref(),
                allocator: AggregateAllocator(self.control.state_host()),
                host: self
                    .control
                    .allocator()
                    .ok_or(ConstructionFailure::MissingOwner)?,
                control: &self.control,
            };
            let frame = self.declaration.prepare(&work)?;
            self.frame = Some(frame);
            self.prepared = Some(ProbePreparation {
                probe,
                schemas,
                definition,
                output,
            });
            Ok(())
        })();
        if let Err(cause) = &result {
            self.prepare_failure = Some(cause.clone());
        }
        result
    }
    fn activate(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        let owner = self
            .control
            .construction_owner(&self.preparation()?.probe)?;
        let work = BulkWork {
            owner: owner.as_ref(),
            allocator: AggregateAllocator(self.control.state_host()),
            host: self
                .control
                .allocator()
                .ok_or(ConstructionFailure::MissingOwner)?,
            control: &self.control,
        };
        self.frame()?.activate(&work, self.control.query_memory())?;
        self.active = true;
        Ok(())
    }
    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.settle_exit()
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.settle_exit()
    }
    fn cancel(&mut self) {
        if let Err(cause) = self.settle_exit() {
            self.error.report_cleanup(&cause);
        }
    }
    fn on_driver_failure(&mut self) {
        self.cancel();
    }
}
impl InputEncodingPolicy for JoinProbeOperator {}
impl TransformKernel for JoinProbeOperator {
    #[cfg(novarocks_dev_controls)]
    fn is_mark_join_probe(&self) -> bool {
        matches!(
            self.declaration
                .program
                .graph()
                .nodes()
                .get(self.declaration.node().index())
                .map(|node| node.kind()),
            Some(
                ProgramNodeKind::Join {
                    join_type: novarocks_local_program::JoinType::LeftMark,
                    ..
                } | ProgramNodeKind::NestedLoopJoin {
                    join_type: novarocks_local_program::NestedLoopJoinType::LeftMark,
                    ..
                }
            )
        )
    }

    fn control_observable(&self) -> Option<Arc<crate::runtime::observable::Observable>> {
        self.frame
            .as_ref()
            .map(|frame| frame.completion.observable())
    }
    fn poll_receiver_control(
        &mut self,
        _: &mut DriverStep<'_>,
        receiver_empty: bool,
    ) -> ExecutionResult<ControlStep> {
        self.frame()?.completion.check()?;
        if let Some(cause) = self.error.error() {
            return Err(self.failure(cause));
        }
        if self.normal {
            return Ok(ControlStep::Active);
        }
        if self.frame()?.completion.remaining_demand()? == RemainingDemand::Released {
            self.frame()?.completion.withdraw_if_pending(
                self.slot
                    .ok_or_else(|| build_contract("probe has no original Q slot"))?,
            )?;
            self.release();
            return Ok(ControlStep::Withdrawn);
        }
        if self.declaration.program.input_completion()
            == novarocks_local_program::InputCompletion::MayShortCircuit
            && self.load_if_published()?
            && self.preparation()?.definition.empty_output_on_b0()
            && self
                .loaded
                .as_ref()
                .expect("published build")
                .data
                .rows
                .len()
                == 0
        {
            // Accepted hydration/roots must run before this flag can be set.
            self.b0_ready = receiver_empty && self.cursor.is_none() && self.output.is_empty();
            return Ok(ControlStep::Runnable);
        }
        Ok(ControlStep::Active)
    }
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        if !self.active {
            return Err(build_contract("join probe is not activated"));
        }
        let frame = self.frame()?;
        let observable = frame.completion.observable();
        let observed_generation = observable.generation();
        if frame.completion.published()?.is_some() {
            return Ok(None);
        }
        Ok(Some(AdmissionNext::Wait(WaitFact {
            reason: WaitReason::Dependency,
            observable,
            observed_generation,
            deadline: None,
        })))
    }
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let mut accepted = match input.into_uncovered_chunk() {
            Ok(input) => Some(input),
            Err(cause) => return self.step_result(ctx, Err(cause)),
        };
        let result = (|| -> ExecutionResult<StepResult> {
            if self.cursor.is_some() {
                return Err(build_contract("join probe overwrote admitted work"));
            }
            if !self.load_if_published()? {
                return Err(build_contract(
                    "join probe accepted input before publication",
                ));
            }
            let chunk = accepted.as_ref().expect("original admitted input");
            let prep = self
                .prepared
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            instances(
                &mut self.roots,
                &self.declaration.program,
                &prep.definition.sites,
                &self.control,
            )?;
            let owner = self.control.construction_owner(&prep.probe)?;
            if prep.definition.predicate.is_some() && self.residual_gather.is_none() {
                let instance = self
                    .roots
                    .as_ref()
                    .and_then(|roots| roots.last())
                    .ok_or_else(|| build_contract("join predicate has no original instance"))?;
                self.residual_gather = Some(
                    ProjectedJoinGather::new(
                        prep.schemas.scope.clone(),
                        &prep.probe,
                        &prep.schemas.build,
                        instance,
                        owner.as_ref(),
                    )
                    .map_err(JoinGatherError::into_execution)?,
                );
            }
            let source_owner = source_key_owner(chunk, owner.as_ref())?;
            let work = BulkWork {
                owner: source_owner.as_ref(),
                allocator: AggregateAllocator(self.control.state_host()),
                host: self
                    .control
                    .allocator()
                    .ok_or(ConstructionFailure::MissingOwner)?,
                control: &self.control,
            };
            let mut conversions = ValueConversionContext::default();
            let lookup = prepare_lookup(
                &prep.definition,
                self.roots.as_mut().expect("installed roots"),
                self.loaded.as_ref().expect("published build"),
                self.frame.as_ref().expect("prepared frame"),
                chunk,
                &mut conversions,
                &work,
                &self.control,
            )?;
            let mut matched = funded_vec(owner.as_ref(), chunk.len())?;
            matched.resize(chunk.len(), ProbeMatch::False);
            let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
            self.cursor = Some(ProbeCursor {
                held: None,
                decided: AggregateVec::new_in(work.allocator.clone()),
                next: 0,
                input: accepted.take().expect("original admitted input"),
                lookup,
                row: 0,
                candidate: None,
                matched,
                _storage: owner.storage_lifetime(),
            });
            Ok(StepResult::new(None, NextStep::Runnable, rows))
        })();
        let result = self.step_result(ctx, result);
        drop(accepted);
        result
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let mut admitted = self.cursor.take();
        let result = (|| -> ExecutionResult<StepResult> {
            if self.b0_ready && admitted.is_none() {
                return self.normal_after_output(ctx);
            }
            let Some(cursor) = admitted.as_mut() else {
                if self.awaiting_build_at_eos {
                    return self.finish_after_build(ctx);
                }
                return Ok(StepResult::new(None, NextStep::NeedInput, 0));
            };
            self.frame()?.completion.check()?;
            self.control.checkpoint(0)?;
            let prep = self
                .prepared
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let owner = self.control.construction_owner(&prep.probe)?;
            let work = BulkWork {
                owner: owner.as_ref(),
                allocator: AggregateAllocator(self.control.state_host()),
                host: self
                    .control
                    .allocator()
                    .ok_or(ConstructionFailure::MissingOwner)?,
                control: &self.control,
            };
            let pages = ctx.pages();
            let loaded = self.loaded.as_ref().expect("published build");
            if !self.output.has_pending() {
                if !cursor.has_decided() {
                    advance_probe(
                        cursor,
                        prep,
                        loaded,
                        self.roots.as_mut().expect("installed roots"),
                        self.residual_gather.as_ref(),
                        ctx.step_work(),
                        pages,
                        &work,
                        &self.control,
                    )?;
                }
                if cursor.has_decided() {
                    let rows = &cursor.decided[cursor.next..];
                    let count = prep.output.prefix_rows(
                        Some(&cursor.input),
                        &loaded.data.rows,
                        rows,
                        pages.output_policy(),
                        &self.control,
                    )?;
                    let pairs = &rows[..count];
                    let marks = if prep.definition.kind == JoinType::LeftMark {
                        let mut marks = funded_vec(work.owner, count)?;
                        for pair in pairs {
                            marks.push(
                                cursor.matched[pair.probe.expect("mark output preserves probe")]
                                    .value(),
                            );
                        }
                        Some(marks)
                    } else {
                        None
                    };
                    let chunk = prep
                        .output
                        .gather_with_marks(
                            Some(&cursor.input),
                            &loaded.data.rows,
                            pairs,
                            marks.as_deref(),
                            work.owner,
                            &work.host,
                            &self.control,
                        )
                        .map_err(JoinGatherError::into_execution)?
                        .into_chunk(work.owner)
                        .map_err(JoinGatherError::into_execution)?;
                    cursor.next += count;
                    self.output.queue(chunk, None);
                }
            }
            let mut output = self.output.append(pages, &self.control)?;
            let pending = self.output.has_pending() || cursor.has_decided();
            if !pending && output.is_none() {
                output = self.output.after_evaluation(&self.control)?;
            }
            let next = if pending || cursor.row < cursor.input.len() {
                NextStep::Runnable
            } else {
                NextStep::NeedInput
            };
            Ok(StepResult::new(output, next, 0))
        })();
        let result = self.step_result(ctx, result);
        if result.is_ok()
            && admitted.as_ref().is_some_and(|cursor| {
                cursor.row < cursor.input.len() || cursor.has_decided() || self.output.has_pending()
            })
        {
            self.cursor = admitted.take();
        }
        drop(admitted);
        result
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let result = if self.cursor.is_some() {
            Err(build_contract(
                "join probe reached EOS with admitted candidate work",
            ))
        } else if !self.output.is_empty() {
            // Publish the Q contribution only on re-entry after this last
            // batch has crossed the edge, including a blocked Handoff.
            self.awaiting_build_at_eos = true;
            self.output
                .flush(&self.control)
                .map(|output| StepResult::new(output, NextStep::Runnable, 0))
        } else if self.loaded.is_none()
            && self.declaration.participants.tails == 0
            && self.declaration.program.input_completion()
                == novarocks_local_program::InputCompletion::MustDrain
        {
            // With no tail, Q alone keeps E alive. An empty Q still owes the
            // strict build input its genuine EOS before releasing demand.
            self.awaiting_build_at_eos = true;
            self.finish_after_build(ctx)
        } else {
            self.normal_after_output(ctx)
        };
        self.step_result(ctx, result)
    }
}
fn capture_input(
    spec: &KeySpec,
    arrays: &[ArrayRef],
    bindings: &[FunctionValueType],
    rows: usize,
    conversions: &mut ValueConversionContext,
    work: &BulkWork<'_>,
) -> ExecutionResult<KeyInput> {
    let checkpoint = || work.control.checkpoint(0).map_err(ExecutionFailure::from);
    let readable = ReachableRows::all(rows)
        .materialize_observed(
            &mut |layout| work.owner.request(layout).map_err(ExecutionFailure::from),
            &mut |_| checkpoint(),
        )
        .map_err(|cause| match cause {
            novarocks_value_arrays::ValueFailure::Value(cause) => {
                ExecutionFailure::from_domain(cause)
            }
            novarocks_value_arrays::ValueFailure::Caller(cause) => cause,
        })?;
    let mut occurrences = funded_vec(work.owner, rows)?;
    for row in 0..rows {
        if row % 256 == 0 {
            checkpoint()?;
        }
        occurrences.push(row);
    }
    KeyInput::new_for_spec(
        spec,
        arrays,
        bindings,
        &readable,
        &occurrences,
        conversions,
        work.owner,
        &checkpoint,
    )
}
#[allow(clippy::too_many_arguments)]
fn prepare_lookup(
    definition: &ProbeDefinition,
    roots: &mut [CompiledExpressionInstance],
    loaded: &Loaded,
    frame: &JoinBuildFrame,
    input: &Chunk,
    conversions: &mut ValueConversionContext,
    work: &BulkWork<'_>,
    control: &RuntimeKernelControl,
) -> ExecutionResult<ProbeLookup> {
    if definition.payload_only {
        return Ok(ProbeLookup::PayloadOnly);
    }
    let mut arrays = funded_vec(work.owner, definition.key_count)?;
    for (instance, &site) in roots
        .iter_mut()
        .zip(&definition.sites)
        .take(definition.key_count)
    {
        arrays.push(evaluate_chunk_all(instance, site, input, control)?);
    }
    match &loaded.lookup {
        LoadedLookup::PayloadOnly => Err(build_contract("hash probe has payload-only lookup")),
        LoadedLookup::Ordinary(index) => {
            let input = capture_input(
                index.view.spec(),
                &arrays,
                &definition.bindings,
                input.len(),
                conversions,
                work,
            )?;
            let prepared = PreparedKeyBatch::from_captured(
                index.view.spec(),
                &input,
                work.allocator.clone(),
                &|| control.checkpoint(0).map_err(Into::into),
            )?;
            Ok(if index.view.purpose() == IndexPurpose::PresenceOnly {
                ProbeLookup::Membership(index.view.contains(&prepared, None, work.owner, control)?)
            } else {
                ProbeLookup::Ordinary(index.view.probe(&prepared, None, work.owner, control)?)
            })
        }
        LoadedLookup::Naa(store) => {
            let full = capture_input(
                store.full_spec(),
                &arrays,
                &definition.bindings,
                input.len(),
                conversions,
                work,
            )?;
            let ProjectionDomains::Naa {
                group_full_components,
                ..
            } = &frame.domains
            else {
                return Err(build_contract("NAA probe lost its original projection"));
            };
            let group = if let Some(spec) = store.group_spec() {
                let mut group_arrays = funded_vec(work.owner, group_full_components.len())?;
                let mut group_bindings = funded_vec(work.owner, group_full_components.len())?;
                for &column in group_full_components {
                    control.checkpoint(1)?;
                    group_arrays.push(arrays[column].clone());
                    group_bindings.push(definition.bindings[column].clone());
                }
                Some(capture_input(
                    spec,
                    &group_arrays,
                    &group_bindings,
                    input.len(),
                    conversions,
                    work,
                )?)
            } else {
                None
            };
            Ok(ProbeLookup::Naa(store.prepare_probe(full, group, work)?))
        }
    }
}
fn begin_row(
    cursor: &mut ProbeCursor,
    loaded: &Loaded,
    mark: bool,
) -> ExecutionResult<RowCandidates> {
    let row = cursor.row;
    Ok(match (&cursor.lookup, &loaded.lookup) {
        (ProbeLookup::PayloadOnly, LoadedLookup::PayloadOnly) => {
            RowCandidates::Physical(0..loaded.data.rows.len())
        }
        (ProbeLookup::Membership(present), LoadedLookup::Ordinary(_)) => {
            cursor.matched[row] = if present.present()[row] != 0 {
                ProbeMatch::True
            } else {
                ProbeMatch::False
            };
            RowCandidates::Empty
        }
        (ProbeLookup::Ordinary(matches), LoadedLookup::Ordinary(index)) => {
            match matches.matches()[row] {
                BulkMatch::Found(key) => RowCandidates::Csr(
                    index
                        .groups
                        .as_ref()
                        .ok_or_else(|| build_contract("row-matching index has no CSR"))?
                        .group(key)?,
                ),
                BulkMatch::Miss | BulkMatch::Unmatchable => RowCandidates::Empty,
            }
        }
        (ProbeLookup::Naa(page), LoadedLookup::Naa(store)) if mark => {
            cursor.matched[row] = match store.mark_truth(page, row)? {
                Some(true) => ProbeMatch::True,
                Some(false) => ProbeMatch::False,
                None => ProbeMatch::Unknown,
            };
            RowCandidates::Empty
        }
        (ProbeLookup::Naa(page), LoadedLookup::Naa(store)) => match store.start(page, row)? {
            NaaRowStart::Decided { suppressed } => {
                cursor.matched[row] = if suppressed {
                    ProbeMatch::True
                } else {
                    ProbeMatch::False
                };
                RowCandidates::Empty
            }
            NaaRowStart::Candidates(cursor) => RowCandidates::Naa(cursor),
        },
        _ => {
            return Err(build_contract(
                "probe page differs from its original published index",
            ));
        }
    })
}
fn next_row(
    candidate: &mut RowCandidates,
    loaded: &Loaded,
    visits: &mut StepWork,
    limit: usize,
    work: &BulkWork<'_>,
) -> ExecutionResult<NaaCandidateStep> {
    work.control.checkpoint(0)?;
    match candidate {
        RowCandidates::Empty => Ok(NaaCandidateStep::Finished),
        RowCandidates::Naa(cursor) => match &loaded.lookup {
            LoadedLookup::Naa(store) => cursor.next(store, visits, limit, work),
            _ => Err(build_contract(
                "NAA cursor lost its original candidate store",
            )),
        },
        RowCandidates::Csr(range) | RowCandidates::Physical(range) => {
            if range.start == range.end {
                return Ok(NaaCandidateStep::Finished);
            }
            if visits.take(limit, 1) == 0 {
                return Ok(NaaCandidateStep::PagePending);
            }
            let position = range.next().expect("nonempty physical range");
            let row = if let RowCandidates::Csr(_) = candidate {
                let LoadedLookup::Ordinary(index) = &loaded.lookup else {
                    return Err(build_contract("CSR candidate lost its original index"));
                };
                index
                    .groups
                    .as_ref()
                    .expect("validated row CSR")
                    .row(position)?
            } else {
                position
            };
            Ok(NaaCandidateStep::Row(loaded.data.rows.row(row)?))
        }
    }
}
#[allow(clippy::too_many_arguments)]
fn advance_probe(
    cursor: &mut ProbeCursor,
    prep: &ProbePreparation,
    loaded: &Loaded,
    roots: &mut [CompiledExpressionInstance],
    residual: Option<&ProjectedJoinGather>,
    visits: &mut StepWork,
    pages: WorkPages,
    work: &BulkWork<'_>,
    control: &RuntimeKernelControl,
) -> ExecutionResult<()> {
    let limit = pages.rows();
    let policy = pages.output_policy();
    let gather = residual.map_or(&prep.output, ProjectedJoinGather::projection_gather);
    let mut extent = OutputExtent::default();
    cursor.decided.clear();
    cursor.next = 0;
    let closed_start = cursor.row;
    let mut pair_page = PairPage::new(work.owner);
    while cursor.row < cursor.input.len() && cursor.row - closed_start < limit {
        if cursor.candidate.is_none() {
            if visits.take(limit, 1) == 0 {
                break;
            }
            cursor.candidate = Some(begin_row(
                cursor,
                loaded,
                prep.definition.kind == JoinType::LeftMark,
            )?);
        }
        let pair = if let Some(pair) = cursor.held.take() {
            pair
        } else {
            match next_row(
                cursor.candidate.as_mut().expect("started original row"),
                loaded,
                visits,
                limit,
                work,
            )? {
                NaaCandidateStep::Row(build) => JoinPairRow {
                    probe: Some(cursor.row),
                    build: Some(build),
                },
                NaaCandidateStep::PagePending => break,
                NaaCandidateStep::Finished => {
                    cursor.row += 1;
                    cursor.candidate = None;
                    continue;
                }
            }
        };
        let bytes = gather.pair_bytes(Some(&cursor.input), &loaded.data.rows, pair, control)?;
        if !extent.try_push(bytes, policy) {
            cursor.held = Some(pair);
            break;
        }
        pair_page.push(pair)?;
    }
    let pairs = pair_page.rows();
    // Only NAA pair comparison can restrict the original pair-page domain.
    let naa_selection = if let (ProbeLookup::Naa(page), LoadedLookup::Naa(store)) =
        (&cursor.lookup, &loaded.lookup)
    {
        let mut comparison = funded_vec(work.owner, pairs.len())?;
        comparison.resize(pairs.len(), Some(true));
        let mut probe_rows = funded_vec(work.owner, pairs.len())?;
        let mut build_rows = funded_vec(work.owner, pairs.len())?;
        for pair in pairs {
            probe_rows.push(pair.probe.expect("probe pair"));
            build_rows.push(pair.build.expect("build pair"));
        }
        store.compare_pairs(page, &probe_rows, &build_rows, &mut comparison, work)?;
        let eligible_count = comparison
            .iter()
            .filter(|&&value| value != Some(false))
            .count();
        let mut eligible = funded_vec(work.owner, eligible_count)?;
        for (position, &c) in comparison.iter().enumerate() {
            if c != Some(false) {
                eligible.push(position);
            }
        }
        Some((comparison, eligible))
    } else {
        None
    };
    let eligible_count = naa_selection
        .as_ref()
        .map_or(pairs.len(), |(_, eligible)| eligible.len());
    let predicate = if let Some(site) = prep.definition.predicate {
        if eligible_count == 0 {
            None
        } else {
            let gather = residual.ok_or_else(|| {
                build_contract("join predicate has no original minimal projection")
            })?;
            // Keep the original pair-page row domain. Sparse eligibility
            // changes demand, not the batch-row identity of a required error.
            let input = gather
                .gather(
                    &cursor.input,
                    &loaded.data.rows,
                    pairs,
                    work.owner,
                    &work.host,
                    control,
                )
                .map_err(JoinGatherError::into_execution)?;
            let instance = roots
                .last_mut()
                .ok_or_else(|| build_contract("join predicate has no original root instance"))?;
            Some(match &naa_selection {
                Some((_, eligible)) if eligible_count != pairs.len() => {
                    evaluate_projected_chunk_rows(
                        instance,
                        site,
                        &input,
                        gather.declared(),
                        gather.projection(),
                        eligible,
                        control,
                    )?
                }
                _ => evaluate_projected_chunk_all(
                    instance,
                    site,
                    &input,
                    gather.declared(),
                    gather.projection(),
                    control,
                )?,
            })
        }
    } else {
        None
    };
    let truth = predicate
        .as_ref()
        .map(|array| {
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| build_contract("original join predicate did not produce Boolean"))
        })
        .transpose()?;
    for ordinal in 0..eligible_count {
        control.checkpoint(1)?;
        let (position, c) = match &naa_selection {
            Some((comparison, eligible)) => {
                let position = eligible[ordinal];
                (position, comparison[position])
            }
            None => (ordinal, Some(true)),
        };
        let on = match truth {
            Some(truth) => {
                if truth.is_null(ordinal) {
                    None
                } else {
                    Some(truth.value(ordinal))
                }
            }
            None => c,
        };
        if prep.definition.kind == JoinType::LeftMark {
            let probe = pairs[position]
                .probe
                .expect("mark pair has an actual probe row");
            if on == Some(true) {
                cursor.matched[probe] = ProbeMatch::True;
            } else if on.is_none() && cursor.matched[probe] == ProbeMatch::False {
                cursor.matched[probe] = ProbeMatch::Unknown;
            }
            continue;
        }
        let suppress = if prep.definition.naa {
            if prep.definition.predicate.is_some() {
                on == Some(true)
            } else {
                c != Some(false)
            }
        } else if prep.definition.kind == JoinType::NullAwareLeftAnti {
            on != Some(false)
        } else {
            on == Some(true)
        };
        if suppress {
            let pair = pairs[position];
            cursor.matched[pair.probe.expect("actual probe row")] = ProbeMatch::True;
            if let Some(bits) = &loaded.data.matches {
                bits.mark(pair.build.expect("actual build row").index())?;
            }
            if prep.definition.emits_pairs() {
                cursor.emit(pair, work)?;
            }
        }
    }
    drop(pair_page);
    for row in closed_start..cursor.row {
        control.checkpoint(1)?;
        let matched = cursor.matched[row] == ProbeMatch::True;
        let emit = match prep.definition.kind {
            JoinType::LeftOuter
            | JoinType::FullOuter
            | JoinType::LeftAnti
            | JoinType::NullAwareLeftAnti => !matched,
            JoinType::LeftSemi => matched,
            JoinType::LeftMark => true,
            _ => false,
        };
        if emit {
            cursor.emit(
                JoinPairRow {
                    probe: Some(row),
                    build: None,
                },
                work,
            )?;
        }
    }
    if prep.definition.naa
        && prep.definition.kind != JoinType::LeftMark
        && prep.definition.predicate.is_none()
        && cursor.row < cursor.input.len()
        && cursor.matched[cursor.row] == ProbeMatch::True
    {
        cursor.held = None;
        cursor.candidate = Some(RowCandidates::Empty);
    }
    Ok(())
}
