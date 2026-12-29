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

//! Compiled hash aggregation.
//!
//! One driver owns one operator: an instance per group and argument root, one
//! group-key table and one owned state column per call. Every arriving row's
//! group keys and arguments are evaluated once by the driver's compiled roots;
//! a row data error of any root is a required error. Each call runs through
//! the exact prepared aggregate handle the compiler attached to its site, so
//! no implementation is selected by name and no legacy expression is read.
//!
//! Group-key equivalence has one owner, the shared `KeyIndex`: NULL keys
//! form one group, every NaN of a float key is one group, and `-0.0` and
//! `+0.0` are one group. The table's first stored key represents its group.
//!
//! Grouping is full hash aggregation that emits every group once at finish,
//! in group creation order, into exactly the node's frozen output layout.
//! A group-less aggregate owns one group from its first input, or from
//! finishing on empty input, so each driver emits exactly one row. Empty
//! grouping sets likewise have their groups on every driver. The
//! builder places a Complete aggregate on one driver; a Partial aggregate
//! runs per driver and leaves merging to its later phase.
//!
//! State backing comes from the original host allocator. On a governed
//! query, each exact layout is authorized before the allocation begins.

use crate::exec::fragment::error::{
    FragmentBindingErrorKind as PlanBindingKind, program_binding_failure,
};
use crate::exec::pipeline::operator::{ExitReason, OperatorLifecycle};
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::alloc::Layout;
use std::num::NonZeroUsize;
use std::sync::Arc;

#[cfg(test)]
use arrow::array::RecordBatch;
use arrow::array::{ArrayRef, BooleanArray, Int64Array, new_null_array};
#[cfg(test)]
use arrow::datatypes::DataType;
use novarocks_functions::{
    AggregateCallContract, AggregateStateAllocator, AggregateStateColumn, EvaluatedArgument,
    FunctionValueType, KernelDiagnostic, KernelFailure, PreparedAggregateHandle,
    SelectedAggregateMergeInput, SelectedAggregateUpdateInput, Selection,
};
use novarocks_local_program::{
    CompiledAggregateGrouping, LocalProgram, ProgramCallSite, ProgramNodeId, ProgramNodeKind,
    ProgramRootRef, ProgramStateTemplate,
};

use super::compiled_aggregate_topn::{CompiledAggregateTopN, CompiledAggregateTopNFactory};
use super::compiled_expression::{
    RuntimeKernelControl, evaluate_rows, instances, record_evaluation_batch, root_value_type,
};
use crate::exec::chunk::output_batch::{OutputExtent, fixed_width};
use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSchemaRef};
use crate::exec::hash_table::allocation::AggregateAllocator;
use crate::exec::hash_table::key_index::{
    IndexPurpose, KeyIndex, KeyInput, KeyMatch, KeySpec, PendingIntern, PreparedKeyBatch,
    hash_batch,
};
use crate::exec::pipeline::operator::{
    ConstructionFailure, InputConstructionFactory, InputConstructionOwner, InputEncodingPolicy,
    Operator,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::{DriverStep, WorkPages},
    input::PreparedInput,
    shape::{Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use crate::runtime_filter::{
    OrderedTopNAllocationHost, RuntimeFilterProducerFailure, RuntimeFilterSessionRef,
};
use novarocks_expression::CompiledExpressionInstance;
use novarocks_value_arrays::{batch::hash::HashScratch, decode::ValueConversionContext};

/// Target bytes of one state backing block for a grouped aggregate.
const STATE_BLOCK_BYTES: usize = 64 * 1024;
const MAX_STATES_PER_BLOCK: usize = 4096;

#[derive(Debug)]
struct AggregateGroupContractFailure(novarocks_failure_types::BoundedDetail);
impl std::fmt::Display for AggregateGroupContractFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for AggregateGroupContractFailure {}
impl novarocks_failure_types::FailureProjection for AggregateGroupContractFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureFact::new(
            novarocks_failure_types::FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::AggregateGroupContract.reason(),
        )
    }
}
fn group_contract(detail: impl std::fmt::Display) -> ExecutionFailure {
    ExecutionFailure::from_domain(AggregateGroupContractFailure(
        novarocks_failure_types::BoundedDetail::truncating_display(detail),
    ))
}

fn aggregate_vector<T>(
    owner: &dyn InputConstructionOwner,
    count: usize,
) -> ExecutionResult<Vec<T>> {
    let layout = Layout::array::<T>(count).map_err(|_| {
        ConstructionFailure::Resource(
            novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
        )
    })?;
    if layout.size() != 0 {
        owner.request(layout)?;
    }
    let mut values = Vec::new();
    values.try_reserve_exact(count).map_err(|source| {
        ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
            requested: layout.size(),
            source,
        })
    })?;
    Ok(values)
}
// Design: ADR-0253 (docs/adr/ADR-0253-aggregate-filters-select-original-rows-per-call.md)
#[derive(Default)]
struct AggregateFilterScratch {
    rows: Vec<usize>,
    groups: Vec<usize>,
}

impl AggregateFilterScratch {
    fn select<'a>(
        &'a mut self,
        mask: &BooleanArray,
        mapping: &'a [usize],
        owner: &dyn InputConstructionOwner,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<(Selection<'a>, &'a [usize])> {
        let rows = mapping.len();
        if mask.len() != rows {
            return Err(group_contract(
                "aggregate FILTER length differs from the group mapping",
            ));
        }
        // All and none use the original group map or the empty slice. Sparse
        // scratch is reserved from the same batch construction owner.
        let mut work = novarocks_functions::EvaluationCheckpoints::new(control);
        let failure = |cause: KernelFailure| control.project_required_failure(cause.into());
        let mut count = 0;
        for value in mask {
            work.step().map_err(failure)?;
            count += usize::from(value == Some(true));
        }
        work.flush().map_err(failure)?;
        if count == rows {
            return Ok((Selection::all(rows), mapping));
        }
        if count == 0 {
            let selection =
                Selection::try_sparse_observed(rows, &[], || work.step()).map_err(failure)?;
            work.finish().map_err(failure)?;
            return Ok((selection, &[]));
        }
        let capacity = self.rows.capacity().min(self.groups.capacity());
        if capacity < count {
            let target = count.max(capacity.saturating_mul(2)).min(rows);
            let selected_rows = aggregate_vector(owner, target)?;
            let selected_groups = aggregate_vector(owner, target)?;
            self.rows = selected_rows;
            self.groups = selected_groups;
        }
        self.rows.clear();
        self.groups.clear();
        for (row, (value, &group)) in mask.iter().zip(mapping).enumerate() {
            work.step().map_err(failure)?;
            if value == Some(true) {
                self.rows.push(row);
                self.groups.push(group);
            }
        }
        let selection =
            Selection::try_sparse_observed(rows, &self.rows, || work.step()).map_err(failure)?;
        work.finish().map_err(failure)?;
        Ok((selection, &self.groups))
    }
}

use crate::exec::pipeline::{
    driver_step::{GrowthGate, GrowthWait},
    step::WaitFact,
};
use crate::runtime::tracked_state_allocator::{StateBlockGrowth, TrackedStateAllocator};

/// One call's exact prepared handle and the roots that feed it: the logical
/// arguments of an update phase, or the one state input of a merge phase.
#[derive(Clone)]
struct CallPlan {
    callbacks: Vec<ProgramRootRef>,
    handle: PreparedAggregateHandle,
    /// The handle's own contract allocation; a frame input borrows it while
    /// the call's state column is mutably borrowed.
    contract: Arc<AggregateCallContract>,
    merge: bool,
    /// Offset of this call's roots in the operator's root list.
    first_root: usize,
    roots: usize,
    filter_column: Option<usize>,
}

/// The source layout owns names/IDs and complete final values. Local partial
/// storage is explicitly authored by the same installed contracts, never by a
/// physical carrier or a format field marker.
#[derive(Clone, Copy)]
enum AggregateSchemaRole {
    Output,
    Intermediate,
}

fn prepare_aggregate_schema(
    factory: &dyn InputConstructionFactory,
    layout: &novarocks_local_program::StaticLayout,
    groups: usize,
    calls: &[CallPlan],
    role: AggregateSchemaRole,
) -> ExecutionResult<ChunkSchemaRef> {
    if matches!(role, AggregateSchemaRole::Output) {
        return factory
            .create_compiled_chunk_schema(layout)
            .map_err(Into::into);
    }
    let owner = factory.begin_compiled_layout_construction(layout)?;
    ChunkSchema::from_compiled_layout_with_bindings_owned_observed::<ConstructionFailure>(
        layout,
        owner.storage_lifetime(),
        |index| {
            if index < groups {
                layout.value_binding_at(index)
            } else {
                calls
                    .get(index - groups)
                    .map(|call| call.contract.intermediate_type().typed_binding())
            }
        },
        |layout| owner.request(layout),
        |units| {
            owner.observe(
                0,
                &[],
                crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork { units },
            )
        },
    )
    .map_err(Into::into)
}

pub struct AggregationOperatorFactory {
    name: String,
    node: ProgramNodeId,
    owns_ordered_endpoint: bool,
    program: Arc<LocalProgram>,
    sites: Vec<ProgramRootRef>,
    groups: usize,
    calls: Vec<CallPlan>,
    key_types: Vec<FunctionValueType>,
    output_layout: novarocks_local_program::StaticLayout,
    output_role: AggregateSchemaRole,
    grouping: CompiledAggregateGrouping,
    /// The groups to start even without input rows, by key.
    empty_groups: Arc<[Box<[Option<i64>]>]>,
    direct_intermediate: bool,
    topn: Option<CompiledAggregateTopNFactory>,
    error: Arc<RuntimeErrorState>,
}

impl AggregationOperatorFactory {
    pub(crate) fn try_new(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        Self::try_new_parts(program, node, error, false)
    }

    #[cfg(test)]
    pub(crate) fn try_new_ordered(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
        session: RuntimeFilterSessionRef,
        actual_dop: i32,
        host: &OrderedTopNAllocationHost,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Self> {
        let mut factory = Self::prepare_ordered(program, node, error)?;
        factory.install_ordered(session, actual_dop, host, control)?;
        Ok(factory)
    }

    /// Prepare the original aggregate lifecycle without opening or retaining a
    /// producer. Local split/gather must settle before an endpoint is attached.
    pub(crate) fn prepare_ordered(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        Self::try_new_parts(program, node, error, true)
    }

    pub(crate) fn install_ordered(
        &mut self,
        session: RuntimeFilterSessionRef,
        actual_dop: i32,
        host: &OrderedTopNAllocationHost,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<()> {
        if !self.owns_ordered_endpoint {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "compiled aggregate does not own an ordered producer endpoint",
            ))
            .into());
        }
        if self.topn.is_some() {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "compiled Aggregate TopN producer is already installed",
            ))
            .into());
        }
        if self.grouping == CompiledAggregateGrouping::Partial
            && (self.calls.is_empty()
                || self
                    .calls
                    .iter()
                    .any(|call| call.merge || call.contract.distinct()))
        {
            return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "compiled ordered Aggregate TopN requires a non-distinct logical-input Partial aggregate",
            )).into());
        }
        // Preserve an already published task failure at this installation
        // boundary before the cooperative kernel sees only a stopped state.
        control.checkpoint_execution()?;
        self.topn = Some(CompiledAggregateTopNFactory::try_new(
            &self.program,
            self.node,
            session,
            actual_dop,
            host,
            control,
        )?);
        Ok(())
    }

    fn try_new_parts(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
        allow_ordered: bool,
    ) -> ExecutionResult<Self> {
        let at = node.index();
        let graph_node = program.graph().nodes().get(at).ok_or_else(|| {
            program_binding_failure(
                PlanBindingKind::MissingAssignment,
                format!("compiled Aggregate node {at} is absent"),
            )
        })?;
        let ProgramNodeKind::Aggregate {
            group_by,
            functions,
            topn_filters,
            streaming_preaggregation_mode,
            ..
        } = graph_node.kind()
        else {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled local node {at} is not an Aggregate"),
            ));
        };
        let owns_ordered_endpoint = !topn_filters.is_empty();
        if owns_ordered_endpoint && !allow_ordered {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!(
                    "compiled Aggregate at local node {at} with TopN runtime filters is not executable"
                ),
            ));
        }
        if streaming_preaggregation_mode.is_some() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!(
                    "compiled Aggregate at local node {at} with streaming pre-aggregation is not executable"
                ),
            ));
        }
        let fact = program.aggregates().get(&node).ok_or_else(|| {
            program_binding_failure(
                PlanBindingKind::MissingAssignment,
                format!("compiled Aggregate at local node {at} has no grouping fact"),
            )
        })?;
        let grouping = fact.grouping;
        let empty_groups = Arc::from(fact.empty_groups.clone());
        let mut sites = group_by.to_vec();
        let mut calls = Vec::with_capacity(functions.len());
        for (ordinal, function) in functions.iter().enumerate() {
            let call = novarocks_local_program::checked_program_ordinal(ordinal)
                .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
            let Some(ProgramStateTemplate::Aggregate { kernel, .. }) =
                program.state_template(ProgramCallSite::Aggregate { node, call })
            else {
                return Err(program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    format!(
                        "compiled Aggregate call {call} at local node {at} has no prepared aggregate"
                    ),
                ));
            };
            let handle = kernel.clone();
            let contract = Arc::clone(handle.contract());
            let merge = !contract.phase().consumes_logical_arguments();
            let roots = if merge {
                1
            } else {
                contract.logical_argument_types().len() + contract.order_keys().len()
            };
            if function.inputs.len() != roots {
                return Err(program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    format!(
                        "compiled Aggregate call {call} at local node {at} has {} roots for {roots} channels",
                        function.inputs.len()
                    ),
                ));
            }
            let filter_column = function
                .filter_root
                .map(|reference| {
                    if !merge
                        && let Some(unit) = program.unit(reference.unit)
                        && let Some(root) = unit.root(reference.root)
                        && root.scope == novarocks_expression_types::RootScope::Port(0)
                        && root.demand == novarocks_scalar_types::EvaluationDemand::TruthOnly
                        && let Some(input) = unit.input(root.use_id)
                    {
                        return Ok(input.ordinal as usize);
                    }
                    Err(program_binding_failure(
                        PlanBindingKind::InvalidAssignment,
                        "compiled aggregate FILTER lacks its direct update input",
                    ))
                })
                .transpose()?;
            let first_root = sites.len();
            sites.extend_from_slice(&function.inputs);
            calls.push(CallPlan {
                callbacks: function.callbacks.clone(),
                handle,
                contract,
                merge,
                first_root,
                roots,
                filter_column,
            });
        }
        let output_layout = graph_node.output_layout().clone();
        if !output_layout.is_typed() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                "compiled Aggregate has no complete output declaration",
            ));
        }
        let fields = graph_node.output_layout().schema().fields();
        if fields.len() != group_by.len() + calls.len() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!(
                    "compiled Aggregate at local node {at} output is not its keys followed by its calls"
                ),
            ));
        }
        let key_types = sites[..group_by.len()]
            .iter()
            .map(|&site| root_value_type(&program, site).map_err(ExecutionFailure::from_domain))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let groups = group_by.len();
        Ok(Self {
            name: format!("COMPILED_AGGREGATE (node={at})"),
            node,
            owns_ordered_endpoint,
            program,
            sites,
            groups,
            calls,
            key_types,
            output_layout,
            output_role: AggregateSchemaRole::Output,
            grouping,
            empty_groups,
            direct_intermediate: false,
            topn: None,
            error,
        })
    }

    pub(crate) fn requires_raw_group_input(&self) -> bool {
        self.calls
            .iter()
            .any(|call| call.contract.merge_state().is_none())
    }

    /// Every call must have prepared its original local stages before the
    /// pipeline can exchange intermediate states.
    pub(crate) fn requires_local_update_stages(&self) -> bool {
        self.completes_groups()
            && self.calls.iter().all(|call| {
                call.contract.phase() == novarocks_functions::AggregateKernelPhase::Single
                    && call.handle.local_stages().is_some()
            })
    }
    /// Consume the already prepared local lifecycle. The intermediate schema
    /// is authored by each exact call's existing full intermediate type.
    pub(crate) fn into_local_update_stages(self) -> ExecutionResult<(Self, Self)> {
        if self.topn.is_some() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                "compiled aggregate must split before installing its ordered producer",
            ));
        }
        if !self.requires_local_update_stages() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                "compiled aggregate local stages differ from its actual update node",
            ));
        }
        let mut partial_calls = Vec::with_capacity(self.calls.len());
        let mut final_calls = Vec::with_capacity(self.calls.len());
        for (ordinal, original) in self.calls.iter().enumerate() {
            let stages = original.handle.local_stages().ok_or_else(|| {
                program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    format_args!(
                        "compiled aggregate call {ordinal} has no prepared local lifecycle"
                    ),
                )
            })?;
            if !Arc::ptr_eq(stages.source(), &original.contract) {
                return Err(program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    "compiled aggregate local stages have a different original call",
                ));
            }
            let handle = stages.partial().clone();
            partial_calls.push(CallPlan {
                callbacks: original.callbacks.clone(),
                contract: Arc::clone(handle.contract()),
                handle,
                merge: false,
                first_root: original.first_root,
                roots: original.roots,
                filter_column: original.filter_column,
            });
            let handle = stages.final_stage().clone();
            final_calls.push(CallPlan {
                callbacks: original.callbacks.clone(),
                contract: Arc::clone(handle.contract()),
                handle,
                merge: true,
                first_root: self.groups + ordinal,
                roots: 1,
                filter_column: None,
            });
        }
        let partial = Self {
            name: format!("{} LOCAL_PARTIAL", self.name),
            node: self.node,
            owns_ordered_endpoint: false,
            program: Arc::clone(&self.program),
            sites: self.sites.clone(),
            groups: self.groups,
            calls: partial_calls,
            key_types: self.key_types.clone(),
            output_layout: self.output_layout.clone(),
            output_role: AggregateSchemaRole::Intermediate,
            grouping: CompiledAggregateGrouping::Partial,
            empty_groups: self.empty_groups,
            direct_intermediate: false,
            topn: None,
            error: Arc::clone(&self.error),
        };
        let final_stage = Self {
            name: format!("{} LOCAL_FINAL", self.name),
            node: self.node,
            owns_ordered_endpoint: self.owns_ordered_endpoint,
            program: self.program,
            sites: Vec::new(),
            groups: self.groups,
            calls: final_calls,
            key_types: self.key_types,
            output_layout: self.output_layout,
            output_role: AggregateSchemaRole::Output,
            grouping: CompiledAggregateGrouping::Complete,
            empty_groups: Arc::new([]),
            direct_intermediate: true,
            topn: None,
            error: self.error,
        };
        Ok((partial, final_stage))
    }
    /// The actual output key slots also prefix the prepared partial schema.
    pub(crate) fn local_group_partition_slots(&self) -> Vec<novarocks_local_program::SlotId> {
        self.output_layout.slots()[..self.groups].to_vec()
    }
    /// Whether this aggregate produces groups that no input row belongs to.
    pub(crate) fn starts_empty_groups(&self) -> bool {
        !self.empty_groups.is_empty()
    }
    /// Whether every group of this aggregate must be owned by one driver.
    pub(crate) fn completes_groups(&self) -> bool {
        self.grouping == CompiledAggregateGrouping::Complete
    }
}

impl OperatorFactory for AggregationOperatorFactory {
    fn memory_role(&self) -> &'static str {
        "HashAggregationOperator"
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        self.build(
            dop,
            driver_id,
            RuntimeKernelControl::new(Arc::clone(&self.error)),
        )
    }
}
impl AggregationOperatorFactory {
    #[cfg(test)]
    pub(crate) fn observed(&self, probe: Arc<LayoutProbe>) -> Box<dyn Operator> {
        let mut control = RuntimeKernelControl::new(self.error.clone());
        control.observe_allocations(probe);
        self.build(1, 0, control)
    }
    fn build(&self, dop: i32, driver_id: i32, control: RuntimeKernelControl) -> Box<dyn Operator> {
        let prepared = if self.owns_ordered_endpoint && self.topn.is_none() {
            Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "compiled aggregate ordered producer endpoint is not installed",
            ))
            .into())
        } else {
            self.topn
                .as_ref()
                .map(|factory| factory.create_for_driver(&self.program, dop, driver_id))
                .transpose()
        };
        let (topn, failed) = match prepared {
            Ok(topn) => (topn, None),
            Err(error) => (None, Some(error)),
        };
        Box::new(Transform::hydrating(AggregationOperator {
            name: self.name.clone(),
            program: Arc::clone(&self.program),
            sites: self.sites.clone(),
            group_roots: self.groups,
            calls: self.calls.clone(),
            key_types: self.key_types.clone(),
            output_layout: self.output_layout.clone(),
            output_role: self.output_role,
            output: None,
            empty_groups: Arc::clone(&self.empty_groups),
            direct_intermediate: self.direct_intermediate,
            direct_input: None,
            construction: None,
            control: control.at_expression_node(self.node),

            instances: None,
            key_table: None,
            states: None,
            state_host: None,
            pending: None,
            groups: 0,
            emission: None,
            failed,
            topn,
        }))
    }
}

struct AggregationOperator {
    name: String,
    program: Arc<LocalProgram>,
    sites: Vec<ProgramRootRef>,
    group_roots: usize,
    calls: Vec<CallPlan>,
    key_types: Vec<FunctionValueType>,
    output_layout: novarocks_local_program::StaticLayout,
    output_role: AggregateSchemaRole,
    output: Option<ChunkSchemaRef>,
    empty_groups: Arc<[Box<[Option<i64>]>]>,
    direct_intermediate: bool,
    direct_input: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    control: RuntimeKernelControl,

    instances: Option<Vec<CompiledExpressionInstance>>,
    /// Present exactly when the aggregate has group keys.
    key_table: Option<KeyIndex>,
    /// One column per call, created on first use.
    states: Option<Vec<AggregateStateColumn>>,
    state_host: Option<Arc<TrackedStateAllocator>>,
    pending: Option<PendingAggregate>,
    /// Assigned groups. Columns may lag this count only during state growth.
    groups: usize,
    /// First group whose result has not been requested yet.
    emission: Option<usize>,
    /// The first failure owns its original typed category and diagnostic.
    failed: Option<ExecutionFailure>,
    topn: Option<CompiledAggregateTopN>,
}

/// Evaluations and assigned group IDs stay with their original sources until
/// every call has consumed this input. No borrowed frame crosses a wait.
struct AggregateInput {
    values: Vec<ArrayRef>,
    bindings: Vec<FunctionValueType>,
    // None until the original directory reservation has been redeemed.
    mapping: Option<Vec<usize>>,
    rows: usize,
    // None for the empty groups, which no call reads.
    chunk: Option<Chunk>,
    owner: Box<dyn InputConstructionOwner>,
}

#[derive(Default)]
struct StateGrowthCursor {
    column: usize,
    block: Option<StateBlockGrowth>,
    wait: Option<GrowthWait>,
}

#[derive(Default)]
struct PendingAggregate {
    /// Without a chunk, this resumes the one finish operation, including the
    /// empty global group.
    input: Option<AggregateInput>,
    // Owns the unpublished keys, match positions and original reservation.
    directory: Option<PendingIntern>,
    growth: StateGrowthCursor,
}

impl AggregationOperator {
    fn prepared_output(&self) -> ExecutionResult<&ChunkSchemaRef> {
        self.output
            .as_ref()
            .ok_or_else(|| ConstructionFailure::MissingOwner.into())
    }

    /// Dropping the actual owners destroys initialized states before their
    /// allocator returns backing; a status change alone cannot release them.
    fn release_owned(&mut self) {
        self.pending = None;
        self.states = None;
        self.state_host = None;
        self.key_table = None;
        self.instances = None;
        self.topn = None;
        self.emission = None;
        self.groups = 0;
    }

    fn failure_result<T>(&mut self, result: ExecutionResult<T>) -> ExecutionResult<T> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                if self.failed.is_none() {
                    self.failed = Some(error);
                    if let Some(topn) = &mut self.topn {
                        let _ = topn.fail(RuntimeFilterProducerFailure::ExecutionFailed);
                    }
                    // A failed update may have changed a prefix of the calls,
                    // and a failed emission may have built a prefix of output.
                    // Neither prefix can be resumed or exposed after failure.
                    self.release_owned();
                }
                Err(self
                    .failed
                    .as_ref()
                    .expect("first failure was retained")
                    .clone())
            }
        }
    }

    fn state_allocator(&self) -> ExecutionResult<Arc<TrackedStateAllocator>> {
        if let Some(binding) = self.control.query_memory() {
            let memory = binding.operator_memory_context().ok_or_else(|| {
                KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "compiled aggregate requires an operator memory binding",
                ))
            })?;
            return Ok(Arc::new(TrackedStateAllocator::for_aggregate(memory)?));
        }
        #[cfg(any(test, novarocks_dev_controls))]
        {
            Ok(self.control.state_host())
        }
        #[cfg(not(any(test, novarocks_dev_controls)))]
        {
            Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                "compiled aggregate requires a Task memory binding",
            ))
            .into())
        }
    }

    /// Create the key table and the state columns on first use.
    fn ensure_state(&mut self) -> ExecutionResult<()> {
        if self.states.is_some() {
            return Ok(());
        }
        let host = self.state_allocator()?;
        if self.group_roots > 0 {
            let schema = Arc::clone(self.prepared_output()?);
            let owner = self.control.construction_owner(schema.as_ref())?;
            let checkpoint = || self.control.checkpoint_execution();
            let spec = KeySpec::for_grouping(&self.key_types, owner.as_ref(), &checkpoint)?;
            self.key_table = Some(KeyIndex::new_aggregate(
                spec,
                IndexPurpose::KeyIds,
                Arc::clone(&host),
                owner.as_ref(),
            )?);
        }
        let allocator: Arc<dyn AggregateStateAllocator> = host.clone();
        let mut states = Vec::with_capacity(self.calls.len());
        for call in &self.calls {
            let stride = call.handle.state_layout().pad_to_align().size().max(1);
            // A group-less aggregate owns exactly one state per call.
            let per_block = if self.group_roots == 0 {
                1
            } else {
                (STATE_BLOCK_BYTES / stride).clamp(1, MAX_STATES_PER_BLOCK)
            };
            states.push(AggregateStateColumn::try_new(
                call.handle.clone(),
                Arc::clone(&allocator),
                NonZeroUsize::new(per_block).expect("clamped to at least one state"),
            )?);
        }
        self.states = Some(states);
        self.state_host = Some(host);
        Ok(())
    }

    /// Column lengths are the initialized prefixes. Only a block boundary
    /// can yield, before allocating or initializing its first state.
    fn grow_states(
        &mut self,
        ctx: &mut DriverStep<'_>,
        cursor: &mut StateGrowthCursor,
    ) -> ExecutionResult<Option<WaitFact>> {
        let states = self.states.as_mut().expect("states were created");
        let host = self.state_host.as_ref().expect("installed state allocator");
        while let Some(column) = states.get_mut(cursor.column) {
            while column.len() < self.groups {
                if cursor.block.is_none()
                    && let Some(layout) = column.next_block_layout()
                {
                    #[cfg(novarocks_dev_controls)]
                    if layout.size() != 0
                        && let Some(wait) = ctx.hold_memory_position(
                            crate::runtime::memory_test_control::Position::BeforeBlock(
                                layout.size(),
                            ),
                        )?
                    {
                        return Ok(Some(wait));
                    }
                    cursor.block = host.prepare_state_block(layout)?;
                }
                if let Some(block) = &cursor.block {
                    if let Some(wait) = ctx.wait_for_growth(&mut cursor.wait, &block.balance)? {
                        return Ok(Some(wait));
                    }
                    cursor
                        .block
                        .take()
                        .expect("posted block")
                        .initialize(column, &self.control)?;
                } else {
                    column.push(&self.control)?;
                }
            }
            cursor.column += 1;
        }
        Ok(None)
    }

    /// Capture the original roots once. At this point no new group or
    /// TopN observation has been published.
    fn prepare_groups(
        &mut self,
        keys: &[ArrayRef],
        bindings: &[FunctionValueType],
        rows: usize,
        owner: &dyn InputConstructionOwner,
        gate: &GrowthGate<'_>,
    ) -> ExecutionResult<PendingIntern> {
        let control = &self.control;
        let checkpoint = || control.checkpoint_execution();
        let table = self
            .key_table
            .as_mut()
            .expect("grouped aggregate has an index");
        if keys.len() != self.group_roots || bindings.len() != self.group_roots {
            return Err(group_contract(
                "compiled aggregate group columns differ from their complete bindings",
            ));
        }
        let input = KeyInput::whole_for_spec(
            table.spec(),
            keys,
            bindings,
            rows,
            &mut ValueConversionContext::default(),
            owner,
            &checkpoint,
        )?;
        let prepared = PreparedKeyBatch::from_captured(
            table.spec(),
            &input,
            table.backing_allocator().clone(),
            &checkpoint,
        )?;
        let hashes = hash_batch(
            &prepared,
            table.policy(),
            &mut HashScratch::default(),
            owner,
            &checkpoint,
        )?;
        table.prepare_intern(&prepared, &hashes, 0..rows, gate, owner, control)
    }

    /// Publish exactly once and keep the resulting mapping while any state
    /// block is parked. The same owner survives through the last update.
    fn assign_groups(
        &mut self,
        directory: Option<PendingIntern>,
        rows: usize,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<Vec<usize>> {
        let control = &self.control;
        let checkpoint = || control.checkpoint_execution();
        let mut mapping = aggregate_vector(owner, rows)?;
        if self.group_roots == 0 {
            self.groups = 1;
            for _ in 0..rows {
                checkpoint()?;
                mapping.push(0);
            }
            return Ok(mapping);
        }
        let table = self
            .key_table
            .as_mut()
            .expect("grouped aggregate has an index");
        let interned = table
            .publish_intern(directory.expect("prepared directory"), control)?
            .expect("grouped aggregate uses KeyIds");
        for &found in interned.matches() {
            checkpoint()?;
            match found {
                KeyMatch::Found(id) => mapping.push(id.index()),
                _ => {
                    return Err(group_contract(
                        "GROUP BY equality input did not receive a group",
                    ));
                }
            }
        }
        if mapping.len() != rows {
            return Err(group_contract(
                "compiled aggregate group id count differs from its rows",
            ));
        }
        if let Some(topn) = &mut self.topn {
            let mut new_ids = aggregate_vector(owner, interned.new_keys().len())?;
            for new in interned.new_keys() {
                checkpoint()?;
                new_ids.push(new.id);
            }
            let read = table.read_keys(&new_ids, owner, control)?;
            topn.observe_new_groups(&self.program, &read, &new_ids)?;
        }
        // The table assigns dense IDs in creation order and owns their count.
        self.groups = table.len();
        Ok(mapping)
    }

    fn prepare_input(&mut self, chunk: Chunk) -> ExecutionResult<AggregateInput> {
        let values = if self.direct_intermediate {
            let expected = self
                .direct_input
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            if chunk.chunk_schema() != expected.as_ref() {
                return Err(group_contract(
                    "compiled local aggregate state chunk differs from its actual intermediate schema",
                ));
            }
            self.ensure_state()?;
            chunk.record_batch().columns().to_vec()
        } else {
            instances(
                &mut self.instances,
                &self.program,
                &self.sites,
                &self.control,
            )?;
            self.ensure_state()?;
            // Keys first, then each call's original roots in call order.
            let instances = self.instances.as_mut().expect("instances were created");
            let batch = record_evaluation_batch(chunk.record_batch());
            let mut values = Vec::with_capacity(self.sites.len());
            for (instance, site) in instances.iter_mut().zip(&self.sites) {
                values.push(evaluate_rows(
                    instance,
                    *site,
                    &batch,
                    Selection::all(chunk.len()),
                    &self.control,
                )?);
            }
            values
        };
        let schema = Arc::clone(self.prepared_output()?);
        let owner = self.control.construction_owner(schema.as_ref())?;
        // Static root facts come from the same checked-expression author as
        // evaluation; local merge uses its actual prepared input declarations.
        let mut bindings = aggregate_vector(owner.as_ref(), values.len())?;
        if self.direct_intermediate {
            for slot in chunk.chunk_schema().slots() {
                self.control.checkpoint_execution()?;
                bindings.push(
                    FunctionValueType::try_from_typed_binding(
                        slot.typed_binding()
                            .clone_observed(|| self.control.checkpoint_execution())?,
                    )
                    .map_err(KernelFailure::from)?,
                );
            }
        } else {
            for &site in &self.sites {
                self.control.checkpoint_execution()?;
                bindings.push(
                    root_value_type(&self.program, site).map_err(ExecutionFailure::from_domain)?,
                );
            }
        }
        Ok(AggregateInput {
            values,
            bindings,
            mapping: None,
            rows: chunk.len(),
            chunk: Some(chunk),
            owner,
        })
    }

    /// The keys of the empty groups. Groups that have rows already keep them.
    fn empty_group_input(&self) -> ExecutionResult<Option<AggregateInput>> {
        if self.empty_groups.is_empty() {
            return Ok(None);
        }
        let schema = Arc::clone(self.prepared_output()?);
        let owner = self.control.construction_owner(schema.as_ref())?;
        let rows = self.empty_groups.len();
        let mut values = Vec::with_capacity(self.group_roots);
        for (ordinal, key) in self.key_types.iter().enumerate() {
            self.control.checkpoint_execution()?;
            let constants = self.empty_groups.iter().map(|group| group[ordinal]);
            values.push(if constants.clone().all(|constant| constant.is_none()) {
                new_null_array(key.data_type(), rows)
            } else {
                Arc::new(constants.collect::<Int64Array>()) as ArrayRef
            });
        }
        Ok(Some(AggregateInput {
            values,
            bindings: self.key_types.clone(),
            mapping: None,
            rows,
            chunk: None,
            owner,
        }))
    }

    fn update_calls(&mut self, input: &AggregateInput, chunk: &Chunk) -> ExecutionResult<()> {
        let AggregateInput {
            values,
            bindings,
            mapping,
            rows,
            owner,
            ..
        } = input;
        let mapping = mapping.as_deref().expect("assigned groups");
        let mut scratch = AggregateFilterScratch::default();
        let states = self.states.as_mut().expect("states were created");
        for (call, column) in self.calls.iter().zip(states.iter_mut()) {
            let (selection, groups) = if let Some(ordinal) = call.filter_column {
                let filter = chunk
                    .columns()
                    .get(ordinal)
                    .and_then(|array| array.as_any().downcast_ref::<BooleanArray>())
                    .ok_or_else(|| group_contract("aggregate FILTER input is not BOOLEAN"))?;
                let (selection, groups) =
                    scratch.select(filter, mapping, owner.as_ref(), &self.control)?;
                if selection.is_empty() {
                    continue;
                }
                (selection, groups)
            } else {
                (Selection::all(*rows), mapping)
            };
            let arguments = values[call.first_root..call.first_root + call.roots]
                .iter()
                .map(EvaluatedArgument::Column)
                .collect::<Vec<_>>();
            let mut frame = if call.merge {
                let input = SelectedAggregateMergeInput::try_new(
                    call.contract.as_ref(),
                    selection,
                    arguments[0],
                    &self.control,
                )?;
                column.prepare_merge_batch_evaluation(groups, input, &self.control)?
            } else {
                // State construction retained this exact installed handle. Its
                // phase and input capability belong to the BE implementation.
                // Borrowing the shared handle avoids a self-borrow of `column`
                // while the update frame subsequently borrows it mutably.
                if !call.handle.same_installed_owner(column.handle()) {
                    return Err(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                        "aggregate state and input use different installed call owners",
                    ))
                    .into());
                }
                let contract = call.handle.contract().as_ref();
                let logical_count = contract.logical_argument_types().len();
                let input = SelectedAggregateUpdateInput::try_new_with_typed_source_lookup(
                    contract,
                    selection,
                    &arguments[..logical_count],
                    &arguments[logical_count..],
                    |ordinal| {
                        bindings.get(call.first_root + ordinal).ok_or_else(|| {
                            KernelFailure::InvalidProgram(KernelDiagnostic::new(
                                "aggregate input root binding is missing",
                            ))
                        })
                    },
                    |ordinal| call.handle.argument_encoding(ordinal),
                    &self.control,
                )?;
                column.prepare_update_batch_evaluation(groups, input, &self.control)?
            };
            super::aggregate_callbacks::with_callbacks(
                &self.program,
                &call.callbacks,
                &self.control,
                |control| {
                    frame.run(control)?;
                    Ok(())
                },
            )?;
        }
        Ok(())
    }

    fn output_rows(&self, start: usize, pages: WorkPages) -> ExecutionResult<usize> {
        let policy = pages.output_policy();
        let mut extent = OutputExtent::default();
        let key_width = match &self.key_table {
            Some(table) => table.fixed_key_width()?,
            None => Some(0),
        };
        let mut fixed = key_width.unwrap_or(0);
        let allocator = AggregateAllocator(
            self.state_host
                .as_ref()
                .expect("installed state allocator")
                .clone(),
        );
        let mut variable =
            crate::exec::hash_table::allocation::AggregateVec::new_in(allocator.clone());
        let slots = &self.prepared_output()?.slots()[self.group_roots..];
        let states = self.states.as_ref().expect("states were created");
        for (slot, state) in slots.iter().zip(states) {
            self.control.checkpoint_execution()?;
            if let Some(width) = fixed_width(slot.data_type())? {
                fixed += width as u128;
            } else {
                if variable.is_empty() {
                    allocator.reserve_operation("reserve variable aggregate columns", || {
                        variable.try_reserve_exact(states.len())
                    })?;
                }
                variable.push(state);
            }
        }
        if key_width.is_some() && variable.is_empty() {
            return Ok(extent.push_repeated(fixed, self.groups - start, policy));
        }
        for group in (start..self.groups).take(pages.rows()) {
            self.control.checkpoint_execution()?;
            let mut bytes = fixed;
            if key_width.is_none() {
                bytes += self
                    .key_table
                    .as_ref()
                    .expect("variable group keys")
                    .key_payload_bytes(group)?;
            }
            for column in &variable {
                bytes += column.group_state_bytes(group)?;
            }
            if !extent.try_push(bytes, policy) {
                break;
            }
        }
        Ok(extent.rows)
    }

    /// Export keys and evaluate every call for exactly this page, in creation order.
    fn build_output(&self, range: std::ops::Range<usize>) -> ExecutionResult<Chunk> {
        let output_schema = Arc::clone(self.prepared_output()?);
        let groups = range.len();
        let fields = output_schema.arrow_schema_ref();
        let owner = self.control.construction_owner(output_schema.as_ref())?;
        let columns_layout = Layout::array::<ArrayRef>(fields.fields().len()).map_err(|_| {
            crate::exec::pipeline::operator::ConstructionFailure::Resource(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
            )
        })?;
        if columns_layout.size() != 0 {
            owner.request(columns_layout)?;
        }
        let mut columns: Vec<ArrayRef> = Vec::new();
        columns
            .try_reserve_exact(fields.fields().len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        if let Some(table) = self.key_table.as_ref() {
            let mut targets = aggregate_vector(owner.as_ref(), self.group_roots)?;
            for slot in &output_schema.slots()[..self.group_roots] {
                self.control.checkpoint_execution()?;
                targets.push(
                    FunctionValueType::try_from_typed_binding(
                        slot.typed_binding()
                            .clone_observed(|| self.control.checkpoint_execution())?,
                    )
                    .map_err(KernelFailure::from)?,
                );
            }
            let keys = table
                .export_key_range(range.clone(), &targets, owner.as_ref(), &self.control)
                .map_err(|cause| self.control.project_required_failure(cause))?;
            for array in keys.arrays() {
                self.control.checkpoint_execution()?;
                columns.push(Arc::clone(array));
            }
        }
        // This temporary releases its actual allocation at the end of emit;
        // its capacity never becomes part of a late output schema's lifetime.
        let index_allocator = match &self.key_table {
            Some(table) => table.backing_allocator().clone(),
            None => AggregateAllocator(
                self.state_host
                    .as_ref()
                    .expect("installed state allocator")
                    .clone(),
            ),
        };
        let mut indices =
            crate::exec::hash_table::allocation::AggregateVec::new_in(index_allocator.clone());
        index_allocator.reserve_operation("reserve aggregate output indices", || {
            indices.try_reserve_exact(groups)
        })?;
        for (ordinal, group) in range.enumerate() {
            indices.push(group);
            if (ordinal + 1) % novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK as usize == 0 {
                owner.observe(
                    0,
                    &[],
                    crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                        units: novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK as usize,
                    },
                )?;
            }
        }
        owner.observe(
            0,
            &[],
            crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                units: groups % novarocks_scalar_types::MAX_UNOBSERVED_COMPILE_WORK as usize,
            },
        )?;
        let states = self.states.as_ref().expect("states were created");
        for column in states {
            columns.push(column.emit_evaluation(&indices, groups, &self.control)?);
        }
        let output = Chunk::try_new_typed_with_columns_owned_observed::<
            crate::exec::pipeline::operator::ConstructionFailure,
            _,
        >(
            Arc::clone(&output_schema),
            columns,
            groups,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )?;
        Ok(output)
    }

    fn emit_page(&mut self, start: usize, pages: WorkPages) -> ExecutionResult<StepResult> {
        let end = start + self.output_rows(start, pages)?;
        let output = self.build_output(start..end)?;
        let next = if end == self.groups {
            self.release_owned();
            NextStep::Finished
        } else {
            self.emission = Some(end);
            NextStep::Runnable
        };
        Ok(StepResult::new(Some(output), next, 0))
    }
}

impl Drop for AggregationOperator {
    fn drop(&mut self) {
        self.release_owned();
    }
}

impl OperatorLifecycle for AggregationOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.control.bind_construction_factory(Arc::clone(&factory));
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        if self.output.is_some() {
            return Ok(());
        }
        let result = (|| {
            let factory = self
                .construction
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let output = prepare_aggregate_schema(
                factory.as_ref(),
                &self.output_layout,
                self.group_roots,
                &self.calls,
                self.output_role,
            )?;
            let direct_input = if self.direct_intermediate {
                Some(prepare_aggregate_schema(
                    factory.as_ref(),
                    &self.output_layout,
                    self.group_roots,
                    &self.calls,
                    AggregateSchemaRole::Intermediate,
                )?)
            } else {
                None
            };
            // Publish only a complete preparation. A second-schema refusal
            // drops the first temporary before the failure latch is visible.
            self.output = Some(output);
            self.direct_input = direct_input;
            Ok(())
        })();
        self.failure_result(result)
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        let result = self
            .topn
            .as_mut()
            .map_or(Ok(()), CompiledAggregateTopN::bind);
        self.failure_result(result)
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        let result = self.topn.as_mut().map_or(Ok(()), |topn| {
            topn.fail(match reason {
                ExitReason::Canceled => RuntimeFilterProducerFailure::Cancelled,
                _ => RuntimeFilterProducerFailure::ExecutionFailed,
            })
        });
        self.release_owned();
        result
    }
}

impl AggregationOperator {
    /// Save only owned input and directory work. FILTER masks stay in
    /// the original chunk until the call observes its completed mapping.
    fn advance_groups(
        &mut self,
        ctx: &mut DriverStep<'_>,
        pending: &mut PendingAggregate,
    ) -> ExecutionResult<Option<WaitFact>> {
        if let Some(input) = &mut pending.input
            && input.mapping.is_none()
        {
            let rows = input.rows;
            if self.group_roots != 0 {
                let (_, wait) = ctx
                    .with_growth(None, |_, gate| {
                        if pending.directory.is_none() {
                            pending.directory = Some(self.prepare_groups(
                                &input.values[..self.group_roots],
                                &input.bindings[..self.group_roots],
                                rows,
                                input.owner.as_ref(),
                                gate,
                            )?);
                        }
                        pending
                            .directory
                            .as_mut()
                            .expect("prepared directory")
                            .waiting(gate)
                    })
                    .map_err(|cause| self.control.project_required_failure(cause))?;
                if let Some(wait) = wait {
                    return Ok(Some(wait));
                }
            }
            input.mapping = Some(
                self.assign_groups(pending.directory.take(), rows, input.owner.as_ref())
                    .map_err(|cause| self.control.project_required_failure(cause))?,
            );
        }
        Ok(None)
    }

    fn advance(
        &mut self,
        ctx: &mut DriverStep<'_>,
        mut pending: PendingAggregate,
    ) -> ExecutionResult<StepResult> {
        if let Some(wait) = self.advance_groups(ctx, &mut pending)? {
            self.pending = Some(pending);
            return Ok(StepResult::new(None, NextStep::Wait(wait), 0));
        }
        if let Some(wait) = self.grow_states(ctx, &mut pending.growth)? {
            self.pending = Some(pending);
            return Ok(StepResult::new(None, NextStep::Wait(wait), 0));
        }
        if let Some(input) = pending.input
            && let Some(chunk) = &input.chunk
        {
            self.update_calls(&input, chunk)?;
            let rows = input.rows;
            if let Some(topn) = &mut self.topn {
                topn.after_successful_input(rows)?;
            }
            return Ok(StepResult::new(None, NextStep::NeedInput, rows as u64));
        }
        if let Some(topn) = &mut self.topn {
            topn.finish()?;
        }
        self.topn = None;
        self.instances = None;
        if self.groups == 0 {
            self.release_owned();
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        self.emission = Some(0);
        Ok(StepResult::new(None, NextStep::Runnable, 0))
    }

    fn complete_step(
        &mut self,
        ctx: &mut DriverStep<'_>,
        result: ExecutionResult<StepResult>,
    ) -> ExecutionResult<StepResult> {
        let result = result.map_err(|cause| ctx.locate(cause));
        if let Err(error) = &result {
            ctx.report_failure(error.clone());
        }
        self.failure_result(result)
    }
}

impl InputEncodingPolicy for AggregationOperator {}
impl TransformKernel for AggregationOperator {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let chunk = input.into_chunk();
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let result = (|| {
            self.prepared_output()?;
            if self.pending.is_some() {
                return Err(group_contract(
                    "aggregate received another input during state growth",
                ));
            }
            if chunk.is_empty() {
                return Ok(StepResult::new(None, NextStep::NeedInput, 0));
            }
            let input = self.prepare_input(chunk)?;
            self.advance(
                ctx,
                PendingAggregate {
                    input: Some(input),
                    ..Default::default()
                },
            )
        })();
        self.complete_step(ctx, result)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        if let Some(pending) = self.pending.take() {
            use crate::runtime::task::PipelineOperation;
            let operation = if pending
                .input
                .as_ref()
                .is_some_and(|input| input.chunk.is_some())
            {
                PipelineOperation::Push
            } else {
                PipelineOperation::Finishing
            };
            return ctx.perform(operation, |ctx| {
                let result = self.advance(ctx, pending);
                self.complete_step(ctx, result)
            });
        }
        let Some(start) = self.emission else {
            return Ok(StepResult::new(None, NextStep::NeedInput, 0));
        };
        ctx.perform(crate::runtime::task::PipelineOperation::Finishing, |ctx| {
            let result = self.emit_page(start, ctx.pages());
            self.complete_step(ctx, result)
        })
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let result = (|| {
            if self.pending.is_some() {
                return Err(group_contract("aggregate finish overtook state growth"));
            }
            self.prepared_output()?;
            self.ensure_state()?;
            if self.group_roots == 0 && self.groups == 0 {
                self.groups = 1;
            }
            let input = self.empty_group_input()?;
            self.advance(
                ctx,
                PendingAggregate {
                    input,
                    ..Default::default()
                },
            )
        })();
        self.complete_step(ctx, result)
    }
}

#[cfg(test)]
use super::{aggregate_fixture, family_fixture};

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "compiled_aggregate_zero_calls_tests.rs"]
mod compiled_aggregate_zero_calls_tests;

#[cfg(test)]
#[path = "copy_root_scratch_host_tests.rs"]
mod copy_root_scratch_host_tests;

#[cfg(test)]
#[path = "copy_child_scratch_host_tests.rs"]
mod copy_child_scratch_host_tests;

#[cfg(test)]
#[path = "copy_joint_take_host_tests.rs"]
mod copy_joint_take_host_tests;

#[cfg(test)]
#[path = "copy_original_concat_baseline_tests.rs"]
mod original_concat_baseline_tests;

#[cfg(test)]
mod schema_prepare_tests {
    use super::aggregate_fixture::{
        CallSpec, add_aggregate, aggregate_catalog, bind, compile, finish, packages, values,
    };
    use super::family_fixture::{FixtureControl, int64};
    use super::*;
    use novarocks_functions::PureKernelAbi;
    use novarocks_physical_plan::{
        AggregateCallId, AggregateGrouping, AggregatePhase, FragmentId, FragmentSink,
        PlanVersionId, ResultField, ResultPort,
    };

    fn program(name: &str, argument: FunctionValueType) -> Arc<LocalProgram> {
        build_program(name, argument, false)
    }

    pub(super) fn count_star_program() -> Arc<LocalProgram> {
        build_program("count", int64(false), true)
    }

    fn build_program(name: &str, argument: FunctionValueType, star: bool) -> Arc<LocalProgram> {
        let fixture_sources =
            crate::exec::operators::family_fixture::constant_sources::Sources::new();
        let parameters = novarocks_scalar_types::SemanticParameters::try_new([]).unwrap();

        let catalogue = if name == "count" {
            aggregate_fixture::extrema_catalog()
        } else {
            aggregate_catalog(&[(name, PureKernelAbi::AggregateWindowV1)])
        };
        let mut bound = bind(
            &catalogue,
            name,
            if star {
                &[]
            } else {
                std::slice::from_ref(&argument)
            },
        );
        // These are the fixture call's original lexical options. The state
        // interpretation is published with the call and merely forwarded by
        // freezing/preparation; consumers never manufacture missing facts.
        bound.state_interpretation = Some(Arc::new(
            novarocks_scalar_types::AggregateStateInterpretation {
                distinct: false,
                order_keys: novarocks_scalar_types::AggregateStateOrderKeys::from_pure_boxed(
                    Box::new([]),
                ),
            },
        ));
        let fragment = FragmentId::new(1);
        let mut builder =
            crate::exec::operators::family_fixture::constant_sources::FragmentBuilder::new(
                fragment,
                &fixture_sources,
            );
        let source = builder.reserve_node_id().unwrap();
        let mut arguments = values(&mut builder, source, &[argument], &[]);
        if star {
            arguments.clear();
        }
        let (root, _) = add_aggregate(
            &mut builder,
            source,
            &[],
            &[CallSpec {
                bound: &bound,
                phase: AggregatePhase::Single,
                id: AggregateCallId::new(1),
                arguments,
                distinct: false,
            }],
            AggregateGrouping::Complete,
        );
        let fragment = finish(
            builder,
            root,
            FragmentSink::Result,
            2,
            &catalogue,
            &parameters,
        );
        let output = fragment.nodes()[&root].output.clone();
        let result = bound.result_type();
        let mut builder =
            crate::exec::operators::family_fixture::constant_sources::PlanBuilder::new(
                PlanVersionId::try_new([191; 16]).unwrap(),
                &fixture_sources,
            )
            .with_semantic_parameters(parameters.clone());
        builder.add_fragment(fragment).unwrap();
        builder
            .set_result_port(ResultPort {
                fragment: FragmentId::new(1),
                fields: vec![ResultField {
                    name: "result".into(),
                    alias: None,
                    value: output.columns[0],
                    domain: crate::test_result_domain::result_value_domain(&result),
                    ty: result,
                }]
                .into_boxed_slice(),
                output,
            })
            .unwrap();
        let plan = builder.finish_observed(&FixtureControl).unwrap();
        let package = packages(&plan).remove(&FragmentId::new(1)).unwrap();
        compile(package, &catalogue, 2, true)
    }

    fn factory(program: &Arc<LocalProgram>) -> AggregationOperatorFactory {
        AggregationOperatorFactory::try_new(
            program.clone(),
            program.graph().root(),
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap()
    }

    #[test]
    fn compiled_aggregate_prepare_missing_owner_precedes_empty_input_and_state() {
        let program = program("count", int64(false));
        let factory = factory(&program);
        let mut operator = factory.create(1, 0);
        let error = operator.prepare().unwrap_err();
        assert!(matches!(
            error.cause(),
            crate::runtime::task::ExecutionFailureCause::Construction(
                ConstructionFailure::MissingOwner,
            )
        ));
        assert_eq!(operator.prepare().unwrap_err(), error);
        let mut processor = crate::exec::pipeline::test_driver::TestDriver::new(
            operator.as_mut(),
            &RuntimeState::default(),
        );
        assert_eq!(
            processor
                .input_without_output(Chunk::default())
                .unwrap_err(),
            error
        );
        assert_eq!(processor.signal_eos().unwrap_err(), error);
        assert!(processor.drive().unwrap_err().same_occurrence(&error));
    }

    #[test]
    fn compiled_aggregate_prepare_preserves_first_real_memory_refusal() {
        let program = program("count", int64(false));
        let factory = factory(&program);
        let tracker = LayoutProbe::new("aggregate first schema refusal");
        let mut operator = factory.create(1, 0);
        operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            factory.error.clone(),
        ));
        let installed_bytes = tracker.current();
        assert!(installed_bytes > 0);
        tracker.reject_above(installed_bytes + 1);
        let first = operator.prepare().unwrap_err();
        assert!(matches!(
            first.cause(),
            crate::runtime::task::ExecutionFailureCause::Construction(ConstructionFailure::Memory(
                _
            ),)
        ));
        assert_eq!(tracker.current(), installed_bytes);
        assert_eq!(operator.prepare().unwrap_err(), first);
        let mut processor = crate::exec::pipeline::test_driver::TestDriver::new(
            operator.as_mut(),
            &RuntimeState::default(),
        );
        assert_eq!(processor.signal_eos().unwrap_err(), first);
        assert_eq!(
            processor
                .input_without_output(Chunk::default())
                .unwrap_err(),
            first
        );
        assert_eq!(tracker.current(), installed_bytes);
        drop(operator);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn compiled_aggregate_prepared_schema_last_slot_keeps_finite_creator_without_program() {
        let program = program("count", int64(false));
        let weak = Arc::downgrade(&program);
        let factory = factory(&program);
        let tracker = LayoutProbe::new("aggregate schema independent last slot");
        let mut operator = factory.create(1, 0);
        operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            factory.error.clone(),
        ));

        operator.prepare().unwrap();
        operator.finish_for_test(&RuntimeState::default()).unwrap();
        let output = crate::exec::pipeline::test_driver::TestDriver::new(
            operator.as_mut(),
            &RuntimeState::default(),
        )
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
        .unwrap();
        let schema = output.chunk_schema_ref();
        let slot = schema.slots()[0].clone();
        drop(operator);
        drop(factory);
        drop(program);
        assert!(weak.upgrade().is_none());
        drop(output);
        assert!(tracker.current() > 0);
        drop(schema);
        assert!(tracker.current() > 0);
        drop(slot);
        assert_eq!(tracker.current(), 0);
    }

    #[test]
    fn compiled_aggregate_local_prepared_intermediate_preserves_nested_json_and_phase_nulls() {
        let json = FunctionValueType::try_with_logical_type(
            DataType::LargeBinary,
            true,
            novarocks_scalar_types::ValueLogicalType::Json,
        )
        .unwrap();
        let program = program("array_agg", json);
        let (partial, final_stage) = factory(&program).into_local_update_stages().unwrap();
        let expected = partial.calls[0].contract.intermediate_type().clone();
        let tracker = LayoutProbe::new("aggregate complete intermediate declaration");
        let mut partial_operator = partial.create(2, 0);
        partial_operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            partial.error.clone(),
        ));

        partial_operator.prepare().unwrap();
        partial_operator
            .finish_for_test(&RuntimeState::default())
            .unwrap();
        let intermediate = crate::exec::pipeline::test_driver::TestDriver::new(
            partial_operator.as_mut(),
            &RuntimeState::default(),
        )
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
        .unwrap();
        let slot = partial.output_layout.slots()[partial.groups];
        let actual = intermediate
            .chunk_schema()
            .slot(slot)
            .unwrap()
            .typed_binding();
        assert_eq!(actual, expected.typed_binding());
        assert_eq!(actual.nullable(), expected.nullable());
        // The actual single-argument ABI is List<Json>; ordered channels would
        // produce a Struct of Lists through a different original declaration.
        let nested = actual.borrowed().child_at(0).unwrap();
        assert_eq!(
            nested.value_type().domain(),
            Some(novarocks_scalar_types::ValueLogicalType::Json)
        );
        let mut final_operator = final_stage.create(1, 0);
        final_operator.set_construction_factory(aggregate_fixture::runtime_construction_factory(
            tracker.clone(),
            final_stage.error.clone(),
        ));

        final_operator.prepare().unwrap();
        crate::exec::pipeline::test_driver::TestDriver::new(
            final_operator.as_mut(),
            &RuntimeState::default(),
        )
        .input_without_output(intermediate)
        .unwrap();
        final_operator
            .finish_for_test(&RuntimeState::default())
            .unwrap();
        let output = crate::exec::pipeline::test_driver::TestDriver::new(
            final_operator.as_mut(),
            &RuntimeState::default(),
        )
        .advance_to_boundary()
        .map(|step| step.output)
        .unwrap()
        .unwrap();
        assert_eq!(
            output.chunk_schema().slots()[0].typed_binding(),
            final_stage.calls[0].contract.final_type().typed_binding()
        );
        drop(output);
        drop(final_operator);
        drop(partial_operator);
        assert_eq!(tracker.current(), 0);
    }
}
