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
//! Top-level pipeline executor entrypoint.
//!
//! Responsibilities:
//! - Builds runtime pipeline context and executes one plan fragment to completion.
//! - Bridges fragment context, driver executor, and terminal sink orchestration.
//!
//! Key exported interfaces:
//! - Compiled program preparation and common driver lifecycle owners.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_local_program::KernelAbiVersion;

use std::sync::Arc;

use crate::exec::pipeline::binding::{ExchangeBindings, ScanBindings};
use crate::runtime::runtime_state::RuntimeState;
use tracing::info;

use super::builder::{
    CompiledOrderedFilterContext, PipelineGraph, build_compiled_pipeline_graph_typed,
};
use super::dependency::DependencyManager;
use super::global_driver_executor::{DriverBatch, DriverGroupCompletion, DriverGroupStoppedFact};
use super::operator_factory::OperatorFactory;
use super::pipeline::DriverFactory;
use super::task_context::TaskContext;
use crate::runtime::endpoint::RuntimeEndpoint;
use crate::runtime::task::io::TaskEventSink;

use crate::runtime::profile::Profiler;

#[cfg(test)]
fn test_driver_executor() -> &'static super::global_driver_executor::GlobalDriverExecutor {
    static EXECUTOR: std::sync::OnceLock<super::global_driver_executor::GlobalDriverExecutor> =
        std::sync::OnceLock::new();
    EXECUTOR.get_or_init(|| super::global_driver_executor::GlobalDriverExecutor::new(1))
}

/// Reserve the first contiguous backing of a private Task container. Only
/// the exact allocation can consume this growth. Other allocations continue
/// to use the enclosing Task attribution.
pub(super) fn reserve_task_array<T>(
    memory: Option<&crate::runtime::query_memory::QueryMemoryBinding>,
    count: usize,
    len: usize,
    capacity: usize,
    operation: &'static str,
    reserve: impl FnOnce(usize) -> Result<(), std::collections::TryReserveError>,
) -> ExecutionResult<()> {
    if capacity >= count {
        return Ok(());
    }
    let overflow = || {
        crate::exec::fragment::error::program_binding_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
            "Task driver storage exceeds the addressable array size",
        )
    };
    let layout = std::alloc::Layout::array::<T>(count).map_err(|_| overflow())?;
    let additional = count.checked_sub(len).ok_or_else(overflow)?;
    let result = if let Some(binding) = memory {
        let context = binding.memory_context();
        let mut growth = context.growth();
        let bytes = u64::try_from(layout.size()).map_err(|_| overflow())?;
        growth
            .set_bytes(bytes)
            .map_err(|cause| ExecutionFailure::growth_refusal(context, cause))?;
        growth.run(|| reserve(additional)).map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
        })?
    } else {
        reserve(additional)
    };
    result.map_err(|source| allocation_failure(operation, source))
}

pub(super) fn allocation_failure(
    operation: &'static str,
    source: std::collections::TryReserveError,
) -> ExecutionFailure {
    ExecutionFailure::from_domain(
        novarocks_functions::allocation_failure::AllocationRefusal::new(operation, source),
    )
}

/// A fully materialized pipeline that has not submitted any drivers to the global executor.
pub(crate) struct PreparedPipelineExecution {
    tasks: DriverBatch,
    completion: Arc<DriverGroupCompletion>,
    task_ctx: Arc<TaskContext>,
    runtime_state: Arc<RuntimeState>,
    task_profiler: Option<Profiler>,
}

impl PreparedPipelineExecution {
    #[cfg(test)]
    pub(crate) fn use_empty_group(&mut self) {
        (self.tasks, self.completion) =
            DriverBatch::from_drivers(Vec::new(), &self.task_ctx, std::time::Duration::ZERO)
                .unwrap();
    }

    #[cfg(test)]
    pub(crate) fn refuse_ready_reservation(&mut self) {
        self.tasks.test_reserve = Some(|_, queue, _| queue.try_reserve(usize::MAX));
    }

    #[cfg(test)]
    pub(crate) fn admit_local_completion_poller(
        &self,
        poller: crate::runtime::local_completion::LocalCompletionPoller,
    ) {
        self.completion.admit_local_completion_poller(poller);
    }

    pub(crate) fn admit_completion_work(
        &self,
        finisher: novarocks_execution_types::CompletionWork,
        wall_time: novarocks_execution_types::CompletionWork,
    ) {
        self.completion.admit_completion_work(finisher, wall_time);
    }

    pub(crate) fn failure_control(&self) -> Arc<crate::runtime::runtime_state::RuntimeErrorState> {
        self.runtime_state.error_state()
    }

    pub(crate) fn resources_finisher(
        &self,
    ) -> Arc<super::global_driver_executor::completion_custody::OnceCustody<DriverGroupStoppedFact>>
    {
        self.completion.resources_finisher()
    }

    pub(crate) fn bind_resources_finisher(
        &self,
        slot: &mut Option<
            super::global_driver_executor::completion_custody::Callback<DriverGroupStoppedFact>,
        >,
    ) -> ExecutionResult<()> {
        self.completion.bind_resources_finisher(slot)
    }

    #[cfg(test)]
    pub(crate) fn driver_count(&self) -> usize {
        self.tasks.len()
    }

    pub const fn submitted_driver_count(&self) -> usize {
        0
    }

    /// Release the original prepared group without putting any runner on
    /// the ready queue. Pending finish work still owns its real exit.
    pub(crate) fn finish_without_start(self) {
        self.tasks.defer_activation();
        if self.tasks.len() == 0 {
            self.completion.activate();
        } else {
            self.tasks.activate();
        }
        self.tasks.drain(false);
    }

    /// Submit this execution exactly once by consuming its dormant task collection.
    pub(crate) fn start(self) -> RunningPipelineExecution {
        self.start_with_initial_failure(None)
    }

    /// Submit this execution with a terminal failure already latched.
    pub(crate) fn start_failed(
        self,
        error: impl Into<ExecutionFailure>,
    ) -> RunningPipelineExecution {
        self.start_with_initial_failure(Some(error.into()))
    }

    fn start_with_initial_failure(
        self,
        initial_failure: Option<ExecutionFailure>,
    ) -> RunningPipelineExecution {
        let Self {
            tasks,
            completion,
            task_ctx,
            runtime_state,
            task_profiler,
        } = self;
        let initial_failure_submitted = initial_failure.is_some();
        let mut submitted_driver_count = 0;
        let control = runtime_state.error_state();
        tasks.defer_activation();
        // The original batch was installed during preparation. Every start
        // callback borrows it, so unwind cannot discard a raw driver Vec.
        tasks.metadata(0, &control, || {
            let mut task_wall_timer = task_profiler
                .as_ref()
                .map(|p| p.scoped_timer("TaskWallTime"));
            let mut wall_time: Option<
                super::global_driver_executor::completion_custody::Callback<DriverGroupStoppedFact>,
            > = Some(Box::new(move |_| {
                drop(task_wall_timer.take());
                true
            }));
            completion
                .bind_wall_time(&mut wall_time)
                .expect("one wall-time owner per prepared pipeline");
        });
        let mut start_work_exited = true;
        if let Some(error) = initial_failure {
            // Keep the actual source before the accepting call. A clone is
            // offered through the same control; no catch invents another cause.
            let proposal = tasks.install_initial_failure(error);
            let handed_off = tasks
                .metadata(1, &control, || task_ctx.set_final_status(proposal))
                .is_some();
            if handed_off {
                start_work_exited = tasks.dispose_initial_failure(&control);
            } else {
                // Unwind cannot distinguish a pre-handoff panic from a
                // post-handoff notification panic. Retain the original source
                // and start-work obligation rather than infer acceptance.
                start_work_exited = false;
            }
        }
        if start_work_exited {
            if tasks.len() == 0 {
                completion.activate();
            }
            let submitted = if let Some(runtime) = runtime_state.execution_runtime() {
                runtime
                    .driver_executor()
                    .submit_owned(&tasks, initial_failure_submitted)
            } else {
                #[cfg(test)]
                {
                    test_driver_executor().submit_owned(&tasks, initial_failure_submitted)
                }
                #[cfg(not(test))]
                {
                    // Missing runtime is an invariant of preparation, not a
                    // reason to drop original drivers or author a Task cause.
                    tasks.record_invariant(&control);
                    tasks.drain(false);
                    false
                }
            };
            if submitted {
                submitted_driver_count = tasks.len();
            }
        } else {
            // Cancellation runs on the original slots; it does not activate
            // ordinary connector work or turn a failed publication into success.
            tasks.drain(false);
        }

        RunningPipelineExecution {
            completion,
            task_ctx,
            submitted_driver_count,
        }
    }
}

/// A submitted fragment-local pipeline execution.
pub(crate) struct RunningPipelineExecution {
    completion: Arc<DriverGroupCompletion>,
    task_ctx: Arc<TaskContext>,
    submitted_driver_count: usize,
}

impl RunningPipelineExecution {
    pub const fn submitted_driver_count(&self) -> usize {
        self.submitted_driver_count
    }

    /// Locally cancel this fragment and wake any blocked drivers so join can drain them.
    pub(crate) fn cancel(&self, err: impl Into<ExecutionFailure>) {
        let err = err.into();
        self.task_ctx.set_final_status(err);
    }

    #[cfg(test)]
    pub(crate) fn fail(&self, err: impl Into<ExecutionFailure>) {
        self.cancel(err)
    }

    /// Returns the local execution conclusion as soon as it is known.
    ///
    /// An error can be visible while submitted drivers are still draining.
    pub(crate) fn conclusion(&self) -> Option<ExecutionResult<()>> {
        self.completion.conclusion()
    }

    /// Returns actual-stop proof only after every submitted driver has exited.
    #[cfg(test)]
    pub(crate) fn stopped_fact(&self) -> Option<DriverGroupStoppedFact> {
        self.completion.stopped_fact()
    }

    /// Drain submitted drivers and return their local terminal result.
    pub(crate) fn join(&self) -> ExecutionResult<()> {
        let result = self.completion.wait();
        if let Err(err) = &result {
            self.task_ctx.set_final_status(err.clone());
        }
        result
    }
}

/// Prepare drivers from one compiled LocalProgram (local-compiler output).
/// Its expressions run only through compiled roots. The program profile is
/// authoritative for graph DOP and root sink placement.
///
/// `sink` is the root sink materialized for the program's static sink, and
/// `exchange_bindings` binds exactly its compiled exchange sources, keyed by
/// receiver node. Every binding belongs to `exchange_finst_id`, the fragment
/// instance this program runs as. The program reads no scan: a compiled scan
/// runs only with its Task's bound operations, through
/// [`prepare_compiled_program_pipeline_execution_with_profiler`].
#[cfg(test)]
pub(crate) fn prepare_compiled_program_pipeline_execution(
    program: Arc<novarocks_local_program::LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    exchange_bindings: ExchangeBindings,
    exchange_finst_id: Option<(i64, i64)>,
    pipeline_dop: i32,
    runtime_state: Arc<RuntimeState>,
    event_sink: Arc<dyn TaskEventSink>,
) -> ExecutionResult<PreparedPipelineExecution> {
    prepare_compiled_program_pipeline_execution_with_profiler(
        program,
        sink,
        exchange_bindings,
        ScanBindings::default(),
        crate::runtime::task::CompiledWriterBindings::default(),
        exchange_finst_id,
        None,
        pipeline_dop,
        runtime_state,
        event_sink,
    )
}

/// As [`prepare_compiled_program_pipeline_execution`], reporting into the
/// Task's profiler. `scan_bindings` binds exactly the program's compiled
/// scans, keyed by physical scan node; the prepared execution retains their
/// terminal hooks so an abort reaches parked readers. `writer_bindings` binds
/// exactly the program's compiled TableWriter and TableFinish nodes. The
/// program's runtime-filter sites bind to `runtime_state`'s runtime-filter
/// session, which every such site requires.
#[cfg(test)]
pub(crate) fn prepare_compiled_program_pipeline_execution_with_profiler(
    program: Arc<novarocks_local_program::LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    writer_bindings: crate::runtime::task::CompiledWriterBindings,
    exchange_finst_id: Option<(i64, i64)>,
    profiler: Option<Profiler>,
    pipeline_dop: i32,
    runtime_state: Arc<RuntimeState>,
    event_sink: Arc<dyn TaskEventSink>,
) -> ExecutionResult<PreparedPipelineExecution> {
    prepare_compiled_program_pipeline_execution_with_profiler_and_schema_preparation(
        program,
        sink,
        exchange_bindings,
        scan_bindings,
        writer_bindings,
        exchange_finst_id,
        profiler,
        pipeline_dop,
        runtime_state,
        event_sink,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Program, task capabilities, and schema preparation remain independently owned inputs."
)]
#[cfg(test)]
pub(crate) fn prepare_compiled_program_pipeline_execution_with_profiler_and_schema_preparation(
    program: Arc<novarocks_local_program::LocalProgram>,
    sink: Box<dyn OperatorFactory>,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    writer_bindings: crate::runtime::task::CompiledWriterBindings,
    exchange_finst_id: Option<(i64, i64)>,
    profiler: Option<Profiler>,
    pipeline_dop: i32,
    runtime_state: Arc<RuntimeState>,
    event_sink: Arc<dyn TaskEventSink>,
    schema_preparation: Option<
        &mut dyn crate::runtime::preparation_metadata::CompiledSchemaPreparationScope,
    >,
) -> ExecutionResult<PreparedPipelineExecution> {
    prepare_compiled_program_with_sink_materializer(
        program,
        |_, authors| {
            authors.seal().map_err(compiled_pipeline_launch_error)?;
            Ok(crate::runtime::task::sink::MaterializedCompiledSink::single(sink))
        },
        exchange_bindings,
        scan_bindings,
        writer_bindings,
        exchange_finst_id,
        profiler,
        pipeline_dop,
        novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY,
        runtime_state,
        event_sink,
        schema_preparation,
    )
    .map_err(|error| error.cause().clone())
}

#[expect(
    clippy::too_many_arguments,
    reason = "Program, Task capabilities, and schema preparation remain independently owned inputs."
)]
// Design: ADR-0206 (docs/adr/ADR-0206-frozen-write-placement-and-task-completion-assembly.md)
pub(crate) fn prepare_compiled_program_with_sink_materializer(
    program: Arc<novarocks_local_program::LocalProgram>,
    materialize: impl FnOnce(
        std::num::NonZeroUsize,
        crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation,
    ) -> Result<
        crate::runtime::task::sink::MaterializedCompiledSink,
        crate::runtime::task::error::LocalTaskLaunchError,
    >,
    exchange_bindings: ExchangeBindings,
    scan_bindings: ScanBindings,
    writer_bindings: crate::runtime::task::CompiledWriterBindings,
    exchange_finst_id: Option<(i64, i64)>,
    profiler: Option<Profiler>,
    pipeline_dop: i32,
    output_policy: novarocks_connector_api::connector::ScanOutputPolicy,
    runtime_state: Arc<RuntimeState>,
    event_sink: Arc<dyn TaskEventSink>,
    schema_preparation: Option<
        &mut dyn crate::runtime::preparation_metadata::CompiledSchemaPreparationScope,
    >,
) -> Result<PreparedPipelineExecution, crate::runtime::task::error::LocalTaskLaunchError> {
    let (mut graph, authors) = (|| -> ExecutionResult<(PipelineGraph, crate::exec::operators::logical_change_summary::SummaryAuthorAssemblyObligation)> {
    for node_id in exchange_bindings.node_ids() {
        let binding = exchange_bindings.get(node_id).ok_or_else(|| {
            crate::runtime::task::ExecutionFailure::from(
                crate::exec::fragment::error::FragmentBindingError::new(
                    crate::exec::fragment::error::FragmentBindingTarget::ExchangeNode(node_id),
                    crate::exec::fragment::error::FragmentBindingErrorKind::MissingAssignment,
                    format!("exchange binding for node {node_id} disappeared"),
                ),
            )
        })?;
        if runtime_state.error_state().task_identity() != Some(binding.key.task) {
            return Err(crate::exec::fragment::error::program_binding_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                format!(
                    "compiled exchange binding for node {node_id} names another Task {}",
                    binding.key.task,
                ),
            ));
        }
    }
    let profile = program.graph().profile();
    if profile.kernel_abi() != KernelAbiVersion::CURRENT {
        return Err(crate::exec::fragment::error::program_binding_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::ContractVersionMismatch,
            format!(
                "compiled program kernel ABI mismatch: frozen {:?}, runtime {:?}",
                profile.kernel_abi(),
                KernelAbiVersion::CURRENT,
            ),
        ));
    }
    if usize::try_from(pipeline_dop).ok() != Some(profile.pipeline_dop().get()) {
        return Err(crate::exec::fragment::error::program_binding_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
            format!(
                "compiled program profile mismatch: requested dop={pipeline_dop}, frozen dop={}",
                profile.pipeline_dop(),
            ),
        ));
    }
    let root_sink_dop = profile
        .root_sink_dop()
        .map(|dop| i32::try_from(dop.get()))
        .transpose()
        .map_err(|_| {
            crate::exec::fragment::error::program_binding_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "compiled root sink width exceeds i32",
            )
        })?;
    let execution_runtime = runtime_state
        .execution_runtime()
        .ok_or(crate::runtime::runtime_state::RuntimeBindingFailure::MissingExecutionRuntime)?;
    let ordered = CompiledOrderedFilterContext::for_program(&program, &runtime_state)?;
    let graph = build_compiled_pipeline_graph_typed(
        &program,
        exchange_bindings,
        scan_bindings,
        writer_bindings,
        runtime_state.runtime_filter_session().cloned(),
        DependencyManager::new(),
        pipeline_dop,
        root_sink_dop,
        execution_runtime.function_set().clone(),
        runtime_state.error_state(),
        ordered.as_ref(),

        execution_runtime.config().local_exchange_buffer_bytes,
        super::driver_step::WorkPages::new(output_policy),
    )?;
        Ok(graph)
    })().map_err(compiled_pipeline_launch_error)?;
    let mut roots = graph
        .pipelines
        .iter()
        .filter(|pipeline| pipeline.id == graph.root_id);
    let root = roots.next().ok_or_else(|| {
        compiled_pipeline_launch_error(crate::exec::fragment::error::program_binding_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::MissingAssignment,
            "compiled computing graph has no root pipeline",
        ))
    })?;
    let width = usize::try_from(root.dop)
        .ok()
        .and_then(std::num::NonZeroUsize::new);
    if roots.next().is_some() || !root.needs_sink || width.is_none() {
        return Err(compiled_pipeline_launch_error(
            crate::exec::fragment::error::program_binding_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "compiled computing graph has invalid root geometry",
            ),
        ));
    }
    let sink = materialize(
        width.expect("positive original root width was checked"),
        authors,
    )?;
    graph
        .append_output_pipelines(sink.independent)
        .map_err(compiled_pipeline_launch_error)?;
    prepare_pipeline_execution_from_graph(
        graph,
        sink.root,
        exchange_finst_id,
        profiler,
        pipeline_dop,
        runtime_state,
        None,
        None,
        event_sink,
        true,
        schema_preparation,
    )
    .map_err(compiled_pipeline_launch_error)
}

fn compiled_pipeline_launch_error(
    cause: ExecutionFailure,
) -> crate::runtime::task::error::LocalTaskLaunchError {
    use crate::runtime::task::error::{
        LocalTaskLaunchError, LocalTaskLaunchErrorKind, LocalTaskLaunchStage,
    };
    LocalTaskLaunchError::from_failure(
        LocalTaskLaunchStage::BuildPipelines,
        LocalTaskLaunchErrorKind::PipelineBuild,
        cause,
    )
}

#[derive(Default)]
struct TaskInventory {
    drivers: usize,
    operators: usize,
}

impl TaskInventory {
    fn include(&mut self, width: usize, factories: usize) -> ExecutionResult<()> {
        let overflow = || {
            crate::exec::fragment::error::program_binding_failure(
                crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                "Task driver or operator inventory exceeds address space",
            )
        };
        self.drivers = self.drivers.checked_add(width).ok_or_else(overflow)?;
        let operators = width.checked_mul(factories).ok_or_else(overflow)?;
        self.operators = self.operators.checked_add(operators).ok_or_else(overflow)?;
        Ok(())
    }
}

fn bind_root_and_count(
    graph: &mut PipelineGraph,
    sink: Box<dyn OperatorFactory>,
) -> ExecutionResult<TaskInventory> {
    use crate::exec::fragment::error::{FragmentBindingErrorKind, program_binding_failure};
    let mut sink = Some(sink);
    let mut inventory = TaskInventory::default();
    for pipeline in &mut graph.pipelines {
        if pipeline.id == graph.root_id {
            if !pipeline.needs_sink {
                return Err(program_binding_failure(
                    FragmentBindingErrorKind::MissingAssignment,
                    "root pipeline missing sink requirement",
                ));
            }
            let root_sink = sink.take().ok_or_else(|| {
                program_binding_failure(
                    FragmentBindingErrorKind::InvalidAssignment,
                    "root pipeline sink already attached",
                )
            })?;
            pipeline
                .factories
                .try_reserve(1)
                .map_err(|source| allocation_failure("attach root sink", source))?;
            pipeline.factories.push(root_sink);
        } else if pipeline.needs_sink {
            return Err(program_binding_failure(
                FragmentBindingErrorKind::MissingAssignment,
                "non-root pipeline requires sink",
            ));
        }
        inventory.include(
            super::builder::positive_dop(pipeline.dop)?,
            pipeline.factories.len(),
        )?;
    }
    if sink.is_some() {
        return Err(program_binding_failure(
            FragmentBindingErrorKind::MissingAssignment,
            "root pipeline sink not attached",
        ));
    }
    Ok(inventory)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The graph and its Task runtime context are independent inputs"
)]
fn prepare_pipeline_execution_from_graph(
    mut graph: PipelineGraph,
    sink: Box<dyn OperatorFactory>,
    exchange_finst_id: Option<(i64, i64)>,
    profiler: Option<Profiler>,
    pipeline_dop: i32,
    runtime_state: Arc<RuntimeState>,
    query_id: Option<novarocks_execution_types::QueryId>,
    fe_addr: Option<RuntimeEndpoint>,
    event_sink: Arc<dyn TaskEventSink>,
    report_neutral: bool,
    mut schema_preparation: Option<
        &mut dyn crate::runtime::preparation_metadata::CompiledSchemaPreparationScope,
    >,
) -> ExecutionResult<PreparedPipelineExecution> {
    let ctx = Arc::new(if report_neutral {
        TaskContext::new_report_neutral(
            profiler.clone(),
            Arc::clone(&runtime_state),
            exchange_finst_id,
            event_sink,
        )
    } else {
        TaskContext::new(
            profiler.clone(),
            Arc::clone(&runtime_state),
            exchange_finst_id,
            query_id,
            fe_addr,
        )
    });
    ctx.check_preparation()?;
    let inventory = bind_root_and_count(&mut graph, sink)?;
    let mut ids = ctx.claim_driver_ids(inventory.drivers)?;
    let scheduler = ctx.event_scheduler();
    let memory = runtime_state.query_memory();
    if let Some(binding) = memory {
        binding.run_attributed(|| scheduler.reserve_driver_slots(inventory.drivers, memory))??;
        binding.check_publication()?;
    } else {
        scheduler.reserve_driver_slots(inventory.drivers, None)?;
    }
    ctx.check_preparation()?;

    let mut all_drivers = Vec::new();
    all_drivers
        .try_reserve_exact(inventory.drivers)
        .map_err(|source| allocation_failure("reserve prepared Task drivers", source))?;
    for pipeline in graph.pipelines {
        ctx.check_preparation()?;
        let factory = DriverFactory::new(pipeline.id, pipeline.factories, pipeline.dop)
            .with_work_pages(graph.work_pages);
        match schema_preparation.as_mut() {
            Some(observer) => {
                factory.instantiate_into(&ctx, &mut ids, &mut all_drivers, Some(*observer))?
            }
            None => factory.instantiate_into(&ctx, &mut ids, &mut all_drivers, None)?,
        }
    }
    if all_drivers.len() != inventory.drivers {
        return Err(crate::exec::fragment::error::program_binding_failure(
            crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
            "prepared driver count differs from the final Task graph",
        ));
    }
    ctx.check_preparation()?;

    let execution_config = runtime_state
        .execution_runtime()
        .ok_or(crate::runtime::runtime_state::RuntimeBindingFailure::MissingExecutionRuntime)?
        .config();
    info!(
        "Using global executor: threads={}, dop={}, time_slice={}ms",
        execution_config.driver_threads,
        pipeline_dop,
        execution_config.driver_time_slice.as_millis()
    );

    let prepare_batch =
        || DriverBatch::from_drivers(all_drivers, &ctx, execution_config.driver_time_slice);
    let (tasks, completion) = match memory {
        Some(binding) => binding.run_attributed(prepare_batch)??,
        None => prepare_batch()?,
    };
    ctx.check_preparation()?;
    if let Some(binding) = memory {
        binding.check_publication()?;
    }
    Ok(PreparedPipelineExecution {
        tasks,
        completion,
        task_ctx: ctx,
        runtime_state,
        task_profiler: profiler,
    })
}

/// Run a connector-free compiled component through the real preparation and
/// driver join. Integration tests supply the original runtime and tracker;
/// the caller owns their shutdown. The collector only substitutes the external
/// sink, so this proves component execution rather than delivery.
#[cfg(any(test, novarocks_dev_controls))]
#[doc(hidden)]
pub fn run_compiled_component_for_test(
    program: Arc<novarocks_local_program::LocalProgram>,
    runtime: Arc<crate::runtime::execution_runtime::ExecutionRuntime>,
) -> ExecutionResult<Vec<crate::exec::chunk::Chunk>> {
    run_compiled_component_with_writers(
        program,
        runtime,
        crate::runtime::task::CompiledWriterBindings::default(),
    )
}

/// Exercise a compiled layout sender through the original graph and driver.
/// The collector substitutes for delivery and receives the routed page.
#[cfg(any(test, novarocks_dev_controls))]
#[doc(hidden)]
pub fn run_compiled_write_layout_component_for_test(
    program: Arc<novarocks_local_program::LocalProgram>,
    functions: Arc<crate::runtime::function_set::SealedExecutionFunctionSet>,
    evaluate: impl Fn(
        &arrow::record_batch::RecordBatch,
    )
        -> Result<arrow::array::Int64Array, novarocks_connector_types::ConnectorError>
    + Send
    + Sync
    + 'static,
) -> ExecutionResult<Vec<crate::exec::chunk::Chunk>> {
    use crate::runtime::endpoint::{RuntimeEndpoint, TaskDestination};
    use crate::runtime::execution_runtime::component_worker_runtime;
    use crate::runtime::task::CompiledWriterBindings;
    use crate::runtime::task::instance::TaskSinkAssignment;

    struct Evaluator<F>(F);
    impl<F> novarocks_connector_api::connector::binding::ConnectorPartitionKeyEvaluator for Evaluator<F>
    where
        F: Fn(
                &arrow::record_batch::RecordBatch,
            )
                -> Result<arrow::array::Int64Array, novarocks_connector_types::ConnectorError>
            + Send
            + Sync,
    {
        fn partition_keys(
            &self,
            input: &arrow::record_batch::RecordBatch,
        ) -> Result<arrow::array::Int64Array, novarocks_connector_types::ConnectorError> {
            (self.0)(input)
        }
    }

    let assignment = TaskSinkAssignment::StreamDestinations {
        destinations: [21, 22]
            .into_iter()
            .map(|id| {
                TaskDestination::new(
                    crate::runtime::exchange::test_task(),
                    RuntimeEndpoint::parse(&format!("fixture-{id}:8060")).unwrap(),
                    0,
                    1,
                )
                .unwrap()
            })
            .collect(),
    };
    let mut writers = CompiledWriterBindings::default();
    writers.bind_component_layout(
        program.graph().root(),
        Arc::new(Evaluator(evaluate)),
        &assignment,
    )?;
    let (runtime, _memory, _pump) = component_worker_runtime(functions);
    let result = run_compiled_component_with_writers(program, Arc::clone(&runtime), writers);
    let drivers = runtime.shutdown_driver_execution();
    let sinks = runtime.shutdown_sink_io();
    let outputs = result?;
    drivers?;
    sinks?;
    Ok(outputs)
}

#[cfg(any(test, novarocks_dev_controls))]
fn run_compiled_component_with_writers(
    program: Arc<novarocks_local_program::LocalProgram>,
    runtime: Arc<crate::runtime::execution_runtime::ExecutionRuntime>,

    writers: crate::runtime::task::CompiledWriterBindings,
) -> ExecutionResult<Vec<crate::exec::chunk::Chunk>> {
    let state = Arc::new(RuntimeState::for_local_execution(
        None,
        None,
        None,
        None,
        Some(runtime),
    ));
    run_compiled_component_with_state(program, state, writers)
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) fn run_compiled_component_with_state(
    program: Arc<novarocks_local_program::LocalProgram>,
    state: Arc<RuntimeState>,
    writers: crate::runtime::task::CompiledWriterBindings,
) -> ExecutionResult<Vec<crate::exec::chunk::Chunk>> {
    let output = crate::exec::operators::ResultSinkBuffer::new();
    let sink = crate::exec::operators::ResultSinkFactory::new(output.clone());
    let dop = i32::try_from(program.graph().profile().pipeline_dop().get())
        .expect("component fixture DOP fits i32");
    let prepared = prepare_compiled_program_with_sink_materializer(
        program,
        |_, authors| {
            authors.seal().map_err(compiled_pipeline_launch_error)?;
            Ok(crate::runtime::task::sink::MaterializedCompiledSink::single(Box::new(sink)))
        },
        ExchangeBindings::default(),
        ScanBindings::default(),
        writers,
        None,
        None,
        dop,
        novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY,
        state,
        Arc::new(crate::runtime::task::io::NoopTaskEventSink),
        None,
    )
    .map_err(|error| error.cause().clone())?;
    let running = prepared.start();
    running.join()?;
    assert!(
        running.completion.stopped_fact().is_some(),
        "successful component join proves actual driver exit"
    );
    Ok(output.take_chunks())
}

#[cfg(test)]
mod tests;
