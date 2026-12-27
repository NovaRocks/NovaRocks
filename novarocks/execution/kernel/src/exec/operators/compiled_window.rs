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

//! Compiled Analytic (window) evaluation over pure window kernels.
//!
//! One driver owns one operator; the builder gathers the instance input to
//! that one driver. The input arrives sorted by the partition keys and then by
//! the order keys: the checked plan places an analytic or global Sort below
//! every window that partitions or orders, and the compiler admits only that
//! source. The operator relies on that order and never re-sorts.

//! Each lane owns a partition and at most one active row. Projected inputs
//! are evaluated upstream. Only aggregate callbacks execute expressions here.
//! The output builder takes custody before releasing historical column ranges.

use super::retained_views::{Retention, contains_views};
use crate::exec::fragment::error::{
    FragmentBindingErrorKind as PlanBindingKind, program_binding_failure,
};
use crate::exec::hash_table::allocation::{AggregateAllocator, AggregateVec};
use crate::exec::pipeline::operator::OperatorLifecycle;
use arrow::array::{Array, ArrayRef};
use novarocks_functions::{
    AggregateStateAllocator, EvaluatedArgument, KernelEvaluationControl, KernelFailure,
    PreparedWindowKernel, WindowClass, WindowInputView, WindowInvocationContext,
    WindowInvocationScratch, WindowRowRange, WindowRowResult,
};
use novarocks_local_program::{
    AnalyticOutputColumn, LocalProgram, ProgramCallSite, ProgramNodeId, ProgramNodeKind,
    ProgramRootRef, ProgramStateTemplate, WindowFrame, WindowFunctionKind,
};
use std::sync::Arc;
mod history;
mod keys;
mod lane;
mod stream;
use history::{Binding, CallInput};
use keys::{Boundary, Stream};
use lane::Lane;
use stream::{Arrival, Partition, Wait};
#[path = "compiled_window_batch.rs"]
mod output_batch;
use super::compiled_expression::{RuntimeKernelControl, root_value_type_ref};
use super::compiled_window_geometry::admit_frame;
use super::output_batch::BatchedOutput;
use super::sort::{creation::SortCreation, keys::OrderKey};
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::exec::pipeline::operator::{ConstructionFailure, InputConstructionOwner};
use crate::exec::pipeline::operator::{InputEncodingPolicy, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::{DriverStep, WorkPages},
    input::PreparedInput,
    shape::{Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};
use novarocks_expression::CompiledExpressionInstance;
use novarocks_functions::{SourceBackingOwner, retain_source_backing};
use output_batch::{WindowBatchCursor, invalid_batch};

struct CallPlan {
    callbacks: Vec<ProgramRootRef>,
    kernel: Arc<dyn PreparedWindowKernel>,
    frame: WindowFrame,
    temporal: [Option<novarocks_scalar_types::TemporalType>; 2],
    arguments: Vec<Binding>,
    order: Vec<Binding>,
    frame_inputs: Vec<Binding>,
    class: WindowClass,
    output: Option<usize>,
}
impl CallPlan {
    fn input<'a>(&'a self, partition: &'a Partition) -> CallInput<'a> {
        CallInput {
            store: &partition.store,
            arguments: &self.arguments,
            order: &self.order,
            frame: &self.frame_inputs,
        }
    }
}
/// Where one output column comes from.
#[derive(Clone, Copy)]
enum OutputSource {
    Input(usize),
    Call(usize),
}

struct WindowPlan {
    partition_keys: usize,
    keys: Vec<OrderKey>,
    calls: Vec<CallPlan>,
    columns: Vec<OutputSource>,
    input_width: usize,
    wait: Wait,
    has_callbacks: bool,
}

pub struct WindowOperatorFactory {
    name: String,
    program: Arc<LocalProgram>,
    plan: Arc<WindowPlan>,
    output_node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
    prompt: bool,
    pages: WorkPages,
}

impl WindowOperatorFactory {
    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn try_new(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        Self::try_new_with_pages(program, node, error, WorkPages::ENGINE)
    }
    pub(crate) fn with_prompt(mut self, prompt: bool) -> Self {
        self.prompt = prompt;
        self
    }

    pub(crate) fn try_new_with_pages(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
        pages: WorkPages,
    ) -> ExecutionResult<Self> {
        let at = node.index();
        let nodes = program.graph().nodes();
        let graph_node = nodes.get(at).ok_or_else(|| {
            program_binding_failure(
                PlanBindingKind::MissingAssignment,
                format!("compiled Analytic node {at} is absent"),
            )
        })?;
        let ProgramNodeKind::Analytic {
            input,
            partition_exprs,
            order_by_exprs,
            functions,
            output_columns,
        } = graph_node.kind()
        else {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled local node {at} is not an Analytic"),
            ));
        };
        let keys = partition_exprs
            .iter()
            .chain(order_by_exprs)
            .map(|key| OrderKey::direct(&program, key, &error))
            .collect::<ExecutionResult<Vec<_>>>()?;

        let mut wait = Wait::default();
        let mut calls = Vec::with_capacity(functions.len());
        for (ordinal, function) in functions.iter().enumerate() {
            let call = novarocks_local_program::checked_program_ordinal(ordinal)
                .map_err(crate::runtime::task::ExecutionFailure::from_domain)?;
            if !matches!(function.kind, WindowFunctionKind::Prepared { .. }) {
                return Err(program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    format!(
                        "compiled Analytic call {call} at local node {at} is not a prepared window call"
                    ),
                ));
            }
            let frame = function.frame.ok_or_else(|| {
                program_binding_failure(
                    PlanBindingKind::MissingAssignment,
                    format!(
                        "compiled Analytic call {call} at local node {at} has no explicit frame"
                    ),
                )
            })?;
            admit_compiled_frame(at, call, &frame)?;
            let Some(ProgramStateTemplate::WindowPartition { kernel, .. }) =
                program.state_template(ProgramCallSite::Window { node, call })
            else {
                return Err(program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    format!(
                        "compiled Analytic call {call} at local node {at} has no prepared window kernel"
                    ),
                ));
            };
            let kernel = Arc::clone(kernel);
            let contract = kernel.contract();
            let logical_roots = contract.logical_argument_types().len();
            let order_roots = contract.order_argument_types().len();
            if function.args.len() != logical_roots
                || function.function_order_by.len() != order_roots
            {
                return Err(program_binding_failure(
                    PlanBindingKind::InvalidAssignment,
                    format!(
                        "compiled Analytic call {call} at local node {at} differs from its {logical_roots} logical and {order_roots} sort channels"
                    ),
                ));
            }

            let bind = |root| Binding::resolve(&program, root);
            let arguments = function
                .args
                .iter()
                .copied()
                .map(bind)
                .collect::<ExecutionResult<_>>()?;
            let order = function
                .function_order_by
                .iter()
                .copied()
                .map(bind)
                .collect::<ExecutionResult<_>>()?;
            let frame_inputs = frame
                .roots()
                .map(bind)
                .collect::<ExecutionResult<Vec<_>>>()?;
            let mut distances = [None; 2];
            let mut offset = 0;
            for (i, bound) in [frame.start, frame.end].into_iter().enumerate() {
                use novarocks_local_program::{WindowBoundary, WindowOffset};
                match bound {
                    Some(
                        WindowBoundary::Preceding(WindowOffset::Count(_))
                        | WindowBoundary::Following(WindowOffset::Count(_)),
                    ) => {
                        distances[i] = frame_inputs[offset].distance();
                        offset += 1;
                    }
                    Some(
                        WindowBoundary::Preceding(WindowOffset::Range { .. })
                        | WindowBoundary::Following(WindowOffset::Range { .. }),
                    ) => offset += 2,
                    _ => {}
                }
            }
            let class =
                kernel
                    .access()
                    .classify(!order_by_exprs.is_empty(), contract.options(), distances);
            wait.include(class);
            let mut temporal = [None; 2];
            for (i, bound) in [frame.start, frame.end].into_iter().enumerate() {
                use novarocks_local_program::{WindowBoundary, WindowOffset};
                if let Some(
                    WindowBoundary::Following(WindowOffset::Range { comparison_key, .. })
                    | WindowBoundary::Preceding(WindowOffset::Range { comparison_key, .. }),
                ) = bound
                {
                    temporal[i] = root_value_type_ref(&program, comparison_key)
                        .ok_or_else(|| {
                            program_binding_failure(
                                PlanBindingKind::InvalidAssignment,
                                "missing RANGE comparison type",
                            )
                        })?
                        .value_type()
                        .temporal();
                }
            }
            calls.push(CallPlan {
                temporal,
                callbacks: function.callbacks.clone(),
                kernel,
                frame,
                arguments,
                order,
                frame_inputs,
                class,
                output: None,
            });
        }
        let input_slots = nodes
            .get(input.index())
            .ok_or_else(|| {
                program_binding_failure(
                    PlanBindingKind::MissingAssignment,
                    format!("compiled Analytic at local node {at} has no input node"),
                )
            })?
            .output_layout()
            .slots();
        let mut columns = Vec::with_capacity(output_columns.len());
        for column in output_columns {
            columns.push(match column {
                AnalyticOutputColumn::InputSlotId(slot) => OutputSource::Input(
                    input_slots
                        .iter()
                        .position(|candidate| candidate == slot)
                        .ok_or_else(|| {
                            program_binding_failure(PlanBindingKind::MissingAssignment, format!(
                                "compiled Analytic at local node {at} outputs slot {} its input lacks",
                                slot.as_u32()
                            ))
                        })?,
                ),
                AnalyticOutputColumn::Window(call) if *call < calls.len() => {
                    calls[*call].output.get_or_insert(columns.len());
                    OutputSource::Call(*call)
                }
                AnalyticOutputColumn::Window(call) => {
                    return Err(program_binding_failure(PlanBindingKind::InvalidAssignment, format!(
                        "compiled Analytic at local node {at} outputs absent call {call}"
                    )));
                }
            });
        }
        if graph_node.output_layout().schema().fields().len() != columns.len() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                super::analytic_shared::AnalyticOutputValidationFailure::ColumnCount {
                    expected: graph_node.output_layout().schema().fields().len(),
                    actual: columns.len(),
                }
                .to_string(),
            ));
        }

        let plan = Arc::new(WindowPlan {
            partition_keys: partition_exprs.len(),
            keys,
            input_width: input_slots.len(),
            has_callbacks: calls.iter().any(|c| !c.callbacks.is_empty()),
            calls,
            columns,
            wait,
        });
        Ok(Self {
            name: format!("COMPILED_ANALYTIC (node={at})"),
            program,
            plan,
            output_node: node,
            error,
            prompt: false,
            pages,
        })
    }
    #[cfg(test)]
    pub(crate) fn bind_runtime_memory_for_test(
        &self,
        state: &RuntimeState,
    ) -> ExecutionResult<Option<crate::runtime::query_memory::QueryMemoryBinding>> {
        let mut operator = self.create_operator();
        operator.bind_runtime_state(state)?;
        Ok(operator.control.query_memory().cloned())
    }

    fn create_operator(&self) -> WindowOperator {
        WindowOperator {
            name: self.name.clone(),
            program: self.program.clone(),
            plan: self.plan.clone(),
            output_node: self.output_node,
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(self.error.clone())
                .at_expression_node(self.output_node),
            failed: None,
            pages: self.pages,
            lane: Lane::new(self.plan.calls.len()),
            batch: BatchedOutput::new(self.prompt),
        }
    }
}
impl OperatorFactory for WindowOperatorFactory {
    fn memory_role(&self) -> &'static str {
        "WindowOperator"
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(self.create_operator()))
    }
}

struct WindowOperator {
    name: String,
    program: Arc<LocalProgram>,
    plan: Arc<WindowPlan>,
    output_node: ProgramNodeId,
    output: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    control: RuntimeKernelControl,
    failed: Option<ExecutionFailure>,
    pages: WorkPages,
    lane: Lane,
    batch: BatchedOutput,
}

impl WindowOperator {
    fn release_owned(&mut self) {
        self.batch.clear();
        self.lane = Lane::new(0);
    }
    fn prepared_output(&self) -> ExecutionResult<&ChunkSchemaRef> {
        self.output.as_ref().ok_or_else(|| {
            crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into()
        })
    }

    fn failure_result<T>(&mut self, result: ExecutionResult<T>) -> ExecutionResult<T> {
        if let Some(cause) = &self.failed {
            return Err(cause.clone());
        }
        match result {
            Ok(value) => Ok(value),
            Err(cause) => {
                self.failed = Some(cause);
                self.release_owned();
                Err(self
                    .failed
                    .as_ref()
                    .expect("first window failure retained")
                    .clone())
            }
        }
    }

    fn run(&mut self, ctx: &mut DriverStep<'_>, rows: u64) -> ExecutionResult<StepResult> {
        if let Some(cause) = &self.failed {
            return Err(cause.clone());
        }
        let result = self.progress(ctx).map(|output| {
            let next = if self.batch.has_pending() || self.lane.runnable(self.plan.wait) {
                NextStep::Runnable
            } else if self.lane.drained() {
                if self.batch.is_empty() {
                    NextStep::Finished
                } else {
                    NextStep::Runnable
                }
            } else {
                NextStep::NeedInput
            };
            StepResult::new(output, next, rows)
        });
        if let Err(cause) = &result {
            ctx.report_failure(cause.clone());
        }
        self.failure_result(result)
    }

    fn progress(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<Option<Chunk>> {
        let pages = self.pages;
        debug_assert_eq!(pages, ctx.pages());
        self.control.checkpoint_execution()?;
        let schema = self.prepared_output()?.clone();
        if let Some(page) = self.batch.append(pages, &self.control)? {
            return Ok(Some(page));
        }
        let step = ctx.step_work();
        let mut debit = |n| step.take(pages.rows(), n);
        let mut work = novarocks_functions::WindowWork::new(&mut debit);
        loop {
            let block = self.lane.advance(
                &self.plan,
                &self.program,
                &schema,
                pages,
                &mut work,
                &self.control,
            )?;
            let Some(block) = block else { break };
            self.batch.queue(block, None);
            if let Some(page) = self.batch.append(pages, &self.control)? {
                return Ok(Some(page));
            }
            if !self.lane.runnable(self.plan.wait) {
                break;
            }
        }
        if self.lane.drained() {
            self.batch.flush(&self.control)
        } else {
            self.batch.after_evaluation(&self.control)
        }
    }
}
impl OperatorLifecycle for WindowOperator {
    #[cfg(any(test, novarocks_dev_controls))]
    fn prepared_schema_for_test(&self) -> Option<ChunkSchemaRef> {
        self.output.clone()
    }
    fn compiled_schema_preparation_site(
        &self,
    ) -> Option<(
        &Arc<LocalProgram>,
        crate::runtime::preparation_metadata::CompiledSchemaSite,
    )> {
        Some((
            &self.program,
            crate::runtime::preparation_metadata::CompiledSchemaSite::AnalyticOutput(
                self.output_node,
            ),
        ))
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        #[cfg(test)]
        if let Some(probe) = factory.layout_probe() {
            self.control.observe_allocations(probe);
        }

        self.control.bind_construction_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(cause) = &self.failed {
            return Err(cause.clone());
        }
        if self.output.is_some() {
            return Ok(());
        }
        let result = (|| {
            use crate::exec::pipeline::operator::ConstructionFailure;
            let layout = self.program.graph().nodes()[self.output_node.index()].output_layout();
            let factory = self
                .construction
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            self.output = Some(factory.create_compiled_chunk_schema(layout)?);
            Ok(())
        })();
        self.failure_result(result)
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl InputEncodingPolicy for WindowOperator {}

impl TransformKernel for WindowOperator {
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let result = super::retained_views::compact_growing_chunk(
            input.into_chunk(),
            self.construction.as_deref(),
            &self.control,
        );
        let result = result.and_then(|chunk| history::retain_input(chunk, &self.control));
        if let Err(error) = &result {
            ctx.report_failure(error.clone());
        }
        let chunk = self.failure_result(result)?;
        let rows = chunk.len() as u64;
        self.lane.accept(chunk);
        self.run(ctx, rows)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.run(ctx, 0)
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.lane.finish();
        self.run(ctx, 0)
    }
}
#[cfg(test)]
mod tests;

#[cfg(novarocks_dev_controls)]
impl WindowOperatorFactory {
    pub fn with_test_output_rows(mut self, rows: std::num::NonZeroU32) -> Self {
        let mut policy = self.pages.output_policy();
        policy.max_rows = rows;
        self.pages = WorkPages::new(policy);
        self
    }

    pub fn test_driver<'a, O: Operator + ?Sized>(
        &self,
        operator: &'a mut O,
    ) -> crate::exec::pipeline::test_driver::TestDriver<'a, O> {
        crate::exec::pipeline::test_driver::TestDriver::with_pages(
            operator,
            self.error.clone(),
            self.pages,
        )
    }

    pub fn take_test_callback_counts(&self) -> [usize; 2] {
        super::aggregate_callbacks::COUNTS.with(|counts| counts.take())
    }
}

/// The real factory retains frozen declarations; prepare owns runtime creation.
#[cfg(novarocks_dev_controls)]
pub fn prepare_window_factory_for_test(
    program: Arc<LocalProgram>,
    node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
) -> ExecutionResult<WindowOperatorFactory> {
    WindowOperatorFactory::try_new(program, node, error)
}

#[derive(Debug)]
struct WindowFrameFailure {
    node: usize,
    call: u32,
    source: super::compiled_window_geometry::WindowGeometryError,
}
impl std::fmt::Display for WindowFrameFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "compiled Analytic call {} at local node {}: {}",
            self.call, self.node, self.source
        )
    }
}
impl std::error::Error for WindowFrameFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_failure_types::FailureProjection for WindowFrameFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(&self.source)
    }
}
fn admit_compiled_frame(node: usize, call: u32, frame: &WindowFrame) -> ExecutionResult<()> {
    admit_frame(frame)
        .map_err(|source| ExecutionFailure::from_domain(WindowFrameFailure { node, call, source }))
}
#[cfg(test)]
mod frame_source_properties {
    use super::*;
    use novarocks_failure_types::FailureProjection;
    use std::error::Error;
    #[test]
    fn actual_frame_admission_refusal_preserves_geometry_source_and_local_site() {
        let frame = WindowFrame {
            start: Some(novarocks_local_program::WindowBoundary::Preceding(
                novarocks_local_program::WindowOffset::Count(
                    novarocks_local_program::ProgramRootRef::new(
                        novarocks_local_program::ProgramUnitId::new(0),
                        novarocks_expression_types::RootOrdinal::new(0),
                    ),
                ),
            )),
            exclusion: novarocks_scalar_types::WindowFrameExclusion::NoOthers,
            end: None,
            window_type: novarocks_local_program::WindowType::Range,
        };
        let original = admit_frame(&frame).unwrap_err();
        let error = admit_compiled_frame(7, 3, &frame).unwrap_err();
        assert_eq!(error.failure_fact(), original.failure_fact());
        let source = error
            .source()
            .unwrap()
            .source()
            .unwrap()
            .downcast_ref::<WindowFrameFailure>()
            .unwrap();
        assert_eq!((source.node, source.call), (7, 3));
        assert_eq!(source.source, original);
        assert!(
            source
                .source()
                .unwrap()
                .is::<super::super::compiled_window_geometry::WindowGeometryError>()
        );
    }
}
