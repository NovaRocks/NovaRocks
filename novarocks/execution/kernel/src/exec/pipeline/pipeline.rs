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
//! Driver factory for a single pipeline.
//!
//! Responsibilities:
//! - Builds parallel drivers from ordered operator factories.
//! - Binds the pipeline ID, parallelism and work pages for these drivers.
//!
//! Key exported interfaces:
//! - Types: `DriverFactory`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use crate::runtime::task::ExecutionResult;

use std::sync::Arc;

use super::driver::{Driver, DriverBindings};
use super::driver_step::WorkPages;
use super::instance::OperatorInstance;
use super::operator::input_construction::{
    ConstructionFailure, InputConstructionProfile, try_task_input_construction_factory,
};
use super::operator_factory::OperatorFactory;
use super::task_context::TaskContext;
use crate::runtime::profile::{OperatorLane, OperatorProfiles};
use crate::runtime::task_measurements::PipelineShape;
use novarocks_execution_types::OperatorPosition;
use tracing::debug;

/// Bounds for construction observations; actual installed tracker limits still
/// decide each request. This is no separate query or batch capacity grant.
pub fn representation_construction_profile()
-> Result<InputConstructionProfile, novarocks_scalar_types::CompileControlError> {
    let max_bytes = usize::try_from(i64::MAX)
        .map_err(|_| novarocks_scalar_types::CompileControlError::ResourceExhausted)?;
    Ok(InputConstructionProfile {
        max_request_bytes: max_bytes,
        max_opaque_bytes: max_bytes,
        max_work: usize::MAX,
        max_depth: novarocks_scalar_types::MAX_ARROW_TYPE_PATH_DEPTH,
    })
}

/// Creates drivers for a pipeline with ordered operator factories.
pub struct DriverFactory {
    id: i32,
    op_factories: Vec<Box<dyn OperatorFactory>>,
    dop: i32,
    work_pages: WorkPages,
    shape: PipelineShape,
    task_output: bool,
}

impl DriverFactory {
    pub fn new(id: i32, op_factories: Vec<Box<dyn OperatorFactory>>, dop: i32) -> Self {
        Self {
            id,
            op_factories,
            dop,
            work_pages: WorkPages::ENGINE,
            shape: PipelineShape::Serial,
            task_output: false,
        }
    }

    pub(crate) fn with_shape(mut self, shape: PipelineShape) -> Self {
        self.shape = shape;
        self
    }

    /// Whether this pipeline delivers the output of its Task. The end of any
    /// other pipeline hands its rows to a pipeline beside it.
    pub(crate) fn with_task_output(mut self, task_output: bool) -> Self {
        self.task_output = task_output;
        self
    }

    pub(crate) fn with_work_pages(mut self, pages: WorkPages) -> Self {
        self.work_pages = pages;
        self
    }

    pub fn id(&self) -> i32 {
        self.id
    }

    pub fn dop(&self) -> i32 {
        self.dop
    }

    #[cfg(test)]
    pub(crate) fn instantiate_drivers(
        &self,
        ctx: &Arc<TaskContext>,
    ) -> ExecutionResult<Vec<Driver>> {
        let width = super::builder::positive_dop(self.dop)?;
        let mut ids = ctx.claim_driver_ids(width)?;
        let mut drivers = Vec::new();
        drivers.try_reserve_exact(width).map_err(|source| {
            super::executor::allocation_failure("reserve pipeline drivers", source)
        })?;
        self.instantiate_into(ctx, &mut ids, &mut drivers, None)?;
        Ok(drivers)
    }

    /// The source leads this pipeline and the sink ends it. The factories are
    /// fixed, so the answer holds for every driver.
    fn check_endpoints(&self) -> Result<(), PipelineShapeFailure> {
        let mut source = None;
        let mut sink = None;
        for (index, factory) in self.op_factories.iter().enumerate() {
            if factory.is_source() && source.replace(index).is_some() {
                return Err(PipelineShapeFailure::MultipleSource);
            }
            if factory.is_sink() && sink.replace(index).is_some() {
                return Err(PipelineShapeFailure::MultipleSink);
            }
        }
        let source = source.ok_or(PipelineShapeFailure::MissingSource)?;
        let sink = sink.ok_or(PipelineShapeFailure::MissingSink)?;
        if source != 0 {
            return Err(PipelineShapeFailure::SourcePosition);
        }
        if sink + 1 != self.op_factories.len() {
            return Err(PipelineShapeFailure::SinkPosition);
        }
        Ok(())
    }

    pub(super) fn instantiate_into(
        &self,
        ctx: &Arc<TaskContext>,
        ids: &mut std::ops::Range<u32>,
        drivers: &mut Vec<Driver>,
        mut schema_preparation: Option<
            &mut dyn crate::runtime::preparation_metadata::CompiledSchemaPreparationScope,
        >,
    ) -> ExecutionResult<()> {
        use super::executor::allocation_failure;
        for factory in &self.op_factories {
            factory.bind_pipeline_dop(self.dop)?;
        }
        self.check_endpoints()?;
        let counts_task_input = self.op_factories[0].counts_task_input();
        let local_exchange_operators = self
            .op_factories
            .iter()
            .any(|factory| factory.name().contains("LOCAL_EXCHANGE_SINK"))
            .then(|| {
                self.op_factories
                    .iter()
                    .map(|factory| factory.name())
                    .collect::<Vec<_>>()
                    .join(" -> ")
            });
        let pipeline_profiler = ctx
            .profiler()
            .map(|p| p.child(format!("Pipeline (id={})", self.id)));
        for i in 0..self.dop {
            ctx.check_preparation()?;
            let mut operators = Vec::new();
            operators
                .try_reserve_exact(self.op_factories.len())
                .map_err(|source| allocation_failure("reserve driver operators", source))?;
            let mut operator_profiles = Vec::new();
            if pipeline_profiler.is_some() {
                operator_profiles
                    .try_reserve_exact(self.op_factories.len())
                    .map_err(|source| allocation_failure("reserve operator profiles", source))?;
            }

            let driver_id = ids
                .next()
                .and_then(|id| i32::try_from(id).ok())
                .ok_or_else(|| {
                    crate::exec::fragment::error::program_binding_failure(
                        crate::exec::fragment::error::FragmentBindingErrorKind::InvalidAssignment,
                        "driver construction exceeds the claimed Task range",
                    )
                })?;
            if let Some(op_names) = &local_exchange_operators {
                debug!(
                    "Driver created: pipeline_id={} driver_id={} local_index={} dop={} operators={}",
                    self.id, driver_id, i, self.dop, op_names
                );
            }
            let pipeline_id = self.shape.pipeline_id(self.id);
            let control = ctx.runtime_state().error_state();
            let driver_measurement = control
                .execution_measurements()
                .map(|measurements| measurements.register_driver(driver_id, pipeline_id));
            let driver_profiler = pipeline_profiler
                .as_ref()
                .map(|p| p.child(format!("Driver (id={})", driver_id)));
            for (idx, factory) in self.op_factories.iter().enumerate() {
                ctx.check_preparation()?;
                let measurement = driver_measurement.as_ref().and_then(|driver| {
                    let identity = factory.compiled_operator_profile()?;
                    driver.add_operator(
                        idx,
                        identity.single_plan_node_id()?,
                        factory
                            .measurement_operator_name()
                            .unwrap_or(&identity.label),
                        &identity.label,
                        factory.is_sink() && !self.task_output,
                    )
                });
                let binding = ctx.runtime_state().query_memory().cloned().map(|binding| {
                    binding.for_operator(factory.memory_role(), measurement.clone())
                });
                let memory = binding
                    .as_ref()
                    .and_then(|binding| binding.operator_memory_context())
                    .cloned();
                let mut op = factory.create(self.dop, i);
                // Keep the original-input root edge outside ordinary input
                // construction. Its permit and actual-exit owner stay intact.
                let construction_factory = if op.creates_typed_storage() {
                    Some(try_task_input_construction_factory(
                        representation_construction_profile().map_err(ConstructionFailure::from)?,
                        #[cfg(test)]
                        ctx.runtime_state().construction_probe.clone(),
                        #[cfg(all(not(test), novarocks_dev_controls))]
                        None,
                        ctx.runtime_state().error_state(),
                    )?)
                } else {
                    None
                };
                if let Some(factory) = construction_factory.as_ref() {
                    op.set_construction_factory(Arc::clone(factory));
                }
                if let Some(driver_profiler) = driver_profiler.as_ref() {
                    // A display name can be shared by two physical operators
                    // on the same driver. Give each its own native counters.
                    let name = if driver_profiler.get_child(op.name()).is_some() {
                        format!("{} [operator {idx}]", op.name())
                    } else {
                        op.name().to_owned()
                    };
                    let op_profile = driver_profiler.child(name);
                    if let Some(identity) = factory.compiled_operator_profile() {
                        op_profile.set_compiled_operator(Arc::clone(identity));
                        if let Some(operator) = factory.measurement_operator_name() {
                            op_profile.set_lane(OperatorLane {
                                pipeline: self.id,
                                position: OperatorPosition {
                                    pipeline_id,
                                    operator_id: u32::try_from(idx)
                                        .expect("a pipeline fits its operator numbers"),
                                },
                                ordinal: i,
                                driver: driver_id,
                                dop: self.dop,
                                operator: operator.to_owned(),
                                has_input: !factory.is_source(),
                                has_output: !factory.is_sink(),
                            });
                        }
                    }
                    let profiles = OperatorProfiles::new(op_profile);
                    op.set_profiles(profiles.clone());
                    operator_profiles.push(profiles);
                }
                // Activation may create asynchronous workers which retain the
                // event sink. Install the fragment-owned sink while preparing
                // so they cannot capture the default no-op recorder later.
                op.set_task_event_sink(ctx.event_sink());
                let site = op
                    .compiled_schema_preparation_site()
                    .map(|(program, site)| (Arc::clone(program), site));
                match (site, schema_preparation.as_mut()) {
                    (Some((program, site)), Some(observer)) => {
                        use crate::runtime::preparation_metadata::CompiledSchemaSite;
                        let node = match site {
                            CompiledSchemaSite::Project(node)
                            | CompiledSchemaSite::AnalyticOutput(node) => node,
                            CompiledSchemaSite::FinalResult => program.graph().root(),
                        };
                        let layout = program.graph().nodes()[node.index()].output_layout();
                        observer.prepare(&program, site, layout, &mut || {
                            op.prepare_with_memory(memory.as_ref())
                        })?;
                    }
                    _ => op.prepare_with_memory(memory.as_ref())?,
                }
                let state = ctx
                    .runtime_state()
                    .as_ref()
                    .clone()
                    .with_query_memory(binding);
                op.bind_runtime_state(&state)?;
                let mut instance = OperatorInstance::new(idx, op, Arc::clone(&control));
                instance.memory = memory;
                instance.measurement = measurement;
                operators.push(instance);
            }
            drivers.push(Driver::from_prepared(
                driver_id,
                operators,
                driver_profiler,
                operator_profiles,
                std::sync::Arc::clone(ctx.runtime_state()),
                ctx.task_key(),
                DriverBindings::new(ctx.event_sink())
                    .with_work_pages(self.work_pages)
                    .with_query_memory(ctx.runtime_state().query_memory().cloned())
                    .with_task_input_pipeline(counts_task_input)
                    .with_measurement(driver_measurement),
            ));
        }
        Ok(())
    }
}

/// The pipeline author validates its own endpoint topology before activation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PipelineShapeFailure {
    MultipleSource,
    MultipleSink,
    MissingSource,
    MissingSink,
    SourcePosition,
    SinkPosition,
}
impl std::fmt::Display for PipelineShapeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::MultipleSource => "pipeline has multiple source operators",
            Self::MultipleSink => "pipeline has multiple sink operators",
            Self::MissingSource => "pipeline missing source operator",
            Self::MissingSink => "pipeline missing sink operator",
            Self::SourcePosition => "pipeline source must be the first operator",
            Self::SinkPosition => "pipeline sink must be the last operator",
        })
    }
}
impl std::error::Error for PipelineShapeFailure {}
impl novarocks_failure_types::FailureProjection for PipelineShapeFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let reason = match self {
            Self::MultipleSource | Self::MultipleSink => ExecutionReason::PipelineMultipleEndpoint,
            Self::MissingSource | Self::MissingSink => ExecutionReason::PipelineMissingEndpoint,
            Self::SourcePosition | Self::SinkPosition => ExecutionReason::PipelineEndpointPosition,
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}
impl From<PipelineShapeFailure> for crate::runtime::task::ExecutionFailure {
    fn from(cause: PipelineShapeFailure) -> Self {
        Self::from_domain(cause)
    }
}

#[cfg(test)]
mod lane_tests {
    use super::*;
    use crate::exec::operators::{NoopSinkOperatorFactory, ValuesSourceFactory};
    use crate::exec::pipeline::driver::DriverState;
    use crate::exec::pipeline::driver_step::DriverStep;
    use crate::exec::pipeline::input::{PreparedInput, RawInput};
    use crate::exec::pipeline::operator::{InputEncodingPolicy, Operator, OperatorLifecycle};
    use crate::exec::pipeline::operator_exit::test_support::poll_driver_exit;
    use crate::exec::pipeline::shape::{SinkKernel, SinkStep, Transform};
    use crate::exec::pipeline::step::{AdmissionNext, NextStep, WaitFact, WaitReason};
    use crate::runtime::observable::Observable;
    use crate::runtime::operator_stats::project_operator_stats_with_lanes;
    use crate::runtime::profile::{CompiledOperatorProfile, Profiler};
    use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
    use novarocks_execution_types::{LaneInputStats, TaskFailurePhase};
    use novarocks_local_program::DiagnosticSourceNodeId;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    struct Endpoint {
        inner: Box<dyn OperatorFactory>,
        identity: Arc<CompiledOperatorProfile>,
    }

    impl OperatorFactory for Endpoint {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn compiled_operator_profile(&self) -> Option<&Arc<CompiledOperatorProfile>> {
            Some(&self.identity)
        }
        fn measurement_operator_name(&self) -> Option<&str> {
            Some(&self.identity.label)
        }
        fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
            self.inner.create(dop, driver_id)
        }
        fn is_sink(&self) -> bool {
            self.inner.is_sink()
        }
        fn is_source(&self) -> bool {
            self.inner.is_source()
        }
    }

    /// Refuses its first input once. The driver keeps that batch and offers it
    /// again.
    struct RefuseOnce {
        opened: Arc<AtomicBool>,
    }

    impl OperatorLifecycle for RefuseOnce {
        fn name(&self) -> &str {
            "REFUSE_ONCE"
        }
    }

    impl InputEncodingPolicy for RefuseOnce {}

    impl SinkKernel for RefuseOnce {
        fn admission(
            &self,
            _: &mut DriverStep<'_>,
            _: &RawInput,
        ) -> ExecutionResult<Option<AdmissionNext>> {
            if self.opened.swap(true, Ordering::AcqRel) {
                return Ok(None);
            }
            let changed = Arc::new(Observable::new());
            let observed_generation = changed.generation();
            changed.notify_observers();
            Ok(Some(AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: changed,
                observed_generation,
                deadline: None,
            })))
        }

        fn consume(
            &mut self,
            _: &mut DriverStep<'_>,
            _: PreparedInput,
        ) -> ExecutionResult<SinkStep> {
            Ok(SinkStep::new(NextStep::NeedInput, 0))
        }

        fn poll(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
            unreachable!("every input is consumed at once")
        }

        fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
            Ok(SinkStep::new(NextStep::Finished, 0))
        }
    }

    #[derive(Default)]
    struct RefuseOnceFactory {
        opened: Arc<AtomicBool>,
    }

    impl OperatorFactory for RefuseOnceFactory {
        fn name(&self) -> &str {
            "REFUSE_ONCE"
        }
        fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
            Box::new(Transform::hydrating(RefuseOnce {
                opened: Arc::clone(&self.opened),
            }))
        }
        fn is_sink(&self) -> bool {
            true
        }
    }

    #[test]
    fn a_batch_the_last_operator_refused_first_counts_once_on_both_sides() {
        let chunk = crate::exec::chunk::typed_fixture::columns(
            &["value"],
            &[novarocks_local_program::SlotId::new(1)],
            &[novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            )],
            vec![Arc::new(arrow::array::Int32Array::from(vec![1, 2, 3]))],
            3,
        );
        let sink = RefuseOnceFactory::default();
        let refused = Arc::clone(&sink.opened);
        let factory = DriverFactory::new(
            1,
            vec![
                Box::new(ValuesSourceFactory::new(chunk, 21)),
                Box::new(Endpoint {
                    inner: Box::new(sink),
                    identity: Arc::new(CompiledOperatorProfile {
                        sources: Box::from([DiagnosticSourceNodeId::new(4)]),
                        label: "sink".to_owned(),
                    }),
                }),
            ],
            1,
        )
        .with_task_output(true);
        let owner = crate::runtime::task_control::test_support::Owner::new_measured();
        let view = owner.view(TaskFailurePhase::Execution);
        let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
            owner.view(TaskFailurePhase::Execution),
        )));
        let runtime = Arc::new(RuntimeState::new(None, None, None, None, control));
        let ctx = Arc::new(TaskContext::new(None, runtime, None, None, None));
        let mut driver = factory.instantiate_drivers(&ctx).unwrap().pop().unwrap();
        let row = || view.execution_measurements().unwrap().operator_snapshot().0[0].clone();
        while !refused.load(Ordering::Acquire) {
            assert_eq!(driver.process(Duration::ZERO), DriverState::Ready);
        }
        assert_eq!(
            (row().input_rows(), row().output_rows()),
            (Some(0), Some(0))
        );
        let state = (0..16)
            .map(|_| driver.process(Duration::ZERO))
            .find(|state| *state != DriverState::Ready);
        assert_eq!(state, Some(DriverState::Finished));
        assert_eq!(
            (row().input_rows(), row().output_rows()),
            (Some(3), Some(3))
        );
        assert_eq!(
            (row().input_bytes(), row().output_bytes()),
            (Some(12), Some(12))
        );
        assert!(
            !row().local_handoff(),
            "this pipeline delivers the Task output"
        );
        assert!(poll_driver_exit(&mut driver).is_ready());
    }

    #[test]
    fn real_driver_profiles_include_idle_lanes_after_prior_driver_ids() {
        let endpoint = |label: &str, inner: Box<dyn OperatorFactory>| -> Box<dyn OperatorFactory> {
            Box::new(Endpoint {
                inner,
                identity: Arc::new(CompiledOperatorProfile {
                    sources: Box::from([DiagnosticSourceNodeId::new(4)]),
                    label: label.to_owned(),
                }),
            })
        };
        let chunk = crate::exec::chunk::typed_fixture::columns(
            &["value"],
            &[novarocks_local_program::SlotId::new(1)],
            &[novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            )],
            vec![Arc::new(arrow::array::Int32Array::from(vec![
                1, 2, 3, 4, 5, 6,
            ]))],
            6,
        );
        // VALUES introduces all rows on its first local driver. Each of
        // the other sinks is constructed and observes zero input.
        let factory = DriverFactory::new(
            9,
            vec![
                endpoint("source", Box::new(ValuesSourceFactory::new(chunk, 21))),
                endpoint("sink", Box::<NoopSinkOperatorFactory>::default()),
            ],
            4,
        )
        .with_shape(PipelineShape::ParallelScan);
        for enabled in [false, true] {
            let owner = crate::runtime::task_control::test_support::Owner::new_measured();
            let view = owner.view(TaskFailurePhase::Execution);
            let measurements = view.execution_measurements().unwrap();
            let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
                owner.view(TaskFailurePhase::Execution),
            )));
            let runtime = Arc::new(RuntimeState::new(None, None, None, None, control));
            let profile = enabled.then(|| Profiler::new("Task"));
            let ctx = Arc::new(TaskContext::new(profile.clone(), runtime, None, None, None));
            let _prior = ctx.claim_driver_ids(37).unwrap();
            for mut driver in factory.instantiate_drivers(&ctx).unwrap() {
                // Exercise one-step turns. The only data work is a single
                // VALUES page and its receiving and finishing steps.
                let state = (0..16)
                    .map(|_| driver.process(Duration::ZERO))
                    .find(|state| *state != DriverState::Ready);
                assert_eq!(state, Some(DriverState::Finished));
                assert!(poll_driver_exit(&mut driver).is_ready());
                measurements.retire_driver(driver.measurement().unwrap());
            }
            if let Some(profile) = profile {
                let mut inputs = Vec::new();
                let mut outputs = Vec::new();
                let projection = project_operator_stats_with_lanes(&profile.to_tree(), |detail| {
                    let lane = detail.lane;
                    assert_eq!((detail.node, lane.pipeline, lane.dop), (4, 9, 4));
                    assert_eq!(lane.position.pipeline_id, 9 * 4 + 1);
                    assert_eq!(lane.driver, 37 + lane.ordinal);
                    if lane.operator == "source" {
                        assert_eq!(detail.input_rows, None);
                        outputs.push((lane.ordinal, detail.output_rows));
                    } else {
                        assert_eq!(detail.output_rows, None);
                        inputs.push((lane.ordinal, detail.input_rows));
                    }
                });
                assert_eq!(
                    inputs,
                    [(0, Some(6)), (1, Some(0)), (2, Some(0)), (3, Some(0))]
                );
                assert_eq!(outputs, inputs);
                measurements.attach_profile_diagnostics(projection.into_statistics());
            }
            let (rows, truncated) = measurements.operator_snapshot();
            assert!(!truncated);
            assert_eq!(rows.len(), 2);
            for (row, operator_id) in rows.iter().zip([1, 0]) {
                assert_eq!(
                    row.position(),
                    Some(OperatorPosition {
                        pipeline_id: 9 * 4 + 1,
                        operator_id,
                    })
                );
                assert_eq!(row.instances(), Some(4));
                assert_eq!(row.input_rows(), Some(6));
                assert_eq!(row.input_bytes(), Some(24));
            }
            // A sink passes on what it takes, here to no output of the Task.
            assert!(rows[0].local_handoff() && !rows[1].local_handoff());
            assert!(rows.iter().all(|row| row.output_rows() == Some(6)));
            assert!(rows.iter().all(|row| row.output_bytes() == Some(24)));
            // Every driver left, so the totals are all that remains.
            assert!(measurements.details().1.is_empty());
            assert_eq!(
                rows[0].lane_inputs(),
                enabled.then_some(LaneInputStats::Complete {
                    instances: 4,
                    nonempty: 1,
                    sum: 6,
                    sum_squares: 36,
                })
            );
            assert_eq!(
                rows[1].lane_inputs(),
                enabled.then_some(LaneInputStats::NotApplicable)
            );
        }
    }
}
