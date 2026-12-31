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

//! One installed E input. A hash input evaluates its original roots once per
//! page and captures in the shared original domains. NL stores member values without an index.
//! Both seal their own physical pages on real input EOS.
//! No index/CSR construction runs on this input's finish continuation.

use super::super::{
    build_capture::{EvaluatedJoinKeyPage, EvaluatedKeyProjection, InputRunWriter},
    build_finalize::JoinBuildFrame,
    build_pages::B3RunId,
    build_state::build_contract,
    join_completion::{RemainingDemand, funded_vec},
};
use super::frame::CompiledJoinFrame;
use super::*;
use crate::exec::{
    operators::compiled_expression::{chunk_evaluation_batch, evaluate_rows},
    pipeline::{
        operator::{ExitReason, OperatorLifecycle},
        shape::{ControlStep, SinkKernel, SinkStep},
    },
};
use novarocks_functions::KernelEvaluationControl;

pub(crate) struct JoinInputSinkOperatorFactory {
    name: String,
    declaration: Arc<CompiledJoinFrame>,
    error: Arc<RuntimeErrorState>,
    producers: Option<Arc<WorkerRuntimeFilterProducerFactory>>,
}
impl JoinInputSinkOperatorFactory {
    pub(crate) fn new(
        declaration: Arc<CompiledJoinFrame>,
        error: Arc<RuntimeErrorState>,
        producers: Option<Arc<WorkerRuntimeFilterProducerFactory>>,
    ) -> Self {
        Self {
            name: format!("COMPILED_JOIN_INPUT (node={})", declaration.node().index()),
            declaration,
            error,
            producers,
        }
    }
}
impl OperatorFactory for JoinInputSinkOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn is_sink(&self) -> bool {
        true
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        if usize::try_from(dop).ok() != Some(self.declaration.participants.inputs) {
            return Err(build_contract(
                "join input pipeline differs from its actual installed E",
            ));
        }
        Ok(())
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let slot = usize::try_from(driver_id)
            .ok()
            .filter(|&slot| slot < self.declaration.participants.inputs);
        let mut invalid = self.bind_pipeline_dop(dop).err().or_else(|| {
            slot.is_none()
                .then(|| build_contract("join input driver has no installed E slot"))
        });
        let producers = self.producers.as_ref().and_then(|factory| {
            match factory.create_for_driver(dop, driver_id) {
                Ok(set) => Some(set),
                Err(cause) => {
                    invalid.get_or_insert(cause);
                    None
                }
            }
        });
        Box::new(Transform::hydrating(JoinInputSinkOperator {
            name: self.name.clone(),
            #[cfg(novarocks_dev_controls)]
            diagnostics: None,
            #[cfg(novarocks_dev_controls)]
            observed_retained_rows: 0,
            declaration: Arc::clone(&self.declaration),
            frame: None,
            slot,
            control: RuntimeKernelControl::new(Arc::clone(&self.error))
                .at_expression_node(self.declaration.node()),
            error: Arc::clone(&self.error),
            construction: None,
            schema: None,

            prepare_failure: invalid,
            writer: None,
            values: None,
            scopes: None,
            scope_sites: Vec::new(),
            scope_bindings: Vec::new(),
            producers,
            producer_count: self
                .producers
                .as_ref()
                .map(|factory| factory.local_partition_count()),
            normal: false,
            _prepared_storage: None,
        }))
    }
}
struct JoinInputSinkOperator {
    #[cfg(novarocks_dev_controls)]
    diagnostics: Option<crate::runtime::writer_diagnostics::WriterDiagnostics>,
    #[cfg(novarocks_dev_controls)]
    observed_retained_rows: usize,
    name: String,
    declaration: Arc<CompiledJoinFrame>,
    frame: Option<Arc<JoinBuildFrame>>,
    slot: Option<usize>,
    control: RuntimeKernelControl,
    error: Arc<RuntimeErrorState>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    schema: Option<ChunkSchemaRef>,

    prepare_failure: Option<ExecutionFailure>,
    writer: Option<InputRunWriter>,
    values: Option<Vec<CompiledExpressionInstance>>,
    scopes: Option<Vec<CompiledExpressionInstance>>,
    scope_sites: Vec<ProgramRootRef>,
    scope_bindings: Vec<FunctionValueType>,
    producers: Option<WorkerRuntimeFilterProducerSet>,
    producer_count: Option<u32>,
    normal: bool,
    _prepared_storage: Option<ValueTypeStorageLifetime>,
}
impl JoinInputSinkOperator {
    /// Closing paths add one last sample so the doubling cadence cannot hide
    /// its final partial interval. This is successful custody before release,
    /// not current memory after failure or an atomic failure-time peak.
    #[cfg(novarocks_dev_controls)]
    fn observe_retained_payload(&self, closing: bool) -> Option<usize> {
        let scope = self.diagnostics.as_ref()?;
        let event = match self.declaration.program.graph().nodes()[self.declaration.node().index()]
            .kind()
        {
            ProgramNodeKind::Join {
                join_type: novarocks_local_program::JoinType::LeftMark,
                ..
            } => "join_build_keys_retained",
            ProgramNodeKind::Join {
                join_type: novarocks_local_program::JoinType::Inner,
                ..
            } => "inner_join_build_keys_retained",
            _ => return None,
        };
        let rows = self.writer.as_ref()?.retained_key_rows()?;
        if rows == 0
            || (!closing
                && self.observed_retained_rows != 0
                && rows < self.observed_retained_rows.saturating_mul(2))
        {
            return None;
        }
        // Sample the shared build frame itself. A query-wide consumer ranking
        // can include other stages, and can omit this particular instance.
        let build = self.frame.as_ref()?.context()?;
        let novarocks_memory::MemoryConsumer::Named(consumer) = build.consumer() else {
            return None;
        };
        let query = build.query();
        let task = self.error.task_identity()?;
        let slot = self.slot?;
        scope.emit(event, || {
            use arrow::datatypes::DataType;
            let retained_text = self.declaration.requires_payload()
                && self.declaration
                    .build_layout()
                    .schema()
                    .fields()
                    .iter()
                    .any(|field| {
                        let data_type = match field.data_type() {
                            DataType::Dictionary(_, values) => values.as_ref(),
                            other => other,
                        };
                        matches!(
                            data_type,
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                        )
                    });
            format!(
                "attempt={} node={} slot={slot} input_slots={} retained_rows={rows} closing={closing} query_generation={} query_memory_limit_per_node={} peak_bytes={} consumer={consumer} builder_bytes={} retained_text={retained_text}",
                task.query_execution_id().attempt_id().get(),
                self.declaration.node().index(),
                self.declaration.participants.inputs,
                query.generation(),
                query.limit_bytes(),
                query.peak_bytes(),
                build.accounted_bytes(),
            )
        });
        Some(rows)
    }
    fn validate_payload(&self, chunk: &Chunk) -> ExecutionResult<()> {
        use novarocks_functions::{
            EvaluatedArgument, Selection, validate_evaluated_argument_observed,
        };
        use novarocks_local_program::{ProgramChannelLayoutRole, ProgramChannelSite};
        use novarocks_scalar_types::{
            CarrierNullabilityPolicy, arrow_fields_exact_with_nullability_observed,
        };
        let actual = chunk.record_batch().schema();
        let actual_slots = chunk.chunk_schema().slots();
        let build = self.declaration.build_layout();
        let frozen = build.schema();
        self.control.checkpoint(0)?;
        if !chunk.chunk_schema().is_typed()
            || actual.metadata() != frozen.metadata()
            || actual.fields().len() != frozen.fields().len()
            || actual_slots.len() != build.slots().len()
        {
            return Err(build_contract(
                "nested-loop payload differs from its frozen build layout",
            ));
        }
        for (column, (actual_slot, array)) in actual_slots.iter().zip(chunk.columns()).enumerate() {
            self.control.checkpoint(1)?;
            // Exchange may widen an Arrow field's nullable flag while retaining
            // the original signed declaration and validating reachable values.
            if actual_slot.slot_id() != build.slots()[column]
                || !arrow_fields_exact_with_nullability_observed(
                    frozen.field(column),
                    actual.field(column),
                    CarrierNullabilityPolicy::Permissive,
                    || self.control.checkpoint(1),
                )?
            {
                return Err(build_contract(
                    "nested-loop payload field differs from its frozen declaration",
                ));
            }
            let ordinal = u32::try_from(column).map_err(|_| {
                build_contract("join build channel exceeds its frozen u32 representation")
            })?;
            let binding = self
                .declaration
                .program
                .channels()
                .channel_type(ProgramChannelSite::Layout {
                    node: self.declaration.node(),
                    role: ProgramChannelLayoutRole::JoinRight,
                    ordinal,
                })
                .ok_or_else(|| {
                    build_contract("nested-loop payload has no original signed channel")
                })?;
            if !actual_slot
                .typed_binding()
                .borrowed()
                .exactly_equals_observed(binding.typed_binding().borrowed(), || {
                    self.control.checkpoint(1)
                })?
            {
                return Err(build_contract(
                    "nested-loop payload binding differs from its frozen declaration",
                ));
            }
            validate_evaluated_argument_observed(
                EvaluatedArgument::Column(array),
                Selection::all(chunk.len()),
                binding,
                &self.control,
            )?;
        }
        Ok(())
    }
    fn frame(&self) -> ExecutionResult<&Arc<JoinBuildFrame>> {
        if let Some(cause) = &self.prepare_failure {
            return Err(cause.clone());
        }
        self.frame
            .as_ref()
            .ok_or_else(|| ConstructionFailure::MissingOwner.into())
    }
    fn fail(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let cause = self.control.project_required_failure(cause);
        self.frame.as_ref().map_or(cause.clone(), |frame| {
            self.slot.map_or_else(
                || frame.fail(cause.clone()),
                |slot| frame.fail_input(slot, cause.clone()),
            )
        })
    }
    fn requires_build_presence(&self) -> bool {
        self.producers
            .as_ref()
            .is_some_and(|producers| producers.requires_build_presence())
    }

    fn end_owned(&mut self) -> ExecutionResult<()> {
        let mut reason = RuntimeFilterProducerFailure::UpstreamUnavailable;
        let disposition: ExecutionResult<()> = (|| {
            if let Some(frame) = &self.frame {
                if let Some(cause) = self.error.error() {
                    self.fail(cause);
                    reason = RuntimeFilterProducerFailure::ExecutionFailed;
                }
                if !self.normal && frame.completion.check().is_ok() {
                    if self.requires_build_presence()
                        || frame.completion.remaining_demand()? != RemainingDemand::Released
                    {
                        reason = RuntimeFilterProducerFailure::ExecutionFailed;
                        return Err(self.fail(build_contract(
                            "join input exited before its normal sealed EOS",
                        )));
                    }
                    frame
                        .inputs
                        .withdraw_input_if_pending(self.slot.ok_or_else(|| {
                            build_contract("join input exit has no installed E slot")
                        })?)?;
                }
            }
            Ok(())
        })();
        #[cfg(novarocks_dev_controls)]
        let _ = self.observe_retained_payload(true);
        // Always destroy actual partial data, including when disposition
        // itself failed. An exit diagnostic is never proof of this destruction.
        self.writer = None;
        self.values = None;
        self.scopes = None;
        let rf = self
            .producers
            .as_mut()
            .map_or(Ok(()), |set| set.fail(reason));
        match (disposition, rf) {
            (Err(first), Err(secondary)) => {
                self.error.report_cleanup(&secondary);
                Err(first)
            }
            (first, second) => first.and(second),
        }
    }
}
impl OperatorLifecycle for JoinInputSinkOperator {
    fn name(&self) -> &str {
        &self.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(Arc::clone(&factory));
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(cause) = &self.prepare_failure {
            return Err(cause.clone());
        }
        if self.frame.is_some() {
            return Ok(());
        }
        let result: ExecutionResult<()> = (|| {
            let schema = self
                .construction
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?
                .create_compiled_chunk_schema(self.declaration.build_layout())?;
            let owner = self.control.construction_owner(&schema)?;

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
            if self.declaration.payload_only() {
                if self.producers.is_some() {
                    return Err(build_contract(
                        "nested-loop payload input cannot publish a keyed runtime filter",
                    ));
                }
                self.schema = Some(schema);
                self.frame = Some(frame);
                return Ok(());
            }
            let ProgramNodeKind::Join { condition, .. } =
                self.declaration.program.graph().nodes()[self.declaration.node().index()].kind()
            else {
                return Err(build_contract("join input has no original condition"));
            };
            let mut sites = funded_vec(owner.as_ref(), condition.scope_keys().len())?;
            let mut bindings = funded_vec(owner.as_ref(), condition.scope_keys().len())?;
            for key in condition.scope_keys() {
                let site = key.build;
                bindings.push(root_value_type(&self.declaration.program, site)?);
                sites.push(site);
            }
            self._prepared_storage = Some(owner.storage_lifetime());
            self.scope_sites = sites;
            self.scope_bindings = bindings;
            self.schema = Some(schema);
            self.frame = Some(frame);
            Ok(())
        })();
        if let Err(cause) = &result {
            self.prepare_failure = Some(self.control.project_required_failure(cause.clone()));
        }
        result.map_err(|cause| self.control.project_required_failure(cause))
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        #[cfg(novarocks_dev_controls)]
        {
            self.diagnostics =
                crate::runtime::writer_diagnostics::WriterDiagnostics::from_runtime(state);
        }
        Ok(())
    }
    fn activate(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        let frame = self.frame()?;
        let schema = self
            .schema
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = self.control.construction_owner(schema)?;

        let work = BulkWork {
            owner: owner.as_ref(),
            allocator: AggregateAllocator(self.control.state_host()),
            host: self
                .control
                .allocator()
                .ok_or(ConstructionFailure::MissingOwner)?,
            control: &self.control,
        };
        frame
            .activate(&work, self.control.query_memory())
            .map_err(|cause| frame.fail(cause))?;
        if let (Some(producers), Some(count)) = (&mut self.producers, self.producer_count) {
            producers.bind(count)?;
        }
        Ok(())
    }
    fn begin_exit(&mut self, _: ExitReason) -> ExecutionResult<()> {
        self.end_owned()
    }
}
impl InputEncodingPolicy for JoinInputSinkOperator {}
impl SinkKernel for JoinInputSinkOperator {
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        if let Some(cause) = &self.prepare_failure {
            return Err(cause.clone());
        }
        Ok(None)
    }
    fn control_observable(&self) -> Option<Arc<crate::runtime::observable::Observable>> {
        self.frame
            .as_ref()
            .map(|frame| frame.completion.observable())
    }
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        let frame = self.frame()?;
        frame.completion.check()?;
        if !self.requires_build_presence()
            && frame.completion.remaining_demand()? == RemainingDemand::Released
        {
            Ok(ControlStep::Withdrawn)
        } else {
            Ok(ControlStep::Active)
        }
    }
    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_chunk();
        let rows = u64::try_from(chunk.len())
            .map_err(|_| build_contract("join input row count exceeds its original u64 counter"))?;
        let frame = Arc::clone(self.frame()?);
        let result: ExecutionResult<()> = frame.publication().run(|| {
            if self.normal {
                return Err(build_contract("join input accepted data after normal EOS"));
            }
            frame.completion.check()?;
            let schema = self
                .schema
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let owner = self.control.construction_owner(schema)?;

            let host = self
                .control
                .allocator()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let work = frame.build_work(BulkWork {
                owner: owner.as_ref(),
                allocator: AggregateAllocator(self.control.state_host()),
                host,
                control: &self.control,
            });
            if self.declaration.payload_only() {
                self.validate_payload(&chunk)?;
                if self.writer.is_none() {
                    self.writer = Some(InputRunWriter::new(
                        &frame.domains,
                        B3RunId::from_input_slot(
                            self.slot.ok_or_else(|| {
                                build_contract("join input has no installed E slot")
                            })?,
                            self.declaration.participants.inputs,
                        )?,
                        self.declaration.requires_payload(),
                        &work,
                    )?);
                }
                let member = if let super::super::build_state::ProjectionDomains::NestedLoop {
                    member: Some(spec),
                } = &frame.domains
                {
                    let ProgramNodeKind::NestedLoopJoin {
                        member: Some(member),
                        ..
                    } = self.declaration.program.graph().nodes()[self.declaration.node().index()]
                        .kind()
                    else {
                        return Err(build_contract("nested-loop member has no build expression"));
                    };
                    instances(
                        &mut self.values,
                        &self.declaration.program,
                        &[member.build],
                        &self.control,
                    )?;
                    let instance = &mut self.values.as_mut().expect("build member instance")[0];
                    let value = evaluate_rows(
                        instance,
                        member.build,
                        &chunk_evaluation_batch(&chunk, &self.control),
                        novarocks_functions::Selection::all(chunk.len()),
                        &self.control,
                    )?;
                    Some((spec, value))
                } else {
                    None
                };
                self.writer
                    .as_mut()
                    .expect("actual payload E writer")
                    .push_payload(&chunk, member, &work)?;
                return Ok(());
            }
            let plan = self.declaration.hash_plan()?;
            instances(
                &mut self.values,
                &self.declaration.program,
                &plan.build_sites,
                &self.control,
            )?;
            let batch = chunk_evaluation_batch(&chunk, &self.control);
            let rows = novarocks_functions::Selection::all(chunk.len());
            let mut values = funded_vec(owner.as_ref(), plan.build_sites.len())?;
            for (instance, site) in self
                .values
                .as_mut()
                .expect("actual value instances")
                .iter_mut()
                .zip(&plan.build_sites)
            {
                values.push(evaluate_rows(instance, *site, &batch, rows, &self.control)?);
            }
            instances(
                &mut self.scopes,
                &self.declaration.program,
                &self.scope_sites,
                &self.control,
            )?;
            let mut scopes = funded_vec(owner.as_ref(), self.scope_sites.len())?;
            for (instance, site) in self
                .scopes
                .as_mut()
                .expect("actual scope instances")
                .iter_mut()
                .zip(&self.scope_sites)
            {
                scopes.push(evaluate_rows(instance, *site, &batch, rows, &self.control)?);
            }
            if self.writer.is_none() {
                self.writer = Some(InputRunWriter::new(
                    &frame.domains,
                    B3RunId::from_input_slot(
                        self.slot
                            .ok_or_else(|| build_contract("join input has no installed E slot"))?,
                        self.declaration.participants.inputs,
                    )?,
                    self.declaration.requires_payload(),
                    &work,
                )?);
            }
            // Capture construction performs source continuation exactly once.
            // Do not wrap this work in a second source_key_owner.
            let values_projection = EvaluatedKeyProjection {
                arrays: &values,
                bindings: &plan.build_key_bindings,
            };
            let page = if matches!(
                &frame.domains,
                super::super::build_state::ProjectionDomains::Ordinary { .. }
            ) {
                EvaluatedJoinKeyPage::Ordinary(values_projection)
            } else {
                EvaluatedJoinKeyPage::Naa {
                    scope: EvaluatedKeyProjection {
                        arrays: &scopes,
                        bindings: &self.scope_bindings,
                    },
                    values: values_projection,
                }
            };
            let mut conversions = ValueConversionContext::default();
            self.writer
                .as_mut()
                .expect("actual E writer")
                .push_evaluated(&chunk, page, &mut conversions, &work)?;
            #[cfg(novarocks_dev_controls)]
            if let Some(rows) = self.observe_retained_payload(false) {
                self.observed_retained_rows = rows;
            }
            if let Some(producers) = &mut self.producers {
                producers.submit_build_input(&values, chunk.len())?;
            }
            Ok(())
        });
        if let Err(cause) = result {
            let cause = self.fail(cause);
            ctx.report_failure(cause.clone());
            return Err(cause);
        }
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        if let Some(cause) = &self.prepare_failure {
            return Err(cause.clone());
        }
        if self.normal {
            return Ok(SinkStep::new(NextStep::Finished, 0));
        }
        let frame = Arc::clone(self.frame()?);
        let result: ExecutionResult<()> = frame.publication().run(|| {
            let schema = self
                .schema
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?;
            let owner = self.control.construction_owner(schema)?;

            let work = frame.build_work(BulkWork {
                owner: owner.as_ref(),
                allocator: AggregateAllocator(self.control.state_host()),
                host: self
                    .control
                    .allocator()
                    .ok_or(ConstructionFailure::MissingOwner)?,
                control: &self.control,
            });
            if self.writer.is_none() {
                self.writer = Some(InputRunWriter::new(
                    &frame.domains,
                    B3RunId::from_input_slot(
                        self.slot.ok_or_else(|| {
                            build_contract("join input finish has no installed E slot")
                        })?,
                        self.declaration.participants.inputs,
                    )?,
                    self.declaration.requires_payload(),
                    &work,
                )?);
            }
            #[cfg(novarocks_dev_controls)]
            let _ = self.observe_retained_payload(true);
            let receipt = self.writer.as_mut().expect("actual E writer").seal(&work)?;
            let presence_required = self.requires_build_presence();
            if !presence_required && let Some(producers) = &mut self.producers {
                ctx.check_publication()?;
                producers.finish()?;
            }
            frame.inputs.normal_input_checked(
                self.slot
                    .ok_or_else(|| build_contract("join input finish has no installed E slot"))?,
                receipt,
                frame.publication(),
            )?;
            if presence_required && let Some(producers) = &mut self.producers {
                ctx.check_publication()?;
                producers.finish()?;
            }
            self.writer = None;
            self.normal = true;
            Ok(())
        });
        if let Err(cause) = result {
            let cause = self.fail(cause);
            ctx.report_failure(cause.clone());
            return Err(cause);
        }
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}
