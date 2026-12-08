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

//! The `TableFinish` operator: the single-owner write completion data plane.
//!
//! One driver on one Root BE consumes every writer row that arrives through the
//! gather Exchange. It validates each row's shape against the frozen relation,
//! checks the target ordinal against the sealed set, hands the canonical bytes
//! to the validator port for a structural check, and tracks the retained bytes.
//! Output batches respect framing. The operator reports resource refusals
//! without truncating its input.
//!
//! Nothing is emitted before every sender reaches EOS: a prepared write set is
//! complete or it does not exist. On abort the buffered fragments are released
//! immediately rather than held until the driver is dropped.
//!
//! Design: ADR-0136 (docs/adr/ADR-0136-ordinary-aggregate-statistics-dataflow.md)

pub(crate) mod logical_input;

use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

use super::table_finish_failure::{
    FinishArrowOperation, FinishContractSite, FinishOutputBound, finish_arrow, finish_contract,
};
fn finish_connector(source: novarocks_spi::connector::ConnectorError) -> ExecutionFailure {
    crate::runtime::task::connector_failure::ConnectorCallFailure::new(
        crate::runtime::task::connector_failure::ConnectorOperation::ValidateWriteRelation,
        source,
    )
    .into()
}

#[cfg(test)]
use std::collections::BTreeMap;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{
    Array, ArrayRef, BinaryBuilder, BooleanArray, Int8Array, Int32Array, Int64Array, new_null_array,
};
use arrow::compute::filter_record_batch;
use arrow::datatypes::DataType;
#[cfg(test)]
use arrow::datatypes::{Field, Schema};
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;

use novarocks_spi::connector::MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES;
use novarocks_spi::connector::write_stack::{
    RootRowKind, RootWriteResultRowShape, WriteRowCountAccumulator, WriteTargetOrdinal,
    WriterRowKind, row_count_from_wire, row_count_to_wire, target_ordinal_from_wire,
    target_ordinal_to_wire, validate_artifact_draft_nested_values, validate_root_write_result_row,
    validate_writer_multiplex_row,
};

use crate::exec::chunk::Chunk;
#[cfg(test)]
use crate::exec::chunk::ChunkSchema;
use crate::exec::node::table_finish::TableFinishRuntimeBinding;
#[cfg(test)]
use crate::exec::node::table_write_relation::WriterMultiplexRelationSchema;
use crate::exec::node::table_write_relation::{
    ConnectorCommitFragmentCarrierValidator, RootWriteResultRelationSchema,
    RootWriteResultRelationTemplate, WriterMultiplexRelationTemplate, WriterRelationPreparation,
};
#[cfg(novarocks_dev_controls)]
use crate::exec::node::table_write_relation::{
    TableWriteAggregateBoundary, TableWriteAggregateFaultHook,
};
use crate::exec::operators::blocked_duration::BlockedDuration;
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
use crate::exec::operators::table_writer::TableWriteRelationColumns;
use crate::exec::pipeline::driver_step::DriverStep;
use crate::exec::pipeline::input::{PreparedInput, RawInput};
use crate::exec::pipeline::operator::{InputConstructionFactory, InputEncodingPolicy, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::shape::{ControlStep, HydrateInput, Transform, TransformKernel};
use crate::exec::pipeline::shape::{Source, SourceKernel, child::ChildStep};
use crate::exec::pipeline::step::{AdmissionNext, WaitFact, WaitReason};
use crate::exec::pipeline::step::{NextStep, StepResult};
use crate::runtime::mem_tracker::{MemTracker, TrackedBytes};
use crate::runtime::profile::{OperatorProfiles, ProfileUnit};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};

#[derive(Clone, Debug, Default)]
struct FinishCoverageCalls(Vec<(novarocks_types::SlotId, novarocks_types::SlotId)>);
impl FinishCoverageCalls {
    fn len(&self) -> usize {
        self.0.len()
    }
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    fn iter(
        &self,
    ) -> impl Iterator<Item = (novarocks_types::SlotId, novarocks_types::SlotId)> + '_ {
        self.0.iter().copied()
    }
}

/// The slot facts a finish's statistics are checked against: each final
/// call's intermediate input and final output channel, in call order, and
/// each grouped Unpivot mapping's target and the final output it reads.
/// Coverage, completeness and channel mapping are judged from these alone,
/// identically for every statistics owner.
#[derive(Clone, Debug, Default)]
pub(crate) struct FinishStatisticsCoverage {
    calls: FinishCoverageCalls,
    mappings: Option<Vec<(u32, novarocks_types::SlotId)>>,
}

impl FinishStatisticsCoverage {
    pub(crate) fn new(
        calls: Vec<(novarocks_types::SlotId, novarocks_types::SlotId)>,
        mappings: Option<Vec<(u32, novarocks_types::SlotId)>>,
    ) -> Self {
        Self {
            calls: FinishCoverageCalls(calls),
            mappings,
        }
    }
}

/// The compiled owner of a finish's statistics supplies the
/// final aggregate over every `AGGREGATE_PARTIAL` row and the grouped Unpivot
/// of each batch that aggregate emits.
pub(crate) trait FinishStatisticsFactory: Send + Sync {
    /// The final aggregate. It takes the finish's filtered `AGGREGATE_PARTIAL`
    /// rows and emits each target group's final values once.
    fn final_aggregate(
        &self,
        state: &RuntimeState,
        factory: &dyn InputConstructionFactory,
    ) -> ExecutionResult<Box<dyn Operator>>;

    /// The grouped Unpivot of one final aggregate batch, emitting Root
    /// artifact rows.
    fn grouped_unpivot(
        &self,
        control: &RuntimeKernelControl,
        final_chunk: Chunk,
        writer_schema: &crate::exec::chunk::ChunkSchema,
        root_schema: crate::exec::chunk::ChunkSchemaRef,
        tracker: Option<Arc<MemTracker>>,
        factory: Arc<dyn InputConstructionFactory>,
    ) -> ExecutionResult<Box<dyn GroupedUnpivotSource>>;
}

/// The Root artifact rows of one final aggregate batch, one target at a time.
pub(crate) trait GroupedUnpivotSource: Operator {
    fn visit_targets(
        &self,
        visit: &mut dyn FnMut(u32) -> ExecutionResult<()>,
    ) -> ExecutionResult<()>;
}
pub(crate) trait GroupedUnpivotKernel: SourceKernel + OperatorLifecycle {
    fn visit_targets(
        &self,
        visit: &mut dyn FnMut(u32) -> ExecutionResult<()>,
    ) -> ExecutionResult<()>;
}
impl<K: GroupedUnpivotKernel> GroupedUnpivotSource for Source<K> {
    fn visit_targets(
        &self,
        visit: &mut dyn FnMut(u32) -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        self.kernel().visit_targets(visit)
    }
}
struct GroupedOutput {
    child: ChildStep,
    next: NextStep,
    retiring: bool,
}
impl GroupedOutput {
    fn new(
        operator: Box<dyn GroupedUnpivotSource>,
        observable: Arc<Observable>,
        failures: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let mut child = ChildStep::new(operator, observable);
        child.bind_failure_port(failures)?;
        child.prepare()?;
        Ok(Self {
            child,
            next: NextStep::Runnable,
            retiring: false,
        })
    }
    fn step(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let NextStep::Wait(wait) = &self.next
            && !wait.is_ready()
        {
            return Ok(StepResult::new(None, self.next.clone(), 0));
        }
        if self.retiring {
            self.next = self.child.retire(ctx)?;
            return Ok(StepResult::new(None, self.next.clone(), 0));
        }
        let output = self.child.advance(ctx)?;
        if self.child.is_complete() {
            self.retiring = true;
            self.next = NextStep::Runnable;
        } else {
            self.next = self.child.work_next();
            if matches!(self.next, NextStep::NeedInput) {
                return Err(crate::exec::pipeline::shape::source_contract_failure(
                    crate::exec::pipeline::shape::SourceContractFailure::RequestedInput,
                ));
            }
        }
        Ok(StepResult::new(output, self.next.clone(), 0))
    }
}

/// Construction state only; type meaning remains in the frozen template.
#[derive(Clone)]
enum RootSchemaPreparation {
    Compiled {
        template: RootWriteResultRelationTemplate,
        prepared: Option<RootWriteResultRelationSchema>,
    },
}

impl RootSchemaPreparation {
    fn is_compiled(&self) -> bool {
        matches!(self, Self::Compiled { .. })
    }

    fn prepared(&self) -> Option<&RootWriteResultRelationSchema> {
        match self {
            Self::Compiled { prepared, .. } => prepared.as_ref(),
        }
    }

    fn prepare(
        &mut self,
        factory: Option<&Arc<dyn InputConstructionFactory>>,
    ) -> ExecutionResult<()> {
        let Self::Compiled { template, prepared } = self;
        if prepared.is_none() {
            let factory = factory
                .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
            let schema = factory.create_compiled_chunk_schema(template.layout())?;
            // Publish only after the complete template/slot check succeeds.
            *prepared = Some(template.bind_created_schema(schema)?);
        }
        Ok(())
    }
}

/// Factory for the single-driver table finish operator.
pub struct TableFinishOperatorFactory {
    name: String,
    expected_targets: Arc<Vec<WriteTargetOrdinal>>,
    fragment_validator: Arc<dyn ConnectorCommitFragmentCarrierValidator>,
    writer_schema: WriterRelationPreparation,
    root_schema: RootSchemaPreparation,
    coverage: FinishStatisticsCoverage,
    statistics: Option<Arc<dyn FinishStatisticsFactory>>,
    #[cfg(novarocks_dev_controls)]
    aggregate_guard: Arc<dyn TableWriteAggregateFaultHook>,
}

impl TableFinishOperatorFactory {
    fn new_core(
        node_id: i32,
        expected_targets: Vec<WriteTargetOrdinal>,
        writer_schema: WriterRelationPreparation,
        root_schema: RootSchemaPreparation,
        binding: &TableFinishRuntimeBinding,
    ) -> ExecutionResult<Self> {
        novarocks_spi::connector::write_stack::validate_query_target_ordinals(&expected_targets)
            .map_err(finish_connector)?;
        let name = if node_id >= 0 {
            format!("TABLE_FINISH (id={node_id})")
        } else {
            "TABLE_FINISH".to_string()
        };
        let coverage = FinishStatisticsCoverage::default();
        Ok(Self {
            name,
            expected_targets: Arc::new(expected_targets),
            fragment_validator: Arc::clone(&binding.fragment_validator),
            writer_schema,
            root_schema,
            coverage,
            statistics: None,
            #[cfg(novarocks_dev_controls)]
            aggregate_guard: Arc::clone(&binding.aggregate_guard),
        })
    }

    /// A compiled finish over the program's positional relations. Its
    /// statistics, if any, are the compiled owner's, checked against its
    /// coverage facts. No process function set or expression arena is consulted.
    pub(crate) fn new_compiled(
        node_id: i32,
        expected_targets: Vec<WriteTargetOrdinal>,
        writer_schema: WriterMultiplexRelationTemplate,
        root_template: RootWriteResultRelationTemplate,
        statistics: Option<(FinishStatisticsCoverage, Arc<dyn FinishStatisticsFactory>)>,
        binding: &TableFinishRuntimeBinding,
    ) -> ExecutionResult<Self> {
        let mut factory = Self::new_core(
            node_id,
            expected_targets,
            WriterRelationPreparation::compiled(writer_schema),
            RootSchemaPreparation::Compiled {
                template: root_template,
                prepared: None,
            },
            binding,
        )?;
        if let Some((coverage, statistics)) = statistics {
            factory.coverage = coverage;
            factory.statistics = Some(statistics);
        }
        Ok(factory)
    }

    fn create_operator(&self, dop: i32, driver_id: i32) -> TableFinishStep {
        Transform::hydrating(self.create_kernel(dop, driver_id))
    }
    fn create_kernel(&self, dop: i32, driver_id: i32) -> TableFinishOperator {
        // The builder creates this factory's pipeline at DOP 1, converging every
        // writer input into it first, so any other degree of parallelism means
        // the plan and the pipeline disagree about who owns the complete
        // prepared write set. A second driver would each see a partial set and
        // each believe it was complete, so fail closed at `prepare` rather than
        // silently aggregating a partial set per driver.
        let parallelism_error = (dop != 1 || driver_id != 0).then(|| {
            finish_contract(FinishContractSite::Binding, format_args!(
                "table finish must run at DOP 1 on a single driver, but was created with dop={dop} driver_id={driver_id}"
            ))
        });
        TableFinishOperator {
            name: self.name.clone(),
            expected_targets: Arc::clone(&self.expected_targets),
            fragment_validator: Arc::clone(&self.fragment_validator),
            writer_schema: self.writer_schema.clone(),
            root_schema: self.root_schema.clone(),
            coverage: self.coverage.clone(),
            statistics: self.statistics.clone(),
            #[cfg(novarocks_dev_controls)]
            aggregate_guard: Arc::clone(&self.aggregate_guard),
            channel_to_call: self
                .writer_schema
                .slots()
                .iter()
                .skip(novarocks_spi::connector::write_stack::WRITE_RELATION_COLUMN_COUNT)
                .map(|slot| {
                    self.coverage
                        .calls
                        .iter()
                        .position(|(input, _)| input == *slot)
                })
                .collect(),
            parallelism_error,
            rows: WriteRowCountAccumulator::new(),
            logical_rows: None,
            delete_verification: None,
            fragments: Vec::new(),
            aggregate: None,
            construction: None,
            aggregate_coverage: HashMap::new(),
            final_groups_seen: HashSet::new(),
            grouped_unpivot: None,
            prefix_output: None,
            phase: FinishPhase::Consuming,
            mem_tracker: None,
            fragment_tracker: None,
            output_tracker: None,
            profiles: None,
            runtime_error: None,
            grouped_control: None,
            final_aggregate_blocked_time: BlockedDuration::default(),
            source_observable: Arc::new(Observable::new()),
            input: None,
            pending_rows: 0,
        }
    }
}

impl OperatorFactory for TableFinishOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(self.create_operator(dop, driver_id))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FinishPhase {
    Consuming,
    Finalizing,
    Producing,
    Failed,
    Finished,
}

struct BufferedFragment {
    target: WriteTargetOrdinal,
    bytes: Vec<u8>,
    _accounting: Option<TrackedBytes>,
}

/// Streams the non-statistics Root prefix without materializing a second copy
/// of the complete prepared write set. The summary is its own first batch;
/// prepared fragments then move through bounded, byte-aware batches.
struct PrefixOutputCursor {
    row_count_rows: Option<i64>,
    delete_verification: Option<novarocks_result_types::DeleteVerificationCounts>,
    fragments: VecDeque<BufferedFragment>,
    root_schema: crate::exec::chunk::ChunkSchemaRef,
    tracker: Option<Arc<MemTracker>>,
}

impl PrefixOutputCursor {
    fn try_new(
        rows: u64,
        delete_verification: Option<novarocks_result_types::DeleteVerificationCounts>,
        fragments: Vec<BufferedFragment>,
        root_schema: crate::exec::chunk::ChunkSchemaRef,
        tracker: Option<Arc<MemTracker>>,
    ) -> ExecutionResult<Self> {
        let row_count_rows = row_count_to_wire(rows).map_err(finish_connector)?;
        validate_root_write_result_row(
            RootRowKind::RowCount,
            RootWriteResultRowShape {
                row_count: Some(row_count_rows),
                ..RootWriteResultRowShape::default()
            },
        )
        .map_err(finish_connector)?;
        Ok(Self {
            row_count_rows: Some(row_count_rows),
            delete_verification,
            fragments: fragments.into(),
            root_schema,
            tracker,
        })
    }

    fn has_output(&self) -> bool {
        self.row_count_rows.is_some()
            || self.delete_verification.is_some()
            || !self.fragments.is_empty()
    }

    fn is_finished(&self) -> bool {
        !self.has_output()
    }

    fn pull(&mut self) -> ExecutionResult<Option<Chunk>> {
        if let Some(row_count_rows) = self.row_count_rows.take() {
            let root_arrow = self.root_schema.arrow_schema_ref();
            let batch = RecordBatch::try_new(
                root_arrow,
                vec![
                    Arc::new(Int8Array::from(vec![RootRowKind::RowCount.to_wire()])) as ArrayRef,
                    new_null_array(self.root_schema.arrow_schema_ref().field(1).data_type(), 1),
                    Arc::new(Int64Array::from(vec![Some(row_count_rows)])),
                    new_null_array(self.root_schema.arrow_schema_ref().field(3).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(4).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(5).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(6).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(7).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(8).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(9).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(10).data_type(), 1),
                    new_null_array(self.root_schema.arrow_schema_ref().field(11).data_type(), 1),
                ],
            )
            .map_err(|error| finish_arrow(FinishArrowOperation::RowCount, error))?;
            return self.track_batch(batch).map(Some);
        }
        if let Some(verification) = self.delete_verification.take() {
            let (counts, fingerprint) = verification.into_wire();
            let schema = self.root_schema.arrow_schema_ref();
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
            columns.extend((0..8).map(|ordinal| {
                if ordinal == 0 {
                    Arc::new(Int8Array::from(vec![
                        RootRowKind::DeleteVerification.to_wire(),
                    ])) as ArrayRef
                } else {
                    new_null_array(schema.field(ordinal).data_type(), 1)
                }
            }));
            columns.extend(
                counts
                    .into_iter()
                    .map(|count| Arc::new(Int64Array::from(vec![count])) as ArrayRef),
            );
            columns.push(Arc::new(arrow::array::FixedSizeBinaryArray::new(
                16,
                arrow::buffer::Buffer::from_vec(fingerprint.to_vec()),
                None,
            )));
            let batch = RecordBatch::try_new(schema, columns)
                .map_err(|error| finish_arrow(FinishArrowOperation::DeleteVerification, error))?;
            return self.track_batch(batch).map(Some);
        }
        if self.fragments.is_empty() {
            return Ok(None);
        }

        // Select a bounded candidate before copying any Binary values. The
        // conservative fixed allowance covers validity/offset buffers and IPC
        // framing; an exact retained/logical/IPC check below is authoritative.
        const FIXED_BATCH_ALLOWANCE: usize = 16 * 1024;
        const PER_ROW_ALLOWANCE: usize = 256;
        let mut selected = 0usize;
        let mut selected_payload = 0usize;
        for fragment in &self.fragments {
            let next_payload = selected_payload
                .checked_add(fragment.bytes.len())
                .ok_or_else(|| {
                    crate::exec::pipeline::operator::ConstructionFailure::Resource(novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic)
                })?;
            let next_rows = selected + 1;
            let estimate = FIXED_BATCH_ALLOWANCE
                .saturating_add(next_payload)
                .saturating_add(next_rows.saturating_mul(PER_ROW_ALLOWANCE));
            if estimate > MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES {
                break;
            }
            selected = next_rows;
            selected_payload = next_payload;
        }
        if selected == 0 {
            return Err(ExecutionFailure::from_domain(FinishOutputBound {
                required: None,
                limit: MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
            }));
        }

        // The conservative estimate should normally fit on the first attempt.
        // Retrying with a smaller prefix keeps even unusual Arrow/IPC overhead
        // bounded to one candidate batch instead of copying the complete set.
        loop {
            let batch = self.build_fragment_batch(selected)?;
            let size = root_output_size(&batch, self.tracker.as_ref())?;
            if size <= MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES {
                let output = self.track_batch(batch)?;
                for _ in 0..selected {
                    let _released = self
                        .fragments
                        .pop_front()
                        .expect("selected fragments remain buffered until output admission");
                }
                return Ok(Some(output));
            }
            if selected == 1 {
                return Err(ExecutionFailure::from_domain(FinishOutputBound {
                    required: Some(size),
                    limit: MAX_CONNECTOR_STATISTICS_RESULT_BATCH_BYTES,
                }));
            }
            selected = selected.div_ceil(2);
        }
    }

    fn build_fragment_batch(&self, rows: usize) -> ExecutionResult<RecordBatch> {
        let mut kinds = Vec::with_capacity(rows);
        let mut ordinals = Vec::with_capacity(rows);
        let mut payloads = BinaryBuilder::new();
        for fragment in self.fragments.iter().take(rows) {
            let target = target_ordinal_to_wire(fragment.target);
            validate_root_write_result_row(
                RootRowKind::PreparedFragment,
                RootWriteResultRowShape {
                    target: Some(target),
                    fragment_len: Some(fragment.bytes.len()),
                    ..RootWriteResultRowShape::default()
                },
            )
            .map_err(finish_connector)?;
            kinds.push(RootRowKind::PreparedFragment.to_wire());
            ordinals.push(Some(target));
            payloads.append_value(&fragment.bytes);
        }
        let root_arrow = self.root_schema.arrow_schema_ref();
        RecordBatch::try_new(
            root_arrow,
            vec![
                Arc::new(Int8Array::from(kinds)) as ArrayRef,
                Arc::new(Int32Array::from(ordinals)),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(2).data_type(),
                    rows,
                ),
                Arc::new(payloads.finish()),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(4).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(5).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(6).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(7).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(8).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(9).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(10).data_type(),
                    rows,
                ),
                new_null_array(
                    self.root_schema.arrow_schema_ref().field(11).data_type(),
                    rows,
                ),
            ],
        )
        .map_err(|error| finish_arrow(FinishArrowOperation::Fragment, error))
    }

    fn track_batch(&self, batch: RecordBatch) -> ExecutionResult<Chunk> {
        let mut output = Chunk::try_new_with_chunk_schema(batch, Arc::clone(&self.root_schema))?;
        if let Some(tracker) = self.tracker.as_ref() {
            output
                .try_transfer_to(tracker)
                .map_err(ExecutionFailure::from_domain)?;
        }
        Ok(output)
    }
}

fn root_output_size(
    batch: &RecordBatch,
    tracker: Option<&Arc<MemTracker>>,
) -> ExecutionResult<usize> {
    let retained = batch.get_array_memory_size();
    let logical = crate::exec::chunk::record_batch_bytes(batch);
    let mut encoded = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut encoded, &batch.schema())
            .map_err(|error| finish_arrow(FinishArrowOperation::Encoding, error))?;
        writer
            .write(batch)
            .map_err(|error| finish_arrow(FinishArrowOperation::Encoding, error))?;
        writer
            .finish()
            .map_err(|error| finish_arrow(FinishArrowOperation::Encoding, error))?;
    }
    let _encoded_accounting = tracker
        .map(|tracker| {
            TrackedBytes::try_new(encoded.capacity(), Arc::clone(tracker))
                .map_err(ExecutionFailure::from_domain)
        })
        .transpose()?;
    Ok(retained.max(logical).max(encoded.len()))
}

type TableFinishStep = Transform<TableFinishOperator, HydrateInput>;

struct TableFinishOperator {
    name: String,
    expected_targets: Arc<Vec<WriteTargetOrdinal>>,
    fragment_validator: Arc<dyn ConnectorCommitFragmentCarrierValidator>,
    writer_schema: WriterRelationPreparation,
    root_schema: RootSchemaPreparation,
    coverage: FinishStatisticsCoverage,
    statistics: Option<Arc<dyn FinishStatisticsFactory>>,
    #[cfg(novarocks_dev_controls)]
    aggregate_guard: Arc<dyn TableWriteAggregateFaultHook>,
    channel_to_call: Vec<Option<usize>>,
    parallelism_error: Option<ExecutionFailure>,
    rows: WriteRowCountAccumulator,
    // Set only by the finish-owned logical input after both inputs reach EOS.
    logical_rows: Option<novarocks_local_program::LogicalChangeCounts>,
    delete_verification: Option<novarocks_result_types::DeleteVerificationCounts>,
    fragments: Vec<BufferedFragment>,
    aggregate: Option<ChildStep>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    aggregate_coverage: HashMap<u32, Vec<bool>>,
    final_groups_seen: HashSet<u32>,
    grouped_unpivot: Option<GroupedOutput>,
    prefix_output: Option<PrefixOutputCursor>,
    phase: FinishPhase,
    mem_tracker: Option<Arc<MemTracker>>,
    fragment_tracker: Option<Arc<MemTracker>>,
    output_tracker: Option<Arc<MemTracker>>,
    profiles: Option<OperatorProfiles>,
    runtime_error: Option<Arc<RuntimeErrorState>>,
    grouped_control: Option<RuntimeKernelControl>,
    final_aggregate_blocked_time: BlockedDuration,
    source_observable: Arc<Observable>,
    input: Option<Chunk>,
    pending_rows: u64,
}

impl TableFinishOperator {
    fn prepared_root_schema(&self) -> ExecutionResult<&RootWriteResultRelationSchema> {
        self.root_schema.prepared().ok_or_else(|| {
            crate::exec::pipeline::operator::ConstructionFailure::InvalidSource(
                "compiled TableFinish root schema was not prepared".to_string(),
            )
            .into()
        })
    }

    fn install_aggregate(&mut self, aggregate: Box<dyn Operator>) -> ExecutionResult<()> {
        let mut child = ChildStep::new(aggregate, self.source_observable.clone());
        child.bind_failure_port(self.runtime_error.as_ref().cloned().ok_or_else(|| {
            finish_contract(
                FinishContractSite::Binding,
                "table finish final child has no original runtime failure binding",
            )
        })?)?;
        child.prepare()?;
        self.aggregate = Some(child);
        Ok(())
    }
    fn begin_aggregate_exit(&mut self) -> ExecutionResult<()> {
        if let Some(aggregate) = self.aggregate.as_mut() {
            aggregate.begin_exit()?;
        }
        Ok(())
    }
    fn close_aggregate(&mut self) -> ExecutionResult<()> {
        if let Some(aggregate) = self.aggregate.as_mut() {
            aggregate.close()?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn install_grouped_unpivot(
        &mut self,
        driver: impl GroupedUnpivotKernel + 'static,
        failures: Arc<RuntimeErrorState>,
    ) {
        self.grouped_unpivot = Some(
            GroupedOutput::new(
                Box::new(Source::new(driver)),
                self.source_observable.clone(),
                failures,
            )
            .unwrap(),
        );
    }

    fn install_grouped_unpivot_source(
        &mut self,
        driver: Box<dyn GroupedUnpivotSource>,
    ) -> ExecutionResult<()> {
        let failures = self.runtime_error.as_ref().cloned().ok_or_else(|| {
            finish_contract(
                FinishContractSite::Binding,
                "table finish grouped output has no original runtime failure binding",
            )
        })?;
        self.grouped_unpivot = Some(GroupedOutput::new(
            driver,
            self.source_observable.clone(),
            failures,
        )?);
        Ok(())
    }

    fn release_buffer(&mut self) {
        self.input = None;
        self.fragments.clear();
        self.prefix_output = None;
        if let Some(grouped) = self.grouped_unpivot.as_mut() {
            grouped.child.cancel();
        }
        if self.phase != FinishPhase::Failed {
            self.phase = FinishPhase::Failed;
            if let Some(aggregate) = self.aggregate.as_mut() {
                aggregate.cancel();
            }
        }
        // Preserve both original child owners until their actual exits.
        self.aggregate_coverage.clear();
        self.final_groups_seen.clear();
    }

    fn fail<T>(&mut self, error: impl Into<ExecutionFailure>) -> ExecutionResult<T> {
        let failure = error.into();
        if let Some(signal) = &self.runtime_error {
            signal.set_error(failure.clone());
        }
        self.release_buffer();
        self.phase = FinishPhase::Failed;
        self.finish_final_aggregate_blocked_interval();
        self.sync_metrics();
        Err(failure)
    }

    /// Read one target ordinal off the signed carrier. A negative value is
    /// corrupt data, never a very large unsigned ordinal.
    fn target_in_sealed_set(&self, raw: i32) -> ExecutionResult<WriteTargetOrdinal> {
        let target = target_ordinal_from_wire(raw).map_err(finish_connector)?;
        // An exact set test, not a bound: the query's expected set need not be
        // dense from zero, so "at or below the highest ordinal" would admit a
        // target this query compiled no writer for.
        if !self.expected_targets.contains(&target) {
            return Err(finish_contract(
                FinishContractSite::Relation,
                format_args!(
                    "table finish received a write target ordinal {raw} outside the sealed set of {} targets",
                    self.expected_targets.len()
                ),
            ));
        }
        Ok(target)
    }

    fn accept_row(
        &mut self,
        chunk: &Chunk,
        columns: &TableWriteRelationColumns<'_>,
        row: usize,
    ) -> ExecutionResult<()> {
        if columns.kinds.is_null(row) {
            return Err(finish_contract(
                FinishContractSite::Relation,
                "table finish received a writer row with a null kind",
            ));
        }
        let kind = WriterRowKind::from_wire(columns.kinds.value(row)).map_err(finish_connector)?;
        let row_count = (!columns.row_counts.is_null(row)).then(|| columns.row_counts.value(row));
        let fragment_len =
            (!columns.fragments.is_null(row)).then(|| columns.fragments.value(row).len());
        let auxiliary_non_null = self
            .writer_schema
            .schema()?
            .contract()
            .auxiliary_channels()
            .iter()
            .map(|channel| {
                let slot = novarocks_types::SlotId::new(channel.slot_id());
                let index = chunk
                    .chunk_schema()
                    .index_of(slot)
                    .expect("exact writer schema contains every auxiliary slot");
                !chunk.columns()[index].is_null(row)
            })
            .collect::<Vec<_>>();
        validate_writer_multiplex_row(
            self.writer_schema.schema()?.contract(),
            kind,
            row_count,
            fragment_len,
            &auxiliary_non_null,
        )
        .map_err(finish_connector)?;

        if columns.ordinals.is_null(row) {
            return Err(finish_contract(
                FinishContractSite::Relation,
                "table finish received a writer row with a null write target ordinal",
            ));
        }
        let target = self.target_in_sealed_set(columns.ordinals.value(row))?;

        match kind {
            WriterRowKind::RowCount => {
                let rows = row_count.ok_or_else(|| {
                    finish_contract(
                        FinishContractSite::Relation,
                        "table finish ROW_COUNT row lost its validated row count",
                    )
                })?;
                // The SPI count owner rejects a negative trusted protocol count
                // before it can become the statement's affected row count.
                let rows = row_count_from_wire(rows).map_err(finish_connector)?;
                self.rows.add(rows).map_err(finish_connector)
            }
            WriterRowKind::CommitFragment => {
                let encoded = columns.fragments.value(row);
                self.fragment_validator
                    .validate(target, encoded)
                    .map_err(finish_connector)?;
                let bytes = encoded.to_vec();
                let accounting = self
                    .fragment_tracker
                    .as_ref()
                    .map(|tracker| {
                        TrackedBytes::try_new(bytes.capacity(), Arc::clone(tracker))
                            .map_err(ExecutionFailure::from_domain)
                    })
                    .transpose()?;
                self.fragments.push(BufferedFragment {
                    target,
                    bytes,
                    _accounting: accounting,
                });
                Ok(())
            }
            WriterRowKind::AggregatePartial => {
                if self.coverage.calls.is_empty() {
                    return Err(finish_contract(
                        FinishContractSite::Coverage,
                        "table finish received aggregate partials without a final aggregate plan",
                    ));
                }
                let coverage = self
                    .aggregate_coverage
                    .entry(target.get())
                    .or_insert_with(|| vec![false; self.coverage.calls.len()]);
                for (channel, non_null) in auxiliary_non_null.into_iter().enumerate() {
                    if non_null {
                        let index = self.channel_to_call[channel].ok_or_else(|| {
                            finish_contract(
                                FinishContractSite::Coverage,
                                "table finish writer auxiliary channel has no final aggregate",
                            )
                        })?;
                        coverage[index] = true;
                    }
                }
                Ok(())
            }
        }
    }

    fn validate_coverage(&self) -> ExecutionResult<()> {
        let Some(mappings) = self.coverage.mappings.as_ref() else {
            return if self.coverage.calls.is_empty() {
                Ok(())
            } else {
                Err(finish_contract(
                    FinishContractSite::Coverage,
                    "table finish final aggregates are missing grouped Unpivot",
                ))
            };
        };
        let call_by_output = self
            .coverage
            .calls
            .iter()
            .enumerate()
            .map(|(index, (_, output))| (output, index))
            .collect::<HashMap<_, _>>();
        for (grouping_key, input_value_slot_id) in mappings {
            let call = call_by_output
                .get(input_value_slot_id)
                .copied()
                .ok_or_else(|| {
                    finish_contract(
                        FinishContractSite::Coverage,
                        "table finish grouped Unpivot references an unknown final output",
                    )
                })?;
            if !self
                .aggregate_coverage
                .get(grouping_key)
                .and_then(|coverage| coverage.get(call))
                .copied()
                .unwrap_or(false)
            {
                return Err(finish_contract(
                    FinishContractSite::Coverage,
                    format_args!(
                        "table finish target {} has no non-null aggregate partial for channel {}",
                        grouping_key, call
                    ),
                ));
            }
        }
        Ok(())
    }

    fn filter_aggregate_rows(
        &self,
        chunk: &Chunk,
        partial_rows: &[bool],
    ) -> ExecutionResult<Chunk> {
        let mask = BooleanArray::from(partial_rows.to_vec());
        let batch = filter_record_batch(chunk.record_batch(), &mask)
            .map_err(|error| finish_arrow(FinishArrowOperation::Filter, error))?;
        Ok(Chunk::try_new_with_chunk_schema(
            batch,
            Arc::clone(self.writer_schema.schema()?.chunk_schema()),
        )?)
    }

    fn begin_finalize(&mut self) -> ExecutionResult<()> {
        self.validate_coverage()?;
        self.prefix_output = Some(PrefixOutputCursor::try_new(
            self.logical_rows
                .map_or(self.rows.get(), |counts| counts.affected_rows()),
            self.delete_verification,
            std::mem::take(&mut self.fragments),
            Arc::clone(self.prepared_root_schema()?.chunk_schema()),
            self.output_tracker.as_ref().map(Arc::clone),
        )?);
        let Some(aggregate) = self.aggregate.as_mut() else {
            self.phase = FinishPhase::Producing;
            return Ok(());
        };
        aggregate.finish_input();
        // The child may now be asynchronously finalizing while already
        // producing zero or more ordinary aggregate batches. TableFinish
        // streams those batches instead of imposing a scalar/single-batch ABI.
        self.phase = FinishPhase::Producing;
        Ok(())
    }

    fn start_grouped_unpivot(&mut self, final_chunk: Chunk) -> ExecutionResult<()> {
        let driver: Box<dyn GroupedUnpivotSource> =
            match self.statistics.as_ref() {
                Some(statistics) => statistics.grouped_unpivot(
                    self.grouped_control.as_ref().ok_or(
                        crate::exec::pipeline::operator::ConstructionFailure::MissingOwner,
                    )?,
                    final_chunk,
                    self.writer_schema.schema()?.chunk_schema(),
                    Arc::clone(self.prepared_root_schema()?.chunk_schema()),
                    self.output_tracker.as_ref().map(Arc::clone),
                    Arc::clone(self.construction.as_ref().ok_or(
                        crate::exec::pipeline::operator::ConstructionFailure::MissingOwner,
                    )?),
                )?,
                None => {
                    return Err(
                        crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into(),
                    );
                }
            };
        driver.visit_targets(&mut |target| {
            if !self.final_groups_seen.insert(target) {
                return Err(finish_contract(FinishContractSite::FinalGroups, format_args!("table finish final aggregate produced duplicate target {target} across output batches")));
            }
            Ok(())
        })?;
        self.install_grouped_unpivot_source(driver)
    }

    fn validate_final_groups_complete(&self) -> ExecutionResult<()> {
        let expected = self
            .coverage
            .mappings
            .iter()
            .flatten()
            .map(|(grouping_key, _)| *grouping_key)
            .collect::<HashSet<_>>();
        if expected == self.final_groups_seen {
            return Ok(());
        }
        let missing = expected
            .difference(&self.final_groups_seen)
            .copied()
            .collect::<Vec<_>>();
        let unexpected = self
            .final_groups_seen
            .difference(&expected)
            .copied()
            .collect::<Vec<_>>();
        Err(finish_contract(
            FinishContractSite::FinalGroups,
            format_args!(
                "table finish final aggregate target coverage mismatch: missing={missing:?}, unexpected={unexpected:?}"
            ),
        ))
    }

    fn runtime_error(&self) -> Option<ExecutionFailure> {
        self.runtime_error.as_ref().and_then(|state| state.error())
    }

    fn record_output(&self, output: &Chunk) {
        if let Some(profiles) = self.profiles.as_ref() {
            profiles
                .common
                .counter_add_unit("RootOutputRows", output.len() as i64);
            profiles
                .common
                .counter_add_bytes("RootOutputBytes", output.logical_bytes() as i64);
        }
    }

    fn finish_final_aggregate_blocked_interval(&self) {
        self.final_aggregate_blocked_time.observe(false);
    }

    fn sync_metrics(&self) {
        let Some(profiles) = self.profiles.as_ref() else {
            return;
        };
        profiles.common.counter_set_unit(
            "FinalAggregateBlockedCount",
            i64::try_from(self.final_aggregate_blocked_time.intervals()).unwrap_or(i64::MAX),
        );
        profiles.common.counter_set(
            "FinalAggregateBlockedTime",
            ProfileUnit::TimeNs,
            crate::runtime::profile::clamp_u128_to_i64(
                self.final_aggregate_blocked_time.elapsed_ns(),
            ),
        );
    }
}

/// Validate one grouped Unpivot artifact batch and lift it onto the Root
/// relation: every row is an `ARTIFACT_DRAFT` of its target, with the
/// relation's own carriers.
enum RootArtifactStep {
    Work,
    IdScratch(usize),
    PairScratch(usize),
    Columns,
    KindWrapper,
    ListWrapper,
    MapWrapper,
}

#[cfg(test)]
pub(crate) fn root_artifact_chunk(
    artifact: Chunk,
    root_schema: &crate::exec::chunk::ChunkSchemaRef,
    tracker: Option<&Arc<MemTracker>>,
) -> ExecutionResult<Option<Chunk>> {
    // The explicit legacy adapter shares the exact validation/column body.
    root_artifact_chunk_core(
        artifact,
        root_schema,
        |_| Ok(()),
        |ordinal, rows| {
            Ok(new_null_array(
                root_schema.arrow_schema_ref().field(ordinal).data_type(),
                rows,
            ))
        },
        |_, columns, rows| {
            let batch = RecordBatch::try_new(root_schema.arrow_schema_ref(), columns)
                .map_err(|error| finish_arrow(FinishArrowOperation::Artifact, error))?;
            let mut output = Chunk::try_new_with_chunk_schema(batch, Arc::clone(root_schema))?;
            if let Some(tracker) = tracker {
                output
                    .try_transfer_to(tracker)
                    .map_err(ExecutionFailure::from_domain)?;
            }
            assert_eq!(output.len(), rows);
            Ok(Some(output))
        },
    )
}

pub(crate) fn root_artifact_chunk_with_construction(
    artifact: Chunk,
    root_schema: &crate::exec::chunk::ChunkSchemaRef,
    tracker: Option<&Arc<MemTracker>>,
    factory: &dyn InputConstructionFactory,
    control: &dyn novarocks_functions::KernelEvaluationControl,
) -> ExecutionResult<Option<Chunk>> {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use novarocks_functions::KernelFailure;
    use std::alloc::Layout;
    if artifact.is_empty() {
        return Ok(None);
    }
    if !artifact.chunk_schema().is_typed() || !root_schema.is_typed() {
        return Err(ConstructionFailure::MissingOwner.into());
    }
    // The protocol explicitly widens NULL promises on these existing value
    // roles. It does not infer a domain from the source Arrow carrier.
    for ordinal in [1, 4, 5, 6, 7] {
        let expected = root_schema.slots().get(ordinal).ok_or_else(|| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "Root artifact declaration is absent",
            )
        })?;
        let source = artifact
            .chunk_schema()
            .slot(expected.slot_id())
            .ok_or_else(|| {
                finish_contract(
                    FinishContractSite::RootArtifact,
                    "artifact source declaration is absent",
                )
            })?;
        let source = novarocks_type_contract::FunctionValueType::try_from_typed_binding(
            source.typed_binding().clone(),
        )
        .map_err(ExecutionFailure::from_domain)?;
        let expected = novarocks_type_contract::FunctionValueType::try_from_typed_binding(
            expected.typed_binding().clone(),
        )
        .map_err(ExecutionFailure::from_domain)?;
        if !source.fits_physical_binding_observed(&expected, || control.checkpoint(1))? {
            return Err(finish_contract(
                FinishContractSite::RootArtifact,
                "artifact source differs from its complete Root declaration",
            ));
        }
    }
    let owner = factory.begin_typed_construction(root_schema)?;
    let temporary = factory.begin_typed_construction(root_schema)?;
    root_artifact_chunk_core(
        artifact,
        root_schema,
        |step| {
            let arc = |payload| {
                novarocks_type_contract::owned_resources::layout::arc_layout(payload)
                    .map_err(ConstructionFailure::Resource)
            };
            match step {
                RootArtifactStep::Work => temporary.observe(
                    0,
                    &[],
                    crate::exec::chunk::ArrayNormalizationStep::InspectConstructionWork {
                        units: 1,
                    },
                )?,
                RootArtifactStep::IdScratch(count) => temporary.request(
                    Layout::array::<Option<i32>>(count)
                        .map_err(|_| KernelFailure::ResourceExhausted)?,
                )?,
                RootArtifactStep::PairScratch(count) => temporary.request(
                    Layout::array::<(Option<&str>, Option<&str>)>(count)
                        .map_err(|_| KernelFailure::ResourceExhausted)?,
                )?,
                RootArtifactStep::Columns => owner.request(
                    Layout::array::<ArrayRef>(
                        novarocks_spi::connector::write_stack::ROOT_WRITE_RESULT_COLUMN_COUNT,
                    )
                    .map_err(|_| KernelFailure::ResourceExhausted)?,
                )?,
                RootArtifactStep::KindWrapper => {
                    super::compiled_writer_statistics::grouped_primitive_adoption(
                        owner.as_ref(),
                        control,
                    )?;
                    owner.request(arc(Layout::new::<Int8Array>())?)?;
                }
                RootArtifactStep::ListWrapper => {
                    owner.request(arc(Layout::new::<arrow::array::ListArray>())?)?
                }
                RootArtifactStep::MapWrapper => {
                    owner.request(
                        Layout::array::<ArrayRef>(2)
                            .map_err(|_| KernelFailure::ResourceExhausted)?,
                    )?;
                    owner.request(arc(Layout::new::<arrow::array::MapArray>())?)?;
                }
            }
            Ok(())
        },
        |ordinal, rows| {
            super::compiled_writer_statistics::grouped_null_array(
                root_schema.slots()[ordinal].typed_binding().layout(),
                rows,
                owner.as_ref(),
                control,
            )
        },
        |artifact, columns, rows| {
            let storage = artifact.source_storage_lifetime_observed::<ConstructionFailure>(
                owner.storage_lifetime(),
                |layout| owner.request(layout),
            )?;
            let mut output =
                Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
                    Arc::clone(root_schema),
                    columns,
                    rows,
                    storage,
                    |step| owner.observe(0, &[], step),
                )?;
            if let Some(tracker) = tracker {
                output
                    .try_transfer_to(tracker)
                    .map_err(ConstructionFailure::Memory)?;
            }
            Ok(Some(output))
        },
    )
}

fn root_artifact_chunk_core(
    artifact: Chunk,
    root_schema: &crate::exec::chunk::ChunkSchemaRef,
    mut before: impl FnMut(RootArtifactStep) -> ExecutionResult<()>,
    mut null_array: impl FnMut(usize, usize) -> ExecutionResult<ArrayRef>,
    construct: impl FnOnce(Chunk, Vec<ArrayRef>, usize) -> ExecutionResult<Option<Chunk>>,
) -> ExecutionResult<Option<Chunk>> {
    let rows = artifact.len();
    if rows == 0 {
        return Ok(None);
    }
    let slot = |index: usize| root_schema.slot_ids()[index];
    let target = artifact.column_by_slot_id(slot(1))?;
    let input_fields = artifact.column_by_slot_id(slot(4))?;
    let blob_type = artifact.column_by_slot_id(slot(5))?;
    let body = artifact.column_by_slot_id(slot(6))?;
    let properties = artifact.column_by_slot_id(slot(7))?;
    let input_lists = input_fields
        .as_any()
        .downcast_ref::<arrow::array::ListArray>()
        .ok_or_else(|| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact input_fields is not List<Int32>",
            )
        })?;
    let blob_types = blob_type
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .ok_or_else(|| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact blob_type is not Utf8",
            )
        })?;
    let bodies = body
        .as_any()
        .downcast_ref::<arrow::array::BinaryArray>()
        .ok_or_else(|| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact body is not Binary",
            )
        })?;
    let maps = properties
        .as_any()
        .downcast_ref::<arrow::array::MapArray>()
        .ok_or_else(|| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact properties is not Map<Utf8,Utf8>",
            )
        })?;
    let targets = target
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact target is not Int32",
            )
        })?;
    for row in 0..rows {
        before(RootArtifactStep::Work)?;
        let ids = input_lists
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| {
                finish_contract(
                    FinishContractSite::RootArtifact,
                    "table finish artifact input_fields values are not Int32",
                )
            })?;
        let begin = usize::try_from(input_lists.value_offsets()[row]).map_err(|_| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact input_fields offset is negative",
            )
        })?;
        let end = usize::try_from(input_lists.value_offsets()[row + 1]).map_err(|_| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact input_fields offset is negative",
            )
        })?;
        before(RootArtifactStep::IdScratch(end - begin))?;
        let ids = (begin..end)
            .map(|index| (!ids.is_null(index)).then(|| ids.value(index)))
            .collect::<Vec<_>>();
        let entries = maps.entries();
        let keys = entries
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| {
                finish_contract(
                    FinishContractSite::RootArtifact,
                    "table finish artifact property keys are not Utf8",
                )
            })?;
        let values = entries
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| {
                finish_contract(
                    FinishContractSite::RootArtifact,
                    "table finish artifact property values are not Utf8",
                )
            })?;
        let begin = usize::try_from(maps.value_offsets()[row]).map_err(|_| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact properties offset is negative",
            )
        })?;
        let end = usize::try_from(maps.value_offsets()[row + 1]).map_err(|_| {
            finish_contract(
                FinishContractSite::RootArtifact,
                "table finish artifact properties offset is negative",
            )
        })?;
        before(RootArtifactStep::PairScratch(end - begin))?;
        let pairs = (begin..end)
            .map(|index| {
                (
                    (!keys.is_null(index)).then(|| keys.value(index)),
                    (!values.is_null(index)).then(|| values.value(index)),
                )
            })
            .collect::<Vec<_>>();
        validate_artifact_draft_nested_values(&ids, &pairs).map_err(finish_connector)?;
        validate_root_write_result_row(
            RootRowKind::ArtifactDraft,
            RootWriteResultRowShape {
                target: (!targets.is_null(row)).then(|| targets.value(row)),
                input_fields_len: (!input_lists.is_null(row)).then_some(ids.len()),
                blob_type_len: (!blob_types.is_null(row)).then(|| blob_types.value(row).len()),
                body_len: (!bodies.is_null(row)).then(|| bodies.value(row).len()),
                properties_len: (!maps.is_null(row)).then_some(pairs.len()),
                ..RootWriteResultRowShape::default()
            },
        )
        .map_err(finish_connector)?;
    }
    let root_arrow = root_schema.arrow_schema_ref();
    // The reused upstream nested arrays name the upstream layout's child
    // fields. Rebind them to the Root layout's own fields (buffers are shared,
    // nothing is copied) so the Root output carries only metadata owners its
    // own layout provides; a bounded root producer refuses any other owner.
    before(RootArtifactStep::ListWrapper)?;
    let input_fields = rebind_list(input_lists, root_arrow.field(4).data_type())?;
    before(RootArtifactStep::MapWrapper)?;
    let properties = rebind_map(maps, root_arrow.field(7).data_type())?;
    before(RootArtifactStep::Columns)?;
    before(RootArtifactStep::KindWrapper)?;
    let null_two = null_array(2, rows)?;
    let null_three = null_array(3, rows)?;
    let columns = vec![
        Arc::new(Int8Array::from(vec![
            RootRowKind::ArtifactDraft.to_wire();
            rows
        ])) as ArrayRef,
        target,
        null_two,
        null_three,
        input_fields,
        blob_type,
        body,
        properties,
        null_array(8, rows)?,
        null_array(9, rows)?,
        null_array(10, rows)?,
        null_array(11, rows)?,
    ];
    construct(artifact, columns, rows)
}

fn rebind_list(list: &arrow::array::ListArray, root: &DataType) -> ExecutionResult<ArrayRef> {
    let DataType::List(item) = root else {
        return Err(finish_contract(
            FinishContractSite::RootArtifact,
            "table finish Root input_fields is not a List",
        ));
    };
    arrow::array::ListArray::try_new(
        Arc::clone(item),
        list.offsets().clone(),
        Arc::clone(list.values()),
        list.nulls().cloned(),
    )
    .map(|list| Arc::new(list) as ArrayRef)
    .map_err(|error| finish_arrow(FinishArrowOperation::List, error))
}

fn rebind_map(map: &arrow::array::MapArray, root: &DataType) -> ExecutionResult<ArrayRef> {
    let DataType::Map(entries, sorted) = root else {
        return Err(finish_contract(
            FinishContractSite::RootArtifact,
            "table finish Root properties is not a Map",
        ));
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(finish_contract(
            FinishContractSite::RootArtifact,
            "table finish Root property entries are not a Struct",
        ));
    };
    let rebound = arrow::array::StructArray::try_new(
        fields.clone(),
        map.entries().columns().to_vec(),
        map.entries().nulls().cloned(),
    )
    .map_err(|error| finish_arrow(FinishArrowOperation::Map, error))?;
    arrow::array::MapArray::try_new(
        Arc::clone(entries),
        map.offsets().clone(),
        rebound,
        map.nulls().cloned(),
        *sorted,
    )
    .map(|map| Arc::new(map) as ArrayRef)
    .map_err(|error| finish_arrow(FinishArrowOperation::Map, error))
}

impl OperatorLifecycle for TableFinishOperator {
    fn creates_typed_storage(&self) -> bool {
        self.writer_schema.is_compiled()
            || self.root_schema.is_compiled()
            || self.statistics.is_some()
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        if let Some(aggregate) = self.aggregate.as_mut() {
            aggregate.set_construction_factory(Arc::clone(&factory));
        }
        self.construction = Some(factory);
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(error) = self.parallelism_error.take() {
            self.phase = FinishPhase::Failed;
            return Err(error);
        }
        if self.coverage.calls.is_empty() != self.coverage.mappings.is_none() {
            self.phase = FinishPhase::Failed;
            return Err(finish_contract(
                FinishContractSite::Coverage,
                "table finish final aggregate and grouped Unpivot must be both empty or both present",
            ));
        }
        if self.channel_to_call.iter().any(Option::is_none)
            || self.channel_to_call.len() != self.coverage.calls.len()
        {
            self.phase = FinishPhase::Failed;
            return Err(finish_contract(
                FinishContractSite::Coverage,
                "table finish final aggregates do not exactly cover the frozen writer tail",
            ));
        }
        if let Err(error) = self.writer_schema.prepare(self.construction.as_ref()) {
            return self.fail(error);
        }
        if let Err(error) = self.root_schema.prepare(self.construction.as_ref()) {
            return self.fail(error);
        }
        Ok(())
    }

    fn set_mem_tracker(&mut self, tracker: Arc<MemTracker>) {
        self.mem_tracker = Some(Arc::clone(&tracker));
        self.fragment_tracker = Some(MemTracker::new_child("TableFinishFragments", &tracker));
        self.output_tracker = Some(MemTracker::new_child("TableFinishOutput", &tracker));
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        self.profiles = Some(profiles);
        self.sync_metrics();
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.runtime_error = Some(state.error_state());
        let mut control = RuntimeKernelControl::new(state.error_state());
        control.bind_runtime_memory(state);
        if let Some(factory) = self.construction.as_ref() {
            control.bind_construction_factory(factory.clone());
        }
        if let Some(tracker) = self.mem_tracker.as_ref() {
            control.bind_mem_tracker(tracker.clone());
        }
        self.grouped_control = Some(control);
        if self.coverage.calls.is_empty() {
            return Ok(());
        }
        let mut aggregate = match self.statistics.as_ref() {
            Some(statistics) => statistics.final_aggregate(
                state,
                self.construction
                    .as_ref()
                    .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?
                    .as_ref(),
            )?,
            None => {
                return Err(
                    crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into(),
                );
            }
        };
        if let Some(tracker) = self.mem_tracker.as_ref() {
            aggregate.set_mem_tracker(MemTracker::new_child("TableFinishFinalAggregate", tracker));
        }
        if let Some(profiles) = self.profiles.as_ref() {
            aggregate.set_profiles(OperatorProfiles::new(
                profiles.operator.child("TableFinishFinalAggregate"),
            ));
        }
        if let Some(factory) = self.construction.as_ref() {
            // Expression input construction uses this same caller-owned scope.
            aggregate.set_construction_factory(Arc::clone(factory));
        } else if aggregate.creates_typed_storage() {
            return Err(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into());
        }
        aggregate.bind_runtime_state(state)?;
        self.install_aggregate(aggregate)?;
        Ok(())
    }

    fn activate(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        if let Some(aggregate) = self.aggregate.as_mut() {
            aggregate.activate(state)?;
        }
        Ok(())
    }

    fn cancel(&mut self) {
        self.release_buffer();
        self.phase = FinishPhase::Failed;
        self.finish_final_aggregate_blocked_interval();
        self.sync_metrics();
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        let aggregate = self.begin_aggregate_exit();
        let grouped = self
            .grouped_unpivot
            .as_mut()
            .map(|grouped| grouped.child.begin_exit())
            .unwrap_or(Ok(()));
        // Ordinary child cleanup failures were consumed by each exact binding;
        // even a binding invariant cannot prevent the sibling hook attempt.
        aggregate.and(grouped)
    }
    fn visit_exits(
        &mut self,
        visit: &mut dyn FnMut(crate::exec::pipeline::operator::ExitObservation),
    ) {
        if let Some(aggregate) = self.aggregate.as_mut() {
            aggregate.visit_exits(visit);
        }
        if let Some(grouped) = self.grouped_unpivot.as_mut() {
            grouped.child.visit_exits(visit);
        }
    }
    fn close(&mut self) -> ExecutionResult<()> {
        self.finish_final_aggregate_blocked_interval();
        self.sync_metrics();
        let aggregate = self.close_aggregate();
        let grouped = self
            .grouped_unpivot
            .as_mut()
            .map(|grouped| grouped.child.close())
            .unwrap_or(Ok(()));
        aggregate.and(grouped)
    }

    fn on_driver_failure(&mut self) {
        self.cancel();
    }
}

#[derive(Debug)]
enum TableFinishStepFailure {
    FinalInputClosed,
    EarlyFinalOutput,
}
impl std::fmt::Display for TableFinishStepFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::FinalInputClosed => "table finish final aggregate closed before writer input EOS",
            Self::EarlyFinalOutput => {
                "table finish final aggregate produced output before writer input EOS"
            }
        })
    }
}
impl std::error::Error for TableFinishStepFailure {}
impl novarocks_failure_types::FailureProjection for TableFinishStepFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        FailureFact::new(
            FailureClass::Invariant,
            (match self {
                Self::FinalInputClosed => ExecutionReason::TableFinishFinalInputClosed,
                Self::EarlyFinalOutput => ExecutionReason::TableFinishEarlyFinalOutput,
            })
            .reason(),
        )
    }
}
impl InputEncodingPolicy for TableFinishOperator {}
impl TransformKernel for TableFinishOperator {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.source_observable.clone())
    }
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if let Some(error) = self.runtime_error() {
            return Err(error);
        }
        if let Some(aggregate) = self.aggregate.as_mut() {
            let control = aggregate.poll_control(ctx)?;
            if matches!(control, ControlStep::PagePending) {
                return Ok(control);
            }
            if aggregate.is_complete() && self.phase == FinishPhase::Consuming {
                return Err(ExecutionFailure::from_domain(
                    TableFinishStepFailure::FinalInputClosed,
                ));
            }
            if (matches!(control, ControlStep::Runnable) || aggregate.runnable())
                && (self.phase == FinishPhase::Consuming
                    || self.prefix_output.is_none() && self.grouped_unpivot.is_none())
            {
                return Ok(ControlStep::Runnable);
            }
        }
        Ok(ControlStep::Active)
    }
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        let generation = self.source_observable.generation();
        if let Some(error) = self.runtime_error() {
            return Err(error);
        }
        if self.aggregate.as_ref().is_some_and(ChildStep::is_complete) {
            return Err(ExecutionFailure::from_domain(
                TableFinishStepFailure::FinalInputClosed,
            ));
        }
        let ready = self.phase == FinishPhase::Consuming
            && self.input.is_none()
            && self.aggregate.as_ref().is_none_or(ChildStep::can_accept);
        self.final_aggregate_blocked_time.observe(!ready);
        Ok((!ready).then(|| {
            AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.source_observable.clone(),
                observed_generation: generation,
                deadline: self
                    .aggregate
                    .as_ref()
                    .and_then(ChildStep::wait)
                    .and_then(|wait| wait.deadline),
            })
        }))
    }
    fn apply(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        self.input = Some(input.into_uncovered_chunk()?);
        self.drive(ctx)
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let generation = self.source_observable.generation();
        let result = self.advance(ctx);
        match result {
            Ok(mut step) => {
                if let NextStep::Wait(wait) = &step.next {
                    step.next =
                        if wait.is_ready() || self.source_observable.generation() != generation {
                            NextStep::Runnable
                        } else {
                            NextStep::Wait(WaitFact {
                                reason: wait.reason,
                                observable: self.source_observable.clone(),
                                observed_generation: generation,
                                deadline: wait.deadline,
                            })
                        };
                }
                self.final_aggregate_blocked_time
                    .observe(matches!(&step.next,NextStep::Wait(wait) if !wait.is_ready()));
                Ok(step)
            }
            Err(error) => {
                let error = ctx.locate(error);
                ctx.report_failure(error.clone());
                self.fail(error)
            }
        }
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.phase = FinishPhase::Finalizing;
        self.finish_final_aggregate_blocked_interval();
        self.drive(ctx)
    }
}
impl TableFinishOperator {
    fn consume_relation(&mut self, chunk: &Chunk) -> ExecutionResult<()> {
        if chunk.chunk_schema() != self.writer_schema.schema()?.chunk_schema().as_ref() {
            return Err(finish_contract(
                FinishContractSite::Relation,
                "table finish writer relation schema drifted from the frozen plan",
            ));
        }
        // The chunk is exactly the frozen relation (checked above), so its
        // prefix is read at the relation's positions, whatever its slots.
        let columns = TableWriteRelationColumns::try_from_relation(chunk)?;
        let mut partial_rows = vec![false; chunk.len()];
        for (row, is_partial) in partial_rows.iter_mut().enumerate() {
            let raw_kind = if columns.kinds.is_null(row) {
                None
            } else {
                Some(columns.kinds.value(row))
            };
            self.accept_row(chunk, &columns, row)?;
            *is_partial = raw_kind == Some(WriterRowKind::AGGREGATE_PARTIAL);
        }
        if partial_rows.iter().any(|value| *value) {
            let filtered = self.filter_aggregate_rows(chunk, &partial_rows)?;
            #[cfg(novarocks_dev_controls)]
            if let Err(error) = self
                .aggregate_guard
                .check(TableWriteAggregateBoundary::FinalMerge)
            {
                return Err(ExecutionFailure::from_domain(error));
            }
            let Some(aggregate) = self.aggregate.as_mut() else {
                return Err(finish_contract(
                    FinishContractSite::Binding,
                    "table finish aggregate partials arrived before aggregate binding",
                ));
            };
            aggregate.offer(filtered)?;
        }
        if let Some(profiles) = self.profiles.as_ref() {
            profiles
                .common
                .counter_add_unit("WriterMultiplexRows", chunk.len() as i64);
            profiles
                .common
                .counter_add_bytes("WriterMultiplexBytes", chunk.logical_bytes() as i64);
        }
        Ok(())
    }

    fn result(&mut self, output: Option<Chunk>, next: NextStep) -> StepResult {
        if let Some(output) = output.as_ref() {
            self.record_output(output);
        }
        let rows = if matches!(next, NextStep::NeedInput) {
            std::mem::take(&mut self.pending_rows)
        } else {
            0
        };
        StepResult::new(output, next, rows)
    }
    fn advance(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(error) = self.runtime_error() {
            return Err(error);
        }
        if self.phase == FinishPhase::Finalizing {
            ctx.perform(crate::runtime::task::PipelineOperation::Finishing, |_| {
                #[cfg(novarocks_dev_controls)]
                if self.aggregate.is_some() {
                    self.aggregate_guard
                        .check(TableWriteAggregateBoundary::FinalFinalize)
                        .map_err(ExecutionFailure::from_domain)?;
                }
                self.begin_finalize()
            })?;
        }
        if let Some(chunk) = self.input.take() {
            let result = ctx.perform(crate::runtime::task::PipelineOperation::Push, |_| {
                self.consume_relation(&chunk)
            });
            if let Err(error) = result {
                ctx.report_failure(error.clone());
                self.input = Some(chunk);
                return Err(error);
            }
            self.pending_rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
        }
        if self.phase == FinishPhase::Consuming {
            let next = if let Some(aggregate) = self.aggregate.as_mut() {
                if aggregate.runnable() {
                    let output = aggregate.advance(ctx)?;
                    if let Some(error) = self
                        .runtime_error
                        .as_ref()
                        .and_then(|control| control.error())
                    {
                        return Err(error);
                    }
                    if output.is_some() {
                        return Err(ExecutionFailure::from_domain(
                            TableFinishStepFailure::EarlyFinalOutput,
                        ));
                    }
                }
                if aggregate.can_accept() {
                    NextStep::NeedInput
                } else {
                    aggregate.work_next()
                }
            } else {
                NextStep::NeedInput
            };
            return Ok(self.result(None, next));
        }
        if self.phase != FinishPhase::Producing {
            return Ok(self.result(None, NextStep::Finished));
        }
        if let Some(prefix) = self.prefix_output.as_mut() {
            let output = prefix.pull()?;
            if prefix.is_finished() {
                self.prefix_output = None;
            }
            return Ok(self.result(output, NextStep::Runnable));
        }
        if let Some(grouped) = self.grouped_unpivot.as_mut() {
            let result = grouped.step(ctx)?;
            let next = if matches!(result.next, NextStep::Finished) {
                self.grouped_unpivot = None;
                NextStep::Runnable
            } else {
                result.next
            };
            return Ok(self.result(result.output, next));
        }
        if let Some(aggregate) = self.aggregate.as_mut() {
            if aggregate.runnable() {
                let started = Instant::now();
                let output = aggregate.advance(ctx)?;
                if let Some(error) = self
                    .runtime_error
                    .as_ref()
                    .and_then(|control| control.error())
                {
                    return Err(error);
                }
                if let Some(profiles) = self.profiles.as_ref() {
                    profiles.common.counter_add(
                        "FinalAggregateCpuTime",
                        ProfileUnit::TimeNs,
                        i64::try_from(started.elapsed().as_nanos()).unwrap_or(i64::MAX),
                    );
                }
                if let Some(output) = output {
                    self.start_grouped_unpivot(output)?;
                    return Ok(self.result(None, NextStep::Runnable));
                }
            }
            if self.aggregate.as_ref().unwrap().is_complete() {
                self.validate_final_groups_complete()?;
                let next = self.aggregate.as_mut().unwrap().retire(ctx)?;
                if matches!(next, NextStep::Finished) {
                    self.aggregate = None;
                    return Ok(self.result(None, NextStep::Runnable));
                }
                return Ok(self.result(None, next));
            }
            let next = self.aggregate.as_ref().unwrap().work_next();
            self.final_aggregate_blocked_time
                .observe(matches!(next, NextStep::Wait(_)));
            return Ok(self.result(None, next));
        }
        self.aggregate_coverage.clear();
        self.final_groups_seen.clear();
        self.phase = FinishPhase::Finished;
        Ok(self.result(None, NextStep::Finished))
    }
}

#[cfg(test)]
pub(crate) use tests::complete_input as complete_table_finish_input;

#[cfg(test)]
mod tests;
