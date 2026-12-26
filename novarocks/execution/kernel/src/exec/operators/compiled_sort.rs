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

//! Compiled full/partitioned Sort and row-count/partition-rank TopN.
//!
//! LocalProgram carries a closed ordering mode. Full and partitioned sorts
//! emit the complete relation; row-count TopN emits its exact offset window.
//! Partition TopN keeps each partition's rows whose selected rank is at most K.
//!
//! The TopN shape serves every phase of a `Rows` reduction alike, because
//! each is the window of its own instance input. Single and Final read the
//! whole relation through a Singleton input. A Partial carries offset 0 and
//! the whole final window (`final.limit + final.offset`) as its limit, so it
//! keeps its instance's top rows and the gathered Final selects the window.
//! A grouped-state partial never reaches this operator.
//!
//! Partition and ordering values are direct inputs, already evaluated in
//! their original scope. On arrival, encode the prefix and suffix separately.
//! Pruning and final sorting use those same private bytes throughout.
//!
//! Semantics: rows are ordered by the keys with each key's direction and
//! NULL placement, ties keep arrival order (stable), and the output is the
//! sorted rows. Row-count TopN emits `[offset, offset + limit)` and retains
//! its first `offset + limit` rows. Partition TopN retains rows whose selected
//! rank is at most K, including complete boundary peer groups for Rank and
//! DenseRank. Retained rows precede new arrivals in later sorts. Rank ties can
//! retain arbitrarily many rows; K is not a memory bound. Full sorts buffer
//! their whole input in memory (no spill, ADR-0162).

use crate::exec::fragment::error::{
    FragmentBindingErrorKind as PlanBindingKind, program_binding_failure,
};
use crate::exec::pipeline::operator::OperatorLifecycle;
use std::sync::Arc;

use arrow::array::{ArrayRef, LargeBinaryArray};
use arrow::compute::SortColumn;
use novarocks_local_program::{
    LocalProgram, LocalSortMode, PartitionRank, ProgramNodeId, ProgramNodeKind,
};

use super::compiled_expression::RuntimeKernelControl;
use super::retained_views::{Retention, contains_views};
use super::sort::{
    creation::SortCreation,
    keys::{OrderKey, compare_bytes},
};
use crate::exec::chunk::{Chunk, ChunkBatchProjection, ChunkSchemaRef};
use crate::exec::pipeline::operator::{ConstructionFailure, InputEncodingPolicy, Operator};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::PreparedInput,
    shape::{Transform, TransformKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionResult;
use novarocks_scalar_types::ValueTypeStorageLifetime;

#[derive(Clone, Copy)]
struct RankRetention {
    partition_keys: usize,
    rank: PartitionRank,
    keep: usize,
}

/// TopN prunes its buffer to `offset + limit` rows once it holds at least
/// `max(PRUNE_FACTOR * kept, PRUNE_MIN_ROWS)` rows, as the legacy TopN does.
const PRUNE_FACTOR: usize = 4;
const PRUNE_MIN_ROWS: usize = 4096;

pub struct SortOperatorFactory {
    name: String,
    program: Arc<LocalProgram>,
    keys: Arc<[OrderKey]>,
    partition_keys: usize,
    retention: Option<RankRetention>,
    limit: Option<usize>,
    offset: usize,
    prune_rows: usize,
    prune_min_rows: usize,
    output_node: ProgramNodeId,
    error: Arc<RuntimeErrorState>,
}

impl SortOperatorFactory {
    pub(crate) fn try_new(
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let graph_node = program.graph().nodes().get(node.index()).ok_or_else(|| {
            program_binding_failure(
                PlanBindingKind::MissingAssignment,
                format!("compiled Sort node {} is absent", node.index()),
            )
        })?;
        let ProgramNodeKind::Sort { order_by, mode, .. } = graph_node.kind() else {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled local node {} is not a Sort", node.index()),
            ));
        };
        let at = node.index();
        let partition_exprs = mode.partition_by();
        // The analytic sort contract also supplies partition/peer boundaries.
        let (limit, offset, retention) = match mode {
            LocalSortMode::Full | LocalSortMode::Partitioned { .. } => (None, 0, None),
            LocalSortMode::RowsTopN { limit, offset } => {
                let keep = offset.checked_add(*limit).ok_or_else(|| {
                    program_binding_failure(
                        PlanBindingKind::InvalidAssignment,
                        format!("compiled TopN at local node {at} limit and offset overflow"),
                    )
                })?;
                (
                    Some(*limit),
                    *offset,
                    Some(RankRetention {
                        partition_keys: 0,
                        rank: PartitionRank::RowNumber,
                        keep,
                    }),
                )
            }
            LocalSortMode::PartitionTopN {
                partition_by,
                limit,
                rank,
            } => (
                None,
                0,
                Some(RankRetention {
                    partition_keys: partition_by.len(),
                    rank: *rank,
                    keep: limit.get(),
                }),
            ),
        };
        if order_by.is_empty() && partition_exprs.is_empty() {
            return Err(program_binding_failure(
                PlanBindingKind::InvalidAssignment,
                format!("compiled Sort at local node {at} has no ordering key"),
            ));
        }
        let keys = partition_exprs
            .iter()
            .chain(order_by)
            .map(|key| OrderKey::direct(&program, key, &error))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let partition_keys = partition_exprs.len();
        let prune_rows = retention.map_or(usize::MAX, |retention| {
            retention
                .keep
                .saturating_mul(PRUNE_FACTOR)
                .max(PRUNE_MIN_ROWS)
        });
        let name = if retention.is_some() {
            format!("COMPILED_TOP_N (node={at})")
        } else {
            format!("COMPILED_SORT (node={at})")
        };
        Ok(Self {
            name,
            program,
            keys: keys.into(),
            partition_keys,
            retention,
            limit,
            offset,
            prune_rows,
            prune_min_rows: PRUNE_MIN_ROWS,
            output_node: node,
            error,
        })
    }

    /// Prune at a smaller buffered row count, so a test can exercise TopN
    /// pruning with few rows. The kept prefix is unchanged.
    #[cfg(test)]
    pub(crate) fn with_prune_rows(mut self, rows: usize) -> Self {
        if self.retention.is_some() {
            self.prune_rows = rows;
            self.prune_min_rows = rows;
        }
        self
    }
}

impl OperatorFactory for SortOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(SortOperator {
            name: self.name.clone(),
            program: Arc::clone(&self.program),
            keys: self.keys.clone(),
            partition_keys: self.partition_keys,
            retention: self.retention,
            limit: self.limit,
            offset: self.offset,
            prune_rows: self.prune_rows,
            prune_min_rows: self.prune_min_rows,
            output_node: self.output_node,
            output: None,
            construction: None,
            control: RuntimeKernelControl::new(Arc::clone(&self.error))
                .at_expression_node(self.output_node),
            runs: Vec::new(),
            buffered_rows: 0,
        }))
    }
}

/// Payload and private P and O byte columns. The stable index is never a peer key.
struct SortedRun {
    batch: ChunkBatchProjection,
    keys: Vec<ArrayRef>,
    _key_storage: ValueTypeStorageLifetime,
}

struct SortOperator {
    name: String,
    program: Arc<LocalProgram>,
    keys: Arc<[OrderKey]>,
    partition_keys: usize,
    retention: Option<RankRetention>,
    limit: Option<usize>,
    offset: usize,
    prune_rows: usize,
    prune_min_rows: usize,
    output_node: ProgramNodeId,
    output: Option<ChunkSchemaRef>,
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
    control: RuntimeKernelControl,
    runs: Vec<SortedRun>,
    buffered_rows: usize,
}

impl SortOperator {
    fn prepared_output(&self) -> ExecutionResult<&ChunkSchemaRef> {
        self.output.as_ref().ok_or_else(|| {
            crate::exec::pipeline::operator::ConstructionFailure::MissingOwner.into()
        })
    }

    fn creation(&self) -> ExecutionResult<SortCreation<'_>> {
        Ok(SortCreation::new(
            self.construction
                .as_ref()
                .ok_or(ConstructionFailure::MissingOwner)?
                .as_ref(),
            self.prepared_output()?,
        ))
    }

    /// Concatenate the runs and return their first `take_rows` rows in sorted
    /// order (all rows when `None`). The sorted keys are kept only when the
    /// result is buffered again (`keep_keys`).
    fn sort_runs(
        &self,
        take_rows: Option<usize>,
        keep_keys: bool,
    ) -> ExecutionResult<Option<SortedRun>> {
        if self.runs.is_empty() {
            return Ok(None);
        }
        let creation = self.creation()?;
        // The borrowed projection clones only existing Arcs/finite storage.
        // No typed source is reconstructed from RecordBatch fields.
        let source = self.runs[0].batch.clone().into_chunk();
        let temporary = creation.begin(&source)?;
        let payload = creation.begin(&source)?;
        let owner = creation.begin(&source)?;
        let key_concat_owner = creation.begin(&source)?;
        let key_owner = creation.begin(&source)?;
        let mut chunks = creation.vector::<Chunk>(self.runs.len(), temporary.as_ref())?;
        for run in &self.runs {
            chunks.push(run.batch.clone().into_chunk());
        }
        let batch = creation.concat(&chunks, payload.as_ref())?;
        let mut keys = creation.vector::<ArrayRef>(self.runs[0].keys.len(), temporary.as_ref())?;
        for key in 0..self.runs[0].keys.len() {
            let mut parts = creation.vector::<&ArrayRef>(self.runs.len(), temporary.as_ref())?;
            parts.extend(self.runs.iter().map(|run| &run.keys[key]));
            keys.push(creation.concat_array(&parts, &source, key_concat_owner.as_ref())?);
        }
        let mut columns = creation.vector::<SortColumn>(keys.len() + 1, temporary.as_ref())?;
        // Direction and null ordering already belong to each encoded field.
        columns.extend(keys.iter().map(|values| SortColumn {
            values: Arc::clone(values),
            options: None,
        }));
        // Arrival order is the same final key and limit as the original body.
        creation.stable_index(&mut columns, batch.num_rows(), temporary.as_ref())?;
        let indices = creation.lexsort(&columns, take_rows, &source)?;
        let batch =
            creation.take_batch(&batch, indices.array().as_ref(), &source, owner.as_ref())?;
        let mut kept_keys = creation
            .vector::<ArrayRef>(if keep_keys { keys.len() } else { 0 }, key_owner.as_ref())?;
        if keep_keys {
            for key in &keys {
                kept_keys.push(creation.take_array(
                    key,
                    indices.array().as_ref(),
                    &source,
                    key_owner.as_ref(),
                )?);
            }
        }
        let mode = if self.retention.is_some() && keep_keys {
            Retention::Growing
        } else {
            Retention::Complete
        };
        let (batch, compacted) = creation.compact_selected(
            batch,
            &mut kept_keys,
            mode,
            &source,
            owner.as_ref(),
            &self.control,
        )?;
        // LargeBinary take owns fresh key buffers. Payloads may still
        // borrow Dictionary/View backing from the concatenated input.
        let mut payload_storage = owner.storage_lifetime();
        if !compacted {
            payload_storage = payload_storage.retaining_observed::<ConstructionFailure>(
                &payload.storage_lifetime(),
                |layout| owner.request(layout),
            )?;
        }
        for run in &self.runs {
            if !compacted {
                payload_storage = payload_storage.retaining_observed::<ConstructionFailure>(
                    &run.batch.array_type_storage_lifetime(),
                    |layout| owner.request(layout),
                )?;
            }
        }
        let batch = creation
            .publish_with_storage(batch, &source, payload_storage, owner.as_ref())?
            .into_batch_projection();
        Ok(Some(SortedRun {
            batch,
            keys: kept_keys,
            _key_storage: key_owner.storage_lifetime(),
        }))
    }

    /// One rank-retention author for pruning and final output. Row-count
    /// TopN is the unpartitioned RowNumber fast path.
    // Design: ADR-0236 (docs/adr/ADR-0236-installed-optimization-domains-and-partition-rank-retention.md)
    fn retain(&self, keep_keys: bool) -> ExecutionResult<Option<SortedRun>> {
        let Some(retention) = self.retention else {
            return self.sort_runs(None, keep_keys);
        };
        if retention.partition_keys == 0 && retention.rank == PartitionRank::RowNumber {
            return self.sort_runs(Some(retention.keep), keep_keys);
        }
        let Some(sorted) = self.sort_runs(None, true)? else {
            return Ok(None);
        };
        let creation = self.creation()?;
        let source = sorted.batch.clone().into_chunk();
        let temporary = creation.begin(&source)?;
        fn column(key: &ArrayRef) -> &LargeBinaryArray {
            key.as_any()
                .downcast_ref::<LargeBinaryArray>()
                .expect("sort key is a private LargeBinary column")
        }
        let partitions = column(&sorted.keys[0]);
        let peers = sorted.keys.get(1).map(column);
        let mut selected = creation.vector::<u64>(source.len(), temporary.as_ref())?;
        let mut work = novarocks_functions::EvaluationCheckpoints::new(&self.control);
        let (mut position, mut group_first, mut groups) = (0, 0, 0);
        for row in 0..source.len() {
            creation.observe_work(1)?;
            let new_partition = row == 0
                || !compare_bytes(partitions.value(row), partitions.value(row - 1), &mut work)?
                    .is_eq();
            if new_partition {
                position = 0;
                groups = 0;
            }
            position += 1;
            if new_partition
                || match peers {
                    Some(peers) => {
                        !compare_bytes(peers.value(row), peers.value(row - 1), &mut work)?.is_eq()
                    }
                    None => false,
                }
            {
                group_first = position;
                groups += 1;
            }
            let rank = match retention.rank {
                PartitionRank::RowNumber => position,
                PartitionRank::Rank => group_first,
                PartitionRank::DenseRank => groups,
            };
            if rank <= retention.keep {
                selected.push(u64::try_from(row).expect("supported row ordinal fits u64"));
            }
        }
        work.finish()?;
        if keep_keys && selected.len() == source.len() {
            return Ok(Some(sorted));
        }
        creation.observe_work(0)?;
        let indices = arrow::array::UInt64Array::from(selected);
        let payload = creation.begin(&source)?;
        let key_owner = creation.begin(&source)?;
        let batch =
            creation.take_batch(source.record_batch(), &indices, &source, payload.as_ref())?;
        let mut keys = creation.vector::<ArrayRef>(
            if keep_keys { sorted.keys.len() } else { 0 },
            key_owner.as_ref(),
        )?;
        if keep_keys {
            for key in &sorted.keys {
                keys.push(creation.take_array(key, &indices, &source, key_owner.as_ref())?);
            }
        }
        let mode = if keep_keys {
            Retention::Growing
        } else {
            Retention::Complete
        };
        let (batch, compacted) = creation.compact_selected(
            batch,
            &mut keys,
            mode,
            &source,
            payload.as_ref(),
            &self.control,
        )?;
        let mut storage = payload.storage_lifetime();
        if !compacted {
            storage = storage.retaining_observed::<ConstructionFailure>(
                &source.array_type_storage_lifetime(),
                |layout| payload.request(layout),
            )?;
        }
        let batch = creation
            .publish_with_storage(batch, &source, storage, payload.as_ref())?
            .into_batch_projection();
        Ok(Some(SortedRun {
            batch,
            keys,
            _key_storage: key_owner.storage_lifetime(),
        }))
    }

    fn prune(&mut self) -> ExecutionResult<()> {
        let Some(retention) = self.retention else {
            return Ok(());
        };
        if self.buffered_rows < self.prune_rows
            || (retention.partition_keys == 0 && self.buffered_rows <= retention.keep)
        {
            return Ok(());
        }
        let kept = self.retain(true)?;
        self.runs.clear();
        self.buffered_rows = 0;
        if let Some(run) = kept {
            self.buffered_rows = run.batch.len();
            self.runs.push(run);
        }
        if retention.partition_keys > 0 {
            self.prune_rows = self
                .buffered_rows
                .saturating_mul(PRUNE_FACTOR)
                .max(self.prune_min_rows);
        }
        Ok(())
    }

    fn final_output(&self) -> ExecutionResult<Option<Chunk>> {
        let Some(sorted) = self.retain(false)? else {
            return Ok(None);
        };
        let rows = sorted.batch.len();
        if self.offset >= rows {
            return Ok(None);
        }
        let len = self
            .limit
            .map_or(rows - self.offset, |limit| limit.min(rows - self.offset));
        if len == 0 {
            return Ok(None);
        }
        let source = sorted.batch.into_chunk();
        let creation = self.creation()?;
        if self.offset == 0 && len == rows {
            return Ok(Some(source));
        }
        Ok(Some(creation.retain_chunk_range(
            &source,
            self.offset,
            len,
            &self.control,
        )?))
    }
}

impl OperatorLifecycle for SortOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.control.bind_construction_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        use crate::exec::pipeline::operator::ConstructionFailure;
        if self.output.is_some() {
            return Ok(());
        }
        let layout = self.program.graph().nodes()[self.output_node.index()].output_layout();
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        self.output = Some(factory.create_compiled_chunk_schema(layout)?);
        Ok(())
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl InputEncodingPolicy for SortOperator {}
impl TransformKernel for SortOperator {
    fn apply(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let chunk = input.into_chunk();
        self.prepared_output()?;
        let rows = u64::try_from(chunk.len()).expect("supported row count fits u64");
        if chunk.is_empty() {
            return Ok(StepResult::new(None, NextStep::NeedInput, rows));
        }
        let output = self.prepared_output()?.clone();
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?
            .clone();
        let creation = SortCreation::new(factory.as_ref(), &output);
        creation.verify_chunks(std::slice::from_ref(&chunk))?;
        let owner = creation.begin(&chunk)?;
        let mut keys = creation.vector::<ArrayRef>(2, owner.as_ref())?;
        let (partition, order) = self.keys.split_at(self.partition_keys);
        for tuple in [partition, order] {
            if !tuple.is_empty() {
                keys.push(creation.encode_keys(tuple, &chunk, owner.as_ref(), &self.control)?);
            }
        }
        // Every arriving row's keys are evaluated, even when no row can be
        // kept, so a key's row error never depends on the limit.
        if self.retention.is_some_and(|retention| retention.keep == 0) {
            return Ok(StepResult::new(None, NextStep::NeedInput, rows));
        }
        let batch = if chunk
            .columns()
            .iter()
            .any(|array| contains_views(array.data_type()))
        {
            let scratch = creation.begin(&chunk)?;
            let kept = creation.begin(&chunk)?;
            let indices = creation.range_indices(0, chunk.len(), scratch.as_ref())?;
            let batch =
                creation.take_batch(chunk.record_batch(), &indices, &chunk, kept.as_ref())?;
            let mode = if self.retention.is_some() {
                Retention::Growing
            } else {
                Retention::Complete
            };
            let (batch, _) = creation.compact_selected(
                batch,
                &mut [],
                mode,
                &chunk,
                kept.as_ref(),
                &self.control,
            )?;
            creation.publish_with_storage(batch, &chunk, kept.storage_lifetime(), kept.as_ref())?
        } else {
            chunk
        };
        let previous_rows = self.buffered_rows;
        self.buffered_rows = previous_rows.saturating_add(batch.len());
        self.runs.push(SortedRun {
            batch: batch.into_batch_projection(),
            keys,
            _key_storage: owner.storage_lifetime(),
        });
        if let Err(error) = self.prune() {
            self.runs.pop();
            self.buffered_rows = previous_rows;
            return Err(error);
        }
        Ok(StepResult::new(None, NextStep::NeedInput, rows))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.prepared_output()?;
        let output = self.final_output()?;
        self.runs.clear();
        self.buffered_rows = 0;
        Ok(StepResult::new(output, NextStep::Finished, 0))
    }
}
