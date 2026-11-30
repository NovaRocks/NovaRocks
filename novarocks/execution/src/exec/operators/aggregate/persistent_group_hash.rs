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
//! Full-width hash projection for stored aggregate grouping keys.

use std::{alloc::Layout, sync::Arc};

use arrow::array::{ArrayRef, Int64Array};
use novarocks_functions::KernelFailure;
use novarocks_local_program::StaticLayout;
use novarocks_type_contract::{FunctionValueType, PartitionHashAlgorithm};
use novarocks_value_arrays::{decode::ValueConversionContext, reachability::ReachableRows};

use crate::{
    exec::{
        chunk::{Chunk, ChunkSchemaRef},
        hash_table::partition_keys::{persistent_group_hashes_observed, source_key_owner},
        operators::compiled_expression::RuntimeKernelControl,
        pipeline::{
            driver_step::DriverStep,
            input::PreparedInput,
            operator::{
                ConstructionFailure, InputConstructionFactory, InputEncodingPolicy, Operator,
                OperatorLifecycle,
            },
            operator_factory::OperatorFactory,
            shape::{Transform, TransformKernel},
            step::{NextStep, StepResult},
        },
        shared_stage::funded_vec,
    },
    runtime::{
        mem_tracker::MemTracker,
        runtime_state::{RuntimeErrorState, RuntimeState},
        task::ExecutionResult,
    },
};

pub(crate) struct PersistentGroupingHashFactory {
    layout: StaticLayout,
    key_ordinals: Arc<[usize]>,
    key_types: Arc<[FunctionValueType]>,
    algorithm: PartitionHashAlgorithm,
    error: Arc<RuntimeErrorState>,
}

impl PersistentGroupingHashFactory {
    pub(crate) fn new(
        layout: StaticLayout,
        keys: Vec<(usize, FunctionValueType)>,
        algorithm: PartitionHashAlgorithm,
        error: Arc<RuntimeErrorState>,
    ) -> Self {
        let (key_ordinals, key_types): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
        Self {
            layout,
            key_ordinals: key_ordinals.into(),
            key_types: key_types.into(),
            algorithm,
            error,
        }
    }
}

impl OperatorFactory for PersistentGroupingHashFactory {
    fn name(&self) -> &str {
        "PERSISTENT GROUPING HASH"
    }

    fn create(&self, _: i32, _: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(PersistentGroupingHash {
            layout: self.layout.clone(),
            key_ordinals: Arc::clone(&self.key_ordinals),
            key_types: Arc::clone(&self.key_types),
            algorithm: self.algorithm,
            control: RuntimeKernelControl::new(Arc::clone(&self.error)),
            construction: None,
            output: None,
            conversions: ValueConversionContext::default(),
        }))
    }
}

struct PersistentGroupingHash {
    layout: StaticLayout,
    key_ordinals: Arc<[usize]>,
    key_types: Arc<[FunctionValueType]>,
    algorithm: PartitionHashAlgorithm,
    control: RuntimeKernelControl,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    output: Option<ChunkSchemaRef>,
    conversions: ValueConversionContext,
}

impl OperatorLifecycle for PersistentGroupingHash {
    fn name(&self) -> &str {
        "PERSISTENT GROUPING HASH"
    }

    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(Arc::clone(&factory));
        self.construction = Some(factory);
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }

    fn set_mem_tracker(&mut self, tracker: Arc<MemTracker>) {
        self.control.bind_mem_tracker(tracker);
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        let factory = self
            .construction
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        self.output = Some(factory.create_compiled_chunk_schema(&self.layout)?);
        Ok(())
    }
}

impl InputEncodingPolicy for PersistentGroupingHash {}

impl TransformKernel for PersistentGroupingHash {
    fn apply(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<StepResult> {
        let chunk = input.into_uncovered_chunk()?;
        let rows = chunk.len();
        if rows == 0 {
            return Ok(StepResult::new(None, NextStep::NeedInput, 0));
        }
        let schema = self
            .output
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        let owner = self.control.construction_owner(schema)?;
        let source_owner = source_key_owner(&chunk, owner.as_ref())?;
        let mut arrays = funded_vec::<ArrayRef>(owner.as_ref(), self.key_ordinals.len())?;
        for ordinal in self.key_ordinals.iter() {
            self.control.checkpoint_execution()?;
            arrays.push(chunk.columns().get(*ordinal).cloned().ok_or_else(|| {
                ConstructionFailure::InvalidSource("persistent group hash key is absent".into())
            })?);
        }
        let hashes = persistent_group_hashes_observed(
            self.algorithm,
            &arrays,
            &self.key_types,
            &ReachableRows::all(rows),
            &mut self.conversions,
            source_owner.as_ref(),
            &|| self.control.checkpoint_execution(),
        )?;
        self.control.checkpoint_execution()?;
        let bytes = Layout::array::<i64>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
        owner.request(bytes)?;
        let mut hash_column: Vec<i64> = Vec::new();
        hash_column
            .try_reserve_exact(rows)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for hash in hashes.as_slice() {
            self.control.checkpoint_execution()?;
            let hash = hash.ok_or_else(|| {
                ConstructionFailure::InvalidSource(
                    "persisted group hash omitted a selected key".into(),
                )
            })?;
            hash_column.push(i64::from_be_bytes(hash.to_be_bytes()));
        }
        let mut columns = funded_vec(owner.as_ref(), schema.slots().len())?;
        columns.extend(chunk.columns().iter().cloned());
        columns.push(Arc::new(Int64Array::from(hash_column)) as ArrayRef);
        let storage = chunk.source_storage_lifetime_observed::<ConstructionFailure>(
            owner.storage_lifetime(),
            |layout| owner.request(layout),
        )?;
        let chunk = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            Arc::clone(schema),
            columns,
            rows,
            storage,
            |step| owner.observe(0, &[], step),
        )?;
        Ok(StepResult::new(
            Some(chunk),
            NextStep::NeedInput,
            rows as u64,
        ))
    }
}
