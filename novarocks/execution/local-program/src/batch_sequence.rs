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

//! Immutable batch sequence with creator-owned headers and no SQL VALUES quota.
use crate::StaticLayout;
use arrow_array::RecordBatch;
use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl, ValueSchemaCreation,
    ValueTypeStorageLifetime,
};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct StaticBatchSequence {
    batches: Arc<[RecordBatch]>,
    layout: StaticLayout,
    retained_bytes: usize,
    rows: usize,
    storage: ValueTypeStorageLifetime,
}
#[derive(Debug)]
pub enum BatchSequenceCreationFailure<H> {
    Invalid(&'static str),
    Control(CompileControlError),
    Creator(H),
    Resource(LayoutResourceError),
}
impl<H> From<CompileControlError> for BatchSequenceCreationFailure<H> {
    fn from(e: CompileControlError) -> Self {
        Self::Control(e)
    }
}
impl<H> From<LayoutResourceError> for BatchSequenceCreationFailure<H> {
    fn from(e: LayoutResourceError) -> Self {
        Self::Resource(e)
    }
}
impl StaticBatchSequence {
    pub fn try_new_with_creator<H>(
        batches: Arc<[RecordBatch]>,
        layout: StaticLayout,
        source: ValueTypeStorageLifetime,
        creation: &mut ValueSchemaCreation<'_, H>,
        control: &dyn PureCompileControl,
    ) -> Result<Self, BatchSequenceCreationFailure<H>> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::LowerProgram)?;
        let mut retained_bytes = 0usize;
        let mut rows = 0usize;
        for batch in batches.iter() {
            work.flush()?;
            if batch.schema().as_ref() != layout.schema().as_ref() || batch.num_rows() == 0 {
                return Err(BatchSequenceCreationFailure::Invalid(
                    "system relation batch differs from its frozen layout or is empty",
                ));
            }
            retained_bytes = retained_bytes
                .checked_add(batch.get_array_memory_size())
                .ok_or(CompileControlError::ResourceExhausted)?;
            rows = rows
                .checked_add(batch.num_rows())
                .ok_or(CompileControlError::ResourceExhausted)?;
            work.step()?;
        }
        let original_storage = creation.storage_lifetime();
        let mut request = |layout| {
            work.flush()?;
            creation
                .request_layout(layout)
                .map_err(BatchSequenceCreationFailure::Creator)
        };
        let storage = original_storage
            .retaining_observed::<BatchSequenceCreationFailure<H>>(&source, &mut request)?;
        let storage = storage.retaining_observed::<BatchSequenceCreationFailure<H>>(
            &layout.storage_lifetime(),
            &mut request,
        )?;
        // The sequence borrows the already-created Arc backing; no whole-table copy is requested.
        work.finish()?;
        Ok(Self {
            batches,
            layout,
            retained_bytes,
            rows,
            storage,
        })
    }
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }
    pub fn layout(&self) -> &StaticLayout {
        &self.layout
    }
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
    pub fn rows(&self) -> usize {
        self.rows
    }
    pub fn storage_lifetime(&self) -> ValueTypeStorageLifetime {
        self.storage.clone()
    }
}
