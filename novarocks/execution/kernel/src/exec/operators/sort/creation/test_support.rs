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

//! Let compiled-program tests drive the original Exchange, Project and Sort
//! constructors with the caller's declarations and construction owners.

use super::SortCreation;
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::exec::operators::project_processor::{
    ProjectEncodingSource, materialize_project_output_owned, project_reserve,
};
use crate::exec::pipeline::operator::{InputConstructionFactory, InputConstructionOwner};
use crate::runtime::exchange::{ExchangeFailure, online_unit};
use crate::runtime::task::ExecutionResult;
use arrow::array::UInt32Array;
use novarocks_functions::KernelEvaluationControl;

pub fn exchange_for_test(
    source: &Chunk,
    factory: &dyn InputConstructionFactory,
    control: &dyn KernelEvaluationControl,
) -> Result<Vec<Chunk>, ExchangeFailure> {
    let declared = source.chunk_schema_ref();
    let recipe = online_unit::prepare_recipe(&declared, &[], factory)?;
    let bytes = online_unit::encode(&recipe, source, factory, control)?;
    online_unit::decode(&recipe, &bytes, &declared, factory)
}

pub fn project_for_test(
    input: &Chunk,
    declared: ChunkSchemaRef,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<Chunk> {
    let storage = input.source_storage_lifetime_observed(owner.storage_lifetime(), |layout| {
        owner.request(layout)
    })?;
    let mut columns = project_reserve(input.columns().len(), owner)?;
    columns.extend(input.columns().iter().cloned());
    materialize_project_output_owned(
        columns,
        input.len(),
        declared,
        |ordinal| Ok(input.chunk_schema().slots()[ordinal].typed_binding()),
        |ordinal| {
            Ok(ProjectEncodingSource::OriginalField(
                input.chunk_schema().slots()[ordinal].field(),
            ))
        },
        storage,
        owner,
    )
}

pub fn sort_slice_for_test(
    factory: &dyn InputConstructionFactory,
    declared: &ChunkSchemaRef,
    source: &Chunk,
    offset: usize,
    length: usize,
) -> ExecutionResult<Chunk> {
    SortCreation::new(factory, declared).slice(source, offset, length)
}

pub fn sort_publish_for_test(
    factory: &dyn InputConstructionFactory,
    declared: &ChunkSchemaRef,
    chunks: &[Chunk],
    indices: Option<&UInt32Array>,
    owner: &dyn InputConstructionOwner,
) -> ExecutionResult<Chunk> {
    let creation = SortCreation::new(factory, declared);
    let batch = creation.concat(chunks, owner)?;
    let output = match indices {
        Some(selection) => creation.take_batch(&batch, selection, &chunks[0], owner)?,
        None => batch,
    };
    creation.publish(output, &chunks[0], owner)
}
