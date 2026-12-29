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

//! Long-lived payload pages reuse the original selected-copy and V compactor.
//! Original input stays borrowed across the real old-plus-new allocation peak.
use super::{build_pages::check, join_completion::funded_vec, typed_gather};
use crate::{
    exec::{
        chunk::{Chunk, ChunkBatchProjection},
        hash_table::key_index::BulkWork,
        operators::retained_views::{Retention, compact_selected_views},
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_value_arrays::storage::OwnerFacts;

struct PayloadCreator {
    _storage: novarocks_scalar_types::ValueTypeStorageLifetime,
}
pub(super) fn retain_payload(
    source: &Chunk,
    work: &BulkWork<'_>,
) -> ExecutionResult<ChunkBatchProjection> {
    check(work)?;
    if !source.chunk_schema().is_typed() {
        return Err(super::build_state::build_contract(
            "retained join payload has no original signed schema",
        ));
    }
    let schema = source.chunk_schema_ref();
    let storage = work
        .owner
        .storage_lifetime()
        .retaining_observed(&schema.storage_lifetime(), |layout| {
            work.owner.request(layout)
        })?;
    let mut source_work = novarocks_functions::EvaluationCheckpoints::new(work.control);
    let creator = novarocks_functions::SourceBackingOwner::try_from_owned_direct(
        PayloadCreator {
            _storage: storage.clone(),
        },
        work.host.clone(),
        &mut source_work,
    )?;
    source_work.finish()?;
    let mut choices = funded_vec(work.owner, source.len())?;
    for row in 0..source.len() {
        work.control.checkpoint(1)?;
        choices.push((0, row));
    }
    let lengths = [source.len()];
    let rows = crate::exec::operators::row_gather::check_rows(&choices, &lengths, work.control)?;
    let mut columns = funded_vec(work.owner, schema.slots().len())?;
    for (array, slot) in source.columns().iter().zip(schema.slots()) {
        check(work)?;
        let dense = crate::exec::operators::row_gather::copy_column(
            std::slice::from_ref(array),
            rows,
            slot,
            work.owner,
            work.control,
            typed_gather::gather_kernel,
        )
        .map_err(typed_gather::JoinGatherError::from)?;
        columns.push(dense);
    }
    compact_selected_views(
        &mut columns,
        Retention::Growing,
        |_| OwnerFacts::default(),
        work.owner,
        work.owner,
        work.control,
    )?;
    for column in &mut columns {
        *column =
            novarocks_functions::retain_source_backing(column.clone(), &creator, work.control)?;
    }
    let output = Chunk::try_from_source_rows::<ExecutionFailure, _>(
        source,
        columns,
        source.len(),
        storage,
        |step| work.owner.observe(0, &[], step).map_err(Into::into),
    )?;
    check(work)?;
    Ok(output.into_batch_projection())
}

#[cfg(test)]
#[path = "payload_compaction_tests.rs"]
mod tests;
