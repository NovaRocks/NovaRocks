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

//! Project only after decoding. Charge shared SDK storage separately from
//! new arrays and keep the reservations alive past the end of the stream.
use crate::{
    domain::PaimonColumn as Key, read_layout::COUNT, recipe::invalid,
    resources::PaimonExecutionResources as Resources,
};
use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, BinaryViewArray, Int32Array, StringArray, StringViewArray,
    },
    record_batch::RecordBatch,
};
use novarocks_connector_api::connector::read_stack::{PageOutputCustody, SourcePage};
use novarocks_connector_types::ConnectorError as Error;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

pub(crate) mod stream;
#[cfg(test)]
mod tests;

fn check(batch: &RecordBatch, columns: &[Key]) -> Result<(), Error> {
    if batch.num_columns() != columns.len() {
        return Err(invalid());
    }
    for ((field, a), c) in batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(columns)
    {
        if field.name() != c.name()
            || (!c.nullable() && a.null_count() != 0)
            || !c.data_type().accepts(a.data_type())
            || field
                .metadata()
                .get("PARQUET:field_id")
                .is_some_and(|id| id.parse::<i32>() != Ok(c.field_id()))
        {
            return Err(invalid());
        }
    }
    Ok(())
}

fn grow(
    resources: &Resources,
    lease: &mut Option<novarocks_connector_api::connector::ConnectorResourceReservation>,
    bytes: u64,
) -> Result<(), Error> {
    if let Some(existing) = lease {
        existing.try_grow(bytes)?
    } else if bytes > 0 {
        *lease = Some(resources.reserve_output(bytes)?)
    }
    Ok(())
}

fn page(
    batch: RecordBatch,
    columns: &[Key],
    keys: &[Key],
    resources: &Resources,
) -> Result<SourcePage, Error> {
    check(&batch, columns)?;
    let rows = batch.num_rows();
    let mut custody = PageOutputCustody::default();
    let mut source = 0u64;
    let mut allocations = HashSet::new();
    let mut fresh = None;
    let mut exact = 0u64;
    let mut channels = Vec::<ArrayRef>::with_capacity(keys.len());
    // Definition ordinals remain stable across projected SDK batches.
    let positions: HashMap<_, _> = columns
        .iter()
        .enumerate()
        .map(|(position, key)| (key.field_id(), position))
        .collect();
    let mut emitted = HashMap::<i32, usize>::new();
    for key in keys {
        resources.checkpoint()?;
        let array: ArrayRef = if key.name() == COUNT {
            grow(resources, &mut fresh, (rows as u64).saturating_mul(4))?;
            Arc::new(Int32Array::from_iter_values(std::iter::repeat_n(1, rows)))
        } else {
            let index = *positions.get(&key.field_id()).ok_or_else(invalid)?;
            if columns.get(index) != Some(key) {
                return Err(invalid());
            }
            if let Some(prior) = emitted.insert(key.field_id(), channels.len()) {
                channels.push(channels[prior].clone());
                continue;
            }
            let a = batch.column(index);
            if let Some(strings) = a.as_any().downcast_ref::<StringArray>() {
                let estimate = (rows as u64)
                    .saturating_mul(17)
                    .saturating_add(strings.value_data().len() as u64);
                grow(resources, &mut fresh, estimate)?;
                Arc::new(strings.iter().collect::<StringViewArray>())
            } else if let Some(binary) = a.as_any().downcast_ref::<BinaryArray>() {
                let estimate = (rows as u64)
                    .saturating_mul(17)
                    .saturating_add(binary.value_data().len() as u64);
                grow(resources, &mut fresh, estimate)?;
                Arc::new(binary.iter().collect::<BinaryViewArray>())
            } else {
                let data = a.to_data();
                for buffer in data
                    .buffers()
                    .iter()
                    .chain(data.nulls().map(|v| v.buffer()))
                {
                    if allocations.insert(buffer.data_ptr()) {
                        source = source.saturating_add(
                            buffer
                                .capacity()
                                .max(buffer.ptr_offset().saturating_add(buffer.len()))
                                as u64,
                        );
                    }
                }
                channels.push(a.clone());
                continue;
            }
        };
        exact = exact.saturating_add(array.get_array_memory_size() as u64);
        let reserved = fresh.as_ref().map_or(0, |r| r.bytes());
        grow(resources, &mut fresh, exact.saturating_sub(reserved))?;
        channels.push(array);
    }
    if source > 0 {
        let hold = resources.transfer_output(resources.reserve_output(source)?, source)?;
        custody.source_holds.push(hold.into_shared_source());
    }
    if let Some(fresh) = fresh {
        custody.new_output = Some(resources.transfer_output(fresh, exact)?);
    }
    resources.checkpoint()?;
    SourcePage::try_new_with_custody(rows, channels, custody)
}
