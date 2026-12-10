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

//! Sender-side physical projection of one admitted row window.
use std::{alloc::Layout, collections::HashMap, sync::Arc};

use arrow::{
    array::{Array, ArrayRef, DictionaryArray, Int32Array, UInt64Array},
    datatypes::{DataType, FieldRef, Int32Type, Schema},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use novarocks_arrow_batch_codec::{BatchRecipe, RepresentationPolicy};
use novarocks_functions::KernelEvaluationControl;
use novarocks_scalar_types::owned_resources::{
    hashmap::fresh_table_layout, layout::LayoutResourceError,
};
use novarocks_value_arrays::{ByteLayout, access::ByteSource};

use super::{ExchangeFailure, failure};
use crate::exec::{
    chunk::{
        ArrayNormalizationStep,
        selected_window::{SelectedWindow, funded_vec, value_error},
    },
    pipeline::operator::InputConstructionOwner,
};

pub(super) fn project_unit_window(
    recipe: &BatchRecipe,
    batch: &RecordBatch,
    retained: &dyn InputConstructionOwner,
    scratch: &dyn InputConstructionOwner,
    control: &dyn KernelEvaluationControl,
) -> Result<Option<RecordBatch>, ExchangeFailure> {
    if batch.num_columns() != recipe.declarations().len() {
        return Err(failure::contract(
            "exchange sender window width differs from recipe",
        ));
    }
    let mut projection = SelectedWindow {
        retained,
        scratch,
        control,
        column: 0,
        copy_view_backing: true,
    };
    let mut first = None;
    for (ordinal, source) in batch.columns().iter().enumerate() {
        projection.column = ordinal;
        if needs_projection(&projection, source.data_type())? {
            first = Some(ordinal);
            break;
        }
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let mut columns = funded_vec(projection.retained, batch.num_columns())?;
    let mut fields = funded_vec(projection.retained, batch.num_columns())?;
    let original_schema = batch.schema_ref();
    for (ordinal, source) in batch.columns().iter().enumerate() {
        projection.column = ordinal;
        let original_field = &original_schema.fields()[ordinal];
        if ordinal < first
            || (ordinal != first && !needs_projection(&projection, source.data_type())?)
        {
            columns.push(Arc::clone(source));
            fields.push(Arc::clone(original_field));
            continue;
        }
        let declaration = &recipe.declarations()[ordinal];
        if !novarocks_scalar_types::value_layout_matches_carrier_with_nullability_observed(
            declaration.typed_binding().layout(),
            source.data_type(),
            novarocks_scalar_types::CarrierNullabilityPolicy::Permissive,
            |_| Ok::<_, ExchangeFailure>(projection.work(1)?),
        )? {
            return Err(failure::contract(
                "exchange sender carrier differs from the frozen value layout",
            ));
        }
        let field = &recipe.schema().fields()[ordinal];
        let array = if recipe.representation_policy(ordinal)
            == Some(RepresentationPolicy::CanonicalOrInt32Utf8Dictionary)
            && matches!(source.data_type(), DataType::Dictionary(..))
        {
            project_top_dictionary(&projection, source, field.data_type())?
        } else {
            projection.project_column(source, field.data_type())?
        };
        let projected_field = if array.data_type() == field.data_type() {
            Arc::clone(field)
        } else {
            // The codec owns the actual dictionary tag and ID. Only the
            // physical field of this intermediate batch is authored here.
            projection.observe(
                &[],
                ArrayNormalizationStep::RebuildField {
                    source: field,
                    target: array.data_type(),
                    name: field.name(),
                },
            )?;
            Arc::new(arrow::datatypes::Field::new(
                field.name(),
                array.data_type().clone(),
                field.is_nullable(),
            ))
        };
        columns.push(array);
        fields.push(projected_field);
    }
    projection
        .retained
        .request(novarocks_scalar_types::owned_resources::layout::arc_layout(
            extent(Layout::array::<FieldRef>(fields.len()))?,
        )?)?;
    projection
        .retained
        .request(novarocks_scalar_types::owned_resources::layout::arc_layout(
            Layout::new::<Schema>(),
        )?)?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options)
        .map(Some)
        .map_err(arrow_error)
}

fn needs_projection(
    projection: &SelectedWindow<'_>,
    ty: &DataType,
) -> Result<bool, ExchangeFailure> {
    let mut needed = false;
    crate::exec::chunk::validate_chunk_carrier_encoding_observed(ty, &mut |ty| {
        projection.work(1)?;
        needed |= matches!(
            ty,
            DataType::Utf8View | DataType::BinaryView | DataType::Dictionary(..)
        );
        Ok::<_, ExchangeFailure>(())
    })?;
    Ok(needed)
}

fn project_top_dictionary(
    projection: &SelectedWindow<'_>,
    source: &ArrayRef,
    target: &DataType,
) -> Result<ArrayRef, ExchangeFailure> {
    let layout = ByteLayout::from_data_type(target)
        .ok_or_else(|| failure::contract("exchange dictionary target is not a byte layout"))?;
    let values = ByteSource::parse(source, layout, None).map_err(value_error)?;
    let keys = values
        .dictionary_keys()
        .ok_or_else(|| failure::contract("exchange dictionary keys are absent"))?;
    let distinct_bound = values.values().len().min(keys.len());
    let table = fresh_table_layout::<usize, i32>(distinct_bound)?;
    if let Some(layout) = table.layout {
        projection.scratch.request(layout)?;
    }
    let mut by_original = HashMap::new();
    by_original
        .try_reserve(distinct_bound)
        .map_err(failure::allocation)?;
    let mut used = funded_vec(projection.scratch, distinct_bound)?;
    let mut remapped = funded_vec(projection.retained, keys.len())?;
    let mut repeated = false;
    for row in 0..keys.len() {
        projection.work(1)?;
        let Some(original) = values.mapped_row(row).map_err(value_error)? else {
            remapped.push(0);
            continue;
        };
        let key = match by_original.entry(original) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                repeated = true;
                *entry.get()
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let next =
                    i32::try_from(used.len()).map_err(|_| LayoutResourceError::Arithmetic)?;
                used.push(original as u64);
                *entry.insert(next)
            }
        };
        remapped.push(key);
    }
    if !repeated {
        return Ok(projection.project_column(source, target)?);
    }
    projection.note_buffer()?;
    let clipped = projection.take(values.values(), &UInt64Array::from(used))?;
    projection.observe(
        &[],
        ArrayNormalizationStep::RebuildArray {
            path: &[],
            source,
            target: source.data_type(),
        },
    )?;
    projection.note_buffer()?;
    let keys = Int32Array::new(remapped.into(), keys.nulls().cloned());
    let output = DictionaryArray::<Int32Type>::try_new(keys, clipped).map_err(arrow_error)?;
    projection.work(0)?;
    Ok(Arc::new(output))
}

fn extent<T>(result: Result<T, std::alloc::LayoutError>) -> Result<T, LayoutResourceError> {
    result.map_err(|_| LayoutResourceError::Arithmetic)
}

fn arrow_error(error: arrow::error::ArrowError) -> ExchangeFailure {
    failure::arrow(failure::ArrowOperation::Construct, error)
}
