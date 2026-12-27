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
//! Sorter kernels used by sort operators.
//!
//! Responsibilities:
//! - Host reusable sorter implementations so the pipeline operator can choose
//!   full-sort vs. top-n behavior explicitly.
//! - Keep sorting algorithms isolated from operator state transitions.

#[cfg(test)]
use crate::exec::chunk::Chunk;
#[cfg(test)]
use crate::exec::chunk::type_compatibility::check_exact;
#[cfg(test)]
use crate::exec::chunk::type_compatibility::retag_column;
#[cfg(test)]
use arrow::array::ArrayRef;
#[cfg(test)]
use arrow::{
    array::Decimal128Array,
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
#[cfg(test)]
use std::sync::Arc;

pub(super) mod candidates;
pub(super) mod creation;
pub(super) mod cursor;
pub(super) mod keys;
mod operation_failure;
pub(super) mod segment;

#[cfg(test)]
fn sort_field_from_array(field: &Field, array: &ArrayRef) -> Field {
    Field::new(
        field.name(),
        array.data_type().clone(),
        field.is_nullable() || array.null_count() > 0,
    )
    .with_metadata(field.metadata().clone())
}

#[cfg(test)]
pub(crate) fn merged_sort_schema_for_chunks(chunks: &[Chunk]) -> Result<SchemaRef, String> {
    let first_schema = chunks
        .first()
        .ok_or_else(|| "sort schema merge requires non-empty chunks".to_string())?
        .schema();
    let field_count = first_schema.fields().len();
    let mut fields = first_schema
        .fields()
        .iter()
        .zip(chunks[0].record_batch().columns().iter())
        .map(|(field, array)| sort_field_from_array(field.as_ref(), array))
        .collect::<Vec<_>>();
    let mut changed = first_schema
        .fields()
        .iter()
        .zip(fields.iter())
        .any(|(original, merged)| original.as_ref() != merged);

    for chunk in chunks {
        let schema = chunk.schema();
        if schema.fields().len() != field_count {
            return Err(format!(
                "sort schema field count mismatch: expected={} actual={}",
                field_count,
                schema.fields().len()
            ));
        }
        for (idx, expected) in fields.clone().iter().enumerate().take(field_count) {
            let actual = schema.field(idx);
            let actual = sort_field_from_array(actual, chunk.record_batch().column(idx));
            if expected.name() != actual.name()
                || check_exact(expected.data_type(), actual.data_type()).is_err()
            {
                return Err(format!(
                    "sort schema field mismatch at index {}: expected=({}, {:?}) actual=({}, {:?})",
                    idx,
                    expected.name(),
                    expected.data_type(),
                    actual.name(),
                    actual.data_type()
                ));
            }
            let nullable = expected.is_nullable()
                || actual.is_nullable()
                || chunk.record_batch().column(idx).null_count() > 0;
            if nullable != expected.is_nullable() {
                fields[idx] = expected.clone().with_nullable(nullable);
                changed = true;
            }
        }
    }

    if !changed {
        return Ok(first_schema);
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        first_schema.metadata().clone(),
    )))
}

#[cfg(test)]
fn normalize_sort_array_for_field(array: &ArrayRef, field: &Field) -> Result<ArrayRef, String> {
    if let Err(mismatch) = check_exact(field.data_type(), array.data_type()) {
        return Err(format!(
            "sort payload type mismatch for field {}: array={:?} field={:?} ({:?})",
            field.name(),
            array.data_type(),
            field.data_type(),
            mismatch.kind
        ));
    }
    retag_column(array, field.data_type()).map_err(|m| {
        format!(
            "sort payload retag failed for field {}: array={:?} field={:?} ({:?})",
            field.name(),
            array.data_type(),
            field.data_type(),
            m.kind
        )
    })
}

#[cfg(test)]
pub(crate) fn normalize_sort_batch_for_schema(
    chunk: &Chunk,
    schema: &SchemaRef,
    chunk_index: usize,
) -> Result<RecordBatch, String> {
    if chunk.record_batch().num_columns() != schema.fields().len() {
        return Err(format!(
            "sort chunk column count mismatch at index {}: batch_columns={} schema_fields={}",
            chunk_index,
            chunk.record_batch().num_columns(),
            schema.fields().len()
        ));
    }
    let columns = chunk
        .record_batch()
        .columns()
        .iter()
        .zip(schema.fields().iter())
        .map(|(array, field)| normalize_sort_array_for_field(array, field.as_ref()))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(|e| {
        format!(
            "failed to normalize sort chunk schema at index {}: {e}",
            chunk_index
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::chunk::ChunkSchema;
    use arrow::array::StringArray;
    use novarocks_local_program::SlotId;

    fn decimal_chunk(precision: u8, scale: i8, value: i128) -> Chunk {
        let data_type = DataType::Decimal128(precision, scale);
        let array = Decimal128Array::from(vec![Some(value)])
            .with_precision_and_scale(precision, scale)
            .expect("decimal array");
        let schema = Arc::new(Schema::new(vec![Field::new(
            "price",
            data_type.clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array) as ArrayRef])
            .expect("record batch");
        let chunk_schema =
            ChunkSchema::try_ref_from_schema_and_slot_ids(schema.as_ref(), &[SlotId::new(1)])
                .expect("chunk schema");
        Chunk::try_new_with_chunk_schema(batch, chunk_schema).expect("chunk")
    }

    #[test]
    fn merged_sort_schema_rejects_decimal_precision_drift() {
        let left = decimal_chunk(10, 2, 1234);
        let right = decimal_chunk(38, 2, 5678);

        let err = merged_sort_schema_for_chunks(&[left, right])
            .expect_err("sort concat must reject decimal precision drift");

        assert!(err.contains("sort schema field mismatch"), "err={err}");
        assert!(err.contains("Decimal128(10, 2)"), "err={err}");
        assert!(err.contains("Decimal128(38, 2)"), "err={err}");
    }

    #[test]
    fn normalize_sort_batch_rejects_utf8_binary_type_drift() {
        let source_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            true,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![Arc::new(StringArray::from(vec![Some("abc")])) as ArrayRef],
        )
        .expect("record batch");
        let chunk_schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
            source_schema.as_ref(),
            &[SlotId::new(7)],
        )
        .expect("chunk schema");
        let chunk = Chunk::try_new_with_chunk_schema(batch, chunk_schema).expect("chunk");
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            true,
        )]));

        let err = normalize_sort_batch_for_schema(&chunk, &target_schema, 0)
            .expect_err("sort normalize must reject Utf8/Binary descriptor drift");

        assert!(err.contains("sort payload type mismatch"), "err={err}");
        assert!(err.contains("Utf8"), "err={err}");
        assert!(err.contains("Binary"), "err={err}");
    }
}
