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

//! Iceberg V3 row-lineage column synthesis helpers.
//!
//! The reserved field IDs and fallback rules are Iceberg physical-format
//! facts. They remain connector-private: consumers receive ordinary Arrow
//! batches after the connector reader has applied this transformation.
//!
//! # The inherit-vs-stored rule
//!
//! Each column prefers a stored non-null value. A missing row ID inherits
//! from the file's allocation range, if any. The update sequence inherits
//! from the data file even for rows written before the upgrade to V3.

use arrow::array::{Array, ArrayRef, Int64Array};
use arrow::datatypes::Schema;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// Iceberg v2 row-level-delete virtual column names.
pub const ICEBERG_FILE_PATH_COL: &str = "_file";
pub const ICEBERG_ROW_POS_COL: &str = "_pos";

/// Iceberg v3 row-lineage virtual column names.
pub const ICEBERG_ROW_ID_COL: &str = "_row_id";
pub const ICEBERG_LAST_UPDATED_SEQ_COL: &str = "_last_updated_sequence_number";

/// Iceberg v3 reserved field IDs from the table-format specification.
pub const ICEBERG_RESERVED_FIELD_ID_ROW_ID: i32 = i32::MAX - 107;
pub const ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER: i32 = i32::MAX - 108;

pub fn is_iceberg_row_id(name: &str) -> bool {
    name.eq_ignore_ascii_case(ICEBERG_ROW_ID_COL)
}

pub fn is_iceberg_last_updated_sequence_number(name: &str) -> bool {
    name.eq_ignore_ascii_case(ICEBERG_LAST_UPDATED_SEQ_COL)
}

/// The two Iceberg v3 row-lineage columns, as a closed set.
///
/// They are the only columns a data file may materialize under a reserved
/// field ID, so naming them as their own type keeps a caller from asking
/// whether `_file` or `_pos` was "stored" -- a question with no meaning.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum IcebergRowLineageColumn {
    RowId,
    LastUpdatedSequenceNumber,
}

impl IcebergRowLineageColumn {
    pub const fn field_id(self) -> i32 {
        match self {
            Self::RowId => ICEBERG_RESERVED_FIELD_ID_ROW_ID,
            Self::LastUpdatedSequenceNumber => {
                ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER
            }
        }
    }

    pub const fn column_name(self) -> &'static str {
        match self {
            Self::RowId => ICEBERG_ROW_ID_COL,
            Self::LastUpdatedSequenceNumber => ICEBERG_LAST_UPDATED_SEQ_COL,
        }
    }
}

/// Indices of stored row-lineage columns (`_row_id`, `_last_updated_seq`) in a
/// batch schema, if present.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct StoredRowLineageIndices {
    pub(crate) row_id: Option<usize>,
    pub(crate) last_updated_seq: Option<usize>,
}

impl StoredRowLineageIndices {
    /// Where one row-lineage column sits, when the schema materializes it.
    pub(crate) const fn index_of(self, column: IcebergRowLineageColumn) -> Option<usize> {
        match column {
            IcebergRowLineageColumn::RowId => self.row_id,
            IcebergRowLineageColumn::LastUpdatedSequenceNumber => self.last_updated_seq,
        }
    }

    /// Whether the schema materializes this column at all. The two columns are
    /// independent, so this is asked once per column.
    pub(crate) const fn contains(self, column: IcebergRowLineageColumn) -> bool {
        self.index_of(column).is_some()
    }
}

/// Locate stored row-lineage columns by their reserved Iceberg field IDs.
///
/// Field ID, never name: a table may legitimately own a user column called
/// `_row_id`, and a rewritten file's reserved column is identified by the
/// spec's reserved ID alone.
pub(crate) fn stored_row_lineage_indices(schema: &Schema) -> StoredRowLineageIndices {
    let mut out = StoredRowLineageIndices::default();
    for (idx, field) in schema.fields().iter().enumerate() {
        let Some(field_id_str) = field.metadata().get(PARQUET_FIELD_ID_META_KEY) else {
            continue;
        };
        let Ok(field_id) = field_id_str.parse::<i32>() else {
            continue;
        };
        if field_id == ICEBERG_RESERVED_FIELD_ID_ROW_ID && out.row_id.is_none() {
            out.row_id = Some(idx);
        } else if field_id == ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER
            && out.last_updated_seq.is_none()
        {
            out.last_updated_seq = Some(idx);
        }
    }
    out
}

/// Locate one stored row-lineage column's values in a batch.
fn stored_values<'a>(
    schema: &Schema,
    columns: &'a [ArrayRef],
    column: IcebergRowLineageColumn,
) -> Result<Option<&'a Int64Array>, String> {
    let name = column.column_name();
    let Some(index) = stored_row_lineage_indices(schema).index_of(column) else {
        return Ok(None);
    };
    let array = columns.get(index).ok_or_else(|| {
        format!(
            "row-lineage stored {name} column index {index} out of bounds (columns.len={})",
            columns.len()
        )
    })?;
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            format!(
                "stored {name} column must be Int64, got {:?}",
                array.data_type()
            )
        })
        .map(Some)
}

/// Resolve `_row_id` for every row of a batch.
///
/// Unallocated files leave missing IDs null. Allocated files fill them
/// with `first_row_id + position`.
///
/// `positions` are the rows' file-level absolute zero-based positions. They
/// are required for allocated files because a batch-relative index is not a
/// file position for any batch after the first, and a wrong `_row_id` is
/// indistinguishable from a right one.
pub(crate) fn synthesize_row_id(
    schema: &Schema,
    columns: &[ArrayRef],
    num_rows: usize,
    first_row_id: Option<i64>,
    positions: &[i64],
) -> Result<Vec<Option<i64>>, String> {
    let stored = stored_values(schema, columns, IcebergRowLineageColumn::RowId)?;
    let Some(first_row_id) = first_row_id else {
        return Ok(match stored {
            Some(values) => values.iter().collect(),
            None => vec![None; num_rows],
        });
    };

    if positions.len() != num_rows {
        return Err(format!(
            "synthesize_row_id positions.len()={} does not match num_rows={num_rows}",
            positions.len()
        ));
    }

    let mut out = Vec::with_capacity(num_rows);
    for (row, position) in positions.iter().copied().enumerate().take(num_rows) {
        if let Some(stored) = stored
            && !stored.is_null(row)
        {
            out.push(Some(stored.value(row)));
            continue;
        }
        let computed = first_row_id.checked_add(position).ok_or_else(|| {
            format!(
                "Row ID overflow when computing fallback _row_id: first_row_id={first_row_id}, position={position}"
            )
        })?;
        out.push(Some(computed));
    }
    Ok(out)
}

/// Resolve `_last_updated_sequence_number` for every row of a batch.
///
/// A stored non-null value wins and every other row inherits the data file's
/// own sequence number, independently of row ID allocation.
/// That sequence fact is demanded only by a row that inherits.
pub(crate) fn synthesize_last_updated_sequence_number(
    schema: &Schema,
    columns: &[ArrayRef],
    num_rows: usize,
    data_sequence_number: Option<i64>,
) -> Result<Vec<Option<i64>>, String> {
    let stored = stored_values(
        schema,
        columns,
        IcebergRowLineageColumn::LastUpdatedSequenceNumber,
    )?;

    let mut out = Vec::with_capacity(num_rows);
    for row in 0..num_rows {
        if let Some(stored) = stored
            && !stored.is_null(row)
        {
            out.push(Some(stored.value(row)));
            continue;
        }
        out.push(Some(data_sequence_number.ok_or_else(|| {
            format!(
                "row {row} inherits its {ICEBERG_LAST_UPDATED_SEQ_COL} but the data file carries no data sequence number"
            )
        })?));
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
