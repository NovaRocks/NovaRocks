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
//! Layout checks for a single window row and RANGE ordering.

#[cfg(test)]
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
#[cfg(test)]
use arrow::array::ArrayRef;
use arrow::datatypes::DataType;

#[derive(Debug)]
pub(crate) enum AnalyticOutputValidationFailure<'a> {
    ColumnCount {
        expected: usize,
        actual: usize,
    },
    Length {
        column: usize,
        expected_rows: usize,
        actual: usize,
    },
    Type {
        column: usize,
        expected: &'a DataType,
        actual: &'a DataType,
    },
}
#[cfg(test)]
impl AnalyticOutputValidationFailure<'_> {
    pub(crate) fn output_ordinal(&self) -> Option<usize> {
        match self {
            Self::ColumnCount { .. } => None,
            Self::Length { column, .. } | Self::Type { column, .. } => Some(*column),
        }
    }
}
impl std::fmt::Display for AnalyticOutputValidationFailure<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ColumnCount { expected, actual } => write!(
                f,
                "analytic output column count mismatch: descriptor={expected} actual={actual}"
            ),
            Self::Length {
                column,
                expected_rows,
                actual,
            } => write!(
                f,
                "analytic output length mismatch at column {column}: expected_rows={expected_rows} actual={actual}"
            ),
            Self::Type {
                column,
                expected,
                actual,
            } => write!(
                f,
                "analytic output type mismatch at column {column}: descriptor={expected:?} actual={actual:?}"
            ),
        }
    }
}
#[cfg(test)]
pub(crate) fn validate_analytic_output_columns_typed<'a>(
    columns: &'a [ArrayRef],
    output_chunk_schema: &'a crate::exec::chunk::ChunkSchemaRef,
    total_rows: usize,
) -> Result<(), AnalyticOutputValidationFailure<'a>> {
    let expected_columns = output_chunk_schema.slots().len();
    if columns.len() != expected_columns {
        return Err(AnalyticOutputValidationFailure::ColumnCount {
            expected: expected_columns,
            actual: columns.len(),
        });
    }
    for (idx, (col, slot)) in columns.iter().zip(output_chunk_schema.slots()).enumerate() {
        validate_analytic_output_column_typed(
            idx,
            col.data_type(),
            col.len(),
            slot.field().data_type(),
            total_rows,
        )?;
    }
    Ok(())
}

pub(crate) fn validate_analytic_output_column_typed<'a>(
    column: usize,
    actual: &'a DataType,
    len: usize,
    expected: &'a arrow::datatypes::DataType,
    total_rows: usize,
) -> Result<(), AnalyticOutputValidationFailure<'a>> {
    if len != total_rows {
        return Err(AnalyticOutputValidationFailure::Length {
            column,
            expected_rows: total_rows,
            actual: len,
        });
    }
    if actual != expected {
        return Err(AnalyticOutputValidationFailure::Type {
            column,
            expected,
            actual,
        });
    }
    Ok(())
}

/// RANGE arithmetic always places NaN last before applying the search
/// direction, independent of the relation key's NULL placement.
pub(super) fn cmp_f64(a: f64, b: f64) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(std::cmp::Ordering::Equal),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use arrow::array::{Int32Array, Int64Array};
    use arrow::datatypes::Field;
    use novarocks_local_program::SlotId;
    use std::sync::Arc;

    fn int32_chunk_schema() -> ChunkSchemaRef {
        Arc::new(
            ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
                SlotId::new(1),
                Field::new("v", DataType::Int32, true),
                None,
                None,
            )])
            .unwrap(),
        )
    }

    fn int64_chunk_schema() -> ChunkSchemaRef {
        Arc::new(
            ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
                SlotId::new(1),
                Field::new("v", DataType::Int64, true),
                None,
                None,
            )])
            .unwrap(),
        )
    }

    fn binary_output_chunk_schema() -> ChunkSchemaRef {
        Arc::new(
            ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
                SlotId::new(1),
                Field::new("v", DataType::Binary, true),
                None,
                None,
            )])
            .unwrap(),
        )
    }

    fn two_int32_chunk_schema() -> ChunkSchemaRef {
        Arc::new(
            ChunkSchema::try_new(vec![
                ChunkSlotSchema::new_with_field(
                    SlotId::new(1),
                    Field::new("v", DataType::Int32, true),
                    None,
                    None,
                ),
                ChunkSlotSchema::new_with_field(
                    SlotId::new(2),
                    Field::new("w", DataType::Int32, true),
                    None,
                    None,
                ),
            ])
            .unwrap(),
        )
    }

    fn int64_chunk(values: Vec<Option<i64>>) -> Chunk {
        Chunk::try_new_with_columns(
            int64_chunk_schema(),
            vec![Arc::new(Int64Array::from(values)) as ArrayRef],
        )
        .unwrap()
    }

    #[test]
    fn analytic_output_rejects_descriptor_type_drift() {
        // Validate the same Int64 source against the Binary descriptor through
        // the retained typed layout owner, without a retired window evaluator.
        let input = int64_chunk(vec![Some(1), Some(2)]);
        let columns = input.columns().to_vec();
        let output = binary_output_chunk_schema();
        let error = validate_analytic_output_columns_typed(&columns, &output, 2)
            .expect_err("descriptor drift should be rejected");
        let AnalyticOutputValidationFailure::Type {
            column,
            expected,
            actual,
        } = &error
        else {
            panic!("exact original type failure");
        };
        assert_eq!(*column, 0);
        assert_eq!(*expected, &DataType::Binary);
        assert_eq!(*actual, &DataType::Int64);
        assert_eq!(error.output_ordinal(), Some(0));
        assert_eq!(
            error.to_string(),
            "analytic output type mismatch at column 0: descriptor=Binary actual=Int64"
        );
    }

    #[test]
    fn analytic_output_rejects_column_count_mismatch() {
        let columns = vec![Arc::new(Int32Array::from(vec![Some(1), Some(2)])) as ArrayRef];

        let schema = two_int32_chunk_schema();
        let typed = validate_analytic_output_columns_typed(&columns, &schema, 2).unwrap_err();
        assert!(matches!(
            typed,
            AnalyticOutputValidationFailure::ColumnCount {
                expected: 2,
                actual: 1
            }
        ));
        assert_eq!(typed.output_ordinal(), None);

        assert!(
            typed
                .to_string()
                .contains("analytic output column count mismatch"),
            "unexpected error: {typed}"
        );
    }

    #[test]
    fn analytic_output_rejects_length_mismatch() {
        let columns = vec![Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef];

        let schema = int32_chunk_schema();
        let typed = validate_analytic_output_columns_typed(&columns, &schema, 2).unwrap_err();
        assert!(matches!(
            typed,
            AnalyticOutputValidationFailure::Length {
                column: 0,
                expected_rows: 2,
                actual: 1
            }
        ));
        assert_eq!(typed.output_ordinal(), Some(0));

        assert!(
            typed
                .to_string()
                .contains("analytic output length mismatch"),
            "unexpected error: {typed}"
        );
    }
}
