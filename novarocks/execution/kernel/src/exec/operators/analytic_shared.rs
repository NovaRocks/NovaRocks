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
//! Shared analytic input gathering, output validation and RANGE ordering.
//! Window function evaluation belongs to
//! the compiled owners; this module contains no expression/aggregate evaluator.

#[path = "analytic_failure.rs"]
mod analytic_failure;
#[path = "analytic_input_stages.rs"]
mod analytic_input_stages;

use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::runtime::task::ExecutionResult;
#[cfg(test)]
use analytic_failure::contract as analytic_contract;
use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
#[cfg(test)]
use std::collections::VecDeque;

/// Borrowed result of the ONE original analytic output-layout validator.
/// The complete carrier handoff uses the exact output column ordinal; it never
/// parses diagnostics or substitutes a function's source for an input column.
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
/// ONE original analytic input gathering. The nonempty source proof belongs
/// to each caller; this helper changes neither Arrow order nor original Data.
pub(crate) fn concat_original_analytic_input(input: &[Chunk]) -> ExecutionResult<Chunk> {
    analytic_input_stages::unscoped(analytic_input_stages::gather(
        input,
        &mut analytic_input_stages::UnscopedWork,
    ))
}

#[cfg(test)]
fn validate_analytic_output_columns(
    columns: &[ArrayRef],
    output_chunk_schema: &crate::exec::chunk::ChunkSchemaRef,
    total_rows: usize,
) -> ExecutionResult<()> {
    validate_analytic_output_columns_typed(columns, output_chunk_schema, total_rows)
        .map_err(analytic_contract)
}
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
        validate_analytic_output_column_typed(idx, col, slot.field().data_type(), total_rows)?;
    }
    Ok(())
}

pub(crate) fn validate_analytic_output_column_typed<'a>(
    column: usize,
    array: &'a arrow::array::ArrayRef,
    expected: &'a arrow::datatypes::DataType,
    total_rows: usize,
) -> Result<(), AnalyticOutputValidationFailure<'a>> {
    if array.len() != total_rows {
        return Err(AnalyticOutputValidationFailure::Length {
            column,
            expected_rows: total_rows,
            actual: array.len(),
        });
    }
    if array.data_type() != expected {
        return Err(AnalyticOutputValidationFailure::Type {
            column,
            expected,
            actual: array.data_type(),
        });
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn split_analytic_output_chunks(
    output_chunk_schema: ChunkSchemaRef,
    columns: &[ArrayRef],
    input: &[Chunk],
) -> ExecutionResult<VecDeque<Chunk>> {
    analytic_input_stages::unscoped(analytic_input_stages::split(
        output_chunk_schema,
        columns,
        input,
        &mut analytic_input_stages::UnscopedWork,
    ))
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

    fn int32_chunk(values: Vec<Option<i32>>) -> Chunk {
        Chunk::try_new_with_columns(
            int32_chunk_schema(),
            vec![Arc::new(Int32Array::from(values)) as ArrayRef],
        )
        .unwrap()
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

        let err = validate_analytic_output_columns(&columns, &two_int32_chunk_schema(), 2)
            .expect_err("column count mismatch should be rejected");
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
            err.to_string()
                .contains("analytic output column count mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn analytic_output_rejects_length_mismatch() {
        let columns = vec![Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef];

        let err = validate_analytic_output_columns(&columns, &int32_chunk_schema(), 2)
            .expect_err("column length mismatch should be rejected");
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
            err.to_string().contains("analytic output length mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn analytic_output_preserves_input_chunk_boundaries() {
        let input = vec![
            int32_chunk(vec![Some(1), Some(2)]),
            int32_chunk(vec![Some(3), Some(4), Some(5)]),
        ];
        let gathered = concat_original_analytic_input(&input).unwrap();
        let columns = gathered.columns().to_vec();
        let schema = int32_chunk_schema();
        validate_analytic_output_columns_typed(&columns, &schema, 5).unwrap();
        let output = split_analytic_output_chunks(schema, &columns, &input).unwrap();
        assert_eq!(
            output.iter().map(Chunk::len).collect::<Vec<_>>(),
            vec![2, 3]
        );
        for (actual, expected) in output.iter().zip(&input) {
            assert_eq!(
                actual.columns()[0].to_data(),
                expected.columns()[0].to_data()
            );
        }
    }
}

#[cfg(test)]
#[path = "analytic_input_stage_tests.rs"]
mod analytic_input_stage_tests;
