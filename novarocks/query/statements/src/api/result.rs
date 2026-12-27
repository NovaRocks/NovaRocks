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

//! Materialized local statements retain their own Arrow batches.
use arrow::{
    array::ArrayRef,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_coordination::delivery::ResultField;
use novarocks_scalar_types::FunctionValueType;
use std::sync::Arc;
/// Fully materialized immediate query output owned by the query application.
///
/// Unlike distributed [`novarocks_coordination::delivery::QueryResultStream`] delivery, an immediate result has
/// already been produced by a synchronous application command. It retains
/// only Arrow batches and application-visible column metadata: execution
/// chunks and their slot mappings are an execution implementation detail and
/// must not escape into a client-session contract.
#[derive(Clone, Debug)]
pub struct QueryResult {
    pub columns: Vec<ResultField>,
    pub batches: Vec<RecordBatch>,
}

impl QueryResult {
    pub fn row_count(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    pub fn into_batches(self) -> Vec<RecordBatch> {
        self.batches
    }

    /// Empty schema, empty batches. Used as the no-op output when an IVM
    /// branch (insert or delete) has zero input files or rows.
    pub fn empty() -> Self {
        Self {
            columns: Vec::new(),
            batches: Vec::new(),
        }
    }
}

/// Projects existing Arrow arrays and application-visible declarations.
pub fn build_arrow_query_result(
    columns: Vec<ResultField>,
    arrays: Vec<ArrayRef>,
) -> Result<QueryResult, String> {
    build_arrow_query_result_unbounded(columns, arrays)
}

pub(super) fn build_arrow_query_result_unbounded(
    columns: Vec<ResultField>,
    arrays: Vec<ArrayRef>,
) -> Result<QueryResult, String> {
    let schema = immediate_result_arrow_schema(&columns);
    build_arrow_query_result_with_schema(columns, arrays, schema)
}

pub(super) fn immediate_result_arrow_schema(
    columns: &[ResultField],
) -> arrow::datatypes::SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(column.name(), column.data_type().clone(), column.nullable()))
            .collect::<Vec<_>>(),
    ))
}

pub(super) fn build_arrow_query_result_with_schema(
    columns: Vec<ResultField>,
    arrays: Vec<ArrayRef>,
    schema: arrow::datatypes::SchemaRef,
) -> Result<QueryResult, String> {
    if columns.len() != arrays.len() {
        return Err("immediate result column and array counts must match".to_owned());
    }
    let batch = RecordBatch::try_new(schema, arrays)
        .map_err(|error| format!("build immediate result batch failed: {error}"))?;
    Ok(QueryResult {
        columns,
        batches: vec![batch],
    })
}

/// Builds a plain string result for callers already holding the source values.
/// Governed producers use LocalResultProducer to authorize their storage.
pub fn build_string_query_result(name: &str, rows: Vec<String>) -> Result<QueryResult, String> {
    build_arrow_query_result(
        vec![ResultField::new(
            name,
            FunctionValueType::new(DataType::Utf8, false),
        )],
        vec![Arc::new(arrow::array::StringArray::from(rows))],
    )
}

#[cfg(test)]
mod tests;
