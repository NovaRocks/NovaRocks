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

//! Generic terminal connector writer boundary.
//!
//! This module deliberately contains only Arrow and SQL planner facts.  The
//! application resolves a [`SqlWritePlanInput`] through its request-local
//! binding token and attaches a concrete connector writer after placement.

use crate::column_value_type::ColumnValueType;
use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use novarocks_catalog_types::schema::ColumnDef;

use crate::planner::distributed::write::contract::SqlWritePlanInput;

/// The writer input schema, one field per input column.
///
/// Fields contain only the declared normalized value layout and NULL law.
/// Statistics borrow the same original input columns' complete declarations;
/// this representation never carries logical identity in annotations.
pub(crate) fn target_schema_from_sql_write_plan_input(
    sink: &SqlWritePlanInput,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<SchemaRef, crate::compiler::SqlCompileError> {
    let fields = sink
        .contract
        .input_columns
        .iter()
        .map(|column| writer_input_field(column, control))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

/// Materialize one writer input column as the Arrow field its declared value
/// type authors.
fn writer_input_field(
    column: &ColumnDef,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<arrow::datatypes::Field, crate::compiler::SqlCompileError> {
    use super::auxiliary::WriterInputTypeError;
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    let value = column
        .declared_value_type_observed::<WriterInputTypeError>(|| {
            control
                .checkpoint(novarocks_scalar_types::CompilePhase::Validate, 1)
                .map_err(WriterInputTypeError::Control)
        })
        .map_err(|error| match error {
            WriterInputTypeError::Control(error) => crate::compiler::SqlCompileError::from(error),
            WriterInputTypeError::Declaration(error) => {
                crate::compiler::SqlCompileError::Compilation(format!(
                    "write input column `{}`: {error}",
                    column.name
                ))
            }
        })?;
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    Ok(arrow::datatypes::Field::new(
        column.name.clone(),
        value.data_type().clone(),
        value.nullable(),
    ))
}

#[cfg(test)]
mod tests;
