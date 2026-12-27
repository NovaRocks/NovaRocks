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

//! SQL semantic output provenance for physically ambiguous scalar values.

#[cfg(test)]
use arrow::datatypes::{DataType, Field};
use novarocks_catalog_types::schema::SqlType;
#[cfg(test)]
use novarocks_scalar_types::arrow_logical_type::LogicalType;
#[cfg(test)]
use novarocks_scalar_types::arrow_logical_type::field_with_logical_type;
#[cfg(test)]
use novarocks_sql_parser::Span;
use novarocks_sql_parser::ast;

use super::{AnalyzerContext, scope::AnalyzerScope};
#[cfg(test)]
use crate::analysis::ExprKind;
use crate::analysis::TypedExpr;
use crate::analyze_error::AnalyzeError;

#[cfg(test)]
#[path = "logical_container.rs"]
mod container;

enum OutputProjectionError {
    Source(crate::execution_value_type::ExecutionColumnTypeError),
    Control(novarocks_scalar_types::CompileControlError),
}
impl From<crate::execution_value_type::ExecutionColumnTypeError> for OutputProjectionError {
    fn from(error: crate::execution_value_type::ExecutionColumnTypeError) -> Self {
        Self::Source(error)
    }
}
impl AnalyzerContext<'_> {
    pub(super) fn logical_output_type(
        &self,
        _source: Option<&ast::Expr>,
        expression: &TypedExpr,
        _scope: &AnalyzerScope,
    ) -> Result<Option<SqlType>, AnalyzeError> {
        use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)
            .map_err(AnalyzeError::control)?;
        let result = crate::execution_value_type::sql_type_from_execution_value_observed(
            expression.value_type.typed_binding(),
            |units| {
                for _ in 0..units {
                    work.step().map_err(OutputProjectionError::Control)?;
                }
                // The projector calls before each actual name/container copy.
                work.flush().map_err(OutputProjectionError::Control)
            },
        );
        if let Err(OutputProjectionError::Control(error)) = &result {
            return Err(AnalyzeError::control(error.clone()));
        }
        work.finish().map_err(AnalyzeError::control)?;
        match result {
            Ok(projected) => Ok(Some(projected)),
            // SQL declarations have no NULL/Union/unsigned leaf vocabulary.
            // Absence of presentation never changes the complete bound type.
            Err(OutputProjectionError::Source(
                crate::execution_value_type::ExecutionColumnTypeError::UnrepresentableValue(_)
                | crate::execution_value_type::ExecutionColumnTypeError::UnrepresentableCarrier(_),
            )) => Ok(None),
            Err(OutputProjectionError::Source(error)) => {
                Err(AnalyzeError::internal(error.to_string()))
            }
            Err(OutputProjectionError::Control(_)) => {
                unreachable!("original control already returned")
            }
        }
    }

    pub(super) fn json_list_provenance(
        &self,
        _source: Option<&ast::Expr>,
        expression: &TypedExpr,
        _scope: &AnalyzerScope,
    ) -> bool {
        use novarocks_scalar_types::{ValueKind, ValueLogicalType};
        matches!(expression.value_type.value_type().kind(), ValueKind::List(item) if item.domain() == Some(ValueLogicalType::Json))
    }
}

#[cfg(test)]
mod tests;
