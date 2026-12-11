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

use arrow_schema::Field;
use crate::{ConnectorError, ConnectorErrorKind};

#[derive(Clone, Debug)]
pub struct ConnectorWriteFieldRequest {
    field: Field,
    execution_type: Option<novarocks_scalar_types::FunctionValueType>,
    storage_type: Option<novarocks_scalar_types::FunctionValueType>,
}

impl PartialEq for ConnectorWriteFieldRequest {
    fn eq(&self, other: &Self) -> bool {
        self.execution_type == other.execution_type
            && self.storage_type == other.storage_type
            && novarocks_scalar_types::arrow_fields_exact(&self.field, &other.field)
    }
}
impl Eq for ConnectorWriteFieldRequest {}

impl ConnectorWriteFieldRequest {
    pub fn new(field: Field) -> Self {
        Self {
            field,
            execution_type: None,
            storage_type: None,
        }
    }

    /// Carry the SQL/provider author's complete value binding separately from
    /// the original provider field. The legacy constructor remains only while
    /// production request authors migrate to this explicit projection.
    pub fn try_new_typed(
        field: Field,
        execution_type: novarocks_scalar_types::FunctionValueType,
    ) -> Result<Self, ConnectorError> {
        let matches = crate::write_field_matches_execution_type_observed::<
            novarocks_scalar_types::ValueTypeError,
        >(&field, &execution_type, |_| Ok(()))
        .map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
        })?;
        if !matches {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "writer request source field conflicts with its explicit execution projection",
            ));
        }
        Ok(Self {
            field,
            execution_type: Some(execution_type),
            storage_type: None,
        })
    }

    /// Preserve the provider's complete independent storage declaration.
    pub fn with_storage_type(
        mut self,
        storage_type: novarocks_scalar_types::FunctionValueType,
    ) -> Result<Self, ConnectorError> {
        let input = self.execution_type.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "writer storage projection requires its complete input declaration",
            )
        })?;
        crate::validate_write_input_projection_observed(
            input,
            Some(&storage_type),
            || Ok::<(), ConnectorError>(()),
        )?;
        self.storage_type = Some(storage_type);
        Ok(self)
    }
    pub fn storage_type(&self) -> Option<&novarocks_scalar_types::FunctionValueType> {
        self.storage_type.as_ref()
    }

    pub fn execution_type(&self) -> Option<&novarocks_scalar_types::FunctionValueType> {
        self.execution_type.as_ref()
    }

    pub fn field(&self) -> &Field {
        &self.field
    }
}

