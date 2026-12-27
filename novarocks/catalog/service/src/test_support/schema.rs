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

use crate::connector::schema_creation::with_schema_creation;
use novarocks_connector_api::connector::{
    ConnectorTableMetadata, read_stack::ConnectorReadSchemaCreation,
};
use novarocks_connector_types::{ConnectorError, PureConnectorCompileError};
/// Test connector authors supply complete declarations; source Fields carry
/// only the connector's physical/attribute facts, never semantic defaults.

pub fn declared_test_metadata(
    header: novarocks_connector_api::connector::ConnectorTableMetadataHeader,
    source: arrow::datatypes::SchemaRef,
    bindings: Vec<novarocks_scalar_types::FunctionValueType>,
) -> ConnectorTableMetadata {
    let context = super::test_request_context();
    with_schema_creation(&context, |creation| {
        declared_test_metadata_with_creation(header, source, bindings, creation)
    })
    .expect("explicit complete test connector metadata")
}

pub fn declared_test_metadata_with_creation(
    header: novarocks_connector_api::connector::ConnectorTableMetadataHeader,
    source: arrow::datatypes::SchemaRef,
    bindings: Vec<novarocks_scalar_types::FunctionValueType>,
    creation: &mut ConnectorReadSchemaCreation<'_>,
) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
    assert_eq!(source.fields().len(), bindings.len());
    let schema = creation.arc(arrow::datatypes::Schema::new(
        source
            .fields()
            .iter()
            .zip(&bindings)
            .map(|(field, value)| {
                arrow::datatypes::Field::new(
                    field.name(),
                    value.data_type().clone(),
                    value.nullable(),
                )
            })
            .collect::<Vec<_>>(),
    ))?;
    let storage = creation.storage();
    let execution = {
        let (request, work) = creation.observers();
        novarocks_connector_types::ConnectorReadExecutionSchema::try_new_observed(
            schema,
            bindings.into_boxed_slice(),
            storage,
            |layout| request(layout).map_err(PureConnectorCompileError::Control),
            |units| work(units).map_err(PureConnectorCompileError::Control),
        )?
    };
    ConnectorTableMetadata::try_new_typed(header, source, execution, creation)
}
