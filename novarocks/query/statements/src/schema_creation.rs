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

use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_api::connector::{
    ConnectorOperationControl, ConnectorOperationControlView, ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind, PureConnectorCompileError};
use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};
use std::alloc::Layout;
pub fn with_schema_creation<T>(
    context: &ConnectorRequestContext,
    author: impl FnOnce(
        &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<T, PureConnectorCompileError<ConnectorError>>,
) -> Result<T, PureConnectorCompileError<ConnectorError>> {
    with_original_control(context.original_operation_control(), author)
}

pub fn observe_schema_control(
    control: &ConnectorOperationControlView,
) -> Result<(), CompileControlError> {
    control.check_active().map_err(|cause| match cause.kind() {
        ConnectorErrorKind::Cancelled => CompileControlError::Cancelled,
        ConnectorErrorKind::DeadlineExceeded => CompileControlError::DeadlineExceeded,
        _ => unreachable!("operation control exposed a non-control failure"),
    })
}

pub fn with_original_control<T>(
    control: ConnectorOperationControlView,
    author: impl FnOnce(
        &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<T, PureConnectorCompileError<ConnectorError>>,
) -> Result<T, PureConnectorCompileError<ConnectorError>> {
    let observe = || observe_schema_control(&control);
    observe()?;
    let mut construction = |_: Layout| observe();
    let mut work = |_: usize| observe();
    let mut creation = ConnectorReadSchemaCreation::new(
        ValueTypeStorageLifetime::pure(),
        &mut construction,
        &mut work,
    );
    let result = author(&mut creation);
    // The author's first refusal is final, including its original connector
    // classification and retry evidence. Only success observes the tail.
    let value = result?;
    observe()?;
    Ok(value)
}

/// Project a typed preparation refusal at an existing ConnectorError boundary.
/// Connector classifications and retry evidence survive unchanged.
pub fn connector_schema_error(error: PureConnectorCompileError<ConnectorError>) -> ConnectorError {
    match error {
        PureConnectorCompileError::Connector(error) => error,
        PureConnectorCompileError::Control(cause) => ConnectorError::compile_interruption(cause),
    }
}
