// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! FE schema authors observe the original operation without memory admission.
//!
//! FE has no byte quota, grant, or capacity wait. The shared connector interface
//! observes construction before allocations and bounded work while constructing;
//! here those observations check only the original cancellation and deadline.
//! Immutable returned objects own their backing through ordinary references.
//! BE callers supply their own acquired construction responsibility instead.

use std::alloc::Layout;

use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_api::connector::{
    ConnectorMetadata, ConnectorOperationControl, ConnectorOperationControlView,
    ConnectorRequestContext, ConnectorTableMetadata, ConnectorTableRequest,
};
use novarocks_connector_types::PureConnectorCompileError;
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_scalar_types::{CompileControlError, ValueTypeStorageLifetime};

pub fn with_schema_creation<T>(
    context: &ConnectorRequestContext,
    author: impl FnOnce(
        &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<T, PureConnectorCompileError<ConnectorError>>,
) -> Result<T, PureConnectorCompileError<ConnectorError>> {
    with_original_control(context.original_operation_control(), author)
}

fn observe_schema_control(
    control: &ConnectorOperationControlView,
) -> Result<(), CompileControlError> {
    control.check_active().map_err(|cause| match cause.kind() {
        ConnectorErrorKind::Cancelled => CompileControlError::Cancelled,
        ConnectorErrorKind::DeadlineExceeded => CompileControlError::DeadlineExceeded,
        _ => unreachable!("operation control exposed a non-control failure"),
    })
}

fn with_original_control<T>(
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

/// The FE role's explicit no-quota catalog preparation path.
pub trait CoordinatorSchemaLoad {
    fn load_coordinator_table(
        &self,
        request: ConnectorTableRequest,
    ) -> Result<ConnectorTableMetadata, ConnectorError>;
}

impl<T: ConnectorMetadata + ?Sized> CoordinatorSchemaLoad for T {
    fn load_coordinator_table(
        &self,
        request: ConnectorTableRequest,
    ) -> Result<ConnectorTableMetadata, ConnectorError> {
        let control = request.context.original_operation_control();
        with_original_control(control, |creation| {
            ConnectorMetadata::load_table(self, request, creation)
        })
        .map_err(connector_schema_error)
    }
}

/// The async control path awaits only connector I/O. Synchronous creation
/// observers are installed afterwards, at the same original schema author.
pub async fn load_coordinator_table_async(
    metadata: &dyn ConnectorMetadata,
    request: ConnectorTableRequest,
) -> Result<ConnectorTableMetadata, ConnectorError> {
    let control = request.context.original_operation_control();
    prepare_coordinator_table(metadata, control, || metadata.prepare_table(request)).await
}

/// Load the complete original source observation for row-level mutation admission.
pub async fn load_coordinator_source_table_async(
    metadata: &dyn ConnectorMetadata,
    request: ConnectorTableRequest,
) -> Result<ConnectorTableMetadata, ConnectorError> {
    let control = request.context.original_operation_control();
    prepare_coordinator_table(metadata, control, || metadata.prepare_source_table(request)).await
}

async fn prepare_coordinator_table<F>(
    metadata: &dyn ConnectorMetadata,
    control: ConnectorOperationControlView,
    prepare: impl FnOnce() -> F,
) -> Result<ConnectorTableMetadata, ConnectorError>
where
    F: Future<
        Output = Result<
            novarocks_connector_api::connector::ConnectorTablePreparation,
            ConnectorError,
        >,
    >,
{
    observe_schema_control(&control).map_err(ConnectorError::compile_interruption)?;
    let preparation = prepare().await?;
    with_original_control(control, |creation| {
        metadata.create_prepared_table(preparation, creation)
    })
    .map_err(connector_schema_error)
}

/// Load one view declaration under the caller's original schema control.
pub fn load_coordinator_view(
    metadata: &dyn novarocks_connector_api::connector::ConnectorViewMetadata,
    request: novarocks_connector_api::connector::ConnectorViewRequest,
) -> Result<novarocks_connector_types::ConnectorViewMetadataValue, ConnectorError> {
    let control = request.context.original_operation_control();
    with_original_control(control, |creation| metadata.load_view(request, creation))
        .map_err(connector_schema_error)
}

/// View I/O completes before borrowing the synchronous type-creation observer.
pub async fn load_coordinator_view_async(
    metadata: &dyn novarocks_connector_api::connector::ConnectorViewMetadata,
    request: novarocks_connector_api::connector::ConnectorViewRequest,
) -> Result<novarocks_connector_types::ConnectorViewMetadataValue, ConnectorError> {
    let control = request.context.original_operation_control();
    observe_schema_control(&control).map_err(ConnectorError::compile_interruption)?;
    let preparation = metadata.prepare_view(request).await?;
    with_original_control(control, |creation| {
        metadata.create_prepared_view(preparation, creation)
    })
    .map_err(connector_schema_error)
}

/// Project a typed preparation refusal at an existing ConnectorError boundary.
/// Connector classifications and retry evidence survive unchanged.
pub fn connector_schema_error(error: PureConnectorCompileError<ConnectorError>) -> ConnectorError {
    match error {
        PureConnectorCompileError::Connector(error) => error,
        PureConnectorCompileError::Control(cause) => ConnectorError::compile_interruption(cause),
    }
}
