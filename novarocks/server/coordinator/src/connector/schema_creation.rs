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

pub(crate) fn with_schema_creation<T>(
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
pub(crate) trait CoordinatorSchemaLoad {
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
pub(crate) async fn load_coordinator_table_async(
    metadata: &dyn ConnectorMetadata,
    request: ConnectorTableRequest,
) -> Result<ConnectorTableMetadata, ConnectorError> {
    let control = request.context.original_operation_control();
    prepare_coordinator_table(metadata, control, || metadata.prepare_table(request)).await
}

/// Load the complete original source observation for row-level mutation admission.
pub(crate) async fn load_coordinator_source_table_async(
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
pub(crate) fn load_coordinator_view(
    metadata: &dyn novarocks_connector_api::connector::ConnectorViewMetadata,
    request: novarocks_connector_api::connector::ConnectorViewRequest,
) -> Result<novarocks_connector_types::ConnectorViewMetadataValue, ConnectorError> {
    let control = request.context.original_operation_control();
    with_original_control(control, |creation| metadata.load_view(request, creation))
        .map_err(connector_schema_error)
}

/// View I/O completes before borrowing the synchronous type-creation observer.
pub(crate) async fn load_coordinator_view_async(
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
pub(crate) fn connector_schema_error(
    error: PureConnectorCompileError<ConnectorError>,
) -> ConnectorError {
    match error {
        PureConnectorCompileError::Connector(error) => error,
        PureConnectorCompileError::Control(cause) => ConnectorError::compile_interruption(cause),
    }
}

/// Test connector authors supply complete declarations; source Fields carry
/// only the connector's physical/attribute facts, never semantic defaults.
#[cfg(test)]
pub(crate) fn declared_test_metadata(
    header: novarocks_connector_api::connector::ConnectorTableMetadataHeader,
    source: arrow::datatypes::SchemaRef,
    bindings: Vec<novarocks_scalar_types::FunctionValueType>,
) -> ConnectorTableMetadata {
    let context = crate::connector::application::test_request_context();
    with_schema_creation(&context, |creation| {
        declared_test_metadata_with_creation(header, source, bindings, creation)
    })
    .expect("explicit complete test connector metadata")
}

#[cfg(test)]
pub(crate) fn declared_test_metadata_with_creation(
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

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_api::connector::ConnectorStopOwner;

    #[test]
    fn original_schema_control_source_keeps_its_author_and_interruption_role() {
        use novarocks_failure_types::FailureProjection;
        use novarocks_scalar_types::owned_resources::layout::LayoutResourceError;
        let raw = LayoutResourceError::SourceModel;
        let expected = raw.failure_fact();
        let cause = CompileControlError::from_domain(raw);
        let error = connector_schema_error(PureConnectorCompileError::Control(cause.clone()));
        assert_eq!(error.kind(), ConnectorErrorKind::Interrupted);
        assert_eq!(error.failure_fact(), expected);
        assert!(!error.retryable_before_progress());
    }

    #[test]
    fn a_connector_refusal_keeps_its_original_classification_when_stop_arrives_at_return() {
        let stop = ConnectorStopOwner::new();
        let context = crate::connector::connector_request_context(stop.view()).unwrap();
        let failure = with_schema_creation::<()>(&context, |_| {
            stop.request_stop();
            Err(PureConnectorCompileError::Connector(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "original connector schema refusal",
            )))
        })
        .unwrap_err();
        let failure = connector_schema_error(failure);
        assert_eq!(failure.kind(), ConnectorErrorKind::InvalidRequest);
        assert_eq!(failure.message(), "original connector schema refusal");
    }

    #[test]
    fn successful_preparation_observes_the_original_stop_before_returning() {
        let stop = ConnectorStopOwner::new();
        let context = crate::connector::connector_request_context(stop.view()).unwrap();
        let failure = with_schema_creation(&context, |_| {
            stop.request_stop();
            Ok(())
        })
        .unwrap_err();
        assert!(matches!(
            failure,
            PureConnectorCompileError::Control(CompileControlError::Cancelled,)
        ));
    }
    struct AsyncTableMetadata {
        owner: novarocks_connector_types::CatalogName,
        release: tokio::sync::Notify,
        prepared: std::sync::atomic::AtomicUsize,
        created: std::sync::atomic::AtomicUsize,
    }
    impl ConnectorMetadata for AsyncTableMetadata {
        fn catalog_name(&self) -> &novarocks_connector_types::CatalogName {
            &self.owner
        }
        fn namespace_exists(
            &self,
            _: novarocks_connector_api::connector::ConnectorNamespaceRequest,
        ) -> Result<bool, ConnectorError> {
            unreachable!("not used by table load")
        }
        fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            unreachable!("not used by table load")
        }
        fn list_tables(
            &self,
            _: novarocks_connector_api::connector::ConnectorListTablesRequest,
        ) -> Result<Vec<novarocks_connector_types::ConnectorTableIdentity>, ConnectorError>
        {
            unreachable!("not used by table load")
        }
        fn load_table(
            &self,
            _: ConnectorTableRequest,
            _: &mut ConnectorReadSchemaCreation<'_>,
        ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
            panic!("async table preparation must not call the legacy joining load")
        }
        fn prepare_table(
            &self,
            request: ConnectorTableRequest,
        ) -> novarocks_connector_api::connector::ConnectorTablePreparationFuture<'_> {
            Box::pin(async move {
                self.prepared
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.release.notified().await;
                Ok(
                    novarocks_connector_api::connector::ConnectorTablePreparation::new(
                        self.owner.clone(),
                        request.table,
                    ),
                )
            })
        }
        fn create_prepared_table(
            &self,
            preparation: novarocks_connector_api::connector::ConnectorTablePreparation,
            creation: &mut ConnectorReadSchemaCreation<'_>,
        ) -> Result<ConnectorTableMetadata, PureConnectorCompileError<ConnectorError>> {
            let identity = preparation
                .into_facts::<novarocks_connector_types::ConnectorTableIdentity>(&self.owner)?;
            self.created
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            declared_test_metadata_with_creation(
                novarocks_connector_api::connector::ConnectorTableMetadataHeader {
                    identity,
                    planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
                    definition_facts:
                        novarocks_connector_types::ConnectorTableDefinitionFacts::empty(),
                    version: None,
                    statistics_data_version: None,
                    table: novarocks_connector_types::ConnectorTableHandle::try_new(
                        self.owner.clone(),
                        bytes::Bytes::from_static(b"same observed table"),
                    )?,
                },
                std::sync::Arc::new(arrow::datatypes::Schema::empty()),
                Vec::new(),
                creation,
            )
        }
    }

    #[tokio::test]
    async fn async_load_waits_for_observation_before_installing_sync_creation() {
        use futures::FutureExt;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let owner = novarocks_connector_types::CatalogName::parse("two-phase").unwrap();
        let connector = AsyncTableMetadata {
            owner: owner.clone(),
            release: tokio::sync::Notify::new(),
            prepared: AtomicUsize::new(0),
            created: AtomicUsize::new(0),
        };
        let identity = novarocks_connector_types::ConnectorTableIdentity {
            catalog_name: owner,
            namespace: "db".into(),
            table: "t".into(),
        };
        let request = ConnectorTableRequest {
            table: identity.clone(),
            resolution:
                novarocks_connector_api::connector::ConnectorTableResolution::StrictBaseTable,
            context: crate::connector::connector_request_context(ConnectorStopOwner::new().view())
                .unwrap(),
        };
        let mut load = Box::pin(load_coordinator_table_async(&connector, request));
        fn assert_send<T: Send>(_: &T) {}
        assert_send(&load);
        assert!(load.as_mut().now_or_never().is_none());
        assert_eq!(connector.prepared.load(Ordering::SeqCst), 1);
        assert_eq!(connector.created.load(Ordering::SeqCst), 0);
        connector.release.notify_one();
        let table = load.await.unwrap();
        assert_eq!(table.identity, identity);
        assert_eq!(table.table.payload().as_ref(), b"same observed table");
        assert_eq!(connector.created.load(Ordering::SeqCst), 1);
    }
}
