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

//! Observe the original initialization jobs and their connector owners.
#[cfg(test)]
mod prepared_opening;

use std::future::Future;
use std::sync::mpsc;

#[cfg(test)]
use crate::preparation::reservation::QueryAttemptReservation;
#[cfg(test)]
use novarocks_connector_api::connector::{
    VendedS3CredentialLeaseContribution, VendedS3CredentialLeaseEntry,
};
use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion, ConnectorName};
#[cfg(test)]
use novarocks_execution_types::{AttemptId, QueryId};
#[cfg(test)]
use novarocks_secret::SecretValue;

use super::*;
use crate::blocking_io::ConnectorIoJob;
use crate::cancellation::deadlines::StatementService;
use crate::test_support::AdmittedQuery;
#[cfg(test)]
use novarocks_connector_types::{
    CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogProperties,
    CredentialConsumerRole, StorageCredentialScope,
};
use novarocks_query_admission::AdmissionConfig;
#[cfg(test)]
use novarocks_query_admission::CancellationReason;

#[cfg(test)]
use crate::api::ExecutionFailurePresentation;
#[cfg(test)]
use crate::blocking_io::tests as original_source;
use crate::io_admission::MetadataIoAdmission;
use novarocks_connector_api::connector as spi;
use read::adapter::*;
use spi::read_stack as read;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::SystemTime;

fn unused() -> novarocks_connector_types::ConnectorError {
    novarocks_connector_types::ConnectorError::new(
        novarocks_connector_types::ConnectorErrorKind::Unsupported,
        "unused original opening fixture capability",
    )
}
#[derive(Clone, Debug)]
struct Table(Arc<()>);
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Column;
impl read::ColumnHandle for Column {}
#[derive(Debug)]
struct Split;
impl read::ConnectorSplit for Split {
    fn retained_size_in_bytes(&self) -> u64 {
        0
    }
}

pub struct Probe {
    frozen_table: Arc<()>,
    pub access_calls: AtomicUsize,
    pub open_calls: AtomicUsize,
    pub next_calls: AtomicUsize,
    pub entered: AtomicBool,
    pub cpu_calls: AtomicUsize,
    pub child_drops: AtomicUsize,
    raw_received: AtomicBool,
    pub close_calls: AtomicUsize,
    pub source_drops: AtomicUsize,
    pub drop_entered: tokio::sync::Notify,
    released: Mutex<bool>,
    changed: Condvar,
    child: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    actual_context: Mutex<Option<spi::ConnectorRequestContext>>,
    close_error: Option<novarocks_connector_types::ConnectorError>,
    first_wait: Duration,
}
impl Probe {
    pub fn release_drop(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
pub struct Rescue(Arc<Probe>);
impl Drop for Rescue {
    fn drop(&mut self) {
        self.0.release_drop();
    }
}
struct OriginalChild {
    receive: tokio::sync::oneshot::Receiver<()>,
    probe: Arc<Probe>,
}
impl Future for OriginalChild {
    type Output = ();
    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        std::pin::Pin::new(&mut self.receive)
            .poll(cx)
            .map(|value| value.unwrap())
    }
}
impl Drop for OriginalChild {
    fn drop(&mut self) {
        assert!(
            self.probe.raw_received.load(Ordering::SeqCst) || std::thread::panicking(),
            "raw receipt precedes this child Drop"
        );
        self.probe.child_drops.fetch_add(1, Ordering::SeqCst);
    }
}
struct OriginalOpen {
    descriptor: novarocks_connector_types::CatalogConnectorBinding,
    epoch: novarocks_connector_types::LocalConnectorBindingEpoch,
    probe: Arc<Probe>,
    child: Mutex<Option<OriginalChild>>,
}
impl spi::ConnectorMetadataCpuSource for OriginalOpen {
    fn descriptor(&self) -> &novarocks_connector_types::CatalogConnectorBinding {
        &self.descriptor
    }
    fn incarnation(&self) -> novarocks_connector_types::LocalConnectorBindingEpoch {
        self.epoch
    }
    fn run_metadata(&self) {
        self.probe.cpu_calls.fetch_add(1, Ordering::SeqCst);
    }
}
struct Source(Arc<Probe>);
impl TypedConnectorSplitSource<Connector> for Source {
    fn initial_dynamic_filter_wait_request(&self) -> Duration {
        self.0.first_wait
    }
    fn next_batch(
        &mut self,
        _: usize,
        _: &read::DynamicFilterSnapshot<Column>,
    ) -> Result<read::ConnectorSplitBatch<Split>, novarocks_connector_types::ConnectorError> {
        assert_eq!(self.0.next_calls.fetch_add(1, Ordering::SeqCst), 0);
        Ok(read::ConnectorSplitBatch::finished())
    }
    fn is_finished(&self) -> bool {
        self.0.next_calls.load(Ordering::SeqCst) != 0
    }
    fn close(&mut self) -> Result<(), novarocks_connector_types::ConnectorError> {
        assert_eq!(self.0.close_calls.fetch_add(1, Ordering::SeqCst), 0);
        self.0.close_error.clone().map_or(Ok(()), Err)
    }
}
impl Drop for Source {
    fn drop(&mut self) {
        self.0.drop_entered.notify_one();
        let mut released = self.0.released.lock().unwrap();
        while !*released {
            released = self.0.changed.wait(released).unwrap();
        }
        self.0.source_drops.fetch_add(1, Ordering::SeqCst);
    }
}
struct Connector {
    binding: novarocks_connector_types::ConnectorReadBinding,
    epoch: novarocks_connector_types::LocalConnectorBindingEpoch,

    probe: Arc<Probe>,
}
impl TypedConnectorReadRuntime for Connector {
    type Table = Table;
    type Execution = ();
    type Column = Column;
    type Transaction = ();
    type Split = Split;
    fn binding(&self) -> &novarocks_connector_types::ConnectorReadBinding {
        &self.binding
    }
    fn transaction(&self) -> Self::Transaction {}
}
impl TypedConnectorSplitManager for Connector {
    fn begin_get_splits(
        self: Arc<Self>,
        mut request: TypedConnectorSplitOpenRequest<Self>,
        owner: &mut Option<spi::ConnectorProcessLocalPayload>,
    ) -> Result<TypedConnectorSplitOpenFuture<Self>, novarocks_connector_types::ConnectorError>
    {
        assert!(owner.is_none());
        assert_eq!(self.probe.open_calls.fetch_add(1, Ordering::SeqCst), 0);
        assert!(Arc::ptr_eq(&request.table.0, &self.probe.frozen_table));
        let packet = request
            .preparation
            .take()
            .expect("ProductionSourceOpening supplied original Internal metadata preparation");
        packet.original().check_active().unwrap();
        let context = self.probe.actual_context.lock().unwrap().clone().unwrap();
        let child = self.probe.child.lock().unwrap().take().unwrap();
        let source = Arc::new(OriginalOpen {
            descriptor: self.binding.catalog_binding(),
            epoch: self.epoch,
            probe: self.probe.clone(),
            child: Mutex::new(Some(OriginalChild {
                receive: child,
                probe: self.probe.clone(),
            })),
        });
        *owner = Some(spi::ConnectorProcessLocalPayload::new(
            novarocks_connector_types::LocalConnectorBindingKey {
                catalog_name: self.binding.catalog_handle().catalog_name().clone(),
                incarnation: self.epoch,
            },
            source.clone(),
        ));
        Ok(Box::pin(async move {
            let mut input = Some(spi::ConnectorMetadataCpuInput(source.clone()));
            packet.cpu().submit_metadata_in(&mut input)?;
            assert!(input.is_none());
            std::future::poll_fn(|cx| packet.cpu().poll_finished(cx)).await?;
            // An actual original MIO request cell remains held through the
            // already-started child, even after the borrowing initializer stops.
            let permit = context
                .admit_selected_io(novarocks_resource_api::SharedDependency::LocalHost)
                .await?
                .expect("same positive MIO author");
            source.probe.entered.store(true, Ordering::SeqCst);
            std::future::poll_fn(|cx| {
                let mut child = source.child.lock().unwrap();
                match std::pin::Pin::new(child.as_mut().unwrap()).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(()) => {
                        source.probe.raw_received.store(true, Ordering::SeqCst);
                        drop(child.take());
                        Poll::Ready(())
                    }
                }
            })
            .await;
            drop(permit);
            Ok(Box::new(Source(source.probe.clone())) as Box<dyn TypedConnectorSplitSource<Self>>)
        }))
    }
    fn get_splits<'a>(
        &'a self,
        _: &'a read::ConnectorSession,
        _: &'a Table,
        _: &'a [read::Assignment<Column>],
        _: &'a BTreeSet<Column>,
        _: &'a novarocks_connector_types::Constraint<Column>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Box<dyn TypedConnectorSplitSource<Self>>, novarocks_connector_types::ConnectorError>,
    > {
        panic!("prepared opening cannot use ordinary split fallback")
    }
}
impl TypedConnectorReadMetadata for Connector {
    type PreparedSourceRead = UnsupportedPreparedSourceRead;
    type PreparedRelation = ();
    fn prepare_relation<'a>(
        &'a self,
        _: &'a read::ConnectorSession,
        _: &'a read::ConnectorReadRelationPreparationRequest,
    ) -> futures::future::BoxFuture<'a, Result<Option<()>, novarocks_connector_types::ConnectorError>>
    {
        Box::pin(async { Err(unused()) })
    }
    fn create_prepared_relation(
        &self,
        _: (),
    ) -> Result<
        Option<TypedConnectorReadOpenedRelation<Table>>,
        novarocks_connector_types::ConnectorError,
    > {
        Err(unused())
    }
    fn get_table_handle(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
        _: novarocks_connector_types::ConnectorReadRelationVersion,
        _: Option<&str>,
    ) -> Result<Option<Table>, novarocks_connector_types::ConnectorError> {
        Err(unused())
    }
    fn get_pinned_file_set_handle(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
        _: &novarocks_connector_types::ConnectorPinnedFileSet,
    ) -> Result<Option<Table>, novarocks_connector_types::ConnectorError> {
        Err(unused())
    }
    fn get_column_bindings(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
    ) -> Result<
        Vec<TypedConnectorReadColumnBinding<Column>>,
        novarocks_connector_types::ConnectorError,
    > {
        Err(unused())
    }
    fn apply_filter(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
        _: &novarocks_connector_types::Constraint<Column>,
    ) -> TypedConnectorReadFilterResult<Table, Column> {
        Err(unused())
    }
    fn apply_projection(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
        _: &[read::Assignment<Column>],
    ) -> Result<Option<Table>, novarocks_connector_types::ConnectorError> {
        Err(unused())
    }
    fn apply_limit(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
        _: u64,
    ) -> Result<
        Option<TypedConnectorReadLimitApplication<Table>>,
        novarocks_connector_types::ConnectorError,
    > {
        Err(unused())
    }
    fn get_system_table_plan(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
    ) -> Result<
        Option<TypedConnectorReadSystemTablePlan<Table>>,
        novarocks_connector_types::ConnectorError,
    > {
        Err(unused())
    }
    fn get_change_window_plan(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
        _: novarocks_connector_types::ConnectorReadChangeWindow,
    ) -> Result<Option<Table>, novarocks_connector_types::ConnectorError> {
        Err(unused())
    }
}
impl spi::ConnectorMetadata for Connector {
    fn connector_metadata_cpu_author(
        &self,
    ) -> Option<(
        novarocks_connector_types::LocalConnectorBindingKey,
        std::any::TypeId,
    )> {
        Some((
            novarocks_connector_types::LocalConnectorBindingKey {
                catalog_name: self.binding.catalog_handle().catalog_name().clone(),
                incarnation: self.epoch,
            },
            std::any::TypeId::of::<OriginalOpen>(),
        ))
    }
    fn catalog_name(&self) -> &novarocks_connector_types::CatalogName {
        self.binding.catalog_handle().catalog_name()
    }
    fn namespace_exists(
        &self,
        _: spi::ConnectorNamespaceRequest,
    ) -> Result<bool, novarocks_connector_types::ConnectorError> {
        Err(unused())
    }
    fn table_exists(
        &self,
        _: spi::ConnectorTableRequest,
    ) -> Result<bool, novarocks_connector_types::ConnectorError> {
        Err(unused())
    }
    fn list_tables(
        &self,
        _: spi::ConnectorListTablesRequest,
    ) -> Result<
        Vec<novarocks_connector_types::ConnectorTableIdentity>,
        novarocks_connector_types::ConnectorError,
    > {
        Err(unused())
    }
    fn load_table(
        &self,
        _: spi::ConnectorTableRequest,
        _: &mut read::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        spi::ConnectorTableMetadata,
        novarocks_connector_types::PureConnectorCompileError<
            novarocks_connector_types::ConnectorError,
        >,
    > {
        Err(unused().into())
    }
}
struct Sealer(
    Arc<read::adapter::ReadRuntimeAdapter<Connector>>,
    Arc<Connector>,
);
impl read::ConnectorReadAttemptAccessSealer for Sealer {
    fn seal(
        &self,
        _: &read::ConnectorReadTableHandle,
        mint: read::ConnectorReadAttemptAccessMint,
    ) -> Result<read::ConnectorReadAttemptAccessSource, novarocks_connector_types::ConnectorError>
    {
        Ok(mint.seal(Arc::new(Reacquirer(self.0.clone(), self.1.clone()))))
    }

    fn rewritten_target_fact(
        &self,
        frozen: &read::ConnectorReadTableHandle,
    ) -> Result<
        read::runtime::ConnectorRewrittenTargetFact,
        novarocks_connector_types::ConnectorError,
    > {
        self.0.table(frozen)?;
        Ok(spi::ConnectorProcessLocalPayload::new(
            novarocks_connector_types::LocalConnectorBindingKey {
                catalog_name: self.1.binding.catalog_handle().catalog_name().clone(),
                incarnation: self.1.epoch,
            },
            Arc::new([17_u8; 32]),
        ))
    }
}
struct Reacquirer(
    Arc<read::adapter::ReadRuntimeAdapter<Connector>>,
    Arc<Connector>,
);
impl read::ConnectorReadAttemptAccessReacquirer for Reacquirer {
    fn requires_metadata_split_preparation(&self) -> bool {
        true
    }
    fn for_attempt<'a>(
        &'a self,
        request: &'a spi::ConnectorAttemptContext,
    ) -> futures::future::BoxFuture<
        'a,
        Result<read::ConnectorReadAttemptRuntime, novarocks_connector_types::ConnectorError>,
    > {
        Box::pin(async move {
            assert_eq!(self.1.probe.access_calls.fetch_add(1, Ordering::SeqCst), 0);
            *self.1.probe.actual_context.lock().unwrap() = Some(request.request().clone());
            Ok(read::ConnectorReadAttemptRuntime::new(self.0.clone()))
        })
    }
}
struct Encoder;
impl spi::ConnectorReadWireEncoder for Encoder {
    fn owner(&self) -> &str {
        "opening-test"
    }
    fn encode_relation_payload(
        &self,
        _: &read::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        panic!("no dispatch before initialization")
    }
    fn encode_column_payload(
        &self,
        _: &read::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        panic!("no dispatch")
    }
    fn encode_transaction_payload(
        &self,
        _: &read::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        panic!("no dispatch")
    }
    fn encode_split_payload(
        &self,
        _: &read::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        panic!("cancelled attempt must not dispatch")
    }
}

struct State {
    execution: QueryExecutionId,
    recipes: std::vec::IntoIter<AttemptSourceRecipe<ProductionSourceRecipe>>,
    sources: OpenRoundSplitSources,
}
impl SerialAttemptInitialization for State {
    type Ready = ();
    type Recipe = ProductionSourceRecipe;
    type Opened = InitializedProductionSource;
    type Opening = Option<ProductionSourceOpening>;
    fn execution_id(&self) -> QueryExecutionId {
        self.execution
    }
    fn next_source_recipe(
        &mut self,
    ) -> Result<Option<AttemptSourceRecipe<Self::Recipe>>, DistributedQueryError> {
        Ok(self.recipes.next())
    }
    fn begin_open(
        recipe: AttemptSourceRecipe<Self::Recipe>,
        supervisor: &ConnectorBlockingIoSupervisor,
    ) -> Self::Opening {
        ProductionInitializationState::begin_open(recipe, supervisor)
    }
    fn poll_open_in(
        opening: &mut Self::Opening,
        cx: &mut Context<'_>,
        outcome: &mut Option<AttemptSourceOpenOutcome<Self::Opened>>,
    ) -> Poll<()> {
        ProductionInitializationState::poll_open_in(opening, cx, outcome)
    }
    fn opening_health(opening: &Self::Opening) -> Option<StatementBackendHealthFailure> {
        ProductionInitializationState::opening_health(opening)
    }
    fn accept_opened(&mut self, opened: Self::Opened) -> Result<(), DistributedQueryError> {
        match opened {
            InitializedProductionSource::Opened(opened) => {
                self.sources.push(opened);
            }
            InitializedProductionSource::Deferred(opened) => self.sources.push_deferred(opened),
        }
        Ok(())
    }
    fn finish_in(&mut self, ready: &mut Option<()>) -> Result<(), DistributedQueryError> {
        *ready = Some(());
        Ok(())
    }
    fn start_close(&mut self) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
        self.sources.start_close()
    }
}

#[cfg(test)]
fn prepared_recipe(probe: &Arc<Probe>, plan_node_id: i32) -> RoundSplitSourceRecipe {
    filtered_recipe(probe, plan_node_id, &[])
}

/// The scan's one column is constrained by each of these runtime filters.
fn filtered_recipe(
    probe: &Arc<Probe>,
    plan_node_id: i32,
    filters: &[u32],
) -> RoundSplitSourceRecipe {
    let template = crate::test_control::test_control_binding_for(
        novarocks_connector_types::CatalogName::parse("opening-test").unwrap(),
        3,
    );
    let descriptor = template.descriptor().clone();
    let catalog = novarocks_connector_types::CatalogHandle::new(
        descriptor.catalog_name.clone(),
        novarocks_connector_types::CatalogVersion::from_bytes([3; 32]),
    );
    let properties = novarocks_connector_types::CatalogProperties::new(
        catalog.clone(),
        descriptor.connector_name.clone(),
        1,
        Vec::new(),
        Vec::new(),
    )
    .unwrap();
    let connector = Arc::new(Connector {
        binding: novarocks_connector_types::ConnectorReadBinding::new(
            catalog,
            descriptor.connector_name.clone(),
        ),
        epoch: template.incarnation(),
        probe: probe.clone(),
    });
    let binding = Arc::new(
        spi::ConnectorControlBinding::try_new(
            descriptor,
            connector.epoch,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            connector.clone(),
            template.planning().clone(),
            template.execution_distribution().clone(),
            None,
        )
        .unwrap()
        .with_catalog_properties(properties.clone())
        .unwrap(),
    );
    let planning = spi::ConnectorControlPlanningPin::new(binding, || {});
    let adapter = Arc::new(ReadRuntimeAdapter::new(connector.clone()));
    let metadata: Arc<dyn read::ConnectorReadMetadata> = adapter.clone();
    let splits: Arc<dyn read::ConnectorSplitManager> = adapter.clone();
    let request = read::ConnectorReadRequestControl::connector_reacquire_attempt_access(
        metadata.clone(),
        splits.clone(),
        Arc::new(Sealer(adapter.clone(), connector.clone())),
    );
    let read_group =
        spi::ConnectorControlReadBinding::new(metadata, splits, None, Arc::new(Encoder));
    let frozen = adapter.wrap_table(Table(probe.frozen_table.clone()));
    let access = read_group.seal_attempt_access(&request, &frozen).unwrap();
    assert!(access.rewritten_target_fact().is_none());
    let target = read_group
        .seal_row_mutation_attempt_access(&request, &frozen)
        .unwrap();
    let rewritten = target.rewritten_target_fact().unwrap();
    assert_eq!(
        **rewritten
            .value::<[u8; 32]>(connector.binding.catalog_handle().catalog_name().as_str())
            .unwrap(),
        [17; 32],
    );
    drop(target);
    assert!(access.requires_metadata_split_preparation());
    let entry =
        crate::preparation::attempt_access::ConnectorAttemptAccessEntry::for_initializer_test(
            properties, planning, access,
        );
    let filters = filters
        .iter()
        .map(|filter| (*filter, adapter.wrap_column(Column)))
        .collect();
    RoundSplitSourceRecipe::for_initializer_test(1, plan_node_id, filters, entry)
}

#[test]
fn split_open_unavailable_retains_original_source_and_only_renders_owner_safe_detail() {
    use novarocks_connector_types::ConnectorErrorKind;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    use std::error::Error;

    let source = ConnectorError::new(
        ConnectorErrorKind::Unavailable,
        "cannot read Variant column statistics; static Variant hint; private fixture locator",
    )
    .with_retryable_before_progress()
    .with_cleanup_context("private cleanup locator");
    let fact = source.failure_fact();
    let original_message = source.message().as_ptr();
    let original_display = source.to_string();
    let error = failed_connector(source);
    let shared = error
        .source()
        .expect("original connector source")
        .downcast_ref::<SharedFailureCause>()
        .expect("shared source carrier");
    let carried = shared
        .downcast_ref::<ConnectorError>()
        .expect("original connector error");
    assert_eq!(carried.message().as_ptr(), original_message);
    assert_eq!(carried.to_string(), original_display);
    assert!(carried.retryable_before_progress());
    assert_eq!(carried.kind(), ConnectorErrorKind::Unavailable);
    assert_eq!(shared.failure_fact(), fact);
    assert_eq!(fact.class(), FailureClass::Dependency);
    assert_eq!(fact.reason().domain(), 4);
    assert_eq!(fact.reason().code(), 8);
    assert_eq!(error.kind(), DistributedQueryErrorKind::Failed);
    assert_eq!(error.compile_control_error(), None);
    let input = error.into_execution_failure_input();
    assert_eq!(input.fact(), fact);
    assert_eq!(
        input.detail().as_str(),
        "attempt initialization failed in its owning domain (reason 4:8)"
    );
    let public = input.user_error();
    assert_eq!(public.code().as_str(), "query.execution.dependency");
    assert_eq!(public.message(), input.detail().as_str());
    assert!(!public.to_string().contains("Variant"));
    assert!(!public.to_string().contains("private"));
}

#[test]
fn split_open_source_keeps_domain_control_fact_and_original_shared_identity() {
    use novarocks_connector_types::ConnectorErrorKind;
    use novarocks_execution_types::failure::{FailureClass, FailureProjection};
    use novarocks_scalar_types::CompileControlError;
    use std::error::Error;

    for control in [
        CompileControlError::Cancelled,
        CompileControlError::DeadlineExceeded,
        CompileControlError::ResourceExhausted,
    ] {
        let original = SharedFailureCause::new(control);
        let fact = original.failure_fact();
        let connector =
            ConnectorError::from_domain(ConnectorErrorKind::Unavailable, original.clone());
        let error = failed_connector(connector);
        let shared = error
            .source()
            .expect("connector source")
            .downcast_ref::<SharedFailureCause>()
            .expect("shared connector source");
        let carried = shared
            .downcast_ref::<ConnectorError>()
            .expect("original connector error");
        let domain = carried
            .source()
            .expect("domain source")
            .downcast_ref::<SharedFailureCause>()
            .expect("connector domain carrier");
        assert_eq!(domain, &original);
        assert!(std::ptr::eq(
            domain.downcast_ref::<CompileControlError>().unwrap(),
            original.downcast_ref::<CompileControlError>().unwrap(),
        ));
        assert_eq!(shared.failure_fact(), fact);
        assert_ne!(fact.class(), FailureClass::Dependency);
        assert_eq!(error.compile_control_error(), None);
        assert_eq!(error.into_execution_failure_input().fact(), fact);
    }
}

#[cfg(test)]
fn execution_id(attempt: u64) -> QueryExecutionId {
    QueryExecutionId::new(
        QueryId::new(17, 23),
        AttemptId::new(attempt).expect("nonzero attempt"),
    )
    .expect("valid execution identity")
}

fn binding(version: u8) -> ConnectorReadBinding {
    let selected_catalog_name =
        CatalogName::try_from_canonical("attempt-initializer").expect("canonical catalog name");
    ConnectorReadBinding::new(
        CatalogHandle::new(
            selected_catalog_name,
            CatalogVersion::from_bytes([version; 32]),
        ),
        ConnectorName::parse("initializer-test").expect("connector name"),
    )
}

fn identity(execution_id: QueryExecutionId, node_id: i32) -> AttemptSourceIdentity {
    AttemptSourceIdentity {
        execution_id,
        fragment_id: node_id as u32,
        plan_node_id: node_id,
        generation: binding(node_id as u8),
    }
}

fn supervisor() -> (
    crate::blocking_io::tests::OriginalExecutorsFixture,
    ConnectorBlockingIoSupervisor,
) {
    crate::blocking_io::tests::original_executors(tokio::runtime::Handle::current())
}

struct ProtectedCleanup {
    supervisor: ConnectorBlockingIoSupervisor,
    closed: Option<mpsc::Sender<()>>,
}

struct FixtureInitializationState {
    execution_id: QueryExecutionId,
    identities: Vec<AttemptSourceIdentity>,
    recipes: Vec<Option<FixtureSourceRecipe>>,
    next: usize,
    accepted: Vec<ProtectedCleanup>,
}

struct FixtureSourceRecipe {
    reported_identity: Option<AttemptSourceIdentity>,
    started: Option<mpsc::Sender<()>>,
    release: Option<mpsc::Receiver<()>>,
    connector_context: Option<ConnectorRequestContext>,
    cleanup: ProtectedCleanup,
}

impl FixtureInitializationState {
    fn open_fixture_source(
        input: AttemptSourceRecipe<FixtureSourceRecipe>,
    ) -> Result<OpenedAttemptSource<ProtectedCleanup>, DistributedQueryError> {
        let AttemptSourceRecipe {
            identity,
            mut recipe,
        } = input;
        if let Some(started) = recipe.started.take() {
            started.send(()).expect("publish source-open start");
        }
        if let Some(release) = recipe.release.take() {
            release.recv().expect("release source-open call");
        }
        drop(recipe.connector_context.take());
        let identity = recipe.reported_identity.take().unwrap_or(identity);
        Ok(OpenedAttemptSource {
            identity,
            opened: recipe.cleanup,
        })
    }
}

impl SerialAttemptInitialization for FixtureInitializationState {
    type Ready = usize;
    type Recipe = FixtureSourceRecipe;
    type Opened = ProtectedCleanup;
    type Opening =
        ConnectorIoJob<Result<OpenedAttemptSource<ProtectedCleanup>, DistributedQueryError>>;

    fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    fn next_source_recipe(
        &mut self,
    ) -> Result<Option<AttemptSourceRecipe<Self::Recipe>>, DistributedQueryError> {
        let Some(identity) = self.identities.get(self.next).cloned() else {
            return Ok(None);
        };
        let recipe = self.recipes[self.next]
            .take()
            .expect("fixture recipe is consumed once");
        Ok(Some(AttemptSourceRecipe { identity, recipe }))
    }

    fn begin_open(
        recipe: AttemptSourceRecipe<Self::Recipe>,
        supervisor: &ConnectorBlockingIoSupervisor,
    ) -> Self::Opening {
        supervisor
            .start(&mut Some(recipe), Self::open_fixture_source)
            .expect("a connector-io thread")
    }
    fn poll_open_in(
        opening: &mut Self::Opening,
        cx: &mut std::task::Context<'_>,
        outcome: &mut Option<
            Result<
                Result<OpenedAttemptSource<Self::Opened>, DistributedQueryError>,
                ConnectorBlockingIoError,
            >,
        >,
    ) -> std::task::Poll<()> {
        opening
            .poll_finish(cx)
            .map(|finished| *outcome = Some(Ok(finished.expect("the fixture opening returns"))))
    }

    fn accept_opened(&mut self, opened: Self::Opened) -> Result<(), DistributedQueryError> {
        self.accepted.push(opened);
        self.next += 1;
        Ok(())
    }

    fn finish_in(&mut self, ready: &mut Option<Self::Ready>) -> Result<(), DistributedQueryError> {
        *ready = Some(self.next);
        Ok(())
    }

    fn start_close(&mut self) -> Result<Option<SourceCloseJob>, ElasticPublishRefusal> {
        let Some(first) = self.accepted.first() else {
            return Ok(None);
        };
        let supervisor = first.supervisor.clone();
        let mut accepted = Some(std::mem::take(&mut self.accepted));
        supervisor
            .start(&mut accepted, |mut accepted| {
                for closed in accepted
                    .iter_mut()
                    .filter_map(|source| source.closed.take())
                {
                    closed.send(()).expect("publish the source close");
                }
                drop(accepted);
                None
            })
            .map(Some)
    }
}

fn fixture(
    execution_id: QueryExecutionId,
    identities: Vec<AttemptSourceIdentity>,
    supervisor: ConnectorBlockingIoSupervisor,
    closed: mpsc::Sender<()>,
) -> FixtureInitializationState {
    let recipes = identities
        .iter()
        .map(|_| {
            Some(FixtureSourceRecipe {
                reported_identity: None,
                started: None,
                release: None,
                connector_context: None,
                cleanup: ProtectedCleanup {
                    supervisor: supervisor.clone(),
                    closed: Some(closed.clone()),
                },
            })
        })
        .collect();
    FixtureInitializationState {
        execution_id,
        identities,
        recipes,
        next: 0,
        accepted: Vec::new(),
    }
}

struct InitializationCancellationFixture {
    control: StatementService,
    root: AdmittedQuery,
}
impl InitializationCancellationFixture {
    fn new() -> Self {
        let control =
            StatementService::new(AdmissionConfig::default(), std::task::Waker::wake).unwrap();
        control.admission.open();
        let root = control.test_query();
        Self { control, root }
    }
    fn view(&self) -> crate::cancellation::deadlines::CancellationView {
        self.root.statement.clone().cancellation()
    }
    #[cfg(test)]
    fn request(&self, reason: CancellationReason) {
        self.root.statement.clone().cancel(reason.clone());
        assert_eq!(self.view().reason(), Some(reason));
    }
    fn complete(self) {
        self.root.statement.settle();

        self.control.admission.close();
        self.control.assert_idle();
    }
}
fn lifecycle(source: &InitializationCancellationFixture) -> AttemptInitializationLifecycle {
    AttemptInitializationLifecycle::governed(Instant::now() + Duration::from_secs(5), source.view())
}

#[cfg(test)]
struct ScopeDropCanary {
    dropped: Option<mpsc::Sender<()>>,
}

#[cfg(test)]
impl Drop for ScopeDropCanary {
    fn drop(&mut self) {
        if let Some(dropped) = self.dropped.take() {
            // An unwinding test drops its observer before this canary is
            // released, and a panic raised from a destructor during
            // unwinding is non-unwinding: it aborts the test binary
            // instead of reporting the assertion that actually failed.
            assert!(
                dropped.send(()).is_ok() || std::thread::panicking(),
                "publish request-scope drop"
            );
        }
    }
}

fn connector_context() -> ConnectorRequestContext {
    ConnectorRequestContext::try_new(
        Instant::now() + Duration::from_secs(5),
        novarocks_resource_api::stop::StopSource::new().view(),
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .expect("valid test Connector context")
}

#[cfg(test)]
fn vended_catalog_properties() -> CatalogProperties {
    CatalogProperties::new(
        CatalogHandle::new(
            CatalogName::try_from_canonical("catalog.vended").expect("catalog name"),
            CatalogVersion::from_bytes([0x24; 32]),
        ),
        ConnectorName::parse("iceberg").expect("static connector name"),
        1,
        vec![],
        vec![
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Vended,
            )
            .expect("vended binding"),
        ],
    )
    .expect("catalog properties")
}

#[cfg(test)]
fn vended_contribution() -> VendedS3CredentialLeaseContribution {
    VendedS3CredentialLeaseContribution::try_new(
        novarocks_connector_api::connector::CredentialSetBinding {
            set_id: novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
            ordinal: 0,
            refresh_enabled: true,
            source: novarocks_connector_api::connector::CredentialSource::RoleLocal,
        },
        vec![
            VendedS3CredentialLeaseEntry::try_new(
                StorageCredentialScope::try_from_prefix("s3://warehouse/data").expect("prefix"),
                None,
                SecretValue::new("access"),
                SecretValue::new("secret"),
                SecretValue::new("token"),
            )
            .expect("entry"),
        ],
        None,
    )
    .expect("contribution")
}

#[test]
fn dropped_attempt_source_publishes_credentials_observed_before_failure() {
    let reservation =
        QueryAttemptReservation::retry(QueryId::new(17, 23), 2).expect("attempt reservation");
    let terminal = reservation.terminal_storage_resolver();
    let sink = reservation.credential_lease_sink();
    sink.offer_vended_s3_credential_lease(&vended_catalog_properties(), vended_contribution())
        .expect("credential contribution");
    let observed = Arc::new(AtomicBool::new(false));
    let source = RoundCredentialLeaseSource::Reservation {
        reservation: Some(reservation),
        observed_collected: Some(Arc::clone(&observed)),
    };

    drop(source);

    assert!(
        observed.load(Ordering::Acquire),
        "dropping a failed attempt source must publish credentials already collected"
    );
    assert!(
        sink.offer_vended_s3_credential_lease(&vended_catalog_properties(), vended_contribution(),)
            .is_err(),
        "terminal custody cannot keep the abandoned collection right open"
    );
    let request = novarocks_connector_api::connector::StorageAccessRequest::try_new(
        vended_catalog_properties().handle().clone(),
        novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
        "s3://warehouse/data/file.parquet",
    )
    .unwrap();
    assert!(
        novarocks_connector_api::connector::ConnectorStorageResolver::resolve_vended_s3(
            terminal.as_ref(),
            &request,
        )
        .is_ok(),
        "the original contribution stays available for terminal work"
    );
}

#[test]
fn dropped_fresh_source_closes_collection_under_retained_terminal_custody() {
    let source = RoundCredentialLeaseSource::fresh(execution_id(1));
    let RoundCredentialLeaseSource::Fresh { collector, .. } = &source else {
        unreachable!("fresh source owns the original collector");
    };
    let terminal = collector.terminal_storage_resolver();
    let sink = collector.sink();
    sink.offer_vended_s3_credential_lease(&vended_catalog_properties(), vended_contribution())
        .unwrap();
    drop(source);
    assert!(
        sink.offer_vended_s3_credential_lease(&vended_catalog_properties(), vended_contribution(),)
            .is_err()
    );
    let request = novarocks_connector_api::connector::StorageAccessRequest::try_new(
        vended_catalog_properties().handle().clone(),
        novarocks_connector_api::connector::CredentialSetId::from_bytes([6; 16]),
        "s3://warehouse/data/file.parquet",
    )
    .unwrap();
    assert!(
        novarocks_connector_api::connector::ConnectorStorageResolver::resolve_vended_s3(
            terminal.as_ref(),
            &request,
        )
        .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_scan_becomes_ready_without_submitting_connector_work() {
    let (mut executors, supervisor) = supervisor();
    let execution_id = execution_id(1);
    let cancellation = InitializationCancellationFixture::new();
    let (closed, _observe_close) = mpsc::channel();
    let state = fixture(execution_id, Vec::new(), supervisor.clone(), closed);

    let mut initializing = InitializationProgress::new(supervisor, lifecycle(&cancellation), state);
    initializing
        .initialize()
        .await
        .expect("scanless attempt becomes ready");
    assert_eq!(initializing.ready, Some(0));
    assert!(initializing.opening.is_none());
    executors.shutdown().await;
    cancellation.complete();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_before_submission_keeps_recipe_unopened() {
    let (mut executors, supervisor) = supervisor();
    let execution_id = execution_id(1);
    let cancellation = InitializationCancellationFixture::new();
    let (started, observe_started) = mpsc::channel();
    let (closed, _observe_close) = mpsc::channel();
    let mut state = fixture(
        execution_id,
        vec![identity(execution_id, 7)],
        supervisor.clone(),
        closed,
    );
    state.recipes[0]
        .as_mut()
        .expect("first fixture recipe")
        .started = Some(started);
    cancellation.request(CancellationReason::ClientDisconnected);
    let mut initializing = InitializationProgress::new(supervisor, lifecycle(&cancellation), state);
    let error = initializing
        .initialize()
        .await
        .expect_err("cancelled initializer cannot become ready");
    assert!(error.message().contains("cancelled"), "{error}");
    assert!(
        observe_started.try_recv().is_err(),
        "a cancelled recipe must remain unopened"
    );
    executors.shutdown().await;
    cancellation.complete();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_during_source_open_reaps_late_success() {
    let (mut executors, supervisor) = supervisor();
    let execution_id = execution_id(1);
    let cancellation = InitializationCancellationFixture::new();
    let (started, observe_started) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (closed, observe_close) = mpsc::channel();
    let mut state = fixture(
        execution_id,
        vec![identity(execution_id, 7)],
        supervisor.clone(),
        closed,
    );
    let recipe = state.recipes[0].as_mut().expect("first fixture recipe");
    recipe.started = Some(started);
    recipe.release = Some(released);
    let lifecycle = lifecycle(&cancellation);
    #[expect(
        clippy::disallowed_methods,
        reason = "The fixture awaits the actor to recover the original initialization state."
    )]
    let actor = tokio::spawn(async move {
        let mut initializing = InitializationProgress::new(supervisor, lifecycle, state);
        let result = initializing.initialize().await;
        (initializing, result)
    });
    observe_started
        .recv_timeout(Duration::from_secs(2))
        .expect("source-open call starts");
    cancellation.request(CancellationReason::ClientDisconnected);

    let (mut initializing, result) = tokio::time::timeout(Duration::from_secs(1), actor)
        .await
        .expect("running source-open observes cancellation")
        .expect("initializer task");
    let error = result.expect_err("cancelled initializer cannot become ready");
    assert!(error.message().contains("cancelled"), "{error}");
    assert!(
        initializing.opening.is_some(),
        "the original open job survives cancellation"
    );
    assert!(
        observe_close.try_recv().is_err(),
        "the blocked source has not exited"
    );
    // Drop an actual pending close wait. The same stable job survives and
    // the next close borrows it; there is no second source open.
    {
        let close = initializing.close();
        tokio::pin!(close);
        std::future::poll_fn(|cx| {
            assert!(close.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    assert!(initializing.opening.is_some());
    release.send(()).expect("release late source-open success");
    tokio::time::timeout(Duration::from_secs(2), initializing.close())
        .await
        .expect("original cleanup joins")
        .expect("original source close succeeds");
    assert!(initializing.opening.is_none());
    observe_close
        .recv_timeout(Duration::from_secs(2))
        .expect("late state is reaped after actual source-open exit");
    executors.shutdown().await;
    cancellation.complete();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_closes_accepted_source_without_dropping_the_shared_attempt_scope() {
    let (mut executors, supervisor) = supervisor();
    let execution_id = execution_id(1);
    let cancellation = InitializationCancellationFixture::new();
    let (source_two_started, observe_source_two_started) = mpsc::channel();
    let (release_source_two, source_two_released) = mpsc::channel();
    let (source_one_closed, observe_source_one_closed) = mpsc::channel();
    let (source_two_closed, observe_source_two_closed) = mpsc::channel();
    let (scope_dropped, observe_scope_dropped) = mpsc::channel();
    let mut state = fixture(
        execution_id,
        vec![identity(execution_id, 7), identity(execution_id, 8)],
        supervisor.clone(),
        source_one_closed,
    );
    let attempt_context = connector_context();
    attempt_context.request_scope_extension_or_insert_with(|| ScopeDropCanary {
        dropped: Some(scope_dropped),
    });
    state.recipes[0]
        .as_mut()
        .expect("first fixture recipe")
        .connector_context = Some(attempt_context.clone());
    let source_two = state.recipes[1].as_mut().expect("second fixture recipe");
    source_two.started = Some(source_two_started);
    source_two.release = Some(source_two_released);
    source_two.connector_context = Some(attempt_context.clone());
    source_two.cleanup.closed = Some(source_two_closed);
    drop(attempt_context);
    let lifecycle = lifecycle(&cancellation);
    #[expect(
        clippy::disallowed_methods,
        reason = "The fixture awaits the actor to recover the original initialization state."
    )]
    let actor = tokio::spawn(async move {
        let mut initializing = InitializationProgress::new(supervisor, lifecycle, state);
        let result = initializing.initialize().await;
        (initializing, result)
    });
    observe_source_two_started
        .recv_timeout(Duration::from_secs(2))
        .expect("second source starts after the first was accepted");

    cancellation.request(CancellationReason::ClientDisconnected);
    let (mut initializing, result) = tokio::time::timeout(Duration::from_secs(1), actor)
        .await
        .expect("running second source observes cancellation")
        .expect("initializer task");
    let error = result.expect_err("cancelled initializer cannot become ready");
    assert!(error.message().contains("cancelled"), "{error}");
    let close = initializing.close();
    tokio::pin!(close);
    std::future::poll_fn(|cx| {
        assert!(close.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    observe_source_one_closed
        .recv_timeout(Duration::from_secs(2))
        .expect("accepted first source closes before the second returns");
    assert!(
        observe_scope_dropped.try_recv().is_err(),
        "the late source retains the shared attempt request scope"
    );
    assert!(
        observe_source_two_closed.try_recv().is_err(),
        "blocked second source cannot close before its connector returns"
    );
    release_source_two
        .send(())
        .expect("release second source-open call");
    tokio::time::timeout(Duration::from_secs(2), close)
        .await
        .expect("both original close jobs join")
        .expect("both original source closes succeed");
    observe_source_two_closed
        .recv_timeout(Duration::from_secs(2))
        .expect("late second source closes independently");
    observe_scope_dropped
        .recv_timeout(Duration::from_secs(2))
        .expect("the shared attempt scope releases after the late connector return");
    executors.shutdown().await;
    cancellation.complete();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_result_from_another_generation_is_rejected_before_ready() {
    let (mut executors, supervisor) = supervisor();
    let execution_id = execution_id(1);
    let cancellation = InitializationCancellationFixture::new();
    let expected = identity(execution_id, 7);
    let (closed, observe_close) = mpsc::channel();
    let mut state = fixture(
        execution_id,
        vec![expected.clone()],
        supervisor.clone(),
        closed,
    );
    state.recipes[0]
        .as_mut()
        .expect("first fixture recipe")
        .reported_identity = Some(AttemptSourceIdentity {
        generation: binding(99),
        ..expected
    });

    let mut initializing = InitializationProgress::new(supervisor, lifecycle(&cancellation), state);
    let error = initializing
        .initialize()
        .await
        .expect_err("another generation cannot become ready");
    assert!(
        initializing.outcome.is_some(),
        "the rejected source remains in the original result slot"
    );
    initializing
        .close()
        .await
        .expect("the original source-close worker joins");

    assert!(error.message().contains("another identity"), "{error}");
    observe_close
        .recv_timeout(Duration::from_secs(2))
        .expect("rejected source state is reaped");
    executors.shutdown().await;
    cancellation.complete();
}

/// Exercise membership changes while the source-open job of this execution
/// is actually outstanding, before the activation graph can be projected.
#[cfg(novarocks_dev_controls)]
pub async fn during_source_open(execution: QueryExecutionId, step: impl FnOnce()) {
    let (mut executors, supervisor) = supervisor();
    let cancellation = InitializationCancellationFixture::new();
    let (started, opening) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let (closed, observed) = mpsc::channel();
    let mut state = fixture(
        execution,
        vec![identity(execution, 7)],
        supervisor.clone(),
        closed,
    );
    let recipe = state.recipes[0].as_mut().unwrap();
    recipe.started = Some(started);
    recipe.release = Some(released);
    let lifecycle = lifecycle(&cancellation);
    #[expect(
        clippy::disallowed_methods,
        reason = "The fixture joins this actor after releasing the blocked input."
    )]
    let mut actor = tokio::spawn(async move {
        let mut initializing = InitializationProgress::new(supervisor, lifecycle, state);
        initializing.initialize().await.unwrap();
        assert_eq!(initializing.ready, Some(1));
        initializing.close().await.unwrap();
    });
    opening.recv_timeout(Duration::from_secs(2)).unwrap();
    step();
    assert!(!actor.is_finished());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), &mut actor)
        .await
        .unwrap()
        .unwrap();
    observed.try_recv().unwrap();
    executors.shutdown().await;
    cancellation.complete();
}

pub async fn prepare_scope(
    nodes: &[i32],
    execution: QueryExecutionId,
    scope: &StatementContext,
    window: &ResultWindowAlias,
    io: &Arc<MetadataIoAdmission>,
    feedback: &Arc<crate::filter::feedback::RuntimeFilterFeedbackState>,
    supervisor: &ConnectorBlockingIoSupervisor,
    channel: u32,
    hold_first: bool,
    filter: Option<u32>,
) -> (
    impl Sized,
    Option<Rescue>,
    BTreeMap<ScanNodeKey, Arc<Probe>>,
    Vec<tokio::sync::oneshot::Sender<()>>,
    crate::split_assignment_round::DeferredSources,
) {
    let cancellation = scope.cancellation();
    let connector = connector_context().with_io_admission(io.clone());
    let lifecycle =
        AttemptInitializationLifecycle::governed(connector.deadline(), cancellation.clone());
    let mut probes = BTreeMap::new();
    let mut recipes = Vec::new();
    let mut children = Vec::new();
    let mut rescue = None;
    for &node in nodes {
        let scan = ScanNodeKey::new(1, node);
        // Holds the source's destructor.
        let hold = hold_first && node == nodes[0];
        let (release_child, child) = tokio::sync::oneshot::channel();
        let probe = Arc::new(Probe {
            frozen_table: Arc::new(()),
            access_calls: AtomicUsize::new(0),
            open_calls: AtomicUsize::new(0),
            next_calls: AtomicUsize::new(0),
            entered: AtomicBool::new(false),
            cpu_calls: AtomicUsize::new(0),
            child_drops: AtomicUsize::new(0),
            raw_received: AtomicBool::new(false),
            close_calls: AtomicUsize::new(0),
            source_drops: AtomicUsize::new(0),
            drop_entered: tokio::sync::Notify::new(),
            released: Mutex::new(!hold),
            changed: Condvar::new(),
            child: Mutex::new(Some(child)),
            actual_context: Mutex::new(None),
            close_error: None,
            first_wait: if filter.is_some() {
                Duration::from_secs(60)
            } else {
                Duration::ZERO
            },
        });
        if hold {
            rescue = Some(Rescue(probe.clone()));
        }
        // No connector finishes opening until its child is released.
        children.push(release_child);
        let filters: &[u32] = filter.as_slice();
        let source = filtered_recipe(&probe, node, filters);
        let binding = feedback.bind_required_scope(channel, scan).unwrap();
        probes.insert(scan, probe);
        recipes.push(AttemptSourceRecipe {
            identity: AttemptSourceIdentity {
                execution_id: execution,
                fragment_id: 1,
                plan_node_id: node,
                generation: source.generation().clone(),
            },
            recipe: ProductionSourceRecipe {
                admission: ConnectorBlockingIoResponsibility::request(scope, window).unwrap(),
                source,
                deferred_scope: Some(binding),
                #[cfg(novarocks_dev_controls)]
                split_open: None,
                session: read::ConnectorSession::try_new(
                    "q",
                    "u",
                    "UTC",
                    "en_US",
                    SystemTime::UNIX_EPOCH,
                )
                .unwrap(),
                connector_context: connector.clone(),
                metadata_preparation: Some(Arc::downgrade(io)),
                cancellation: cancellation.clone(),
                runtime: tokio::runtime::Handle::current(),
                feedback: feedback.clone(),
                blocking_io: supervisor.clone(),
            },
        });
    }
    let mut initializing = InitializationProgress::new(
        supervisor.clone(),
        lifecycle,
        State {
            execution,
            recipes: recipes.into_iter(),
            sources: OpenRoundSplitSources::with_capacity(nodes.len(), supervisor.clone()),
        },
    );
    tokio::time::timeout(Duration::from_secs(5), initializing.initialize())
        .await
        .unwrap()
        .unwrap();
    assert!(initializing.ready.is_some());
    let (opened, deferred) = initializing.state.sources.take_sources();
    assert!(opened.is_empty());
    assert_eq!(deferred.len(), probes.len());
    let child_ids: Vec<_> = deferred
        .iter()
        .map(|(scan, source)| {
            assert_eq!(source.scan(), *scan);
            assert!(source.original.capabilities.is_some());
            assert!(source.original.preparation.is_none());
            let probe = &probes[scan];
            assert_eq!(probe.access_calls.load(Ordering::SeqCst), 1);
            assert_no_connector_work(probe);
            source
                .original
                .responsibility
                .as_ref()
                .unwrap()
                .scope()
                .unwrap()
                .id()
        })
        .collect();

    assert!(child_ids.iter().all(|id| *id == scope.id()));
    (initializing, rescue, probes, children, deferred)
}
pub fn inject_exit_failure(deferred: &mut crate::split_assignment_round::DeferredSources) {
    let source = deferred.values_mut().next().unwrap();
    source.original.raw_health = Some(StatementBackendHealthFailure::actual_exit_unproven(
        "the split preparation exit is unproven",
        Arc::new(std::io::Error::other("original worker cause")),
    ));
}
pub fn assert_no_connector_work(probe: &Probe) {
    assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.open_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.next_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.close_calls.load(Ordering::SeqCst), 0);
    assert_eq!(probe.source_drops.load(Ordering::SeqCst), 0);
    assert!(probe.child.lock().unwrap().is_some());
}
