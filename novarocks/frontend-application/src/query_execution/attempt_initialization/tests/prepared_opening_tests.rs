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

//! Actual Internal Source opening/retirement. Only Provider facts are a fixture.
use super::*;
use crate::query_execution::maintenance::io_admission::MetadataIoAdmission;
use crate::query_execution::native_execution_adapter::source_cohort::tests as original_source;
use novarocks_spi::connector as spi;
use read::adapter::*;
use spi::read_stack as read;
use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;
use std::sync::{Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::SystemTime;

// The same original authority-event driver used by governed View/MV owner
// tests. A forwarder can enqueue joint admission AFTER its caller's last poll;
// caller-result wakes alone cannot drive that request to its original grant.
async fn with_original_driver<F: Future>(
    control: &WorkloadControl,
    driver: &mut novarocks_workload_control::joint_admission::JointProgressDriver,
    future: F,
) -> F::Output {
    use novarocks_workload_control::joint_admission::JointProgress;
    tokio::pin!(future);
    loop {
        match driver.step() {
            JointProgress::More => tokio::task::yield_now().await,
            JointProgress::Idle(revision) => tokio::select! {
                biased;
                result = &mut future => return result,
                _ = control.wait_progress(revision) => tokio::task::yield_now().await,
            },
        }
    }
}

fn unused() -> spi::ConnectorError {
    spi::ConnectorError::new(
        spi::ConnectorErrorKind::Unsupported,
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

struct Probe {
    frozen_table: Arc<()>,
    eof: Option<read::SplitPruningLedger>,
    access_calls: AtomicUsize,
    open_calls: AtomicUsize,
    next_calls: AtomicUsize,
    entered: AtomicBool,
    cpu_calls: AtomicUsize,
    child_drops: AtomicUsize,
    raw_received: AtomicBool,
    close_calls: AtomicUsize,
    source_drops: AtomicUsize,
    drop_entered: tokio::sync::Notify,
    released: Mutex<bool>,
    changed: Condvar,
    child: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    actual_context: Mutex<Option<spi::ConnectorRequestContext>>,
    close_error: Option<spi::ConnectorError>,
}
impl Probe {
    fn release_drop(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
struct Rescue(Arc<Probe>);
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
    descriptor: spi::ConnectorInstanceDescriptor,
    epoch: spi::ProviderBindingEpoch,
    probe: Arc<Probe>,
    child: Mutex<Option<OriginalChild>>,
}
impl spi::ProviderMetadataCpuSource for OriginalOpen {
    fn descriptor(&self) -> &spi::ConnectorInstanceDescriptor {
        &self.descriptor
    }
    fn incarnation(&self) -> spi::ProviderBindingEpoch {
        self.epoch
    }
    fn run_metadata(&self) {
        self.probe.cpu_calls.fetch_add(1, Ordering::SeqCst);
    }
}
struct Source(Arc<Probe>);
impl ProviderReadSplitSource<Provider> for Source {
    fn next_batch(
        &mut self,
        _: usize,
        _: &read::DynamicFilterSnapshot<Column>,
    ) -> Result<read::ConnectorSplitBatch<Split>, spi::ConnectorError> {
        let ledger = self
            .0
            .eof
            .as_ref()
            .expect("cancelled initializer must never enumerate");
        assert_eq!(self.0.next_calls.fetch_add(1, Ordering::SeqCst), 0);
        Ok(read::ConnectorSplitBatch::natural_end(
            Vec::new(),
            ledger.clone(),
        ))
    }
    fn is_finished(&self) -> bool {
        self.0.next_calls.load(Ordering::SeqCst) != 0
    }
    fn close(&mut self) -> Result<(), spi::ConnectorError> {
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
struct Provider {
    descriptor: spi::ConnectorInstanceDescriptor,
    epoch: spi::ProviderBindingEpoch,
    catalog: spi::CatalogHandle,
    probe: Arc<Probe>,
}
impl ProviderReadRuntime for Provider {
    type Table = Table;
    type Execution = ();
    type Column = Column;
    type Transaction = ();
    type Split = Split;
    fn descriptor(&self) -> &spi::ConnectorInstanceDescriptor {
        &self.descriptor
    }
    fn catalog_handle(&self) -> &spi::CatalogHandle {
        &self.catalog
    }
    fn transaction(&self) -> Self::Transaction {}
}
impl ProviderReadSplitManager for Provider {
    fn begin_get_splits(
        self: Arc<Self>,
        mut request: ProviderReadSplitOpenRequest<Self>,
        owner: &mut Option<spi::ConnectorProcessLocalPayload>,
    ) -> Result<ProviderReadSplitOpenFuture<Self>, spi::ConnectorError> {
        assert!(owner.is_none());
        assert_eq!(self.probe.open_calls.fetch_add(1, Ordering::SeqCst), 0);
        assert!(Arc::ptr_eq(&request.table.0, &self.probe.frozen_table));
        assert_eq!(request.enumeration_coverage, self.probe.eof.is_some());
        let packet = request
            .preparation
            .take()
            .expect("ProductionSourceOpening supplied original Internal metadata preparation");
        packet.original().check_active().unwrap();
        let context = self.probe.actual_context.lock().unwrap().clone().unwrap();
        let child = self.probe.child.lock().unwrap().take().unwrap();
        let source = Arc::new(OriginalOpen {
            descriptor: self.descriptor.clone(),
            epoch: self.epoch,
            probe: self.probe.clone(),
            child: Mutex::new(Some(OriginalChild {
                receive: child,
                probe: self.probe.clone(),
            })),
        });
        *owner = Some(spi::ConnectorProcessLocalPayload::new(
            spi::ConnectorProviderBindingKey {
                instance_id: self.descriptor.instance_id.clone(),
                incarnation: self.epoch,
            },
            source.clone(),
        ));
        Ok(Box::pin(async move {
            let mut input = Some(spi::ProviderMetadataCpuInput(source.clone()));
            packet.cpu().submit_metadata_in(&mut input)?;
            assert!(input.is_none());
            std::future::poll_fn(|cx| packet.cpu().poll_finished(cx)).await?;
            // An actual original MIO request cell remains held through the
            // already-started child, even after the borrowing initializer stops.
            let permit = context
                .admit_selected_io(spi::SharedDependency::LocalHost)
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
            Ok(Box::new(Source(source.probe.clone())) as Box<dyn ProviderReadSplitSource<Self>>)
        }))
    }
    fn get_splits<'a>(
        &'a self,
        _: &'a read::ConnectorSession,
        _: &'a Table,
        _: &'a [read::Assignment<Column>],
        _: &'a BTreeSet<Column>,
        _: &'a read::Constraint<Column>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Box<dyn ProviderReadSplitSource<Self>>, spi::ConnectorError>,
    > {
        panic!("prepared opening cannot use ordinary split fallback")
    }
}
impl ProviderReadMetadata for Provider {
    type PreparedSourceRead = UnsupportedPreparedSourceRead;
    type PreparedRelation = ();
    fn prepare_relation<'a>(
        &'a self,
        _: &'a read::ConnectorSession,
        _: &'a read::ConnectorReadRelationPreparationRequest,
    ) -> futures::future::BoxFuture<'a, Result<Option<()>, spi::ConnectorError>> {
        Box::pin(async { Err(unused()) })
    }
    fn create_prepared_relation(
        &self,
        _: (),
    ) -> Result<Option<ProviderReadOpenedRelation<Table>>, spi::ConnectorError> {
        Err(unused())
    }
    fn get_table_handle(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
        _: read::ConnectorReadRelationVersion,
        _: Option<&str>,
    ) -> Result<Option<Table>, spi::ConnectorError> {
        Err(unused())
    }
    fn get_pinned_file_set_handle(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
        _: &spi::ConnectorPinnedFileSet,
    ) -> Result<Option<Table>, spi::ConnectorError> {
        Err(unused())
    }
    fn get_column_bindings(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
    ) -> Result<Vec<ProviderReadColumnBinding<Column>>, spi::ConnectorError> {
        Err(unused())
    }
    fn apply_filter(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
        _: &read::Constraint<Column>,
    ) -> ProviderReadFilterResult<Table, Column> {
        Err(unused())
    }
    fn apply_projection(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
        _: &[read::Assignment<Column>],
    ) -> Result<Option<Table>, spi::ConnectorError> {
        Err(unused())
    }
    fn apply_limit(
        &self,
        _: &read::ConnectorSession,
        _: &Table,
        _: u64,
    ) -> Result<Option<ProviderReadLimitApplication<Table>>, spi::ConnectorError> {
        Err(unused())
    }
    fn get_system_table_plan(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
    ) -> Result<Option<ProviderReadSystemTablePlan<Table>>, spi::ConnectorError> {
        Err(unused())
    }
    fn get_change_window_plan(
        &self,
        _: &read::ConnectorSession,
        _: &read::SchemaTableName,
        _: read::ConnectorReadChangeWindow,
    ) -> Result<Option<Table>, spi::ConnectorError> {
        Err(unused())
    }
}
impl spi::ConnectorMetadata for Provider {
    fn provider_metadata_cpu_author(
        &self,
    ) -> Option<(spi::ConnectorProviderBindingKey, std::any::TypeId)> {
        Some((
            spi::ConnectorProviderBindingKey {
                instance_id: self.descriptor.instance_id.clone(),
                incarnation: self.epoch,
            },
            std::any::TypeId::of::<OriginalOpen>(),
        ))
    }
    fn instance_id(&self) -> &spi::ConnectorInstanceId {
        &self.descriptor.instance_id
    }
    fn namespace_exists(
        &self,
        _: spi::ConnectorNamespaceRequest,
    ) -> Result<bool, spi::ConnectorError> {
        Err(unused())
    }
    fn table_exists(&self, _: spi::ConnectorTableRequest) -> Result<bool, spi::ConnectorError> {
        Err(unused())
    }
    fn list_tables(
        &self,
        _: spi::ConnectorListTablesRequest,
    ) -> Result<Vec<spi::ConnectorTableIdentity>, spi::ConnectorError> {
        Err(unused())
    }
    fn load_table(
        &self,
        _: spi::ConnectorTableRequest,
        _: &mut read::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        spi::ConnectorTableMetadata,
        novarocks_connector_contract::PureProviderCompileError<spi::ConnectorError>,
    > {
        Err(unused().into())
    }
}
struct Sealer(
    Arc<read::adapter::ReadRuntimeAdapter<Provider>>,
    Arc<Provider>,
);
impl read::ConnectorReadAttemptAccessSealer for Sealer {
    fn seal(
        &self,
        _: &read::ConnectorReadTableHandle,
        mint: read::ConnectorReadAttemptAccessMint,
    ) -> Result<read::ConnectorReadAttemptAccessSource, spi::ConnectorError> {
        Ok(mint.seal(Arc::new(Reacquirer(self.0.clone(), self.1.clone()))))
    }

    fn rewritten_target_fact(
        &self,
        frozen: &read::ConnectorReadTableHandle,
    ) -> Result<read::runtime::ConnectorRewrittenTargetFact, spi::ConnectorError> {
        self.0.table(frozen)?;
        Ok(spi::ConnectorProcessLocalPayload::new(
            spi::ConnectorProviderBindingKey {
                instance_id: self.1.descriptor.instance_id.clone(),
                incarnation: self.1.epoch,
            },
            Arc::new([17_u8; 32]),
        ))
    }
}
struct Reacquirer(
    Arc<read::adapter::ReadRuntimeAdapter<Provider>>,
    Arc<Provider>,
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
        Result<read::ConnectorReadAttemptRuntime, spi::ConnectorError>,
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
    ) -> Result<spi::ConnectorReadRelationPayload, spi::ConnectorCodecError> {
        panic!("no dispatch before initialization")
    }
    fn encode_column_payload(
        &self,
        _: &read::ConnectorReadColumnHandle,
    ) -> Result<spi::ConnectorEncodedPayload, spi::ConnectorCodecError> {
        panic!("no dispatch")
    }
    fn encode_transaction_payload(
        &self,
        _: &read::ConnectorReadTransactionHandle,
    ) -> Result<spi::ConnectorEncodedPayload, spi::ConnectorCodecError> {
        panic!("no dispatch")
    }
    fn encode_split_payload(
        &self,
        _: &read::ConnectorReadSplit,
    ) -> Result<spi::ConnectorReadSplitPayload, spi::ConnectorCodecError> {
        panic!("cancelled attempt must not dispatch")
    }
}

struct State {
    execution: QueryExecutionId,
    recipe: Option<AttemptSourceRecipe<ProductionSourceRecipe>>,
    sources: OpenRoundSplitSources,
    feedback: Arc<RuntimeFilterFeedbackState>,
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
        Ok(self.recipe.take())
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
    fn opening_health(opening: &Self::Opening) -> Option<StatementNativeHealthFailure> {
        ProductionInitializationState::opening_health(opening)
    }
    fn accept_opened(&mut self, opened: Self::Opened) -> Result<(), DistributedQueryError> {
        match opened {
            InitializedProductionSource::Opened(opened) => {
                self.sources
                    .push(opened.into_round_source(self.feedback.clone()));
            }
            InitializedProductionSource::Deferred(opened) => self.sources.push_deferred(opened),
        }
        Ok(())
    }
    fn finish_in(&mut self, ready: &mut Option<()>) -> Result<(), DistributedQueryError> {
        *ready = Some(());
        Ok(())
    }
    fn close_in(&mut self, job: &mut Option<ConnectorBlockingIoJob<()>>) {
        self.sources.close_in(job);
    }
}

fn prepared_recipe(probe: &Arc<Probe>) -> RoundSplitSourceRecipe {
    let template = novarocks_catalog_application::test_support::test_control_binding_for(
        spi::ConnectorInstanceId::parse("opening-test").unwrap(),
        3,
    );
    let descriptor = template.descriptor().clone();
    let catalog = spi::CatalogHandle::new(
        descriptor.instance_id.clone(),
        spi::CatalogVersion::from_bytes([3; 32]),
    );
    let properties = spi::CatalogProperties::new(
        catalog.clone(),
        descriptor.provider_id.clone(),
        1,
        Vec::new(),
        Vec::new(),
    )
    .unwrap();
    let provider = Arc::new(Provider {
        descriptor: descriptor.clone(),
        epoch: template.incarnation(),
        catalog,
        probe: probe.clone(),
    });
    let binding = Arc::new(
        spi::ConnectorControlBinding::try_new(
            descriptor,
            provider.epoch,
            provider.clone(),
            template.planning().clone(),
            template.execution_distribution().clone(),
            None,
        )
        .unwrap()
        .with_catalog_properties(properties.clone())
        .unwrap(),
    );
    let planning = spi::ConnectorControlPlanningPin::new(binding, || {});
    let adapter = Arc::new(ReadRuntimeAdapter::new(provider.clone()));
    let metadata: Arc<dyn read::ConnectorReadMetadata> = adapter.clone();
    let splits: Arc<dyn read::ConnectorReadSplitManager> = adapter.clone();
    let request = read::ConnectorReadRequestControl::provider_reacquire_attempt_access(
        metadata.clone(),
        splits.clone(),
        Arc::new(Sealer(adapter.clone(), provider.clone())),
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
            .value::<[u8; 32]>(provider.descriptor.instance_id.as_str())
            .unwrap(),
        [17; 32],
    );
    drop(target);
    assert!(access.requires_metadata_split_preparation());
    let entry =
        crate::query_execution::preparation::ConnectorAttemptAccessEntry::for_initializer_test(
            properties, planning, access,
        );
    RoundSplitSourceRecipe::for_initializer_test(1, 7, entry)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_production_opening_cancellation_preserves_original_mio_child_and_close_cause() {
    use novarocks_execution_contract::failure::FailureProjection;
    use novarocks_workload_control::ResultWindowClass;
    use std::error::Error;
    use std::num::NonZeroUsize;
    let (mut control, mut driver, capacity) = original_source::fixture_before_ready();
    let mut creator = crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new(
        novarocks_query_application::cpu::QueryBlockingExecutorConfig::new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroUsize::new(1).unwrap(),
        ),
        &mut control,
    )
    .unwrap();
    control.mark_ready().unwrap();
    let root = control
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    original_source::bind(&scope, &mut driver);
    let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut positive = false;
    for _ in 0..256 {
        original_source::drive(&mut driver);
        if io.poll_progress(&root.owner, &mut cx).unwrap() {
            positive = true;
            break;
        }
    }
    assert!(
        positive,
        "the original MIO must actually install its paid Root payload"
    );
    let window = io.root_capacity().unwrap().try_window_alias().unwrap();
    assert_eq!(window.class(), ResultWindowClass::Internal);
    assert!(window.is_root_backed_internal());
    let cohort = original_source::cohort(&scope, 1, &mut driver);
    let (mut physical, supervisor) = supervisor();
    supervisor
        .install_provider_creator_cpu(creator.runtime())
        .unwrap();
    let original_cause = SharedFailureCause::new(spi::ConnectorError::new(
        spi::ConnectorErrorKind::CorruptData,
        "original prepared split close refusal",
    ));
    let close_error = spi::ConnectorError::from_domain(
        spi::ConnectorErrorKind::CorruptData,
        original_cause.clone(),
    );
    let fact = close_error.failure_fact();
    let (release_child, child) = tokio::sync::oneshot::channel();
    let probe = Arc::new(Probe {
        frozen_table: Arc::new(()),
        eof: None,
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
        released: Mutex::new(false),
        changed: Condvar::new(),
        child: Mutex::new(Some(child)),
        actual_context: Mutex::new(None),
        close_error: Some(close_error),
    });
    let _rescue = Rescue(probe.clone());
    let source = prepared_recipe(&probe);
    let execution = execution_id(1);
    let identity = AttemptSourceIdentity {
        execution_id: execution,
        fragment_id: 1,
        plan_node_id: 7,
        generation: source.generation().clone(),
    };
    let cancellation = scope.cancellation().unwrap();
    let root_cancellation = cancellation.clone();
    assert!(root_cancellation.is_for_scope(&scope));
    let connector = connector_context().with_io_admission(io.clone());
    let lifecycle =
        AttemptInitializationLifecycle::governed(connector.deadline(), cancellation.clone());
    let recipe = ProductionSourceRecipe {
        admission: ConnectorBlockingIoResponsibility::request_from_cohort(
            &scope,
            &window,
            cohort.clone(),
        )
        .unwrap(),
        source,
        deferred_scope: None,
        session: read::ConnectorSession::try_new("q", "u", "UTC", "en_US", SystemTime::UNIX_EPOCH)
            .unwrap(),
        connector_context: connector,
        metadata_preparation: Some(Arc::downgrade(&io)),
        cancellation,
        runtime: tokio::runtime::Handle::current(),
        blocking_io: supervisor.clone(),
    };
    let state = State {
        execution,
        recipe: Some(AttemptSourceRecipe { identity, recipe }),
        sources: OpenRoundSplitSources::with_capacity(1, supervisor.clone()),
        feedback: Arc::new(RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap()),
    };
    let mut initializing = InitializationProgress::new(supervisor.clone(), lifecycle, state);
    {
        let mut borrowed = Box::pin(initializing.initialize());
        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(
                &control,
                &mut driver,
                std::future::poll_fn(|cx| {
                    io.poll_progress(&root.owner, cx).unwrap();
                    let observed = borrowed.as_mut().poll(cx);
                    assert!(
                        observed.is_pending(),
                        "original initializer finished before its held child: {observed:?}"
                    );
                    if probe.entered.load(Ordering::SeqCst) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                }),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            probe.cpu_calls.load(Ordering::SeqCst),
            1,
            "the actual qualified closed metadata CPU phase ran"
        );
        root.owner
            .cancellation_requester()
            .request(CancellationReason::ClientDisconnected)
            .unwrap();
        assert_eq!(
            root_cancellation.reason(),
            Some(CancellationReason::ClientDisconnected)
        );
        let error = tokio::time::timeout(Duration::from_secs(5), borrowed)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.message().contains("cancelled"));
    }
    assert!(initializing.ready.is_none());
    let opening = initializing.opening.as_ref().unwrap().as_ref().unwrap();
    assert!(
        opening.preparation.is_some()
            && opening.open_owner.is_some()
            && opening.open_future.is_some()
    );
    let child_id = opening
        .responsibility
        .as_ref()
        .unwrap()
        .scope()
        .unwrap()
        .id();
    assert_eq!(cohort.remaining(), 0);
    assert_eq!(probe.child_drops.load(Ordering::SeqCst), 0);
    assert!(
        io.poll_actual_quiescent_continuing(&mut cx).is_pending(),
        "cancel is not actual exit of the held admitted request"
    );
    {
        let close = initializing.close();
        tokio::pin!(close);
        std::future::poll_fn(|cx| {
            assert!(close.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
    }
    assert_eq!(probe.child_drops.load(Ordering::SeqCst), 0);
    assert!(
        control
            .snapshot()
            .scopes
            .iter()
            .any(|value| value.id == child_id)
    );
    release_child.send(()).unwrap();
    {
        let close = initializing.close();
        tokio::pin!(close);
        let entered = probe.drop_entered.notified();
        tokio::pin!(entered);
        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(
                &control,
                &mut driver,
                std::future::poll_fn(|cx| {
                    assert!(close.as_mut().poll(cx).is_pending());
                    entered.as_mut().poll(cx)
                }),
            ),
        )
        .await
        .unwrap();
    }
    assert_eq!(probe.child_drops.load(Ordering::SeqCst), 1);
    assert!(probe.raw_received.load(Ordering::SeqCst));
    assert_eq!(probe.source_drops.load(Ordering::SeqCst), 0);
    let job = initializing
        .close_job
        .as_ref()
        .expect("the original source retirement job is stable");
    assert!(!job.actual_exit_observed());
    let raw = job
        .source_close_failure()
        .expect("typed close Err precedes held Source Drop");
    assert_eq!(raw.failure_fact(), fact);
    let carried = raw
        .source()
        .unwrap()
        .downcast_ref::<SharedFailureCause>()
        .unwrap();
    assert_eq!(carried, &original_cause);
    assert!(std::ptr::eq(
        carried.downcast_ref::<spi::ConnectorError>().unwrap(),
        original_cause
            .downcast_ref::<spi::ConnectorError>()
            .unwrap(),
    ));
    assert!(
        control
            .snapshot()
            .scopes
            .iter()
            .any(|value| value.id == child_id)
    );
    probe.release_drop();
    let health = tokio::time::timeout(
        Duration::from_secs(5),
        with_original_driver(&control, &mut driver, initializing.close()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(probe.source_drops.load(Ordering::SeqCst), 1);
    assert!(
        initializing
            .close_job
            .as_ref()
            .unwrap()
            .actual_exit_observed()
    );
    assert_eq!(
        health
            .cause()
            .downcast_ref::<spi::ConnectorError>()
            .unwrap()
            .failure_fact(),
        fact
    );
    let after_drop = health
        .cause()
        .downcast_ref::<spi::ConnectorError>()
        .unwrap();
    let domain = after_drop
        .source()
        .unwrap()
        .downcast_ref::<SharedFailureCause>()
        .unwrap();
    assert_eq!(domain, &original_cause);
    assert!(std::ptr::eq(
        domain.downcast_ref::<spi::ConnectorError>().unwrap(),
        original_cause
            .downcast_ref::<spi::ConnectorError>()
            .unwrap(),
    ));
    assert_eq!(probe.close_calls.load(Ordering::SeqCst), 1);
    assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 1);
    assert!(initializing.ready.is_none());
    drop(raw);
    drop(initializing);
    assert!(
        !control
            .snapshot()
            .scopes
            .iter()
            .any(|value| value.id == child_id),
        "the actual close worker/Drop and final original owner release retire this exact Source child"
    );
    let exited = tokio::time::timeout(
        Duration::from_secs(5),
        with_original_driver(
            &control,
            &mut driver,
            std::future::poll_fn(|cx| io.poll_actual_quiescent_continuing(cx)),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    // Root cancellation is the initializer verdict, not an invented MIO
    // admission refusal. This request was already admitted and actually exited.
    let ordinary = exited.into_ordinary_failure();
    assert!(
        ordinary.is_none(),
        "fully admitted MIO child had no ordinary refusal: {ordinary:?}"
    );
    assert!(io.failure().is_none());
    assert!(io.health_failure().is_none());
    assert!(root_cancellation.is_for_scope(&scope));
    assert_eq!(
        root_cancellation.reason(),
        Some(CancellationReason::ClientDisconnected)
    );
    drop((
        io,
        window,
        cohort,
        capacity,
        scope,
        supervisor,
        root_cancellation,
    ));
    creator
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    physical.shutdown().await;
    original_source::finish(control, root, driver);
}

mod required_scope_opening {
    use super::*;
    use crate::native::data_runtime::FrontendDataRuntime;
    use crate::query_execution::connector_domain::TaskUpdateRequest;
    use crate::query_execution::split_assignment::{
        AcceptedPlanNode, AssignmentTarget, SplitAssignmentDriverError, SplitAssignmentStop,
        SplitEnumerationReceipts, TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransport,
        TaskUpdateTransportError,
    };
    use crate::query_execution::split_assignment_round::{
        RoundSplitAssignmentPlan,
        executor::{OriginalSplitPublisher, SplitAssignmentExecutor, SplitAssignmentProfileRead},
    };
    use crate::runtime_filter::{
        feedback::{RuntimeFilterFeedbackAdmission, TaskRuntimeFilterFeedback},
        install_encoder::{
            FrontendRuntimeFilterFeedbackChannel, FrontendRuntimeFilterFeedbackDeclaration,
            FrontendRuntimeFilterFeedbackPublisherOwner,
            FrontendRuntimeFilterFeedbackPublisherSlot,
            FrontendRuntimeFilterFeedbackWaitEligibility,
        },
    };
    use crate::task_execution::blocking_io::tests::OriginalExecutorsFixture;
    use crate::task_execution::error::TaskExecutionError;
    use novarocks_execution::runtime_filter::{
        contribution::{MembershipValues, ValueDomainDelta},
        feedback_domain::RuntimeFilterFeedbackDomain,
    };
    use novarocks_execution_contract::task_execution::identity::TaskIdentity;
    use novarocks_types::{BackendProcessId, StageId, TaskId, UniqueId};
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;

    const CHANNEL: u32 = 9;
    const DIGEST: [u8; 32] = [29; 32];
    const DOMAIN_BYTES: usize = 1024;
    const RECIPIENTS: usize = 3;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum End {
        Present,
        Empty,
        CancelBeforePresence,
    }

    #[derive(Default)]
    struct Acks {
        begins: Mutex<Vec<AssignmentTarget>>,
        accepted: AtomicUsize,
        hold_last: AtomicBool,
        last_polled: tokio::sync::Notify,
    }
    impl TaskUpdateTransport for Acks {
        fn begin(
            &self,
            _: QueryExecutionId,
            target: &AssignmentTarget,
            request: &TaskUpdateRequest,
        ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
            assert_eq!(request.task_key(), target.task_key);
            let [assignment] = request.assignments() else {
                panic!("one exact scan per final update");
            };
            assert!(assignment.splits().is_empty());
            assert!(assignment.no_more_splits());
            assert_eq!(assignment.plan_node_id(), 7);
            let mut begins = self.begins.lock().unwrap();
            assert!(
                begins
                    .iter()
                    .all(|original| original.task_key != target.task_key)
            );
            begins.push(target.clone());
            Ok(TaskUpdateTicket((begins.len() - 1) as u64))
        }

        fn poll(
            &self,
            ticket: TaskUpdateTicket,
            _: &SplitAssignmentStop,
        ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
            if ticket.0 as usize == RECIPIENTS - 1 && self.hold_last.load(Ordering::SeqCst) {
                self.last_polled.notify_one();
                return None;
            }
            assert_eq!(
                self.accepted.fetch_add(1, Ordering::SeqCst),
                ticket.0 as usize
            );
            Some(Ok(TaskUpdateOutcome::Accepted(vec![AcceptedPlanNode {
                plan_node_id: 7,
                accepted_through_sequence: 0,
                no_more_splits: true,
                queued_splits: 0,
            }])))
        }
    }

    struct Publisher;
    impl OriginalSplitPublisher for Publisher {
        fn publish_original_profile(
            &self,
            _: SplitAssignmentProfileRead,
        ) -> Result<(), TaskExecutionError> {
            Ok(())
        }
        fn publish_original_failure(
            &self,
            failure: SplitAssignmentDriverError,
        ) -> Result<(), TaskExecutionError> {
            panic!("unexpected original split failure: {failure:?}");
        }
    }

    fn presence(execution: QueryExecutionId, present: bool) -> TaskRuntimeFilterFeedback {
        use novarocks_proto_models::filter::{RuntimeFilterEnvelope, RuntimeFilterEnvelopeKind};

        let encoded = RuntimeFilterFeedbackDomain::Exact(ValueDomainDelta::new(
            MembershipValues::boolean(present.then_some(true)),
            false,
        ))
        .encode(DOMAIN_BYTES)
        .unwrap();
        TaskRuntimeFilterFeedback::parse(&RuntimeFilterEnvelope {
            kind: RuntimeFilterEnvelopeKind::DegradedLogical as i32,
            query_id: Some(novarocks_proto_models::common::UniqueId {
                hi: execution.query_id().high(),
                lo: execution.query_id().low(),
            }),
            channel_id: CHANNEL,
            deployment_epoch: execution.attempt_id().get(),
            route_identity: None,
            schema_digest: DIGEST.to_vec(),
            payload: encoded,
            producer_open: None,
        })
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exact_empty_scope_never_prepares_or_opens_the_original_provider() {
        verify_opening(End::Empty).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scope_presence_opens_the_original_provider_once_and_needs_every_eof_ack() {
        verify_opening(End::Present).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scope_cancellation_before_presence_retires_the_unopened_original_owner() {
        verify_opening(End::CancelBeforePresence).await;
    }

    async fn verify_opening(end: End) {
        let (mut control, mut driver, capacity) = original_source::fixture_before_ready();
        let mut creator =
            crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new(
                novarocks_query_application::cpu::QueryBlockingExecutorConfig::new(
                    NonZeroUsize::new(1).unwrap(),
                    NonZeroUsize::new(1).unwrap(),
                ),
                &mut control,
            )
            .unwrap();
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = root.owner.scope();
        original_source::bind(&scope, &mut driver);
        let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut admitted = false;
        for _ in 0..256 {
            original_source::drive(&mut driver);
            if io.poll_progress(&root.owner, &mut cx).unwrap() {
                admitted = true;
                break;
            }
        }
        assert!(admitted, "install the original positive metadata I/O root");
        let window = io.root_capacity().unwrap().try_window_alias().unwrap();
        let cohort = original_source::cohort(&scope, 1, &mut driver);
        let data_runtime = FrontendDataRuntime::new(tokio::runtime::Handle::current());
        let supervisor = data_runtime.connector_blocking_io().clone();
        let mut physical = OriginalExecutorsFixture::install(&supervisor);
        supervisor
            .install_provider_creator_cpu(creator.runtime())
            .unwrap();

        let mut eof = read::SplitPruningLedger::default();
        eof.record_file(read::SplitPruningBasis::StaticPredicate, [53; 32])
            .unwrap();
        let (release_child, child) = tokio::sync::oneshot::channel();
        let probe = Arc::new(Probe {
            frozen_table: Arc::new(()),
            eof: Some(eof.clone()),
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
            released: Mutex::new(true),
            changed: Condvar::new(),
            child: Mutex::new(Some(child)),
            actual_context: Mutex::new(None),
            close_error: None,
        });
        // Even a failed negative assertion cannot strand an accidentally started provider child.
        release_child.send(()).unwrap();
        let source = prepared_recipe(&probe).with_enumeration_coverage();
        let execution = execution_id(1);
        let scan = ScanNodeKey::new(1, 7);
        let process = BackendProcessId::new_v7();
        let stage = StageId::new(1).unwrap();
        let producer = TaskIdentity::new(execution, stage, TaskId::new(1).unwrap(), process);
        let wrong_task = TaskIdentity::new(execution, stage, TaskId::new(2).unwrap(), process);
        let producer_key = UniqueId::new(8, 9);
        let feedback =
            Arc::new(RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap());
        let binding = feedback.bind_required_scope(CHANNEL, scan).unwrap();
        let exact_cover = binding.cover().clone();
        let cancellation = scope.cancellation().unwrap();
        let connector = connector_context().with_io_admission(io.clone());
        let lifecycle =
            AttemptInitializationLifecycle::governed(connector.deadline(), cancellation.clone());
        let mut initializing = InitializationProgress::new(
            supervisor.clone(),
            lifecycle,
            State {
                execution,
                recipe: Some(AttemptSourceRecipe {
                    identity: AttemptSourceIdentity {
                        execution_id: execution,
                        fragment_id: 1,
                        plan_node_id: 7,
                        generation: source.generation().clone(),
                    },
                    recipe: ProductionSourceRecipe {
                        admission: ConnectorBlockingIoResponsibility::request_from_cohort(
                            &scope,
                            &window,
                            cohort.clone(),
                        )
                        .unwrap(),
                        source,
                        deferred_scope: Some(binding),
                        session: read::ConnectorSession::try_new(
                            "q",
                            "u",
                            "UTC",
                            "en_US",
                            SystemTime::UNIX_EPOCH,
                        )
                        .unwrap(),
                        connector_context: connector,
                        metadata_preparation: Some(Arc::downgrade(&io)),
                        cancellation,
                        runtime: tokio::runtime::Handle::current(),
                        blocking_io: supervisor.clone(),
                    },
                }),
                sources: OpenRoundSplitSources::with_capacity(1, supervisor.clone()),
                feedback: feedback.clone(),
            },
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(&control, &mut driver, initializing.initialize()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(initializing.ready.is_some());
        let (ordinary, deferred) = initializing.state.sources.take_sources();
        assert!(ordinary.is_empty());
        let deferred = deferred.unwrap();
        assert_eq!(deferred.cover(), &exact_cover);
        assert!(deferred.original.capabilities.is_some());
        assert!(deferred.original.preparation.is_none());
        let child_id = deferred
            .original
            .responsibility
            .as_ref()
            .unwrap()
            .scope()
            .unwrap()
            .id();
        assert_eq!(probe.access_calls.load(Ordering::SeqCst), 1);
        assert_no_provider_work(&probe);

        feedback
            .configure(
                FrontendRuntimeFilterFeedbackDeclaration::new([
                    FrontendRuntimeFilterFeedbackChannel {
                        channel_id: CHANNEL,
                        contract_digest: DIGEST,
                        max_encoded_domain_bytes: DOMAIN_BYTES as u64,
                        publishers: vec![FrontendRuntimeFilterFeedbackPublisherSlot {
                            participant_id: 1,
                            backend_process_id: process,
                            owner: FrontendRuntimeFilterFeedbackPublisherOwner::DirectSource,
                        }],
                        scan_bindings: Vec::new(),
                        wait_eligibility: FrontendRuntimeFilterFeedbackWaitEligibility::Eligible,
                        content_demand: false,
                        required_scope_scans: BTreeSet::from([scan]),
                        required_scope_task_key: Some(producer_key),
                    },
                ])
                .unwrap(),
                |key| (key == producer_key).then_some(producer),
            )
            .unwrap();

        let receipts = Arc::new(
            SplitEnumerationReceipts::new(execution, [scan].into_iter())
                .with_required_scope(Some(exact_cover.clone()))
                .unwrap(),
        );
        let assignments = (0..RECIPIENTS)
            .map(|backend_idx| AssignmentTarget {
                backend_idx,
                task_key: UniqueId::new(17, backend_idx as i64 + 1),
            })
            .collect();
        let transport = Arc::new(Acks {
            hold_last: AtomicBool::new(true),
            ..Default::default()
        });
        let plan = RoundSplitAssignmentPlan::new(
            BTreeMap::from([(scan, assignments)]),
            ordinary,
            TaskUpdateRetryPolicy::default(),
            Duration::ZERO,
            supervisor.clone(),
        )
        .with_enumeration_receipts(Some(receipts.clone()))
        .with_deferred_source(Some(deferred), feedback.clone());
        let original = SplitAssignmentExecutor::prepare(
            execution,
            plan,
            transport.clone(),
            data_runtime.clone(),
        )
        .unwrap();
        let mut runner = Box::pin(original.clone().run_admitted(&Publisher));

        let report = presence(execution, end != End::Empty);
        assert!(
            feedback
                .admit_task_feedback_from(&report, wrong_task)
                .is_err()
        );
        for _ in 0..2 {
            std::future::poll_fn(|cx| {
                assert!(runner.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            assert_no_provider_work(&probe);
            assert_eq!(original.deferred_metadata_preparation(), Some(false));
            assert!(transport.begins.lock().unwrap().is_empty());
            assert!(receipts.complete(execution).is_none());
        }
        assert!(
            control
                .snapshot()
                .scopes
                .iter()
                .any(|entry| entry.id == child_id)
        );

        if end == End::CancelBeforePresence {
            root.owner
                .cancellation_requester()
                .request(CancellationReason::ClientDisconnected)
                .unwrap();
            original.request_stop();
        }
        assert_eq!(
            feedback.admit_task_feedback_from(&report, producer),
            Ok(RuntimeFilterFeedbackAdmission::Applied),
        );
        if end != End::CancelBeforePresence {
            let last = transport.last_polled.notified();
            tokio::pin!(last);
            tokio::time::timeout(
                Duration::from_secs(5),
                with_original_driver(
                    &control,
                    &mut driver,
                    std::future::poll_fn(|cx| {
                        io.poll_progress(&root.owner, cx).unwrap();
                        assert!(runner.as_mut().poll(cx).is_pending());
                        last.as_mut().poll(cx)
                    }),
                ),
            )
            .await
            .unwrap();
            assert_eq!(transport.accepted.load(Ordering::SeqCst), RECIPIENTS - 1);
            assert!(
                receipts.complete(execution).is_none(),
                "provider EOF or scope proof needs every ACK"
            );
            if end == End::Empty {
                assert_eq!(original.deferred_metadata_preparation(), Some(false));
                assert_no_provider_work(&probe);
            }
            transport.hold_last.store(false, Ordering::SeqCst);
            original.wake_handle().wake();
        }

        tokio::time::timeout(
            Duration::from_secs(5),
            with_original_driver(
                &control,
                &mut driver,
                std::future::poll_fn(|cx| {
                    if end != End::CancelBeforePresence {
                        io.poll_progress(&root.owner, cx).unwrap();
                    }
                    runner.as_mut().poll(cx)
                }),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(original.unresolved().is_none());
        original_source::drive(&mut driver);
        assert!(
            !control
                .snapshot()
                .scopes
                .iter()
                .any(|entry| entry.id == child_id)
        );
        assert_eq!(probe.access_calls.load(Ordering::SeqCst), 1);

        match end {
            End::Present => {
                let coverage = receipts.complete(execution).unwrap();
                assert_eq!(coverage.len(), 1);
                assert_eq!(coverage[0].provider_pruning(), Some(&eof));
                assert!(coverage[0].authorized_empty_scope().is_none());
                assert_eq!(probe.open_calls.load(Ordering::SeqCst), 1);
                assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 1);
                assert_eq!(probe.child_drops.load(Ordering::SeqCst), 1);
                assert_eq!(probe.next_calls.load(Ordering::SeqCst), 1);
                assert_eq!(probe.close_calls.load(Ordering::SeqCst), 1);
                assert_eq!(probe.source_drops.load(Ordering::SeqCst), 1);
            }
            End::Empty => {
                let coverage = receipts.complete(execution).unwrap();
                assert_eq!(coverage.len(), 1);
                assert_eq!(
                    coverage[0].authorized_empty_scope().unwrap().cover(),
                    &exact_cover
                );
                assert!(coverage[0].provider_pruning().is_none());
                assert_no_provider_work(&probe);
            }
            End::CancelBeforePresence => {
                assert!(receipts.complete(execution).is_none());
                assert!(transport.begins.lock().unwrap().is_empty());
                assert_no_provider_work(&probe);
            }
        }
        assert_eq!(
            transport.accepted.load(Ordering::SeqCst),
            if end == End::CancelBeforePresence {
                0
            } else {
                RECIPIENTS
            },
        );
        feedback.close();
        drop((
            runner,
            original,
            initializing,
            io,
            window,
            cohort,
            capacity,
            scope,
            supervisor,
        ));
        creator
            .shutdown_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
        physical.shutdown().await;
        original_source::finish(control, root, driver);
    }

    fn assert_no_provider_work(probe: &Probe) {
        assert_eq!(probe.cpu_calls.load(Ordering::SeqCst), 0);
        assert_eq!(probe.open_calls.load(Ordering::SeqCst), 0);
        assert_eq!(probe.next_calls.load(Ordering::SeqCst), 0);
        assert_eq!(probe.close_calls.load(Ordering::SeqCst), 0);
        assert_eq!(probe.source_drops.load(Ordering::SeqCst), 0);
        assert!(probe.child.lock().unwrap().is_some());
    }
}
