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

//! Cross-layer Current-source regression tests using retained leases.

use super::{CurrentProjectionCapture, OriginalManagedTargetCurrentSource};
use bytes::Bytes;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogHandle, CatalogProperties, CatalogVersion, ConnectorControlRuntimeId, ConnectorError,
    ConnectorErrorKind, ConnectorInstanceDescriptor, ConnectorInstanceId,
    ConnectorProviderBindingKey, ConnectorProviderId, ConnectorTableHandle, ConnectorTableIdentity,
    ConnectorTableObjectId, ConnectorTableObjectSelector, ProviderBindingEpoch,
};
use novarocks_mv::management::ManagedMvTarget;
use novarocks_mv::persistence::keyed_documents::{
    MvKeyedObservedCurrentDocuments, keyed_view_fixture,
};
use novarocks_mv::persistence::test_support::{KeyedProjectionFixture, observed_current_keyed};
use novarocks_mv::product::MvTarget;
use novarocks_mv::readiness::{
    MvCurrentProjectionRequest, MvKeyedCurrentProjectionSource, MvProjectionError,
    MvProjectionErrorKind,
};
use std::sync::{Arc, Mutex};

type CurrentResult = Result<MvKeyedObservedCurrentDocuments, MvProjectionError>;

fn unused() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "unused admitted Current test capability",
    )
}

use novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation;
use novarocks_connector_types::{
    ConnectorObjectKind, ConnectorViewIdentity, ConnectorViewMetadataValue,
    PureProviderCompileError,
};
impl ConnectorViewMetadata for TargetCaps {
    fn current_view(
        &self,
        request: ConnectorViewRequest,
    ) -> futures::future::BoxFuture<
        '_,
        Result<Option<novarocks_connector_types::ConnectorCurrentView>, ConnectorError>,
    > {
        Box::pin(
            async move { Ok((request.view == self.public.identity).then(|| self.public.clone())) },
        )
    }
    fn classify_view(
        &self,
        _: ConnectorViewRequest,
    ) -> Result<Option<ConnectorObjectKind>, ConnectorError> {
        panic!("no view classification")
    }

    fn list_classified_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<(ConnectorViewIdentity, ConnectorObjectKind)>, ConnectorError> {
        panic!("no classified view listing")
    }

    fn descriptor(&self) -> &ConnectorInstanceDescriptor {
        &self.descriptor
    }
    fn incarnation(&self) -> ProviderBindingEpoch {
        self.epoch
    }
    fn view_exists(&self, _: ConnectorViewRequest) -> Result<bool, ConnectorError> {
        panic!("no view existence probe")
    }
    fn list_views(
        &self,
        _: ConnectorListViewsRequest,
    ) -> Result<Vec<ConnectorViewIdentity>, ConnectorError> {
        panic!("no view listing")
    }
    fn load_view(
        &self,
        _: ConnectorViewRequest,
        _: &mut ConnectorReadSchemaCreation<'_>,
    ) -> Result<ConnectorViewMetadataValue, PureProviderCompileError<ConnectorError>> {
        panic!("no view load")
    }
}

struct TargetCaps {
    public: novarocks_connector_types::ConnectorCurrentView,
    descriptor: ConnectorInstanceDescriptor,
    epoch: ProviderBindingEpoch,
    current: Mutex<KeyedDocumentView>,
    captured_object: Mutex<ConnectorTableObjectId>,
    events: Mutex<Vec<&'static str>>,
    async_capture_gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    project_refusal: Mutex<Option<ConnectorError>>,
    capture_refusal: Mutex<Option<ConnectorError>>,
    cpu_tail: Mutex<Option<Arc<CaptureCpuTail>>>,
}

struct CaptureCpuTail {
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    released: Mutex<bool>,
    changed: std::sync::Condvar,
    calls: std::sync::atomic::AtomicUsize,
    source_drops: std::sync::atomic::AtomicUsize,
}
impl CaptureCpuTail {
    fn block(&self) {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        let mut open = self.released.lock().unwrap();
        while !*open {
            open = self.changed.wait(open).unwrap();
        }
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}
pub(crate) struct CaptureTailRescue(Arc<CaptureCpuTail>);
impl Drop for CaptureTailRescue {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct PureCurrentCpuSource {
    descriptor: ConnectorInstanceDescriptor,
    epoch: ProviderBindingEpoch,
    binding: Mutex<Option<ConnectorTableObjectBinding>>,
    result: Mutex<Option<ConnectorTableObjectBinding>>,
    tail: Option<Arc<CaptureCpuTail>>,
}
impl ProviderMetadataCpuSource for PureCurrentCpuSource {
    fn descriptor(&self) -> &ConnectorInstanceDescriptor {
        &self.descriptor
    }
    fn incarnation(&self) -> ProviderBindingEpoch {
        self.epoch
    }
    fn run_metadata(&self) {
        let binding = self
            .binding
            .lock()
            .unwrap()
            .take()
            .expect("one original pure metadata input");
        *self.result.lock().unwrap() = Some(binding);
        if let Some(tail) = &self.tail {
            tail.block();
        }
    }
}
impl Drop for PureCurrentCpuSource {
    fn drop(&mut self) {
        if let Some(tail) = &self.tail {
            tail.source_drops
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

impl ConnectorMetadata for TargetCaps {
    fn provider_metadata_cpu_author(
        &self,
    ) -> Option<(ConnectorProviderBindingKey, std::any::TypeId)> {
        Some((
            ConnectorProviderBindingKey {
                instance_id: self.descriptor.instance_id.clone(),
                incarnation: self.epoch,
            },
            std::any::TypeId::of::<PureCurrentCpuSource>(),
        ))
    }
    fn capture_table_object_with_snapshot_cpu_in<'a>(
        &'a self,
        request: ConnectorTableObjectCaptureRequest,
        cpu: &'a Arc<dyn ProviderMetadataCpuPort>,
        owner: &'a mut Option<ConnectorProcessLocalPayload>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(ConnectorTableObjectBinding, Option<i64>), ConnectorError>,
                > + Send
                + 'a,
        >,
    > {
        assert!(
            owner.is_none(),
            "fixture uses the actual original receiving"
        );
        let source = Arc::new(PureCurrentCpuSource {
            descriptor: self.descriptor.clone(),
            epoch: self.epoch,
            binding: Mutex::new(None),
            result: Mutex::new(None),
            tail: self.cpu_tail.lock().unwrap().clone(),
        });
        *owner = Some(ConnectorProcessLocalPayload::new(
            ConnectorProviderBindingKey {
                instance_id: self.descriptor.instance_id.clone(),
                incarnation: self.epoch,
            },
            source.clone(),
        ));
        Box::pin(async move {
            self.events.lock().unwrap().push("async-capture");
            let gate = self.async_capture_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.await.expect("original fixture capture gate");
            }
            if let Some(error) = self.capture_refusal.lock().unwrap().take() {
                return Err(error);
            }
            // This explicit fixture is a pure fact producer. It is not an
            // Iceberg schema/loader placement or network qualification.
            *source.binding.lock().unwrap() = Some(self.capture_table_object_binding(request)?);
            let mut input = Some(ProviderMetadataCpuInput(source.clone()));
            cpu.submit_metadata_in(&mut input)?;
            let finished = std::future::poll_fn(|cx| cpu.poll_finished(cx)).await;
            let closed = std::future::poll_fn(|cx| cpu.poll_closed(cx)).await;
            finished?;
            closed?;
            let binding = source
                .result
                .lock()
                .unwrap()
                .take()
                .expect("actual pure metadata CPU result");
            Ok((binding, Some(17)))
        })
    }

    fn capture_table_object_binding_async(
        &self,
        request: ConnectorTableObjectCaptureRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<ConnectorTableObjectBinding, ConnectorError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            self.events.lock().unwrap().push("async-capture");
            let gate = self.async_capture_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.await.expect("original fixture capture gate");
            }
            // This capability is explicitly a pure in-memory fact producer.
            // Reuse its original exact schema author; no SDK I/O or fallback.
            self.capture_table_object_binding(request)
        })
    }

    fn instance_id(&self) -> &ConnectorInstanceId {
        &self.descriptor.instance_id
    }

    fn namespace_exists(&self, _: ConnectorNamespaceRequest) -> Result<bool, ConnectorError> {
        Err(unused())
    }

    fn table_exists(&self, _: ConnectorTableRequest) -> Result<bool, ConnectorError> {
        Err(unused())
    }

    fn list_tables(
        &self,
        _: ConnectorListTablesRequest,
    ) -> Result<Vec<ConnectorTableIdentity>, ConnectorError> {
        Err(unused())
    }

    fn load_table(
        &self,
        _: ConnectorTableRequest,
        _: &mut read_stack::ConnectorReadSchemaCreation<'_>,
    ) -> Result<
        ConnectorTableMetadata,
        novarocks_connector_types::PureProviderCompileError<ConnectorError>,
    > {
        Err(unused().into())
    }

    fn capture_table_object_binding(
        &self,
        request: ConnectorTableObjectCaptureRequest,
    ) -> Result<ConnectorTableObjectBinding, ConnectorError> {
        self.events.lock().unwrap().push("capture");
        assert_eq!(request.table, self.current.lock().unwrap().table);
        assert!(matches!(
            request.resolution,
            ConnectorTableResolution::StrictBaseTable
        ));
        assert!(matches!(
            request.selector,
            ConnectorTableObjectSelector::Current
        ));
        let header = ConnectorTableMetadataHeader {
            identity: request.table,
            planning_facts: Default::default(),
            definition_facts: Default::default(),
            version: None,
            statistics_data_version: None,
            table: ConnectorTableHandle::try_new(
                self.descriptor.instance_id.clone(),
                Bytes::from_static(b"captured-current-target"),
            )?,
        };
        // This source consumes identity only; the fixture explicitly declares
        // a zero-column provider table through the real schema creation path.
        let metadata =
            crate::connector::schema_creation::with_schema_creation(&request.context, |creation| {
                crate::connector::schema_creation::declared_test_metadata_with_creation(
                    header,
                    Arc::new(arrow::datatypes::Schema::empty()),
                    vec![],
                    creation,
                )
            })
            .map_err(crate::connector::schema_creation::connector_schema_error)?;
        Ok(ConnectorTableObjectBinding {
            metadata,
            object_id: self.captured_object.lock().unwrap().clone(),
        })
    }
}

impl ConnectorDocumentStorageObservation for TargetCaps {
    fn descriptor(&self) -> &ConnectorInstanceDescriptor {
        &self.descriptor
    }

    fn incarnation(&self) -> ProviderBindingEpoch {
        self.epoch
    }

    fn observe_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        panic!("named Current must reuse its original table observation")
    }

    fn project_keyed_documents_from_observed(
        &self,
        request: &KeyedDocumentDefinitionRequest,
        table: &ConnectorTableMetadata,
    ) -> Result<KeyedDocumentView, KeyedDocumentReadError> {
        self.events.lock().unwrap().push("project-current");
        if let Some(refusal) = self.project_refusal.lock().unwrap().clone() {
            return Err(refusal.into());
        }
        let view = self.current.lock().unwrap();
        assert_eq!(request.owner, view.owner);
        assert_eq!(request.target, view.table);
        assert_eq!(table.identity, view.table);
        Ok(view.clone())
    }

    fn project_keyed_snapshot(
        &self,
        table: &ConnectorTableMetadata,
        snapshot_id: i64,
        include_private_records: bool,
        _: &ConnectorRequestContext,
    ) -> Result<Option<KeyedSnapshotObservation>, KeyedDocumentReadError> {
        self.events.lock().unwrap().push("project-snapshot");
        let view = self.current.lock().unwrap();
        assert_eq!(table.identity, view.table);
        assert!(include_private_records);
        Ok(crate::mv::domain::test_admission::fixture_head_snapshot(
            &view,
            snapshot_id,
        ))
    }

    fn observe_full_keyed_documents(
        &self,
        _: KeyedDocumentObservationRequest,
    ) -> Result<FullKeyedDocumentView, KeyedDocumentReadError> {
        Err(unused().into())
    }

    fn decode_keyed_slot_change_evidence(
        &self,
        _: KeyedDocumentObservationRequest,
        _: ExternalMutationEvidence,
    ) -> Result<UnknownCommitEvidence, ConnectorError> {
        Err(unused())
    }

    fn resolve_keyed_commit(
        &self,
        _: KeyedDocumentObservationRequest,
        _: UnknownCommitEvidence,
    ) -> Result<CommitConclusion, ConnectorError> {
        Err(unused())
    }

    fn discover_documents(
        &self,
        _: ConnectorDocumentDiscoveryRequest,
    ) -> Result<ConnectorDocumentDiscoveryPage, ConnectorError> {
        Err(unused())
    }
}

struct Resolver {
    binding: Arc<ConnectorControlBinding>,
}

impl Resolver {
    fn planning_pin(&self) -> ConnectorControlPlanningPin {
        ConnectorControlPlanningPin::new(Arc::clone(&self.binding), || {})
    }
}

impl ConnectorControlResolver for Resolver {
    fn observe_current_binding(
        &self,
        instance: &ConnectorInstanceId,
    ) -> Result<ConnectorProviderBindingKey, ConnectorError> {
        assert_eq!(instance, &self.binding.descriptor().instance_id);
        Ok(ConnectorProviderBindingKey {
            instance_id: self.binding.descriptor().instance_id.clone(),
            incarnation: self.binding.incarnation(),
        })
    }

    fn observe_current_control_runtime(
        &self,
        instance: &ConnectorInstanceId,
    ) -> Result<ConnectorControlRuntimeId, ConnectorError> {
        assert_eq!(instance, &self.binding.descriptor().instance_id);
        Ok(self.binding.control_runtime_id())
    }

    fn acquire_current(
        &self,
        instance: &ConnectorInstanceId,
    ) -> Result<ConnectorControlPlanningPin, ConnectorError> {
        assert_eq!(instance, &self.binding.descriptor().instance_id);
        Ok(self.planning_pin())
    }
}

struct Fixture {
    resolver: Resolver,
    caps: Arc<TargetCaps>,
    catalog: CatalogHandle,
    target: MvTarget,
    managed: ManagedMvTarget,
    public: novarocks_connector_types::ConnectorCurrentView,
}

impl Fixture {
    fn new() -> Self {
        let (catalog, _, _) = keyed_view_fixture(Some(17), true);
        let target = MvTarget::from_parts(Some("ice"), "sales", "mv");
        let facts = KeyedProjectionFixture::new(target.clone(), Some(17))
            .build()
            .unwrap();
        let observed = observed_current_keyed(&facts, catalog.clone());
        let public = novarocks_mv::persistence::test_support::fixture_public_view(
            &observed.view.table,
            facts.definition(),
            facts.binding(),
            facts.interpretation(),
        );
        let descriptor = ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: observed.view.table.instance_id.clone(),
        };
        let epoch = observed.view.owner.incarnation;
        let caps = Arc::new(TargetCaps {
            public: public.clone(),
            descriptor: descriptor.clone(),
            epoch,
            captured_object: Mutex::new(observed.view.object_id.clone()),
            current: Mutex::new(observed.view),
            events: Mutex::new(vec![]),
            async_capture_gate: Mutex::new(None),
            project_refusal: Mutex::new(None),
            capture_refusal: Mutex::new(None),
            cpu_tail: Mutex::new(None),
        });
        let template = novarocks_catalog::test_support::test_control_binding_for(
            descriptor.instance_id.clone(),
            3,
        );
        let documents = ConnectorDocumentStorageBinding::try_new(
            descriptor.clone(),
            epoch,
            Some(caps.clone()),
            None,
        )
        .unwrap();
        let binding = ConnectorControlBinding::try_new(
            descriptor,
            epoch,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            caps.clone(),
            Arc::clone(template.planning()),
            Arc::clone(template.execution_distribution()),
            None,
        )
        .unwrap()
        .with_catalog_properties(
            CatalogProperties::new(
                catalog.clone(),
                ConnectorProviderId::parse("iceberg").unwrap(),
                1,
                vec![],
                vec![],
            )
            .unwrap(),
        )
        .and_then(|binding| binding.try_with_view_metadata(Some(caps.clone())))
        .and_then(|binding| binding.try_with_document_storage(Some(documents)))
        .unwrap();
        let resolver = Resolver {
            binding: Arc::new(binding),
        };
        let observed = observed_current_keyed(&facts, catalog.clone());
        let managed = observed.management_target;
        caps.events.lock().unwrap().clear();
        Self {
            resolver,
            caps,
            catalog,
            target,
            managed,
            public,
        }
    }

    fn request(&self) -> MvCurrentProjectionRequest {
        MvCurrentProjectionRequest::try_new(self.catalog.clone(), self.target.clone(), context())
            .unwrap()
    }

    async fn observe_request(&self, request: MvCurrentProjectionRequest) -> CurrentResult {
        let mut cpu = CurrentCpuFixture::new();
        let registration = CurrentProjectionCapture::new();
        let source = OriginalManagedTargetCurrentSource {
            expected: self.managed.object_id(),
            connector_control: &self.resolver,
            public: Some(&self.public),
            metadata_cpu: &cpu.factory,
            registration: &registration,
        };
        let result = current_with_driver(
            &cpu.control,
            &mut cpu.driver,
            source.observe_current_keyed(request),
        )
        .await;
        drop(registration);
        cpu.close().await;
        result
    }
}

fn context() -> ConnectorRequestContext {
    crate::connector::test_request_context()
}

#[tokio::test]
async fn named_current_refuses_a_replaced_object_before_projecting_documents() {
    let fixture = Fixture::new();
    *fixture.caps.captured_object.lock().unwrap() =
        ConnectorTableObjectId::try_new(Bytes::from_static(b"replaced-object")).unwrap();
    let error = fixture
        .observe_request(fixture.request())
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), MvProjectionErrorKind::SourceConflict);
    assert!(error.to_string().contains("storage was replaced"));
    assert_eq!(
        *fixture.caps.events.lock().unwrap(),
        vec!["async-capture", "capture"]
    );
}

#[tokio::test]
async fn named_current_refuses_documents_for_a_different_captured_object() {
    let fixture = Fixture::new();
    fixture.caps.current.lock().unwrap().object_id =
        ConnectorTableObjectId::try_new(Bytes::from_static(b"foreign-documents")).unwrap();
    let error = fixture
        .observe_request(fixture.request())
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), MvProjectionErrorKind::SourceConflict);
    assert!(
        error
            .to_string()
            .contains("differs from its captured object")
    );
    assert_eq!(
        *fixture.caps.events.lock().unwrap(),
        vec!["async-capture", "capture", "project-current"]
    );
}

#[tokio::test]
async fn admitted_current_rejects_a_foreign_catalog_before_metadata_or_document_io() {
    let fixture = Fixture::new();
    let request = MvCurrentProjectionRequest::try_new(
        CatalogHandle::new(
            fixture.catalog.catalog_name().clone(),
            CatalogVersion::from_bytes([9; 32]),
        ),
        fixture.target.clone(),
        context(),
    )
    .unwrap();
    let error = fixture.observe_request(request).await.err().unwrap();
    assert_eq!(error.kind(), MvProjectionErrorKind::SourceConflict);
    assert!(error.to_string().contains("catalog generation changed"));
    assert!(fixture.caps.events.lock().unwrap().is_empty());
}

struct CurrentCpuFixture {
    owner: crate::query_execution::internal_result_cpu::InternalResultCpuOwner,
    control: novarocks_workload_control::WorkloadControl,
    driver: novarocks_workload_control::joint_admission::JointProgressDriver,
    root: novarocks_workload_control::RootWork,
    factory: super::CurrentProjectionMetadataCpu,
}
impl CurrentCpuFixture {
    fn new() -> Self {
        use crate::query_execution::internal_consumer::domain_cpu::root_action_tests::{
            bind, root_control,
        };
        let mut owner =
            crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new_for_test()
                .unwrap();
        let (control, _, mut driver) = root_control(&mut owner);
        let root = control
            .try_begin_root(novarocks_workload_control::WorkRequest::new(
                novarocks_workload_control::WorkClass::Query,
            ))
            .unwrap();
        bind(&root.owner.scope(), &mut driver);
        let window =
            novarocks_workload_control::ResultWindowAlias::from_root_owner(&root.owner).unwrap();
        let cancel = novarocks_query::cancellation::QueryCancellationSource::new();
        let factory = super::CurrentProjectionMetadataCpu::business(
            owner.runtime(),
            root.owner.scope(),
            window,
            cancel.view(),
            tokio::runtime::Handle::current(),
            Arc::new(crate::wake::TestIntakeWake::default()),
        );
        Self {
            owner,
            control,
            driver,
            root,
            factory,
        }
    }
    async fn close(self) {
        let Self {
            mut owner,
            control,
            driver,
            root,
            factory,
        } = self;
        drop(factory);
        root.owner.complete();
        root.business.release();
        drop(driver);
        drop(control);
        owner
            .shutdown_until(std::time::Instant::now() + std::time::Duration::from_secs(5))
            .await
            .unwrap();
    }
}
async fn current_with_driver<F: std::future::Future>(
    control: &novarocks_workload_control::WorkloadControl,
    driver: &mut novarocks_workload_control::joint_admission::JointProgressDriver,
    future: F,
) -> F::Output {
    // Same event-driven original driver pattern as domain_cpu::root_action_tests.
    tokio::pin!(future);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match driver.step() {
                novarocks_workload_control::joint_admission::JointProgress::More => {
                    tokio::task::yield_now().await
                }
                novarocks_workload_control::joint_admission::JointProgress::Idle(revision) => {
                    tokio::select! {
                        biased;
                        result=&mut future=>return result,
                        _=control.wait_progress(revision)=>{},
                    }
                }
            }
        }
    })
    .await
    .expect("original Current CPU/component watchdog")
}

#[tokio::test]
async fn original_current_source_borrows_the_same_pending_capture_and_exact_admission() {
    use std::future::Future;
    let fixture = Fixture::new();
    let mut cpu = CurrentCpuFixture::new();
    let registration = CurrentProjectionCapture::new();
    let (release, gate) = tokio::sync::oneshot::channel();
    *fixture.caps.async_capture_gate.lock().unwrap() = Some(gate);
    let source = OriginalManagedTargetCurrentSource {
        public: Some(&fixture.public),
        expected: fixture.managed.object_id(),
        connector_control: &fixture.resolver,
        metadata_cpu: &cpu.factory,
        registration: &registration,
    };
    let mut original = Box::pin(source.observe_current_keyed(fixture.request()));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    {
        let mut borrowed = std::pin::pin!(std::future::poll_fn(|cx| original.as_mut().poll(cx)));
        assert!(borrowed.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(*fixture.caps.events.lock().unwrap(), vec!["async-capture"]);
    // No registration was dispatched, but its original capture child is
    // still live. The combined receiving must now remain Pending as well.
    assert!(registration.poll_capture_closed(&mut cx).is_pending());
    assert!(original.as_mut().poll(&mut cx).is_pending());
    assert_eq!(*fixture.caps.events.lock().unwrap(), vec!["async-capture"]);
    release.send(()).unwrap();
    let observed = current_with_driver(&cpu.control, &mut cpu.driver, original.as_mut())
        .await
        .unwrap();
    assert_eq!(observed.management_target, fixture.managed);
    assert_eq!(observed.view.current_snapshot, Some(17));
    assert_eq!(
        *fixture.caps.events.lock().unwrap(),
        vec![
            "async-capture",
            "capture",
            "project-current",
            "project-snapshot"
        ]
    );

    // A new F cannot reinterpret this original receiving as a fresh attempt.
    let refused = source
        .observe_current_keyed(fixture.request())
        .await
        .err()
        .unwrap();
    assert!(refused.to_string().contains("already claimed"));
    assert_eq!(fixture.caps.events.lock().unwrap().len(), 4);
    drop(original);
    drop(source);
    drop(registration);
    cpu.close().await;
}

#[tokio::test]
async fn original_current_source_keeps_the_actual_keyed_provider_cause() {
    use novarocks_failure_types::{FailureProjection, SharedFailureCause};
    let fixture = Fixture::new();
    let mut cpu = CurrentCpuFixture::new();
    let refusal = ConnectorError::from_domain_static(
        ConnectorErrorKind::Interrupted,
        novarocks_scalar_types::CompileControlError::ResourceExhausted,
        "original Current document refusal",
    );
    let original = std::error::Error::source(&refusal)
        .unwrap()
        .downcast_ref::<SharedFailureCause>()
        .unwrap()
        .clone();
    let fact = refusal.failure_fact();
    *fixture.caps.project_refusal.lock().unwrap() = Some(refusal);
    let registration = CurrentProjectionCapture::new();
    let source = OriginalManagedTargetCurrentSource {
        public: Some(&fixture.public),
        expected: fixture.managed.object_id(),
        connector_control: &fixture.resolver,
        metadata_cpu: &cpu.factory,
        registration: &registration,
    };
    let error = current_with_driver(
        &cpu.control,
        &mut cpu.driver,
        source.observe_current_keyed(fixture.request()),
    )
    .await
    .err()
    .unwrap();
    assert_eq!(error.original_failure(), Some(&original));
    assert_eq!(error.original_failure().unwrap().failure_fact(), fact);
    assert!(registration.local_health_failure().is_none());

    drop(source);
    drop(registration);
    cpu.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn original_current_capture_uses_each_selected_epoch_and_retains_the_actual_cpu_tail() {
    use std::sync::atomic::Ordering;
    let fixture = Fixture::new();
    let mut cpu = CurrentCpuFixture::new();
    let registration = super::CurrentProjectionCapture::new();
    let request = || ConnectorTableObjectCaptureRequest {
        table: fixture.caps.current.lock().unwrap().table.clone(),
        resolution: ConnectorTableResolution::StrictBaseTable,
        selector: ConnectorTableObjectSelector::Current,
        context: fixture.request().context().clone(),
    };
    let first = fixture.resolver.planning_pin();
    current_with_driver(
        &cpu.control,
        &mut cpu.driver,
        registration
            .capture
            .capture(&first, &cpu.factory, request()),
    )
    .await
    .unwrap();
    // Same catalog instance, actually selected replacement generation. Reusing
    // the first generation's port would refuse this real private input.
    let epoch = ProviderBindingEpoch::from_bytes([93; 16]);
    assert_ne!(epoch, first.binding().incarnation());
    let caps = Arc::new(TargetCaps {
        public: fixture.public.clone(),
        descriptor: fixture.caps.descriptor.clone(),
        epoch,
        current: Mutex::new(fixture.caps.current.lock().unwrap().clone()),
        captured_object: Mutex::new(fixture.caps.captured_object.lock().unwrap().clone()),
        events: Mutex::new(vec![]),
        async_capture_gate: Mutex::new(None),
        project_refusal: Mutex::new(None),
        capture_refusal: Mutex::new(None),
        cpu_tail: Mutex::new(None),
    });
    let template = novarocks_catalog::test_support::test_control_binding_for(
        caps.descriptor.instance_id.clone(),
        3,
    );
    let binding = ConnectorControlBinding::try_new(
        caps.descriptor.clone(),
        epoch,
        novarocks_connector_types::testkit::connector_control_runtime_id(),
        caps.clone(),
        Arc::clone(template.planning()),
        Arc::clone(template.execution_distribution()),
        None,
    )
    .unwrap();
    let selected = Resolver {
        binding: Arc::new(binding),
    }
    .planning_pin();
    current_with_driver(
        &cpu.control,
        &mut cpu.driver,
        registration
            .capture
            .capture(&selected, &cpu.factory, request()),
    )
    .await
    .unwrap();
    assert_eq!(
        *caps.events.lock().unwrap(),
        vec!["async-capture", "capture"]
    );
    let (signal, entered) = tokio::sync::oneshot::channel();
    let tail = Arc::new(CaptureCpuTail {
        entered: Mutex::new(Some(signal)),
        released: Mutex::new(false),
        changed: std::sync::Condvar::new(),
        calls: std::sync::atomic::AtomicUsize::new(0),
        source_drops: std::sync::atomic::AtomicUsize::new(0),
    });
    let rescue = CaptureTailRescue(tail.clone());
    *fixture.caps.cpu_tail.lock().unwrap() = Some(tail.clone());
    let mut borrower = Box::pin(
        registration
            .capture
            .capture(&first, &cpu.factory, request()),
    );
    current_with_driver(&cpu.control,&mut cpu.driver,async {
        tokio::select! {
            result=&mut borrower=>panic!("metadata handed off before actual CPU tail: {}",result.is_ok()),
            _=entered=>{},
        }
    }).await;
    assert_eq!(tail.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tail.source_drops.load(Ordering::SeqCst), 0);
    assert!(
        registration
            .poll_capture_closed(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    // Cancelling this borrowed helper does not cancel/drop the original F,
    // Source, accepted QB job or its actual worker/forwarder receipt.
    drop(borrower);
    tail.release();
    current_with_driver(
        &cpu.control,
        &mut cpu.driver,
        std::future::poll_fn(|cx| registration.poll_capture_closed(cx)),
    )
    .await;
    assert_eq!(tail.calls.load(Ordering::SeqCst), 1);
    assert_eq!(tail.source_drops.load(Ordering::SeqCst), 1);
    assert!(registration.local_health_failure().is_none());
    drop(registration);
    drop(rescue);
    cpu.close().await;
}

// Test-only adapter for the original capture author. It deliberately does not
// create a Root, CPU owner, StateStore owner or management admission.
pub(crate) struct CurrentCaptureFixture {
    caps: Arc<TargetCaps>,
    pin: ConnectorControlPlanningPin,
}
impl CurrentCaptureFixture {
    pub(crate) fn new() -> Self {
        let (catalog, _, _) = keyed_view_fixture(Some(17), true);
        let target = MvTarget::from_parts(Some("ice"), "sales", "mv");
        let facts = KeyedProjectionFixture::new(target, Some(17))
            .build()
            .unwrap();
        let observed = observed_current_keyed(&facts, catalog);
        let descriptor = ConnectorInstanceDescriptor {
            provider_id: ConnectorProviderId::parse("iceberg").unwrap(),
            instance_id: observed.view.table.instance_id.clone(),
        };
        let epoch = observed.view.owner.incarnation;
        let caps = Arc::new(TargetCaps {
            public: novarocks_mv::persistence::test_support::fixture_public_view(
                &observed.view.table,
                facts.definition(),
                facts.binding(),
                facts.interpretation(),
            ),
            descriptor: descriptor.clone(),
            epoch,
            captured_object: Mutex::new(observed.view.object_id.clone()),
            current: Mutex::new(observed.view),
            events: Mutex::new(vec![]),
            async_capture_gate: Mutex::new(None),
            project_refusal: Mutex::new(None),
            capture_refusal: Mutex::new(None),
            cpu_tail: Mutex::new(None),
        });
        let template = novarocks_catalog::test_support::test_control_binding_for(
            descriptor.instance_id.clone(),
            3,
        );
        let binding = ConnectorControlBinding::try_new(
            descriptor,
            epoch,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            caps.clone(),
            Arc::clone(template.planning()),
            Arc::clone(template.execution_distribution()),
            None,
        )
        .unwrap();
        Self {
            caps,
            pin: Resolver {
                binding: Arc::new(binding),
            }
            .planning_pin(),
        }
    }
    pub(crate) fn pin(&self) -> ConnectorControlPlanningPin {
        self.pin.clone()
    }
    pub(crate) fn table(&self) -> ConnectorTableIdentity {
        self.caps.current.lock().unwrap().table.clone()
    }
    pub(crate) fn hold_capture(&self, error: ConnectorError) -> tokio::sync::oneshot::Sender<()> {
        let (release, held) = tokio::sync::oneshot::channel();
        *self.caps.async_capture_gate.lock().unwrap() = Some(held);
        *self.caps.capture_refusal.lock().unwrap() = Some(error);
        release
    }
    pub(crate) fn hold_cpu_tail(&self) -> (CaptureTailRescue, tokio::sync::oneshot::Receiver<()>) {
        let (signal, entered) = tokio::sync::oneshot::channel();
        let tail = Arc::new(CaptureCpuTail {
            entered: Mutex::new(Some(signal)),
            released: Mutex::new(false),
            changed: std::sync::Condvar::new(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            source_drops: std::sync::atomic::AtomicUsize::new(0),
        });
        *self.caps.cpu_tail.lock().unwrap() = Some(tail.clone());
        (CaptureTailRescue(tail), entered)
    }
    pub(crate) fn events(&self) -> Vec<&'static str> {
        self.caps.events.lock().unwrap().clone()
    }
}
impl CaptureTailRescue {
    pub(crate) fn release(&self) {
        self.0.release();
    }
    pub(crate) fn calls(&self) -> usize {
        self.0.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub(crate) fn source_drops(&self) -> usize {
        self.0
            .source_drops
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}
