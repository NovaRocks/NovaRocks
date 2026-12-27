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

//! Observe only complete development generations.

use super::*;
use crate::test_support::memory_mutation;
use novarocks_connector_api::connector::{
    CatalogActivityReader, CatalogActivitySnapshot, CatalogScopeIdentity,
    ConnectorCatalogControlFactory, ConnectorControlRoleBinding,
    ConnectorControlRoleBindingFactory, ConnectorMaterializationError,
    ConnectorMaterializationErrorClass,
};
use std::sync::atomic::Ordering::SeqCst;
use tokio::sync::oneshot;

fn removal(create: &CatalogCreateCommand) -> CatalogDropCommand {
    CatalogDropCommand {
        catalog_name: create.catalog_name.clone(),
        if_exists: false,
    }
}

fn allowed() -> crate::DevelopmentMutation {
    memory_mutation(true).0
}

fn counting() -> CountingRoleFactory {
    CountingRoleFactory {
        calls: Arc::new(AtomicUsize::new(0)),
    }
}

#[tokio::test]
async fn desired_handles_follow_removal_and_same_name_recreation() {
    let service = memory_service(Arc::new(counting()));
    let create = memory_create();
    let mut previous = None;
    for _ in 0..2 {
        service
            .create_catalog_in_memory(create.clone(), allowed())
            .await
            .unwrap();
        let catalogs = service.desired_catalogs().unwrap();
        assert_eq!(catalogs.len(), 1);
        let (handle, connector) = catalogs.into_iter().next().unwrap();
        assert_eq!(handle.catalog_name(), &create.catalog_name);
        assert_eq!(connector, ConnectorName::parse("iceberg").unwrap());
        assert_ne!(previous.as_ref(), Some(&handle));
        service
            .drop_catalog_in_memory(removal(&create), allowed())
            .await
            .unwrap();
        assert!(service.desired_catalogs().unwrap().is_empty());
        previous = Some(handle);
    }
}

#[tokio::test]
async fn builtins_never_enter_development_publication() {
    let factory = counting();
    let service = memory_service(Arc::new(factory.clone()));
    for name in ["system", "SyStEm", "default_catalog"] {
        for conditional in [false, true] {
            let mut command = memory_create();
            command.catalog_name = CatalogName::parse(name).unwrap();
            command.if_not_exists = conditional;
            command.connector_name = "missing_plugin".into();
            let (mutation, events) = memory_mutation(true);
            let result = service
                .create_catalog_in_memory(command.clone(), mutation)
                .await;
            if conditional {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err().kind(),
                    CatalogApplicationErrorKind::AlreadyExists
                );
            }
            assert_eq!(events.opened.load(SeqCst), 0);
            let (mutation, events) = memory_mutation(true);
            let error = service
                .drop_catalog_in_memory(
                    CatalogDropCommand {
                        catalog_name: command.catalog_name,
                        if_exists: conditional,
                    },
                    mutation,
                )
                .await
                .unwrap_err();
            assert_eq!(
                error.kind(),
                CatalogApplicationErrorKind::UnsupportedOperation
            );
            assert_eq!(events.opened.load(SeqCst), 0);
        }
    }
    assert_eq!(factory.calls.load(SeqCst), 0);
}

#[tokio::test]
async fn refused_publication_leaves_the_original_generation_unchanged() {
    let factory = counting();
    let service = memory_service(Arc::new(factory.clone()));
    let create = memory_create();
    let (denied, events) = memory_mutation(false);
    service
        .create_catalog_in_memory(create.clone(), denied)
        .await
        .unwrap_err();
    assert_eq!(factory.calls.load(SeqCst), 1);
    assert_eq!(events.opened.load(SeqCst), 1);
    assert_eq!(events.authorized.load(SeqCst), 1);
    assert_eq!(events.committed.load(SeqCst), 0);
    assert!(service.current_catalog_names().unwrap().is_empty());
    service
        .create_catalog_in_memory(create.clone(), allowed())
        .await
        .unwrap();
    let original = service.desired_catalogs().unwrap();
    let (denied, events) = memory_mutation(false);
    service
        .drop_catalog_in_memory(removal(&create), denied)
        .await
        .unwrap_err();
    assert_eq!(events.authorized.load(SeqCst), 1);
    assert_eq!(events.committed.load(SeqCst), 0);
    assert_eq!(service.desired_catalogs().unwrap(), original);
}

#[derive(Default)]
struct Admissions(AtomicUsize);
impl CatalogRuntimePublisherSink for Admissions {
    fn catalog_runtime_admitted(&self, _: &CatalogName) {
        self.0.fetch_add(1, SeqCst);
    }
}

// Only the first materialization waits. Dropping the sender unblocks the
// worker on assertion failure as well as normal scope exit.
struct ControlledFactory {
    first: Mutex<Option<oneshot::Receiver<bool>>>,
    calls: Arc<AtomicUsize>,
    blocking: Arc<tokio::sync::Semaphore>,
}
struct ControlledCatalog {
    first: Mutex<Option<oneshot::Receiver<bool>>>,
    calls: Arc<AtomicUsize>,
    blocking: Arc<tokio::sync::Semaphore>,
    activity: Arc<Activity>,
}
struct Activity;
impl CatalogActivityReader for Activity {
    fn snapshot(&self) -> CatalogActivitySnapshot {
        unreachable!("only reader lifetime is observed")
    }
}
impl ConnectorControlRoleBindingFactory for ControlledFactory {
    fn connector_name(&self) -> ConnectorName {
        ConnectorName::parse("iceberg").unwrap()
    }
    fn normalize_and_validate(
        &self,
        properties: novarocks_connector_types::CatalogProperties,
    ) -> Result<NormalizedCatalogProperties, ConnectorMaterializationError> {
        counting().normalize_and_validate(properties)
    }
    fn open_catalog(&self, _: CatalogScopeIdentity) -> Arc<dyn ConnectorCatalogControlFactory> {
        Arc::new(ControlledCatalog {
            first: Mutex::new(self.first.lock().unwrap().take()),
            calls: self.calls.clone(),
            blocking: self.blocking.clone(),
            activity: Arc::new(Activity),
        })
    }
}

impl ConnectorCatalogControlFactory for ControlledCatalog {
    fn activity_reader(&self) -> Option<Arc<dyn CatalogActivityReader>> {
        Some(self.activity.clone())
    }
    fn materialize(
        &self,
        properties: NormalizedCatalogProperties,
        context: MaterializationContext,
    ) -> futures::future::BoxFuture<
        'static,
        Result<ConnectorControlRoleBinding, ConnectorMaterializationError>,
    > {
        let first = self.first.lock().unwrap().take();
        let calls = self.calls.clone();
        let binding = CountingRoleFactory { calls }.materialize(properties, context);
        let blocking = self.blocking.clone();
        let activity = self.activity.clone();
        async move {
            if let Some(first) = first {
                let permit = blocking.try_acquire_owned().unwrap();
                let accepted = tokio::task::spawn_blocking(move || {
                    let _activity = activity;
                    let _permit = permit;
                    first.blocking_recv().unwrap_or(false)
                })
                .await
                .unwrap();
                if !accepted {
                    return Err(ConnectorMaterializationError::new(
                        ConnectorMaterializationErrorClass::Unavailable,
                        ConnectorMaterializationRetryDisposition::Transient,
                        "injected projection failure",
                    ));
                }
            }
            binding.await
        }
        .boxed()
    }
}

fn controlled() -> (
    CatalogApplicationService,
    Arc<ControlledFactory>,
    oneshot::Sender<bool>,
    Arc<Admissions>,
) {
    let (send, receive) = oneshot::channel();
    let factory = Arc::new(ControlledFactory {
        first: Mutex::new(Some(receive)),
        calls: Arc::new(AtomicUsize::new(0)),
        blocking: Arc::new(tokio::sync::Semaphore::new(1)),
    });
    let mut service = memory_service(factory.clone());
    let admitted = Arc::new(Admissions::default());
    service.runtime_publisher = admitted.clone();
    (service, factory, send, admitted)
}

#[tokio::test]
async fn transient_failure_stays_private_until_explicit_resubmission() {
    let (service, factory, send, admitted) = controlled();
    let create = memory_create();
    let name = &create.catalog_name;
    let (mutation, events) = memory_mutation(true);
    send.send(false).unwrap();
    let error = service
        .create_catalog_in_memory(create.clone(), mutation)
        .await
        .unwrap_err();
    let cause = error
        .source_failure()
        .unwrap()
        .downcast_ref::<ConnectorMaterializationError>()
        .unwrap();
    assert_eq!(
        cause.class(),
        ConnectorMaterializationErrorClass::Unavailable
    );
    assert_eq!(
        cause.disposition(),
        ConnectorMaterializationRetryDisposition::Transient
    );
    assert_eq!(cause.detail(), "injected projection failure");
    assert_eq!(events.opened.load(SeqCst), 0);
    assert_eq!(factory.calls.load(SeqCst), 1);
    assert!(service.scheduler.state.lock().unwrap().attempts.is_empty());
    assert!(service.desired_catalogs().unwrap().is_empty());
    assert!(service.current_catalog_names().unwrap().is_empty());
    assert_eq!(service.admit_catalog(name), CatalogAdmission::Absent);
    assert_eq!(
        service.admit_catalog_configuration(name),
        CatalogConfigurationAdmission::Absent
    );
    assert!(service.control.acquire_current(name).is_err());
    use novarocks_access_control::{AccessError, AccessSubject, CatalogAction};
    let policy = service.control.access_control();
    let reader = AccessSubject::new("reader", vec![]).unwrap();
    let check = || policy.check_catalog(&reader, name.as_str(), &CatalogAction::ShowSchemas);
    assert!(matches!(
        check().await,
        Err(AccessError::SourceUnavailable(_))
    ));
    assert!(service.catalog_activity_sources().unwrap().is_empty());
    assert_eq!(admitted.0.load(SeqCst), 0);
    let (mutation, events) = memory_mutation(true);
    service
        .create_catalog_in_memory(create.clone(), mutation)
        .await
        .unwrap();
    assert_eq!(factory.calls.load(SeqCst), 2);
    assert_eq!(events.opened.load(SeqCst), 1);
    assert_eq!(events.authorized.load(SeqCst), 1);
    assert_eq!(events.committed.load(SeqCst), 1);
    assert_eq!(admitted.0.load(SeqCst), 1);
    let activity = service.catalog_activity_sources().unwrap();
    assert_eq!(activity.len(), 1);
    assert!(activity[0].current);
    service.control.acquire_current(name).unwrap();
    check().await.unwrap();
}

#[tokio::test]
async fn queued_creates_observe_only_the_preceding_committed_generation() {
    for success in [true, false] {
        let (service, factory, release, admissions) = controlled();
        let create = memory_create();
        let mut initial = service.create_catalog_in_memory(create.clone(), allowed());
        assert!(futures::poll!(&mut initial).is_pending());
        assert!(service.current_catalog_names().unwrap().is_empty());
        assert_eq!(
            service.admit_catalog_configuration(&create.catalog_name),
            CatalogConfigurationAdmission::Absent
        );
        assert!(!service.catalog_activity_sources().unwrap()[0].current);
        let mut second = service.create_catalog_in_memory(create.clone(), allowed());
        let mut conditional = create.clone();
        conditional.if_not_exists = true;
        conditional.connector_name = "missing_plugin".into();
        conditional.properties.clear();
        let (mutation, events) = memory_mutation(true);
        let mut third = service.create_catalog_in_memory(conditional, mutation);
        assert!(futures::poll!(&mut second).is_pending());
        assert!(futures::poll!(&mut third).is_pending());
        release.send(success).unwrap();
        assert_eq!(initial.await.is_ok(), success);
        if success {
            assert_eq!(
                second.await.unwrap_err().kind(),
                CatalogApplicationErrorKind::AlreadyExists
            );
        } else {
            second.await.unwrap();
        }
        let before = service.desired_catalogs().unwrap();
        third.await.unwrap();
        assert_eq!(events.opened.load(SeqCst), 0);
        assert_eq!(before, service.desired_catalogs().unwrap());
        assert_eq!(admissions.0.load(SeqCst), 1);
        assert_eq!(factory.calls.load(SeqCst), if success { 1 } else { 2 });
    }
}

#[tokio::test]
async fn queued_drop_selects_the_generation_current_when_it_takes_the_lock() {
    let service = memory_service(Arc::new(counting()));
    let create = memory_create();
    service
        .create_catalog_in_memory(create.clone(), allowed())
        .await
        .unwrap();
    let before = service.desired_catalogs().unwrap();
    let lock = service.development_ddl.lock().await;
    let mut withdraw = service.drop_catalog_in_memory(removal(&create), allowed());
    let mut recreate = service.create_catalog_in_memory(create.clone(), allowed());
    let mut queued = service.drop_catalog_in_memory(removal(&create), allowed());
    assert!(futures::poll!(&mut withdraw).is_pending());
    assert!(futures::poll!(&mut recreate).is_pending());
    assert!(futures::poll!(&mut queued).is_pending());
    drop(lock);
    withdraw.await.unwrap();
    recreate.await.unwrap();
    assert_ne!(before, service.desired_catalogs().unwrap());
    queued.await.unwrap();
    assert!(service.desired_catalogs().unwrap().is_empty());
}

fn cancellable() -> (
    crate::DevelopmentMutation,
    oneshot::Sender<()>,
    Arc<crate::test_support::MemoryPublication>,
) {
    let (mut mutation, events) = memory_mutation(true);
    let (stop, notification) = oneshot::channel();
    mutation.cancelled = Box::pin(async move {
        let _ = notification.await;
    });
    (mutation, stop, events)
}

#[tokio::test]
async fn stops_before_lock_or_permit_do_not_start_connector_work() {
    let factory = counting();
    let mut service = memory_service(Arc::new(factory.clone()));
    let lock = service.development_ddl.lock().await;
    let (mutation, stop, events) = cancellable();
    let mut pending = service.create_catalog_in_memory(memory_create(), mutation);
    assert!(futures::poll!(&mut pending).is_pending());
    stop.send(()).unwrap();
    drop(lock);
    pending.await.unwrap_err();
    assert_eq!(events.opened.load(SeqCst), 0);
    service.scheduler.config.attempt_timeout = Duration::from_millis(20);
    let permits = service.scheduler.permits.clone();
    let _held = permits
        .acquire_many(permits.available_permits() as u32)
        .await
        .unwrap();
    let (mutation, stop, events) = cancellable();
    let mut pending = service.create_catalog_in_memory(memory_create(), mutation);
    assert!(futures::poll!(&mut pending).is_pending());
    stop.send(()).unwrap();
    pending.await.unwrap_err();
    assert_eq!(events.opened.load(SeqCst), 0);
    let (mutation, events) = memory_mutation(true);
    let error = service
        .create_catalog_in_memory(memory_create(), mutation)
        .await
        .unwrap_err();
    let cause = error
        .source_failure()
        .unwrap()
        .downcast_ref::<ConnectorMaterializationError>()
        .unwrap();
    assert_eq!(cause.class(), ConnectorMaterializationErrorClass::Timeout);
    assert_eq!(events.opened.load(SeqCst), 0);
    assert_eq!(factory.calls.load(SeqCst), 0);
    assert!(service.current_catalog_names().unwrap().is_empty());
}

#[tokio::test]
async fn shutdown_stops_private_create_without_publishing_a_generation() {
    let (service, factory, release, admissions) = controlled();
    let (mutation, events) = memory_mutation(true);
    let mut pending = service.create_catalog_in_memory(memory_create(), mutation);
    assert!(futures::poll!(&mut pending).is_pending());
    assert_eq!(factory.blocking.available_permits(), 0);
    service.request_materialization_stop();
    let error = tokio::time::timeout(Duration::from_secs(2), pending)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), CatalogApplicationErrorKind::Unavailable);
    release.send(true).unwrap();
    let _released = factory.blocking.acquire().await.unwrap();
    assert_eq!(events.opened.load(SeqCst), 0);
    assert_eq!(admissions.0.load(SeqCst), 0);
    assert!(service.current_catalog_names().unwrap().is_empty());
}

#[tokio::test]
async fn stopped_candidate_releases_ddl_before_late_blocking_success() {
    for cancel in [true, false] {
        let (service, factory, release, admissions) = controlled();
        let create = memory_create();
        let (mut mutation, stop, events) = cancellable();
        if !cancel {
            let end = Instant::now() + Duration::from_millis(50);
            mutation.deadline = Some(end);
            mutation.cancelled = Box::pin(tokio::time::sleep_until(end.into()));
        }
        let mut pending = service.create_catalog_in_memory(create.clone(), mutation);
        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(factory.blocking.available_permits(), 0);
        if cancel {
            stop.send(()).unwrap();
        }
        pending.await.unwrap_err();
        assert_eq!(events.opened.load(SeqCst), 0);
        assert_eq!(admissions.0.load(SeqCst), 0);
        assert_eq!(service.catalog_activity_sources().unwrap().len(), 1);
        let mut other = memory_create();
        other.catalog_name = CatalogName::parse("another").unwrap();
        other.display_name = "another".into();
        service
            .create_catalog_in_memory(other.clone(), allowed())
            .await
            .unwrap();
        service
            .drop_catalog_in_memory(removal(&other), allowed())
            .await
            .unwrap();
        assert_eq!(factory.blocking.available_permits(), 0);
        release.send(true).unwrap();
        let _released = factory.blocking.acquire().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !service.catalog_activity_sources().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(admissions.0.load(SeqCst), 1);
        assert!(service.desired_catalogs().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_begins_after_commit_and_does_not_hold_the_ddl_lock() {
    let (started, entered) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let barrier = Mutex::new(Some((started, wait)));
    let host = ConnectorControlHost::with_role_factories(vec![Arc::new(counting())])
        .unwrap()
        .with_retirement_observer(move |_| {
            let first = barrier.lock().unwrap().take();
            if let Some((started, wait)) = first {
                let _ = started.send(());
                let _ = futures::executor::block_on(wait);
            }
        });
    let mut service = memory_service(Arc::new(counting()));
    service.control = Arc::new(host);
    let service = Arc::new(service);
    let first = memory_create();
    let mut other = first.clone();
    other.catalog_name = CatalogName::parse("other").unwrap();
    other.display_name = "other".into();
    for command in [&first, &other] {
        service
            .create_catalog_in_memory(command.clone(), allowed())
            .await
            .unwrap();
    }
    let (mutation, events) = memory_mutation(true);
    let dropping = service.clone();
    let target = removal(&first);
    let original =
        tokio::spawn(async move { dropping.drop_catalog_in_memory(target, mutation).await });
    entered.await.unwrap();
    let committed = events.committed.load(SeqCst);
    let visible = service.admit_catalog(&first.catalog_name);
    let concurrent = tokio::time::timeout(
        Duration::from_secs(5),
        service.drop_catalog_in_memory(removal(&other), allowed()),
    )
    .await;
    release.send(()).unwrap();
    original.await.unwrap().unwrap();
    assert_eq!(committed, 1);
    assert_eq!(visible, CatalogAdmission::Absent);
    concurrent.unwrap().unwrap();
}
