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

//! The original preparation child, close cause and retirement under cancellation.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_production_opening_cancellation_preserves_original_mio_child_and_close_cause() {
    use novarocks_execution_types::failure::FailureProjection;
    use novarocks_workload_control::ResultWindowClass;
    use std::error::Error;
    use std::num::NonZeroUsize;
    let (mut control, capacity) = original_source::fixture_before_ready();
    let mut creator = crate::query_execution::internal_result_cpu::InternalResultCpuOwner::try_new(
        novarocks_query::cpu::CoordinatorCpuExecutorConfig::new(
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
    let io = MetadataIoAdmission::for_original_source(&root.owner, Vec::new()).unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut positive = false;
    for _ in 0..256 {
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
    let (mut physical, supervisor) = supervisor();
    supervisor
        .install_connector_creator_cpu(creator.runtime())
        .unwrap();
    let original_cause = SharedFailureCause::new(novarocks_connector_types::ConnectorError::new(
        novarocks_connector_types::ConnectorErrorKind::CorruptData,
        "original prepared split close refusal",
    ));
    let close_error = novarocks_connector_types::ConnectorError::from_domain(
        novarocks_connector_types::ConnectorErrorKind::CorruptData,
        original_cause.clone(),
    );
    let fact = close_error.failure_fact();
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
        released: Mutex::new(false),
        changed: Condvar::new(),
        child: Mutex::new(Some(child)),
        actual_context: Mutex::new(None),
        close_error: Some(close_error),
    });
    let _rescue = Rescue(probe.clone());
    let source = prepared_recipe(&probe, 7);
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
        admission: ConnectorBlockingIoResponsibility::request(&scope, &window).unwrap(),
        source,
        deferred_scope: None,
        #[cfg(novarocks_dev_controls)]
        split_open: None,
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
        recipes: vec![AttemptSourceRecipe { identity, recipe }].into_iter(),
        sources: OpenRoundSplitSources::with_capacity(1, supervisor.clone()),
        feedback: Arc::new(RuntimeFilterFeedbackState::new(execution, Default::default()).unwrap()),
    };
    let mut initializing = InitializationProgress::new(supervisor.clone(), lifecycle, state);
    {
        let mut borrowed = Box::pin(initializing.initialize());
        tokio::time::timeout(
            Duration::from_secs(5),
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
            std::future::poll_fn(|cx| {
                assert!(close.as_mut().poll(cx).is_pending());
                entered.as_mut().poll(cx)
            }),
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
        carried
            .downcast_ref::<novarocks_connector_types::ConnectorError>()
            .unwrap(),
        original_cause
            .downcast_ref::<novarocks_connector_types::ConnectorError>()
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
    let health = tokio::time::timeout(Duration::from_secs(5), initializing.close())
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
            .downcast_ref::<novarocks_connector_types::ConnectorError>()
            .unwrap()
            .failure_fact(),
        fact
    );
    let after_drop = health
        .cause()
        .downcast_ref::<novarocks_connector_types::ConnectorError>()
        .unwrap();
    let domain = after_drop
        .source()
        .unwrap()
        .downcast_ref::<SharedFailureCause>()
        .unwrap();
    assert_eq!(domain, &original_cause);
    assert!(std::ptr::eq(
        domain
            .downcast_ref::<novarocks_connector_types::ConnectorError>()
            .unwrap(),
        original_cause
            .downcast_ref::<novarocks_connector_types::ConnectorError>()
            .unwrap(),
    ));
    assert_eq!(probe.next_calls.load(Ordering::SeqCst), 0);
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
        std::future::poll_fn(|cx| io.poll_actual_quiescent_continuing(cx)),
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
    drop((io, window, capacity, scope, supervisor, root_cancellation));
    creator
        .shutdown_until(Instant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    physical.shutdown().await;
    original_source::finish(control, root);
}
