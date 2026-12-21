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

//! Observe actual close, publication and original work ownership independently.
use super::*;

struct CloseDomainErrorSource {
    inner: ObservedSource,
    fail: bool,
    finish_normally: bool,
}
impl ConnectorSplitSource for CloseDomainErrorSource {
    fn profile_snapshot(&self) -> SplitSourceProfile {
        self.inner.profile_snapshot()
    }
    fn next_batch(
        &mut self,
        max: usize,
        filter: &ConnectorReadDynamicFilterSnapshot,
    ) -> Result<ConnectorSplitBatch<ConnectorReadSplit>, ConnectorError> {
        if self.finish_normally {
            Ok(ConnectorSplitBatch::finished())
        } else {
            self.inner.next_batch(max, filter)
        }
    }
    fn is_finished(&self) -> bool {
        false
    }
    fn close(&mut self) -> Result<(), ConnectorError> {
        self.inner.close()?;
        if self.fail {
            Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                "private connector diagnostics are not safe detail",
            ))
        } else {
            Ok(())
        }
    }
}

fn closing_round_joins_its_original_sources(
    natural_exhaustion: bool,
    terminal_cleanup: bool,
    panic_profile: bool,
    panic_close: bool,
    connector_error: bool,
) {
    use crate::task_execution::blocking_io::tests::{admitted, until};
    use crate::wake::CountingWake;
    use novarocks_execution_types::failure::FailureProjection;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut data_runtime = CoordinatorDataRuntime::new(runtime.handle().clone());
    let supervisor = data_runtime.connector_blocking_io().clone();
    let (control, root, window) = admitted();
    let closes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (started, entered) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let mut started = Some(started);
    let mut released = Some(released);
    let mut sources = Vec::new();
    for first in [true, false]
        .into_iter()
        .filter(|first| !natural_exhaustion || *first)
    {
        let responsibility =
            ConnectorBlockingIoResponsibility::admit(&root.owner.scope(), &window.retain_alias())
                .unwrap();
        sources.push(owned_round_source(
            CloseDomainErrorSource {
                inner: ObservedSource {
                    closes: Arc::clone(&closes),
                    drops: Arc::clone(&drops),
                    started: if first { started.take() } else { None },
                    release: if first { released.take() } else { None },
                    panic_close: first && panic_close,
                    panic_profile: first && panic_profile,
                },
                fail: first && connector_error,
                finish_normally: natural_exhaustion,
            },
            responsibility,
            supervisor.clone(),
        ));
    }
    let graph = crate::task_execution::tests::split_component_chain_graph();
    let identity = graph.root_identity();
    let mut component = None;
    let transport = Arc::new(AcknowledgedSplitUpdates::default());
    let targets = if natural_exhaustion {
        BTreeMap::from([(
            sources[0].scan,
            vec![AssignmentTarget {
                worker_index: 0,
                task_key: graph.task(identity.task_id()).unwrap().task_key(),
            }],
        )])
    } else {
        BTreeMap::new()
    };
    let plan = RoundSplitAssignmentPlan::new(
        targets,
        sources,
        TaskUpdateRetryPolicy::default(),
        Duration::ZERO,
        supervisor.clone(),
    );
    let wake = Arc::new(CountingWake::default());
    let guard = SplitAssignmentSourceGuard::install(
        &mut component,
        identity.query_execution_id(),
        plan,
        if natural_exhaustion {
            transport.clone() as Arc<dyn TaskUpdateTransport>
        } else {
            Arc::new(NoCloseTaskUpdates)
        },
        data_runtime.clone(),
        wake.clone(),
    )
    .unwrap();
    let pump = component.as_mut().unwrap();
    let mut close_errors = None;
    if !natural_exhaustion {
        let wake_count_before_stop = wake.count();
        if terminal_cleanup {
            guard.request_stop();
        } else {
            pump.begin_close();
        }
        assert!(
            wake.count() > wake_count_before_stop,
            "requesting source close must wake the original component owner"
        );
    }
    let initial_turn = pump.advance();
    if natural_exhaustion {
        until(|| {
            pump.advance().unwrap();
            closes.load(Ordering::SeqCst) != 0
        });
    }
    entered
        .recv_timeout(Duration::from_secs(2))
        .expect("the original source close entered");
    root.owner.complete();
    root.business.release();
    drop(window);
    let before = control.snapshot();
    let before_finished = guard.is_finished();
    let before_closed = pump.is_closed();
    let before_drops = drops.load(Ordering::SeqCst);
    let before_delivery = transport.requests.lock().unwrap().len();
    if natural_exhaustion && terminal_cleanup {
        guard.request_stop();
        pump.advance().unwrap();
    }

    // Always release the real foreign close before any negative assertion.
    let released = release.send(());
    until(|| {
        if natural_exhaustion {
            pump.advance().unwrap();
        } else {
            let _ = progress_original_close(pump, &mut close_errors);
        }
        guard.is_finished()
    });
    // Actual AP/CommonHost status fairness is asserted by the original
    // runtime tests named in the migration ledger. This source component
    // neither fabricates a status counter nor selects a Task conclusion.
    if natural_exhaustion {
        let _ = progress_original_close(pump, &mut close_errors);
    }
    let joined_turn = progress_original_close(pump, &mut close_errors);
    let local_closed = pump.is_closed();
    let close_error = close_errors.take();
    let second_turn = progress_original_close(pump, &mut close_errors);
    let repeated_error = close_errors.take();
    let computational_failure = guard.failure_source().failure();
    let result = guard.profile_source().current();
    let published_failure = guard.published_close_failure_for_test();
    drop(guard);
    let final_closes = closes.load(Ordering::SeqCst);
    let final_drops = drops.load(Ordering::SeqCst);
    // The owned slot remains until all original I/O holders are observed.
    // End the borrow, then drop the original component below.
    let _ = pump;
    drop(component);
    until(|| control.snapshot().scopes.is_empty());
    control.close_admission();
    let shutdown = control.shutdown();
    assert!(released.is_ok());
    assert!(initial_turn.is_ok(), "{initial_turn:?}");
    assert!(!before_finished && !before_closed);
    assert_eq!(before_drops, 0);
    assert_eq!(before.root_responsibilities, 1);
    assert_eq!(before.result_windows.held_positions, [0, 0, 1, 0]);
    assert!(
        local_closed,
        "only the original returned close job proves local exit"
    );
    assert_eq!(
        (final_closes, final_drops),
        if natural_exhaustion { (1, 1) } else { (2, 2) },
        "every actual source must close and drop once"
    );
    joined_turn.expect("the post-error original close method must actually return Ok");
    assert!(
        second_turn.is_some(),
        "the next original close call is actually idempotent Ok"
    );
    let failed = panic_profile || panic_close || connector_error;
    assert_eq!(before_delivery, 0);
    if natural_exhaustion && !terminal_cleanup && failed {
        assert!(matches!(
            computational_failure,
            Some(SplitAssignmentSchedulerError::SourceClose { .. })
        ));
        assert_eq!(computational_failure, published_failure);
    } else {
        assert!(computational_failure.is_none());
    }
    let requests = transport.requests.lock().unwrap();
    if natural_exhaustion && !terminal_cleanup && !failed {
        assert_eq!(requests.len(), 1);
        assert_eq!((requests[0].1, requests[0].2), (0, true));
    } else {
        assert!(requests.is_empty());
    }
    drop(requests);
    assert!(repeated_error.is_none());
    if failed && !(natural_exhaustion && terminal_cleanup) {
        assert!(matches!(result, SplitAssignmentProfileRead::Failed));
        let error = published_failure.expect("the original close error must not be hidden");
        let input = error
            .execution_failure()
            .expect("the source owner projected its own fact");
        let observed = close_error
            .expect("the serial round reports the new close error once")
            .preparation_input();
        assert_eq!(observed, input);
        assert_eq!(
            input.site(),
            novarocks_query::execution_error::ExecutionFailureSite::Coordinator
        );
        if connector_error {
            let original = ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::ResourceExhausted,
                "diagnostic",
            );
            assert_eq!(input.fact(), original.failure_fact());
            assert_eq!(
                input.detail().as_str(),
                "closing the connector split source failed"
            );
        } else {
            assert_eq!(
                input.fact().reason().code(),
                if panic_profile { 180 } else { 181 }
            );
        }
    } else {
        assert!(matches!(result, SplitAssignmentProfileRead::Available(_)));
        assert!(close_error.is_none());
    }
    assert!(shutdown.is_ok());
    runtime
        .block_on(data_runtime.shutdown_connector_io_until(Instant::now() + Duration::from_secs(5)))
        .unwrap();
}

#[test]
fn normal_drain_closes_and_joins_the_original_gated_split_sources() {
    closing_round_joins_its_original_sources(false, false, false, false, false);
}
#[test]
fn terminal_cleanup_closes_and_joins_the_original_gated_split_sources() {
    closing_round_joins_its_original_sources(false, true, false, false, false);
}
#[test]
fn a_connector_close_error_keeps_its_fact_without_stopping_status_progress() {
    closing_round_joins_its_original_sources(false, false, false, false, true);
}
#[test]
fn a_profile_panic_still_closes_and_drops_all_original_sources() {
    closing_round_joins_its_original_sources(false, false, true, false, false);
}
#[test]
fn a_close_panic_still_closes_and_drops_all_original_sources_once() {
    closing_round_joins_its_original_sources(false, false, false, true, false);
}

#[test]
fn natural_close_failure_reaches_computation_without_delivering_the_final_batch() {
    for (panic_profile, panic_close, connector_error) in [
        (false, false, true),
        (true, false, false),
        (false, true, false),
    ] {
        closing_round_joins_its_original_sources(
            true,
            false,
            panic_profile,
            panic_close,
            connector_error,
        );
    }
}

#[test]
fn success_releases_the_final_batch_only_after_close() {
    closing_round_joins_its_original_sources(true, false, false, false, false);
}

#[test]
fn stop_while_closing_suppresses_the_final_batch_and_keeps_the_original_outcome() {
    for fail_close in [false, true] {
        closing_round_joins_its_original_sources(true, true, false, false, fail_close);
    }
}
